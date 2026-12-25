defmodule Benchmark.Consumer do
  @moduledoc false
  use Pulsar.Consumer.Callback

  def init(opts, _context), do: {:ok, Map.merge(opts, %{seen: 0, started: false})}

  def handle_message(message, state) do
    if byte_size(message.payload) != state.size do
      send(state.parent, {:failed, "unexpected payload size"})
      raise "unexpected payload size"
    end

    state =
      if state.seen == state.warmup and not state.started do
        send(state.parent, {:ready, self()})

        receive do
          :measure -> %{state | started: true}
        after
          state.timeout_ms -> raise "consumer start barrier timed out"
        end
      else
        state
      end

    seen = state.seen + 1
    if seen == state.warmup + state.messages, do: send(self(), :finished)
    {:ok, %{state | seen: seen}}
  end

  # This runs after the final callback's automatic acknowledgement has been submitted.
  def handle_info(:finished, state) do
    send(state.parent, {:finished, System.monotonic_time(:microsecond)})
    {:noreply, state}
  end

  def handle_invalid_message(_message, state) do
    send(state.parent, {:failed, "invalid message"})
    {:noreply, state}
  end
end

defmodule Benchmark do
  @moduledoc false
  import Bitwise

  def run(c) do
    Logger.configure(level: :warning)
    {:ok, _} = Pulsar.Client.start_link(name: :benchmark, host: c["url"])

    result =
      try do
        case c["operation"] do
          "producer" -> produce(c)
          "consumer" -> consume(c)
        end
      after
        Pulsar.Client.stop(:benchmark)
      end

    IO.puts(Jason.encode!(result))
  end

  defp produce(c) do
    {:ok, producer} =
      Pulsar.Producer.start(
        client: :benchmark,
        topic: c["topic"],
        batch_enabled: c["batching"],
        batch_size: c["batch_size"],
        flush_interval: c["batch_delay_ms"],
        compression: if(c["compression"] == "zstd", do: :zstd, else: :none),
        max_pending_messages: c["concurrency"],
        send_timeout: c["timeout_ms"]
      )

    :ok = Pulsar.Producer.await_ready(producer, timeout: c["timeout_ms"])
    payload = payload(c["size"], c["payload"])
    phase(producer, payload, c["warmup"], c, false)
    phase(producer, payload, c["messages"], c, true)
  end

  defp phase(producer, payload, count, c, measured) do
    parent = self()
    workers = min(c["concurrency"], count)

    tasks =
      for index <- indices(workers) do
        Task.async(fn ->
          send(parent, {:ready, self()})
          receive do: (:measure -> :ok)

          histogram =
            Enum.reduce(indices(share(count, workers, index)), %{}, fn _, histogram ->
              before = now()
              {:ok, _} = Pulsar.Producer.send(producer, payload, timeout: c["timeout_ms"])
              latency = now() - before
              Map.update(histogram, latency, 1, &(&1 + 1))
            end)

          {now(), histogram}
        end)
      end

    ready = Enum.map(tasks, fn _ -> wait_ready(c["timeout_ms"]) end)
    if measured, do: monitor("START")
    started = now()
    Enum.each(ready, &send(&1, :measure))
    results = Task.await_many(tasks, :infinity)
    if measured, do: monitor("STOP")
    ended = results |> Enum.map(&elem(&1, 0)) |> Enum.max(fn -> started end)

    histogram =
      Enum.reduce(results, %{}, fn {_, histogram}, acc ->
        Map.merge(acc, histogram, fn _, left, right -> left + right end)
      end)

    %{messages: count, duration_us: ended - started, latency_us: histogram}
  end

  defp consume(c) do
    roots =
      for partition <- indices(c["partitions"]) do
        {:ok, consumer} =
          Pulsar.Consumer.start(
            client: :benchmark,
            topic: "#{c["topic"]}-partition-#{partition}",
            subscription_name: "benchmark",
            subscription_type: :shared,
            initial_position: :earliest,
            flow_initial: c["receiver_queue"],
            flow_threshold: div(c["receiver_queue"], 2),
            flow_refill: c["receiver_queue"] - div(c["receiver_queue"], 2),
            callback_module: Benchmark.Consumer,
            init_args: %{
              parent: self(),
              warmup: share(c["warmup"], c["partitions"], partition),
              messages: share(c["messages"], c["partitions"], partition),
              size: c["size"],
              timeout_ms: c["timeout_ms"]
            }
          )

        consumer
      end

    # Reaching the first measured callback proves readiness and completion of warmup.
    ready = Enum.map(roots, fn _ -> wait_ready(c["timeout_ms"]) end)
    monitor("START")
    started = now()
    Enum.each(ready, &send(&1, :measure))

    ended =
      roots
      |> Enum.map(fn _ ->
        receive do
          {:finished, ended} -> ended
          {:failed, reason} -> raise reason
        after
          c["timeout_ms"] -> raise "consumer timed out"
        end
      end)
      |> Enum.max()

    monitor("STOP")
    %{messages: c["messages"], duration_us: ended - started}
  end

  defp wait_ready(timeout) do
    receive do
      {:ready, pid} -> pid
      {:failed, reason} -> raise reason
    after
      timeout -> raise "warmup timed out"
    end
  end

  defp payload(size, "zero"), do: :binary.copy(<<0>>, size)

  defp payload(size, "high-entropy") do
    {bytes, _} =
      Enum.map_reduce(indices(size), 0xA5A5A5A5, fn _, state ->
        state = bxor(state, band(state <<< 13, 0xFFFFFFFF))
        state = bxor(state, state >>> 17)
        state = band(bxor(state, band(state <<< 5, 0xFFFFFFFF)), 0xFFFFFFFF)
        {state >>> 24, state}
      end)

    :erlang.list_to_binary(bytes)
  end

  defp indices(0), do: []
  defp indices(count), do: 0..(count - 1)
  defp share(count, workers, index), do: div(count, workers) + if(index < rem(count, workers), do: 1, else: 0)
  defp monitor(event) do
    if System.get_env("MEASURE_CGROUP") == "1" do
      IO.puts("BENCHMARK_" <> event)
      "continue\n" = IO.gets("")
    end
  end

  defp now, do: System.monotonic_time(:microsecond)
end

[path] = System.argv()
path |> File.read!() |> Jason.decode!() |> Benchmark.run()
