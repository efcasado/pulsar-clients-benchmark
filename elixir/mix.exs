defmodule PulsarClientsBenchmark.MixProject do
  use Mix.Project

  def project do
    [app: :pulsar_clients_benchmark, version: "0.1.0", elixir: "~> 1.15", deps: deps()]
  end

  def application, do: [extra_applications: [:logger]]

  defp deps do
    client =
      case System.get_env("PULSAR_ELIXIR_PATH") do
        nil ->
          {:pulsar,
           git: "https://github.com/efcasado/pulsar-elixir.git",
           ref: "80d2145a0a1b229446ea4e2407fce1e2f05af75a"}

        path ->
          {:pulsar, path: Path.expand(path)}
      end

    [client, {:jason, "~> 1.4"}]
  end
end
