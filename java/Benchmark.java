import com.google.gson.Gson;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.client.api.*;

public final class Benchmark {
  // Configuration is resolved and validated by the coordinator.
  record Config(String operation, String url, String topic, int messages, int warmup,
                int size, int partitions, int concurrency, boolean batching, int batch_size,
                int batch_delay_ms, String compression, String payload, int receiver_queue,
                int timeout_ms) {}
  record Result(int messages, long duration_us, Map<Long, Integer> latency_us) {}
  record Completion(long ended, Map<Long, Integer> histogram) {}

  public static void main(String[] args) throws Exception {
    Gson json = new Gson();
    Config c = json.fromJson(Files.readString(Path.of(args[0])), Config.class);
    Result result;
    try (PulsarClient client = PulsarClient.builder().serviceUrl(c.url)
        .operationTimeout(c.timeout_ms, TimeUnit.MILLISECONDS)
        .connectionTimeout(c.timeout_ms, TimeUnit.MILLISECONDS).build()) {
      result = switch (c.operation) {
        case "producer" -> produce(client, c);
        case "consumer" -> consume(client, c);
        default -> throw new IllegalArgumentException("unknown operation: " + c.operation);
      };
    }
    System.out.println(json.toJson(result));
  }

  static int share(int count, int workers, int index) {
    return count / workers + (index < count % workers ? 1 : 0);
  }

  static Result produce(PulsarClient client, Config c) throws Exception {
    byte[] payload = new byte[c.size];
    if (c.payload.equals("high-entropy")) {
      int state = 0xA5A5A5A5;
      for (int i = 0; i < payload.length; i++) {
        state ^= state << 13; state ^= state >>> 17; state ^= state << 5;
        payload[i] = (byte) (state >>> 24);
      }
    }
    try (Producer<byte[]> producer = client.newProducer(Schema.BYTES).topic(c.topic)
        .maxPendingMessages(c.concurrency).blockIfQueueFull(false)
        .enableBatching(c.batching).batchingMaxMessages(c.batch_size)
        .batchingMaxPublishDelay(c.batch_delay_ms, TimeUnit.MILLISECONDS)
        .sendTimeout(c.timeout_ms, TimeUnit.MILLISECONDS)
        .compressionType(c.compression.equals("zstd") ? CompressionType.ZSTD : CompressionType.NONE)
        .create()) {
      phase(producer, payload, c.warmup, c, false);
      return phase(producer, payload, c.messages, c, true);
    }
  }

  static Result phase(Producer<byte[]> producer, byte[] payload, int count, Config c, boolean measured) throws Exception {
    int workers = Math.min(c.concurrency, count);
    CountDownLatch ready = new CountDownLatch(workers);
    CountDownLatch start = new CountDownLatch(1);
    List<Future<Completion>> tasks = new ArrayList<>();
    try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
      for (int worker = 0; worker < workers; worker++) {
        int n = share(count, workers, worker);
        tasks.add(executor.submit(() -> {
          Map<Long, Integer> histogram = new HashMap<>();
          ready.countDown();
          start.await();
          for (int i = 0; i < n; i++) {
            long before = System.nanoTime();
            producer.sendAsync(payload).get();
            long latency = (System.nanoTime() - before) / 1_000;
            histogram.merge(latency, 1, Integer::sum);
          }
          return new Completion(System.nanoTime(), histogram);
        }));
      }
      ready.await();
      if (measured) monitor("START");
      long started = System.nanoTime();
      start.countDown();
      long ended = started;
      Map<Long, Integer> histogram = new HashMap<>();
      List<Completion> completions = new ArrayList<>();
      for (Future<Completion> task : tasks) {
        Completion done = task.get();
        ended = Math.max(ended, done.ended);
        completions.add(done);
      }
      if (measured) monitor("STOP");
      for (Completion done : completions) done.histogram.forEach((bucket, n) -> histogram.merge(bucket, n, Integer::sum));
      return new Result(count, (ended - started) / 1_000, histogram);
    }
  }

  static Message<byte[]> receive(Consumer<byte[]> consumer, Config c) throws Exception {
    Message<byte[]> message = consumer.receive(c.timeout_ms, TimeUnit.MILLISECONDS);
    if (message == null) throw new IllegalStateException("consumer timed out");
    if (message.getData().length != c.size) throw new IllegalStateException("unexpected payload size");
    return message;
  }

  static Result consume(PulsarClient client, Config c) throws Exception {
    List<Consumer<byte[]>> consumers = new ArrayList<>();
    CountDownLatch ready = new CountDownLatch(c.partitions);
    CountDownLatch start = new CountDownLatch(1);
    var executor = Executors.newVirtualThreadPerTaskExecutor();
    List<Future<Long>> tasks = new ArrayList<>();
    try {
      for (int partition = 0; partition < c.partitions; partition++) {
        consumers.add(client.newConsumer(Schema.BYTES).topic(c.topic + "-partition-" + partition)
            .subscriptionName("benchmark").subscriptionType(SubscriptionType.Shared)
            .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
            .receiverQueueSize(c.receiver_queue).subscribe());
      }
      for (int partition = 0; partition < c.partitions; partition++) {
        Consumer<byte[]> consumer = consumers.get(partition);
        int warmup = share(c.warmup, c.partitions, partition);
        int count = share(c.messages, c.partitions, partition);
        tasks.add(executor.submit(() -> {
          Message<byte[]> first;
          try {
            for (int i = 0; i < warmup; i++) consumer.acknowledge(receive(consumer, c));
            first = receive(consumer, c);
          } finally {
            ready.countDown();
          }
          start.await();
          consumer.acknowledge(first);
          for (int i = 1; i < count; i++) consumer.acknowledge(receive(consumer, c));
          return System.nanoTime();
        }));
      }
      if (!ready.await(c.timeout_ms, TimeUnit.MILLISECONDS)) {
        throw new IllegalStateException("consumer warmup timed out");
      }
      monitor("START");
      long started = System.nanoTime();
      start.countDown();
      long ended = started;
      for (Future<Long> task : tasks) ended = Math.max(ended, task.get());
      monitor("STOP");
      return new Result(c.messages, (ended - started) / 1_000, null);
    } finally {
      start.countDown();
      executor.shutdownNow();
      executor.awaitTermination(c.timeout_ms, TimeUnit.MILLISECONDS);
      for (Consumer<byte[]> consumer : consumers) consumer.close();
    }
  }
  static final BufferedReader control = new BufferedReader(new InputStreamReader(System.in));
  static void monitor(String event) throws Exception {
    if (!"1".equals(System.getenv("MEASURE_CGROUP"))) return;
    System.out.println("BENCHMARK_" + event);
    System.out.flush();
    if (!"continue".equals(control.readLine())) throw new IllegalStateException("monitor handshake failed");
  }
}
