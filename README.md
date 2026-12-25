# Pulsar client benchmarks

Compare Apache Pulsar client throughput, acknowledgement latency, CPU cost, and memory
usage across Elixir, Go, and Java. Each client runs in its own Docker image. A small
Python coordinator runs experiments sequentially and replaces `results.json`.

## Run

Install Docker and mise. Only Python is required on the host; client dependencies are
built into the runner images before experiments start.

```sh
mise install
docker compose up -d --wait
mise run benchmark -- --restart-broker
docker compose down
```

The broker names must resolve from the host (`127.0.0.1 broker1 broker2`) for admin
requests redirected between brokers. Runner containers use the Compose network and
connect to `pulsar://broker1:6650` directly. Ports 6650, 6651, 8080, and 8081 must be free.

```sh
# One operation, case, or subset of clients.
mise run benchmark -- producer --cases batched --clients go java

# Reuse images already built from the current sources.
mise run benchmark -- --skip-build --restart-broker

# Change the common client resource budget.
mise run benchmark -- --cpus 2 --memory-mib 2048 --restart-broker

# Inspect the resolved matrix without changing results or contacting Docker.
mise run benchmark -- --dry-run
```

The default is all cases and clients, three repetitions, producers then consumers.
`--restart-broker` recreates this repository's temporary Compose stack between the two
operations. It is explicit because it removes that stack's stored data. It cannot be
used with custom broker URLs. `docker compose restart` does not reclaim that data.

For another broker, set `--url`, `--admin-url`, and a Docker `--network` from which the
runner can reach the broker's advertised addresses. The admin URL must be reachable
from the host. `--namespace tenant/namespace` selects an existing namespace.
Authentication and TLS are outside this local suite's scope.

Topics are created with fresh UUIDs and deleted after every experiment, including
ordinary failures. Runner containers are also removed on failures, timeouts, and
interruptions. Broker data is reclaimed later by BookKeeper, so long suites require
adequate space **inside Docker's disk**, even when the host has plenty free. Remove the
temporary stack with `docker compose down` after a suite.

## Images and client versions

| Client | Implementation | Dependency | Image definition |
| --- | --- | --- | --- |
| Elixir | [pulsar-elixir](https://github.com/efcasado/pulsar-elixir) | `elixir/mix.exs`, `elixir/mix.lock` | `elixir/Dockerfile` |
| Go | [Apache Go client](https://github.com/apache/pulsar-client-go) | `go/go.mod`, `go/go.sum` | `go/Dockerfile` |
| Java | [Apache Java client](https://github.com/apache/pulsar/tree/master/pulsar-client) | `java/pom.xml` | `java/Dockerfile` |

The coordinator builds `pulsar-benchmark-elixir`, `pulsar-benchmark-go`, and
`pulsar-benchmark-java`. Dependencies and compilation remain outside measurement.
Results record client versions, Dockerfile contents, immutable built image IDs,
Docker architecture/kernel, and container limits. Base tags may receive updates;
compare recorded image IDs when reproducing a run. All images use the Docker host's
native architecture; do not mix emulated and native images in a comparison.

To benchmark an Elixir checkout, including uncommitted changes:

```sh
mise run benchmark -- producer --clients elixir --elixir-path ../pulsar-elixir
```

The checkout is copied into the image as a path dependency, excluding Git metadata
and existing build/dependency directories. This requires Docker BuildKit support for
named build contexts. `PULSAR_ELIXIR_PATH` also selects a checkout. Rebuild when changing
client source or dependency versions; `--skip-build` deliberately reuses existing images.

## Cases

`cases.json` contains defaults and named overrides: `unbatched`, `batched`, and
`batched-zstd`. Copy it and use `--config path.json` for experiments.

| Setting | Meaning |
| --- | --- |
| `messages` | Measured producer messages; also the consumer count unless overridden |
| `consumer_messages` | Optional measured consumer count for faster backlog drains |
| `warmup` | Unmeasured messages before the measured phase |
| `size`, `payload` | Payload bytes; `zero` or deterministic `high-entropy` |
| `partitions` | Number of concrete topic partitions |
| `concurrency` | Maximum concurrent producer senders |
| `batching`, `batch_size`, `batch_delay_ms` | Batching configuration |
| `compression` | `none` or `zstd` |
| `receiver_queue` | Consumer receive window per partition |
| `timeout_ms` | Client operation/warmup timeout |

A case can contain `"clients": ["go", "java"]` to restrict its applicability. Unknown
settings are rejected. Every run records its resolved configuration.

Defaults use 1 million producer messages and 50,000 warmup messages. Consumers drain
500,000 unbatched, 5 million batched, or 10 million batched-Zstd messages. Counts are
identical across clients within each operation/case, and chosen for longer measurement
windows. Actual duration depends on throughput; runs under ten seconds are flagged.
Increase counts if needed. `--timeout` bounds each container, including warmup and
preparation (default 1,800 seconds). Full suites can take considerably longer than smoke
checks and retain significant broker data until reclamation.

## What is measured

**Producer:** one logical producer with a fixed number of concurrent senders. Each
sender submits a message asynchronously and awaits its acknowledgement before sending
again. Go uses `SendAsync` because synchronous `Send` forces a batch flush. Workers
finish warmup and wait at a barrier before timing. Duration ends at the last sender's
completion. Latency includes acknowledgement observation and sender scheduling.
Per-worker microsecond histograms are merged after timing.

**Consumer:** a separate Go runner first creates durable subscriptions and prepares the
same backlog for every client. It exits before the measured consumer starts. Each
client uses one shared consumer per concrete partition. Consumers drain warmup messages
and hold their first measured delivery at a barrier. Timing includes ordinary
acknowledgement submission, not broker-confirmed acknowledgements. Startup, backlog
preparation, and warmup are excluded. Consumer latency is not reported.

Payload bytes, message counts, and configured windows match across clients. Payloads
are generated once and reused; `high-entropy` uses xorshift32 seed `0xA5A5A5A5` and emits
each state's high byte. Zero payloads strongly favor compression. Native scheduling,
acknowledgement grouping, buffer management, and batch implementation still differ.
These are application workload comparisons, not isolated protocol implementation tests
or guaranteed maximum-throughput measurements.

## CPU and memory

Every experiment gets a fresh container with a 2-CPU quota and 2 GiB memory limit by
default, with swap disabled. The same settings apply to all clients. Go parallelism,
BEAM schedulers, and Java's active processor count are set to the ceiling of the quota.
CPU quotas cap sustained use; they neither reserve cores nor prevent short bursts.
Broker services have separate, fixed CPU/memory limits in Compose.

A common Python monitor reads Linux cgroup v2 counters between start/stop handshakes
at the native workload's measurement barriers. It samples memory every 50 ms.

| Resource field | Meaning |
| --- | --- |
| `cpu_seconds` | User + system CPU consumed during the measurement window |
| `cpu_seconds_per_million_messages` | CPU cost normalized by completed message count |
| `average_cpu_cores` | CPU-seconds divided by the monitor's elapsed measurement time |
| `sampled_peak_memory_bytes` | Highest sampled cgroup memory usage, including cache and native allocations |
| `cpu_throttled_seconds`, `cpu_throttled_periods` | Cumulative CPU quota throttling deltas |
| `oom_events`, `oom_kills` | Memory exhaustion counters during measurement |

Memory is not process RSS or heap size, and sampling may miss brief peaks. The common
monitor's small CPU/memory cost is included. Resource timing surrounds the handshake
boundary and can be slightly longer than native throughput timing; both durations are
recorded. Histogram merging and result serialization happen after resource collection.

Docker Desktop runs these Linux containers in its VM. Record the VM budget and host
hardware when sharing comparisons; quotas do not eliminate contention with the broker
or other host processes. Keep broker settings, Docker resources, and runtime versions
stable. Three repetitions provide an initial spread, not statistical significance.

## Results and website

`results.json` contains the latest invocation: environment, cases, individual runs,
resources, and completion status. Each invocation replaces it, including partial-client
or single-operation runs. Writes are atomic; failures and interruptions remain visible.
Use `--output /tmp/smoke.json` for execution checks that should not replace published
measurements. Commit `results.json` to publish it; Git retains history.

The terminal reports median throughput, variation (sample standard deviation / mean),
and failures. The page also reports median CPU cost, cores, sampled peak memory, and
throttling. Failed runs are excluded from performance summaries. Older host measurements
have no container resource fields and are displayed as unavailable.

```sh
mise run site
python3 -m http.server 8000 --directory _site
```

The page uses `docs/index.html` and the single `results.json`, with no JavaScript or
frontend dependencies. The Pages workflow rebuilds on site/result changes on `main`.
Select **GitHub Actions** in repository **Settings → Pages**. Deployment renders saved
measurements; it never runs benchmarks.

Coordinator and resource-accounting checks use Python's standard library:

```sh
python3 -m unittest discover -s tests
```
