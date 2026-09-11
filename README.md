# Pulsar client benchmarks

Compare the Elixir client under different configurations and against the official Go
and Java clients. Python runs a case matrix sequentially; each native program owns its
client, warmup, workload, and timing. The broker is a shared dependency, so keep its
configuration and available resources stable between comparisons.

## Run

Install the mise runtimes, then start the dedicated local broker stack:

```sh
mise install
docker compose up -d --wait
```

The Compose broker names must resolve from the host (`127.0.0.1 broker1 broker2`).
The runner builds selected clients before the experiments. Java runs directly with
`java`, Go runs its compiled binary, and Elixir uses `mix run --no-compile`.

```sh
# All named cases, Elixir only, three repetitions (the defaults).
./run producer

# Compare the same batched workload across clients.
./run producer --cases batched --clients elixir go java --repetitions 5

# Drain preloaded backlogs with acknowledgements enabled.
./run consumer --clients elixir go java

# Inspect resolved cases without building or contacting the broker.
./run producer --clients elixir go java --dry-run
```

Use `--url` and `--admin-url` for a different broker, and `--namespace tenant/namespace`
for a different existing namespace. Authentication/TLS configuration is outside this
local benchmark's scope. The runner creates a fresh UUID topic for every experiment and
deletes that topic and its subscriptions afterward, including on ordinary run failures.
An interrupted coordinator may leave a topic; its name is recorded in the results once
the run completes. It does not delete any pre-existing topics or manage the broker stack.

## Elixir client selection

The default client is pinned to Git commit `80d2145a0a1b229446ea4e2407fce1e2f05af75a`
in `elixir/mix.exs`. Update that ref and run `cd elixir && mix deps.get` to benchmark
another committed revision. Dependency downloads and compilation occur before timing.
To measure a local checkout, including uncommitted changes:

```sh
./run producer --clients elixir go java --elixir-path ../pulsar-elixir
./run consumer --clients elixir --elixir-path ../pulsar-elixir
```

The checkout is used as a path dependency; builds live in this suite's `elixir/_build`.
`PULSAR_ELIXIR_PATH` also selects a checkout; the CLI option takes precedence.
Unset that environment variable to return to the pinned client.
Record the selected revision and local diff alongside any shared report.

## Broker lifecycle

Topics are deleted after each experiment, but BookKeeper reclaims storage later
(the supplied configuration uses 15-minute garbage collection and hourly minor
compaction). Keep adequate Docker disk space available. After a suite, remove its
temporary containers and their stored data:

```sh
docker compose down
```

For long sessions, recreate the stack between producer and consumer suites using
`docker compose down` followed by `docker compose up -d --wait`. Keep configuration
identical and record the restart with the results. This stack has its own Compose
project name and no persistent volumes. Its published ports overlap the Elixir
repository's development stack; stop that stack before starting this one.

## Cases

`cases.json` contains defaults and named overrides. The initial cases are `unbatched`,
`batched`, and `batched-zstd`. For an experiment, copy the file, adjust the defaults or
add cases, and select it with `--config path/to/cases.json`. For example, entries under
`cases` could include:

```json
{
  "batched-three-partitions": {"batching": true, "partitions": 3},
  "batched-high-entropy": {"batching": true, "compression": "zstd", "payload": "high-entropy"},
  "elixir-small-queue": {"clients": ["elixir"], "receiver_queue": 100}
}
```

`clients` restricts a case to those clients; omitted, it applies to all. Settings are
resolved once and stored with every result. Compare clients within a matching case.

| Setting | Meaning |
| --- | --- |
| `messages`, `warmup` | Measured and unmeasured message counts; warmup may be zero |
| `size`, `payload` | Payload bytes and `zero` or deterministic `high-entropy` contents |
| `partitions` | Partitioned topic size; at least two measured messages per partition |
| `concurrency` | Maximum concurrent producer senders, including backlog preparation |
| `batching`, `batch_size`, `batch_delay_ms` | Producer batching settings |
| `compression` | `none` or `zstd` |
| `receiver_queue` | Consumer receive window per partition |
| `timeout_ms` | Client operation timeout; also bounds consumer waits/warmup |

For consumer cases, producer settings describe the preloaded backlog. `receiver_queue`
is mapped to the official clients' receive queues and to the Elixir flow window with
half-window refills. Consumer cases use one shared consumer per concrete partition.
Subscription-mode and consumer-count matrices are intentionally deferred.

## What is measured

**Producer:** one logical producer, with fixed concurrent senders implemented as Elixir
processes, Go goroutines, or Java virtual threads. Each sender submits asynchronously and
awaits its own acknowledgement before sending again. This preserves batching (Go's
synchronous `Send` forces a flush). Messages are divided evenly between senders; the final
drain can have fewer sends in flight. Warmup uses the same client and producer in the same
process. Measured senders are created and reach a barrier before the clock starts.

Duration runs from barrier release to the last sender's completion. Per-message latency
runs from submission to acknowledgement observed by that sender, including its scheduling
delay. Each sender records a microsecond histogram; merging and percentile calculation
happen after timing. These are closed-loop client measurements and do not characterize
latency under a fixed external arrival rate.

**Consumer:** the Go producer prepares an identical backlog for every client, distributed
evenly across concrete partitions. It first creates durable subscriptions to retain the
messages, even with broker retention disabled. Preparation is outside measurement and its
duration is recorded separately. This reuses the Go runner; there is no Python Pulsar client.

Each consumer drains its share of warmup messages, holds the first measured delivery at a
barrier, and resumes when all partitions are ready. Duration runs from barrier release to
completion of the last partition, including normal acknowledgement submission. Initial
connection/subscription setup and prefetch during warmup are excluded. This measures an
already-started backlog drain, not time to first delivery. Elixir uses automatic callback
acknowledgement; Go and Java invoke their acknowledgement APIs. Their native ack grouping
behavior is retained. Counts describe deliveries, not broker-confirmed acknowledgements.
There are no consumer latency percentiles.

Payloads are generated once before producer timing and reused. `zero` is highly compressible;
`high-entropy` uses xorshift32 seed `0xA5A5A5A5`, emitting each state's high byte, identically
in all clients. Reusing a payload can still permit compression across messages in a batch.
Client versions are pinned in `go.mod`, `pom.xml`, and `elixir/mix.exs` / `elixir/mix.lock`.

## Results and failures

The terminal table reports median messages/s, coefficient of variation across successful
runs (`CV %`, sample standard deviation / mean), successful/attempted runs, and failed-run
count. A single successful run has no variability estimate. Repetition order rotates to
reduce fixed-order bias; experiments never run concurrently.

`--output path.json` selects the result file (default `results/runs.json`). Each
invocation replaces that file and updates it after every run. Results retain configuration,
client, case, repetition, duration, throughput, and producer latency histograms and p50/p95/p99.
Percentiles belong to individual runs; they are never averaged into a combined percentile.
Process CPU/RSS and build/startup durations are not reported as client performance.

A failed native process, incomplete count, invalid histogram, or cleanup failure marks a
run failed, retains diagnostic information, and makes the command exit nonzero after the
remaining runs. `--timeout` bounds each native process (default 180 seconds); increase it
for large workloads. Failures are excluded from throughput summaries and remain visible
in their own count. Results from a short smoke run verify execution, not stable performance.

Coordinator regression checks require only the Python standard library:

```sh
python3 -m unittest discover -s tests
```

## Provenance

Extracted from `efcasado/pulsar-elixir`, branch `chore/benchmark`, based on commit
`80d2145a0a1b229446ea4e2407fce1e2f05af75a`, including the uncommitted simplified
benchmark runners. The native workloads are unchanged by the extraction.
Raw measurements and logs belong in ignored `results/` (or CI artifacts); selected
reports can be committed under `reports/` with their cases and revision metadata.

The [initial full-suite report](reports/2026-09-11/report.md) records the pre-extraction baseline.
