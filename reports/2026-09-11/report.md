# Pulsar client benchmark results

Full suite: three cases × three clients × three repetitions × two operations = 54 runs. 54 succeeded; 0 failed in the results summarized below.

The initial consumer attempt encountered 16 preparation failures after BookKeeper crossed its 95% disk-usage threshold. All 54 topic deletions in that initial suite succeeded, but physical reclamation was delayed: gcWaitTime is 15 minutes and minor compaction runs hourly in the supplied configuration. The temporary Compose stack held 6.74 GB in its bookie writable layer. Recreating only that temporary stack restored filesystem usage to 84% with 9.1 GiB free, without changing broker or benchmark settings. The entire consumer matrix was rerun; its original partial measurements are excluded from these summaries and preserved under [failed-consumer-attempt](../../results/full-suite/failed-consumer-attempt/consumer.json). Producers use the original successful 27-run suite. See [bookie.log](../../results/full-suite/bookie.log) for the original failure.

Environment: Apple M1 Pro, 10 logical CPUs, 32 GiB RAM, macOS arm64. Clients run on the host; Pulsar 4.2.4 runs in the repository Docker Compose stack (two brokers, one bookie, ensemble/write/ack quorum 1, bookie journalSyncData=false). This is a shared local development machine, not an isolated performance host.

Runtimes: Elixir/Mix 1.20.0, Erlang/OTP 29, Go 1.24.13, Java 21.0.2. Clients: this working-tree Elixir client (3.0.1), official Go 0.15.0, official Java 4.2.1. Git base: 80d2145a0a1b229446ea4e2407fce1e2f05af75a, with the uncommitted benchmark simplification. The working-tree patch and native runner snapshots are saved alongside these results.

Every run: 100,000 measured messages, 10,000 warmup messages, 1,024-byte zero payloads, one partition. Producers use 100 concurrent senders. Batched cases use at most 100 messages per batch and a 5 ms delay; consumers use a 1,000-message receive window. The zstd case uses highly compressible zero payloads. All runs are sequential.

Throughput is the median of successful runs, with the actual sample count shown in each row. CV is sample standard deviation / mean, expressed as a percentage. Min/max show the spread of individual runs. Failed runs are excluded from performance summaries and counted explicitly.

## Producer

27 runs attempted; 27 succeeded and 0 failed.

| Case | Client | Successful runs | Median msg/s | Min–max msg/s | CV |
| --- | --- | ---: | ---: | ---: | ---: |
| unbatched | elixir | 3/3 | 26,550 | 26,218–26,703 | 0.9% |
| unbatched | go | 3/3 | 44,948 | 44,014–46,079 | 2.3% |
| unbatched | java | 3/3 | 36,902 | 34,650–39,826 | 7.0% |
| batched | elixir | 3/3 | 24,778 | 21,838–25,708 | 8.4% |
| batched | go | 3/3 | 19,290 | 16,542–19,380 | 8.8% |
| batched | java | 3/3 | 27,829 | 23,234–28,670 | 11.0% |
| batched-zstd | elixir | 3/3 | 24,790 | 21,545–28,742 | 14.4% |
| batched-zstd | go | 3/3 | 18,217 | 17,214–19,088 | 5.2% |
| batched-zstd | java | 3/3 | 35,669 | 35,501–42,580 | 10.7% |

## Consumer

27 runs attempted; 27 succeeded and 0 failed.

| Case | Client | Successful runs | Median msg/s | Min–max msg/s | CV |
| --- | --- | ---: | ---: | ---: | ---: |
| unbatched | elixir | 3/3 | 11,791 | 11,338–11,947 | 2.7% |
| unbatched | go | 3/3 | 12,884 | 12,344–12,998 | 2.7% |
| unbatched | java | 3/3 | 12,837 | 12,524–13,480 | 3.8% |
| batched | elixir | 3/3 | 146,673 | 145,061–148,165 | 1.1% |
| batched | go | 3/3 | 140,115 | 136,973–141,875 | 1.8% |
| batched | java | 3/3 | 139,077 | 136,939–139,160 | 0.9% |
| batched-zstd | elixir | 3/3 | 477,409 | 393,277–489,978 | 11.6% |
| batched-zstd | go | 3/3 | 498,686 | 491,490–518,704 | 2.8% |
| batched-zstd | java | 3/3 | 335,946 | 288,723–371,117 | 12.5% |

## Producer acknowledgement latency

Each cell is the median of the three run-level percentiles, in milliseconds. These are not percentiles of a pooled message distribution.

| Case | Client | p50 ms | p95 ms | p99 ms |
| --- | --- | ---: | ---: | ---: |
| unbatched | elixir | 3.741 | 4.984 | 5.792 |
| unbatched | go | 2.161 | 2.897 | 3.562 |
| unbatched | java | 2.676 | 3.377 | 3.967 |
| batched | elixir | 3.762 | 5.905 | 7.113 |
| batched | go | 5.032 | 6.931 | 8.784 |
| batched | java | 3.433 | 4.827 | 6.613 |
| batched-zstd | elixir | 3.730 | 5.996 | 7.634 |
| batched-zstd | go | 5.163 | 8.327 | 9.776 |
| batched-zstd | java | 2.575 | 3.953 | 5.092 |

## Interpretation limits

Producer latency includes acknowledgement observation and sender scheduling. Consumer throughput measures an already-started backlog drain with normal acknowledgement submission; it excludes preparation, startup, and warmup, and does not measure broker-confirmed acknowledgements or live end-to-end latency. Broker capacity, host contention, and native acknowledgement grouping can affect the comparison. Three repetitions provide a preliminary spread estimate, not a statistical significance test.

Raw results: [producer.json](../../results/full-suite/producer.json), [consumer.json](../../results/full-suite/consumer.json). Exact cases: [cases.json](../../results/full-suite/cases.json). Logs: [producer.log](../../results/full-suite/producer.log), [consumer.log](../../results/full-suite/consumer.log).

These measurements predate extraction. Raw files are preserved locally under `results/full-suite/` and are not included in Git. The adjacent cases and environment files record the original run.
