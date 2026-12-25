# Pulsar clients benchmark

Compares the throughput, CPU cost and memory use of Apache Pulsar clients:
[pulsar-elixir](https://github.com/efcasado/pulsar-elixir),
[Go](https://github.com/apache/pulsar-client-go) and
[Java](https://github.com/apache/pulsar/tree/master/pulsar-client).

## Run

You need Docker with at least 5 CPUs and 8 GiB of memory, and Python or [mise](https://mise.jdx.dev).

```sh
python3 run.py                                        # everything, into docs/results.json
python3 run.py consumer --clients elixir java         # part of it
python3 run.py consumer --cases batched --repetitions 1 --output /tmp/results.json
```

`PULSAR_ELIXIR` selects another pulsar-elixir, either a checkout or a Git reference:

```sh
PULSAR_ELIXIR=../pulsar-elixir python3 run.py --clients elixir
PULSAR_ELIXIR=https://github.com/efcasado/pulsar-elixir.git#main python3 run.py --clients elixir
```

The run stops at the first failure and writes results only when it completes. To see them as a page:

```sh
python3 -m http.server --directory docs
```

GitHub Pages can publish the same page from the `docs` folder of `main`.

## How it works

`run.py` starts a new standalone Pulsar for each case, runs the clients one at a time, and removes
it. It publishes no ports on the host. Each client is a small program in a container, which takes
its settings as JSON and prints its measurements as JSON.

`docker-compose.yml` sets the versions and resources. Pulsar has 4 CPUs and 6 GiB. A client has one
CPU of its own and 2 GiB.

- **Consumer:** the Go client fills a topic once per case. Each run then drains it from the start
  through a new shared subscription, with one consumer that acknowledges every message.
- **Producer:** 100 concurrent senders publish through one producer, to a new topic for each run.
  Each waits for its message to be acknowledged before it sends the next.

Each run first handles a fifth as many messages, unmeasured, as a warmup. The cases, message counts
and client settings are at the top of `run.py`. To add a client, add its program, its service in
`docker-compose.yml`, and its name in `run.py`.

## Reading the results

| Column | Meaning |
|---|---|
| Messages/s | Measured messages over the time taken to handle them |
| Jitter | How much throughput varies from second to second: standard deviation over mean |
| CPU s per 1M | CPU time the client's container used per million messages |
| CPU used | Share of the client's one CPU that was busy |
| Peak MiB | Most memory the container used, including startup, warmup and file cache |
| p50, p99 ms | Time from sending a message to its acknowledgement, for producers |
| Limited by | `broker` if the client's CPU was idle for more than 10% of the run, otherwise `client` |

**Compare throughput only between runs limited by the client.** A client limited by the broker was
waiting for messages or acknowledgements, so it might go faster with a faster broker. Its CPU cost
is still comparable.

Keep in mind that:

- Clients share the receiver queue, batching and concurrency settings. Everything else is each
  client's default, including how it groups acknowledgements. pulsar-elixir 4.0.0 sends each one
  separately, whereas Go and Java group them.
- With one CPU, the JVM chooses its serial garbage collector.
- Payloads are zeros, which compress far better than real data.
- Docker Desktop pins containers to its virtual machine's CPUs, not to the host's.
- Three repetitions on one machine show large differences, not small ones.
