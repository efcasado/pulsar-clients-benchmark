#!/usr/bin/env python3
"""Run native client benchmarks sequentially; retain each run, including failures."""

import argparse
from collections import defaultdict
import json
import math
import os
from pathlib import Path
import statistics
import subprocess
import sys
import tempfile
import time
from urllib.error import HTTPError
from urllib.parse import quote, urljoin
from urllib.request import Request, urlopen
import uuid

ROOT = Path(__file__).resolve().parents[1]
CLIENTS = ("elixir", "go", "java")
POSITIVE = {"messages", "size", "partitions", "concurrency", "batch_size",
            "batch_delay_ms", "receiver_queue", "timeout_ms"}
SETTINGS = POSITIVE | {"warmup", "batching", "compression", "payload"}


def load_cases(path, selected):
    document = json.loads(path.read_text())
    if not isinstance(document, dict) or not all(
        isinstance(document.get(key), dict) for key in ("defaults", "cases")
    ):
        raise ValueError("configuration must contain defaults and cases objects")
    cases = {}
    for name in selected or document["cases"]:
        if not isinstance(document["cases"][name], dict):
            raise ValueError(f"{name}: case settings must be an object")
        case = {**document["defaults"], **document["cases"][name]}
        allowed = case.pop("clients", list(CLIENTS))
        if not isinstance(allowed, list) or not allowed or any(client not in CLIENTS for client in allowed):
            raise ValueError(f"{name}: clients must be a nonempty subset of {CLIENTS}")
        if set(case) != SETTINGS:
            raise ValueError(f"{name}: missing/unknown settings: {set(case) ^ SETTINGS}")
        for key in POSITIVE | {"warmup"}:
            if type(case[key]) is not int or case[key] < (0 if key == "warmup" else 1):
                raise ValueError(f"{name}: invalid {key}")
        if case["messages"] < case["partitions"] * 2:
            raise ValueError(f"{name}: need at least two measured messages per partition")
        if type(case["batching"]) is not bool:
            raise ValueError(f"{name}: batching must be boolean")
        if case["compression"] not in ("none", "zstd") or case["payload"] not in ("zero", "high-entropy"):
            raise ValueError(f"{name}: invalid compression or payload")
        cases[name] = (case, allowed)
    return cases


def build(clients):
    commands = {
        "elixir": ["mix", "compile"],
        "go": ["go", "-C", "go", "build", "-o", "pulsar-benchmark-go", "."],
        "java": ["mvn", "-q", "-f", "java/pom.xml", "compile",
                 "dependency:build-classpath", "-Dmdep.outputFile=target/classpath.txt"],
    }
    for client in CLIENTS:
        if client in clients:
            cwd = ROOT / "elixir" if client == "elixir" else ROOT
            if client == "elixir":
                subprocess.run(["mix", "deps.get"], cwd=cwd, check=True, stdout=sys.stderr)
            subprocess.run(commands[client], cwd=cwd, check=True, stdout=sys.stderr)


def command_for(client):
    if client == "elixir":
        return ["mix", "run", "--no-compile", str(ROOT / "elixir/benchmark.exs")]
    if client == "go":
        return [str(ROOT / "go/pulsar-benchmark-go")]
    target = ROOT / "java/target"
    return ["java", "-cp", f"{target / 'classes'}:{(target / 'classpath.txt').read_text().strip()}",
            "Benchmark"]


def run_native(client, config, timeout):
    with tempfile.TemporaryDirectory(prefix="pulsar-benchmark-") as directory:
        path = Path(directory) / "config.json"
        path.write_text(json.dumps(config))
        process = subprocess.run([*command_for(client), str(path)],
                                 cwd=ROOT / "elixir" if client == "elixir" else ROOT,
                                 capture_output=True, text=True, timeout=timeout)
    if process.returncode:
        raise RuntimeError(f"{client} exited {process.returncode}:\n{process.stderr}\n{process.stdout}")
    for line in reversed(process.stdout.splitlines()):
        if line.startswith("{"):
            return json.loads(line)
    raise ValueError(f"{client} returned no JSON result: {process.stdout}")


def topic_request(admin_url, topic, method, partitions=None):
    resource = topic.removeprefix("persistent://")
    path = "/".join(quote(part, safe="") for part in resource.split("/"))
    url = f"{admin_url.rstrip('/')}/admin/v2/persistent/{path}/partitions"
    if method == "DELETE":
        url += "?force=true"
    data = None if partitions is None else json.dumps(partitions).encode()
    # Brokers redirect admin writes to the topic owner; urllib does not follow DELETE/PUT redirects.
    for _ in range(5):
        request = Request(url, data=data, method=method, headers={"Content-Type": "application/json"})
        try:
            with urlopen(request, timeout=30) as response:
                response.read()
            return
        except HTTPError as error:
            if error.code not in (307, 308) or not error.headers.get("Location"):
                raise
            url = urljoin(url, error.headers["Location"])
            error.close()
    raise OSError("too many Pulsar admin redirects")


def measurements(raw, config):
    count, duration = raw["messages"], raw["duration_us"]
    if type(count) is not int or count != config["messages"]:
        raise ValueError(f"expected {config['messages']} messages, got {count}")
    if type(duration) not in (int, float) or not math.isfinite(duration) or duration <= 0:
        raise ValueError(f"invalid duration: {duration}")
    result = {**raw, "messages_per_second": count * 1_000_000 / duration,
              "bytes_per_second": count * config["size"] * 1_000_000 / duration}
    if config["operation"] == "producer":
        histogram = sorted((int(bucket), n) for bucket, n in raw["latency_us"].items())
        if any(bucket < 0 or type(n) is not int or n <= 0 for bucket, n in histogram):
            raise ValueError("invalid latency histogram")
        if sum(n for _, n in histogram) != count:
            raise ValueError("latency histogram does not match acknowledgement count")
        for percentile in (50, 95, 99):
            remaining = math.ceil(count * percentile / 100)
            for bucket, n in histogram:
                remaining -= n
                if remaining <= 0:
                    result[f"p{percentile}_us"] = bucket
                    break
    return result


def run_once(client, config, admin_url, timeout):
    topic = config["topic"]
    created = False
    record = {"client": client, "config": config, "errors": 0}
    try:
        topic_request(admin_url, topic, "PUT", config["partitions"])
        created = True
        if config["operation"] == "consumer":
            started = time.monotonic()
            prepared = run_native("go", {**config, "operation": "prepare"}, timeout)
            if prepared["messages"] != config["messages"] + config["warmup"]:
                raise ValueError("preparer returned an incomplete backlog")
            record["preparation_seconds"] = time.monotonic() - started
        record.update(measurements(run_native(client, config, timeout), config))
    except (OSError, ValueError, KeyError, RuntimeError, subprocess.TimeoutExpired) as error:
        record.update(errors=1, error=str(error))
    finally:
        if created:
            try:
                topic_request(admin_url, topic, "DELETE")
            except OSError as error:
                record.update(errors=1, cleanup_error=str(error))
    return record


def print_report(records):
    groups = defaultdict(list)
    for record in records:
        groups[(record["case"], record["client"])].append(record)
    print("\nCase                 Client    Runs  Median msg/s   CV %  Errors")
    for (case, client), runs in groups.items():
        rates = [run["messages_per_second"] for run in runs if not run["errors"]]
        median = f"{statistics.median(rates):,.0f}" if rates else "-"
        cv = (f"{statistics.stdev(rates) / statistics.mean(rates) * 100:.1f}"
              if len(rates) > 1 else "-")
        print(f"{case:20} {client:8} {len(rates):2}/{len(runs):<2} {median:>13} {cv:>6} "
              f"{sum(run['errors'] for run in runs):7}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=["producer", "consumer"])
    parser.add_argument("--clients", nargs="+", choices=CLIENTS, default=["elixir"])
    parser.add_argument("--cases", nargs="+")
    parser.add_argument("--config", type=Path, default=ROOT / "cases.json")
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--url", default="pulsar://localhost:6650")
    parser.add_argument("--admin-url", default="http://localhost:8080")
    parser.add_argument("--namespace", default="public/default")
    parser.add_argument("--timeout", type=int, default=180, help="seconds per native process")
    parser.add_argument("--output", type=Path, default=ROOT / "results/runs.json")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--elixir-path", type=Path, help="local pulsar-elixir checkout instead of the pinned revision")
    args = parser.parse_args()
    if args.elixir_path:
        path = args.elixir_path.expanduser().resolve()
        if not (path / "mix.exs").is_file():
            parser.error("--elixir-path must point to a Pulsar Elixir checkout containing mix.exs")
        os.environ["PULSAR_ELIXIR_PATH"] = str(path)
    namespace = args.namespace.split("/")
    if args.repetitions < 1 or args.timeout < 1 or len(namespace) != 2 or not all(namespace):
        parser.error("positive repetitions/timeout and tenant/namespace are required")
    try:
        cases = load_cases(args.config, args.cases)
    except (OSError, ValueError, KeyError) as error:
        parser.error(str(error))
    matrix = [(name, client, settings) for name, (settings, allowed) in cases.items()
              for client in dict.fromkeys(args.clients) if client in allowed]
    if not matrix:
        parser.error("no cases apply to the selected clients")
    if args.dry_run:
        print(json.dumps([{"case": name, "client": client, "settings": settings}
                          for name, client, settings in matrix], indent=2))
        return 0
    try:
        build({client for _, client, _ in matrix} | ({"go"} if args.operation == "consumer" else set()))
    except (OSError, subprocess.CalledProcessError) as error:
        print(f"Build failed: {error}", file=sys.stderr)
        return 1
    records = []
    args.output.parent.mkdir(parents=True, exist_ok=True)
    for repetition in range(args.repetitions):
        # Rotate client order between repetitions to reduce a fixed ordering bias.
        offset = repetition % len(matrix)
        for name, client, settings in matrix[offset:] + matrix[:offset]:
            config = {**settings, "url": args.url, "operation": args.operation,
                      "topic": f"persistent://{args.namespace}/benchmark-{uuid.uuid4().hex}"}
            print(f"{args.operation} {name} {client} ({repetition + 1}/{args.repetitions})",
                  file=sys.stderr, flush=True)
            record = {**run_once(client, config, args.admin_url, args.timeout),
                      "case": name, "repetition": repetition + 1}
            records.append(record)
            args.output.write_text(json.dumps(records, indent=2) + "\n")
            if record["errors"]:
                for key in ("error", "cleanup_error"):
                    if key in record:
                        print(f"{key}: {record[key]}", file=sys.stderr)
    print_report(records)
    print(f"\nResults: {args.output}")
    return int(any(record["errors"] for record in records))


if __name__ == "__main__":
    sys.exit(main())
