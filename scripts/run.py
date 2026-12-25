#!/usr/bin/env python3
"""Run native client benchmarks sequentially; retain each run, including failures."""

import argparse
from collections import defaultdict
import json
import math
import os
import platform
import shutil
import re
from datetime import datetime, timezone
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
IMAGES = {}
LIMITS = {"cpus": 2.0, "memory_mib": 2048, "network": "pulsar-clients-benchmark_default"}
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
        consumer_messages = case.pop("consumer_messages", case.get("messages"))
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
        if type(consumer_messages) is not int or consumer_messages < case["partitions"] * 2:
            raise ValueError(f"{name}: invalid consumer_messages")
        cases[name] = ({**case, "consumer_messages": consumer_messages}, allowed)
    return cases


def build(clients):
    for client in CLIENTS:
        if client not in clients:
            continue
        command = ["docker", "build", "-f", f"{client}/Dockerfile", "-t", f"pulsar-benchmark-{client}",
                   "--label", f"org.pulsar-benchmark.client-version={environment()['client_versions'][client]}"]
        local = os.environ.get("PULSAR_ELIXIR_PATH") if client == "elixir" else None
        if local:
            with tempfile.TemporaryDirectory(prefix="pulsar-source-") as directory:
                shutil.copytree(local, directory, dirs_exist_ok=True,
                                ignore=shutil.ignore_patterns(".git", "deps", "_build", "erl_crash.dump"))
                subprocess.run([*command, "--target", "local", "--build-context",
                                f"pulsar_local={directory}", "."], cwd=ROOT, check=True, stdout=sys.stderr)
        else:
            if client == "elixir":
                command += ["--target", "released"]
            subprocess.run([*command, "."], cwd=ROOT, check=True, stdout=sys.stderr)


def command_for(client):
    cores = str(math.ceil(LIMITS["cpus"]))
    memory = str(LIMITS["memory_mib"] * 1024 * 1024)
    return ["docker", "run", "-i", "--cpus", str(LIMITS["cpus"]),
            "--memory", memory, "--memory-swap", memory, "--network", LIMITS["network"],
            "-e", f"GOMAXPROCS={cores}", "-e", f"ERL_FLAGS=+S {cores}:{cores}",
            "-e", f"JAVA_TOOL_OPTIONS=-XX:ActiveProcessorCount={cores}"]


class RunnerFailure(RuntimeError):
    def __init__(self, message, state, resources=None):
        super().__init__(message)
        self.resources = resources
        self.container = {**LIMITS, "oom_killed": state.get("OOMKilled", False) or bool((resources or {}).get("oom_kills")),
                          "exit_code": state.get("ExitCode")}


def run_native(client, config, timeout):
    name = "pulsar-run-" + uuid.uuid4().hex
    try:
        process = subprocess.run([*command_for(client), "--name", name, IMAGES.get(client, f"pulsar-benchmark-{client}")],
                                 input=json.dumps(config) + "\n", cwd=ROOT,
                                 capture_output=True, text=True, timeout=timeout)
        state = subprocess.run(["docker", "inspect", "--format", "{{json .State}}", name],
                               capture_output=True, text=True, check=True)
        state = json.loads(state.stdout)
        if process.returncode or state["OOMKilled"]:
            resources = None
            for line in reversed(process.stderr.splitlines()):
                try:
                    resources = json.loads(line).get("resources")
                    if resources is not None:
                        break
                except (ValueError, AttributeError):
                    continue
            raise RunnerFailure(f"{client} exited {process.returncode}; OOMKilled={state['OOMKilled']}:\n"
                                f"{process.stderr}\n{process.stdout}", state, resources)
        for line in reversed(process.stdout.splitlines()):
            if line.startswith("{"):
                result = json.loads(line)
                if config["operation"] != "prepare":
                    if "resources" not in result:
                        raise ValueError("container returned no resource measurements")
                    result["container"] = {**LIMITS, "oom_killed": state["OOMKilled"]}
                return result
        raise ValueError(f"{client} returned no JSON result: {process.stdout}")
    finally:
        subprocess.run(["docker", "rm", "-f", name], capture_output=True, timeout=30)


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
    except (OSError, ValueError, KeyError, RuntimeError, subprocess.TimeoutExpired, subprocess.CalledProcessError) as error:
        record.update(errors=1, error=str(error))
        if isinstance(error, RunnerFailure):
            record["container"] = error.container
            if error.resources is not None:
                record["resources"] = error.resources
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
        groups[(record["config"]["operation"], record["case"], record["client"])].append(record)
    print("\nOperation Case                 Client    Runs  Median msg/s   CV %  Errors")
    for (operation, case, client), runs in groups.items():
        rates = [run["messages_per_second"] for run in runs if not run["errors"]]
        median = f"{statistics.median(rates):,.0f}" if rates else "-"
        cv = (f"{statistics.stdev(rates) / statistics.mean(rates) * 100:.1f}"
              if len(rates) > 1 else "-")
        print(f"{operation:9} {case:20} {client:8} {len(rates):2}/{len(runs):<2} {median:>13} {cv:>6} "
              f"{sum(run['errors'] for run in runs):7}")


def save_results(path, result):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(result, indent=2) + "\n")
    temporary.replace(path)


def environment():
    files = {name: (ROOT / name).read_text() for name in
             ("elixir/mix.lock", "go/go.mod", "java/pom.xml", "mise.toml", "docker-compose.yml",
              "go/Dockerfile", "java/Dockerfile", "elixir/Dockerfile")}
    patterns = {"elixir": ("elixir/mix.lock", r'"pulsar": \{:hex, :pulsar_elixir, "([^" ]+)"'),
                "go": ("go/go.mod", r'github.com/apache/pulsar-client-go v(\S+)'),
                "java": ("java/pom.xml", r'<pulsar.client.version>([^<]+)')}
    versions = {client: match.group(1) if (match := re.search(pattern, files[file])) else "unknown"
                for client, (file, pattern) in patterns.items()}
    if os.environ.get("PULSAR_ELIXIR_PATH"):
        versions["elixir"] = "local checkout: " + os.environ["PULSAR_ELIXIR_PATH"]
    return {"platform": platform.platform(), "logical_cpus": os.cpu_count(),
            "client_versions": versions, "configuration_files": files}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", nargs="?", default="all", choices=["all", "producer", "consumer"])
    parser.add_argument("--clients", nargs="+", choices=CLIENTS, default=list(CLIENTS),
                        help="clients to benchmark (default: all supported clients)")
    parser.add_argument("--cases", nargs="+")
    parser.add_argument("--config", type=Path, default=ROOT / "cases.json")
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--url", default="pulsar://broker1:6650")
    parser.add_argument("--admin-url", default="http://localhost:8080")
    parser.add_argument("--namespace", default="public/default")
    parser.add_argument("--timeout", type=int, default=1800, help="seconds per runner container, including warmup")
    parser.add_argument("--output", type=Path, default=ROOT / "results.json")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--elixir-path", type=Path, help="local pulsar-elixir checkout instead of the pinned release")
    parser.add_argument("--restart-broker", action="store_true",
                        help="recreate this repository's Compose stack between producer and consumer suites")
    parser.add_argument("--cpus", type=float, default=2.0, help="CPU quota per client container")
    parser.add_argument("--memory-mib", type=int, default=2048, help="memory limit per client, with swap disabled")
    parser.add_argument("--network", default="pulsar-clients-benchmark_default")
    parser.add_argument("--skip-build", action="store_true", help="reuse already-built local runner images")
    args = parser.parse_args()
    if not math.isfinite(args.cpus) or args.cpus <= 0 or args.memory_mib < 64:
        parser.error("positive --cpus and --memory-mib >= 64 are required")
    LIMITS.update(cpus=args.cpus, memory_mib=args.memory_mib, network=args.network)
    operations = ["producer", "consumer"] if args.operation == "all" else [args.operation]
    if args.restart_broker and (args.operation != "all" or args.url != "pulsar://broker1:6650"
                               or args.admin_url != "http://localhost:8080"):
        parser.error("--restart-broker requires all operations and the default local broker")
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
        print(json.dumps([{"operation": operation, "case": name, "client": client, "settings": {**settings, "messages": settings["consumer_messages"] if operation == "consumer" else settings["messages"]}}
                          for operation in operations for name, client, settings in matrix], indent=2))
        return 0
    result = {"started_at": datetime.now(timezone.utc).isoformat(), "status": "running",
              "expected_runs": len(matrix) * len(operations) * args.repetitions,
              "environment": environment(), "cases": {name: settings for name, (settings, _) in cases.items()},
              "broker_url": args.url, "restart_broker": args.restart_broker, "runs": []}
    save_results(args.output, result)
    try:
        selected = {client for _, client, _ in matrix} | ({"go"} if "consumer" in operations else set())
        if not args.skip_build:
            build(selected)
        result["environment"] = environment()
        result["environment"]["execution"] = "linux-containers"
        result["environment"]["limits"] = dict(LIMITS)
        docker = json.loads(subprocess.check_output(["docker", "info", "--format", "{{json .}}"], text=True))
        result["environment"]["docker"] = {key: docker[key] for key in
            ("ServerVersion", "Architecture", "NCPU", "MemTotal", "CgroupVersion", "KernelVersion")}
        if str(docker["CgroupVersion"]) != "2":
            raise ValueError("Docker must use cgroup v2")
        for client in selected:
            image = json.loads(subprocess.check_output(
                ["docker", "image", "inspect", f"pulsar-benchmark-{client}"], text=True))[0]
            IMAGES[client] = image["Id"]
            labels = image.get("Config", {}).get("Labels") or {}
            result["environment"]["client_versions"][client] = labels.get(
                "org.pulsar-benchmark.client-version", "unverified (image has no version label)")
        result["environment"]["images"] = {client: IMAGES[client] for client in selected}
        for index, operation in enumerate(operations):
            if index and args.restart_broker:
                subprocess.run(["docker", "compose", "down"], cwd=ROOT, check=True)
                subprocess.run(["docker", "compose", "up", "-d", "--wait"], cwd=ROOT, check=True)
            for repetition in range(args.repetitions):
                offset = repetition % len(matrix)
                for name, client, settings in matrix[offset:] + matrix[:offset]:
                    config = {**settings, "messages": settings["consumer_messages"] if operation == "consumer" else settings["messages"],
                              "url": args.url, "operation": operation,
                              "topic": f"persistent://{args.namespace}/benchmark-{uuid.uuid4().hex}"}
                    print(f"{operation} {name} {client} ({repetition + 1}/{args.repetitions})",
                          file=sys.stderr, flush=True)
                    record = {**run_once(client, config, args.admin_url, args.timeout),
                              "case": name, "repetition": repetition + 1}
                    if not record["errors"] and record["duration_us"] < 10_000_000:
                        record["warning"] = "Measured phase shorter than 10 seconds; increase message count for resource comparisons."
                        print(record["warning"], file=sys.stderr)
                    result["runs"].append(record)
                    save_results(args.output, result)
                    for key in ("error", "cleanup_error"):
                        if key in record:
                            print(f"{key}: {record[key]}", file=sys.stderr)
        result["status"] = "failed" if any(r["errors"] for r in result["runs"]) else "complete"
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        result.update(status="failed", error=str(error))
        print(error, file=sys.stderr)
    except KeyboardInterrupt:
        result.update(status="interrupted", error="Interrupted by user")
    finally:
        result["finished_at"] = datetime.now(timezone.utc).isoformat()
        save_results(args.output, result)
    print_report(result["runs"])
    print(f"\nResults: {args.output}")
    return int(result["status"] != "complete")


if __name__ == "__main__":
    sys.exit(main())
