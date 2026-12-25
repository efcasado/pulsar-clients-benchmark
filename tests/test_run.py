import importlib.util
import json
from pathlib import Path
import sys
import subprocess
import tempfile
import unittest
from unittest.mock import patch
from urllib.error import HTTPError

spec = importlib.util.spec_from_file_location("benchmark", Path(__file__).parents[1] / "scripts/run.py")
benchmark = importlib.util.module_from_spec(spec)
spec.loader.exec_module(benchmark)


class BenchmarkTest(unittest.TestCase):
    def setUp(self):
        self.config = dict(
            benchmark.load_cases(benchmark.ROOT / "cases.json", ["unbatched"])
            ["unbatched"][0],
            operation="producer", topic="persistent://public/default/benchmark-test",
        )

    def test_container_limits_disable_swap_and_apply_to_each_client(self):
        for client in benchmark.CLIENTS:
            command = benchmark.command_for(client)
            self.assertEqual(command[command.index("--memory") + 1], command[command.index("--memory-swap") + 1])
            self.assertEqual(float(command[command.index("--cpus") + 1]), 2.0)
            self.assertIn("--network", command)

    def test_cli_resolves_local_checkout_before_dry_run(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)
            (path / "mix.exs").touch()
            with patch.object(sys, "argv", ["run", "producer", "--elixir-path", directory, "--dry-run"]), patch.dict(
                benchmark.os.environ, {}, clear=True
            ), patch("builtins.print"):
                self.assertEqual(benchmark.main(), 0)
                self.assertEqual(benchmark.os.environ["PULSAR_ELIXIR_PATH"], str(path.resolve()))

    @patch.object(benchmark.subprocess, "check_output", side_effect=lambda command, **_: json.dumps(
        {"ServerVersion": "test", "Architecture": "aarch64", "NCPU": 10, "MemTotal": 16000000000,
         "CgroupVersion": "2", "KernelVersion": "test"} if command[1] == "info" else [{"Id": "sha256:test"}]))
    def test_full_suite_replaces_old_results_and_restarts_between_operations(self, _metadata):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "results.json"
            output.write_text('{"old": true}')
            def measure(client, config, *_):
                return {"client": client, "config": config, "errors": 0, "messages_per_second": 100, "duration_us": 10000000}
            with patch.object(sys, "argv", ["run", "--clients", "go", "--cases", "unbatched",
                              "--repetitions", "1", "--restart-broker", "--output", str(output)]), patch.object(
                benchmark, "build"
            ), patch.object(benchmark, "run_once", side_effect=measure), patch.object(
                benchmark.subprocess, "run"
            ) as command, patch("builtins.print"):
                self.assertEqual(benchmark.main(), 0)
            result = json.loads(output.read_text())
            self.assertNotIn("old", result)
            self.assertEqual(result["status"], "complete")
            self.assertEqual(result["expected_runs"], 2)
            self.assertEqual([r["config"]["operation"] for r in result["runs"]], ["producer", "consumer"])
            self.assertEqual([c.args[0] for c in command.call_args_list], [
                ["docker", "compose", "down"], ["docker", "compose", "up", "-d", "--wait"]])

    @patch.object(benchmark.subprocess, "check_output", side_effect=lambda command, **_: json.dumps(
        {"ServerVersion": "test", "Architecture": "aarch64", "NCPU": 10, "MemTotal": 16000000000,
         "CgroupVersion": "2", "KernelVersion": "test"} if command[1] == "info" else [{"Id": "sha256:test"}]))
    def test_interrupted_suite_saves_partial_results_without_old_measurements(self, _metadata):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "results.json"
            output.write_text('{"old": true}')
            record = {"client": "go", "config": self.config, "errors": 1, "error": "failed send"}
            with patch.object(sys, "argv", ["run", "--clients", "go", "--cases", "unbatched",
                              "--repetitions", "1", "--output", str(output)]), patch.object(
                benchmark, "build"
            ), patch.object(benchmark, "run_once", side_effect=[record, KeyboardInterrupt]), patch("builtins.print"):
                self.assertEqual(benchmark.main(), 1)
            result = json.loads(output.read_text())
            self.assertEqual(result["status"], "interrupted")
            self.assertEqual(result["runs"], [dict(record, case="unbatched", repetition=1)])
            self.assertEqual(result["expected_runs"], 2)

    def test_build_failure_replaces_stale_results_with_failed_status(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "results.json"
            output.write_text('{"old": true}')
            with patch.object(sys, "argv", ["run", "producer", "--output", str(output)]), patch.object(
                benchmark, "build", side_effect=OSError("build unavailable")
            ), patch("builtins.print"):
                self.assertEqual(benchmark.main(), 1)
            result = json.loads(output.read_text())
            self.assertEqual(result["status"], "failed")
            self.assertEqual(result["runs"], [])
            self.assertEqual(result["error"], "build unavailable")

    def test_percentiles_weight_buckets_by_message_count(self):
        self.config["messages"] = 100
        result = benchmark.measurements(
            {"messages": 100, "duration_us": 2000,
             "latency_us": {"1": 90, "100": 9, "1000": 1}}, self.config)
        self.assertEqual((result["p50_us"], result["p95_us"], result["p99_us"]), (1, 100, 100))
        self.assertEqual(result["messages_per_second"], 50000)

    def test_incomplete_or_invalid_measurements_cannot_be_reported_as_success(self):
        self.config["messages"] = 2
        for raw in (
            {"messages": 1, "duration_us": 100, "latency_us": {"1": 1}},
            {"messages": 2, "duration_us": 100, "latency_us": {"1": 1}},
            {"messages": 2, "duration_us": 0, "latency_us": {"1": 2}},
            {"messages": 2, "duration_us": float("nan"), "latency_us": {"1": 2}},
            {"messages": 2, "duration_us": 100, "latency_us": {"-1": 2}},
        ):
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                benchmark.measurements(raw, self.config)

    def test_failed_preparation_cleans_topic_without_launching_consumer(self):
        self.config["operation"] = "consumer"
        with patch.object(benchmark, "topic_request") as admin, patch.object(
            benchmark, "run_native", side_effect=RuntimeError("preparation failed")
        ) as native:
            result = benchmark.run_once("elixir", self.config, "http://broker", 1)
        self.assertEqual(result["errors"], 1)
        self.assertIn("preparation failed", result["error"])
        self.assertEqual(native.call_count, 1)
        self.assertEqual(native.call_args.args[0], "go")
        self.assertEqual(native.call_args.args[1]["operation"], "prepare")
        self.assertEqual([call.args[2] for call in admin.call_args_list], ["PUT", "DELETE"])

    def test_failed_creation_does_not_delete_an_existing_topic(self):
        with patch.object(benchmark, "topic_request", side_effect=OSError("already exists")) as admin:
            result = benchmark.run_once("go", self.config, "http://broker", 1)
        self.assertEqual(result["errors"], 1)
        self.assertEqual(admin.call_count, 1)

    def test_admin_owner_redirect_preserves_delete(self):
        redirect = HTTPError("http://broker/topic", 307, "owner redirect",
                             {"Location": "http://owner:8081/topic?force=true"}, None)
        with patch.object(benchmark, "urlopen") as request:
            response = request.return_value
            request.side_effect = [redirect, response]
            benchmark.topic_request("http://broker", self.config["topic"], "DELETE")
        redirected = request.call_args.args[0]
        self.assertEqual(redirected.method, "DELETE")
        self.assertEqual(redirected.full_url, "http://owner:8081/topic?force=true")

    def test_cleanup_failure_is_retained_alongside_successful_measurements(self):
        self.config.update(operation="consumer", messages=2, warmup=1)
        with patch.object(benchmark, "topic_request", side_effect=[None, OSError("delete failed")]), patch.object(
            benchmark, "run_native", side_effect=[{"messages": 3}, {"messages": 2, "duration_us": 100}]
        ):
            result = benchmark.run_once("java", self.config, "http://broker", 1)
        self.assertEqual(result["errors"], 1)
        self.assertEqual(result["cleanup_error"], "delete failed")
        self.assertEqual(result["messages"], 2)

    def test_native_process_failure_retains_diagnostics_and_removes_container(self):
        completed = subprocess.CompletedProcess([], 7, "", "failed send")
        inspected = subprocess.CompletedProcess([], 0, '{"OOMKilled": true, "ExitCode": 137}', "")
        with patch.object(benchmark.subprocess, "run", side_effect=[completed, inspected, completed]) as run:
            with self.assertRaisesRegex(benchmark.RunnerFailure, "(?s)exited 7.*failed send") as error:
                benchmark.run_native("go", self.config, 5)
        self.assertTrue(error.exception.container["oom_killed"])
        self.assertEqual(run.call_args.args[0][:3], ["docker", "rm", "-f"])

    def test_native_timeout_is_a_failed_run_and_still_cleans_container_and_topic(self):
        with patch.object(benchmark.subprocess, "run", side_effect=[
            subprocess.TimeoutExpired("docker run", 0.05), subprocess.CompletedProcess([], 0)
        ]) as command, patch.object(benchmark, "topic_request") as admin:
            result = benchmark.run_once("go", self.config, "http://broker", 0.05)
        self.assertEqual(result["errors"], 1)
        self.assertIn("timed out", result["error"])
        self.assertEqual(admin.call_args.args[2], "DELETE")
        self.assertEqual(command.call_args.args[0][:3], ["docker", "rm", "-f"])

    def test_consumer_message_counts_resolve_per_operation(self):
        with patch.object(sys, "argv", ["run", "--clients", "go", "--cases", "batched", "--dry-run"]), patch(
            "builtins.print"
        ) as output:
            self.assertEqual(benchmark.main(), 0)
        rows = json.loads(output.call_args.args[0])
        self.assertEqual([r["settings"]["messages"] for r in rows], [1000000, 5000000])

    def test_client_scoped_cases_and_typos(self):
        document = {"defaults": {key: self.config[key] for key in benchmark.SETTINGS},
                    "cases": {"small": {"receiver_queue": 100, "clients": ["elixir"]}}}
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "cases.json"
            path.write_text(json.dumps(document))
            config, clients = benchmark.load_cases(path, ["small"])["small"]
            self.assertEqual(clients, ["elixir"])
            self.assertEqual(config["receiver_queue"], 100)
            document["cases"]["small"]["batch_sze"] = 10
            path.write_text(json.dumps(document))
            with self.assertRaisesRegex(ValueError, "batch_sze"):
                benchmark.load_cases(path, ["small"])


if __name__ == "__main__":
    unittest.main()
