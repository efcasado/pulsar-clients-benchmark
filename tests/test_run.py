import importlib.util
import json
from pathlib import Path
import sys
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

    def test_elixir_runs_inside_its_own_mix_project(self):
        with patch.object(benchmark.subprocess, "run") as run:
            run.return_value.returncode = 0
            run.return_value.stdout = '{"messages": 2}'
            benchmark.run_native("elixir", self.config, 5)
        self.assertEqual(run.call_args.kwargs["cwd"], benchmark.ROOT / "elixir")
        self.assertIn(str(benchmark.ROOT / "elixir/benchmark.exs"), run.call_args.args[0])

    def test_cli_resolves_local_checkout_before_dry_run(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)
            (path / "mix.exs").touch()
            with patch.object(sys, "argv", ["run", "producer", "--elixir-path", directory, "--dry-run"]), patch.dict(
                benchmark.os.environ, {}, clear=True
            ), patch("builtins.print"):
                self.assertEqual(benchmark.main(), 0)
                self.assertEqual(benchmark.os.environ["PULSAR_ELIXIR_PATH"], str(path.resolve()))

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

    def test_native_process_failure_retains_diagnostics(self):
        command = [sys.executable, "-c", "import sys; print('failed send', file=sys.stderr); sys.exit(7)"]
        with patch.object(benchmark, "command_for", return_value=command):
            with self.assertRaisesRegex(RuntimeError, "(?s)exited 7.*failed send"):
                benchmark.run_native("go", self.config, 5)

    def test_native_timeout_is_a_failed_run_and_still_cleans_up(self):
        command = [sys.executable, "-c", "import time; time.sleep(10)"]
        with patch.object(benchmark, "command_for", return_value=command), patch.object(
            benchmark, "topic_request"
        ) as admin:
            result = benchmark.run_once("go", self.config, "http://broker", 0.05)
        self.assertEqual(result["errors"], 1)
        self.assertIn("timed out", result["error"])
        self.assertEqual(admin.call_args.args[2], "DELETE")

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
