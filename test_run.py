import unittest

import run


class SummarizeTest(unittest.TestCase):
    RAW = {"version": "1", "duration_us": 2_500_000, "cpu_us": 2_000_000, "memory_peak": 3 * 1024**2,
           "per_second": {"0": 300, "1": 500, "2": 200}, "latency_us": {}}

    def test_ignores_the_incomplete_last_second(self):
        summary = run.summarize(self.RAW, 1000)
        self.assertEqual(summary["per_second"], [300, 500])
        self.assertEqual(summary["jitter"], 0.25)

    def test_counts_a_second_without_messages(self):
        summary = run.summarize(self.RAW | {"per_second": {"1": 1000}}, 1000)
        self.assertEqual(summary["per_second"], [0, 1000])

    def test_normalizes_throughput_and_cpu(self):
        summary = run.summarize(self.RAW, 1000)
        self.assertEqual(summary["messages_per_second"], 400)
        self.assertEqual(summary["cpu_seconds_per_million"], 2000)
        self.assertEqual(summary["cpu_used"], 0.8)

    def test_a_client_with_idle_cpu_is_limited_by_the_broker(self):
        self.assertEqual(run.summarize(self.RAW, 1000)["limited_by"], "broker")
        self.assertEqual(run.summarize(self.RAW | {"cpu_us": 2_400_000}, 1000)["limited_by"], "client")

    def test_weights_latency_percentiles_by_count(self):
        summary = run.summarize(self.RAW | {"latency_us": {"1000": 90, "9000": 9, "20000": 1}}, 100)
        self.assertEqual((summary["p50_ms"], summary["p99_ms"]), (1, 9))


if __name__ == "__main__":
    unittest.main()
