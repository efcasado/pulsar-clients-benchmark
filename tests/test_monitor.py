import importlib.util
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location('monitor', Path(__file__).parents[1] / 'scripts/monitor.py')
monitor = importlib.util.module_from_spec(spec)
spec.loader.exec_module(monitor)


class MonitorTest(unittest.TestCase):
    def test_cpu_and_oom_use_phase_deltas_not_process_lifetime(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'memory.current').write_text('1000')
            (root / 'cpu.stat').write_text('usage_usec 5000000\nthrottled_usec 20000\nnr_throttled 3\n')
            (root / 'memory.events').write_text('oom 2\noom_kill 1\n')
            with patch.object(monitor, 'CGROUP', root), patch.object(monitor.threading, 'Thread'), patch.object(
                monitor.time, 'monotonic', side_effect=[10, 12]
            ):
                measurement = monitor.Measurement()
                (root / 'cpu.stat').write_text('usage_usec 6000000\nthrottled_usec 25000\nnr_throttled 4\n')
                (root / 'memory.events').write_text('oom 2\noom_kill 1\n')
                (root / 'memory.current').write_text('2000')
                result = measurement.finish()
        self.assertEqual(result['cpu_seconds'], 1)
        self.assertEqual(result['average_cpu_cores'], 0.5)
        self.assertEqual(result['cpu_throttled_seconds'], 0.005)
        self.assertEqual(result['cpu_throttled_periods'], 1)
        self.assertEqual(result['oom_kills'], 0)
        self.assertEqual(result['sampled_peak_memory_bytes'], 2000)
