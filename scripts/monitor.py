"""Run one native workload; measure cgroup v2 counters between its phase markers."""
import json
import os
from pathlib import Path
import subprocess
import sys
import threading
import time

CGROUP = Path('/sys/fs/cgroup')
INTERVAL = 0.05


def counters(name):
    return {key: int(value) for key, value in
            (line.split() for line in (CGROUP / name).read_text().splitlines())}


class Measurement:
    def __init__(self):
        self.stop = threading.Event()
        self.peak = int((CGROUP / 'memory.current').read_text())
        self.samples = 1
        self.cpu = counters('cpu.stat')
        self.events = counters('memory.events')
        self.started = time.monotonic()
        self.thread = threading.Thread(target=self.sample, daemon=True)
        self.thread.start()

    def sample(self):
        while not self.stop.wait(INTERVAL):
            self.peak = max(self.peak, int((CGROUP / 'memory.current').read_text()))
            self.samples += 1

    def finish(self):
        cpu, events = counters('cpu.stat'), counters('memory.events')
        duration = time.monotonic() - self.started
        self.stop.set()
        self.thread.join()
        self.peak = max(self.peak, int((CGROUP / 'memory.current').read_text()))
        cpu_seconds = (cpu['usage_usec'] - self.cpu['usage_usec']) / 1e6
        return {'cpu_seconds': cpu_seconds, 'average_cpu_cores': cpu_seconds / duration,
                'sampled_peak_memory_bytes': self.peak, 'memory_samples': self.samples + 1,
                'memory_sample_interval_ms': INTERVAL * 1000,
                'cpu_throttled_seconds': (cpu.get('throttled_usec', 0) - self.cpu.get('throttled_usec', 0)) / 1e6,
                'cpu_throttled_periods': cpu.get('nr_throttled', 0) - self.cpu.get('nr_throttled', 0),
                'oom_events': events.get('oom', 0) - self.events.get('oom', 0),
                'oom_kills': events.get('oom_kill', 0) - self.events.get('oom_kill', 0),
                'measurement_seconds': duration}


def main():
    config = json.loads(sys.stdin.readline())
    Path('/tmp/config.json').write_text(json.dumps(config))
    measure = config['operation'] != 'prepare'
    if measure and not (CGROUP / 'cpu.stat').exists():
        raise RuntimeError('cgroup v2 is required for resource measurements')
    env = {**os.environ, 'MEASURE_CGROUP': '1' if measure else '0'}
    child = subprocess.Popen([*sys.argv[1:], '/tmp/config.json'], env=env,
                             stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, bufsize=1)
    measurement = resources = result = None
    for line in child.stdout:
        line = line.strip()
        if line == 'BENCHMARK_START':
            if measurement is not None:
                raise RuntimeError('duplicate measurement start')
            measurement = Measurement()
            child.stdin.write('continue\n'); child.stdin.flush()
        elif line == 'BENCHMARK_STOP':
            if measurement is None or resources is not None:
                raise RuntimeError('unexpected measurement stop')
            resources = measurement.finish()
            child.stdin.write('continue\n'); child.stdin.flush()
        elif line.startswith('{'):
            result = json.loads(line)
        else:
            print(line, file=sys.stderr)
    code = child.wait()
    if code or result is None or (measure and resources is None):
        if measurement and resources is None:
            resources = measurement.finish()
        print(json.dumps({'error': f'native runner exited {code} without a complete measurement',
                          'resources': resources}), file=sys.stderr)
        return 1
    if resources is not None:
        resources['cpu_seconds_per_million_messages'] = resources['cpu_seconds'] * 1e6 / result['messages']
        result['resources'] = resources
    print(json.dumps(result))
    return 0


if __name__ == '__main__':
    sys.exit(main())
