#!/usr/bin/env python3
"""Render the latest results.json as a small static page."""
from collections import defaultdict
from html import escape
import json
from pathlib import Path
import shutil
import statistics

ROOT = Path(__file__).resolve().parents[1]
CLIENTS = {
    'elixir': ('Elixir', 'https://github.com/efcasado/pulsar-elixir'),
    'go': ('Go', 'https://github.com/apache/pulsar-client-go'),
    'java': ('Java', 'https://github.com/apache/pulsar/tree/master/pulsar-client'),
}


def render(result):
    groups = defaultdict(list)
    for run in result['runs']:
        groups[run['config']['operation'], run['case'], run['client']].append(run)
    sections = []
    for operation in ('producer', 'consumer'):
        rows = []
        for (op, case, client), runs in sorted(groups.items()):
            if op != operation:
                continue
            good = [r for r in runs if not r['errors']]
            rates = [r['messages_per_second'] for r in good]
            median = f'{statistics.median(rates):,.0f}' if rates else '—'
            cv = f'{statistics.stdev(rates) / statistics.mean(rates) * 100:.1f}%' if len(rates) > 1 else '—'
            p99 = f'{statistics.median(r["p99_us"] for r in good) / 1000:.3f}' if good and op == 'producer' else '—'
            latency = f'<td>{p99}</td>' if op == 'producer' else ''
            resource_cells = ''
            for key, divisor in [('cpu_seconds_per_million_messages', 1), ('average_cpu_cores', 1),
                                 ('sampled_peak_memory_bytes', 1024 * 1024), ('cpu_throttled_seconds', 1)]:
                values = [r['resources'][key] / divisor for r in good if 'resources' in r]
                value = f'{statistics.median(values):.2f}' if len(values) == len(good) and values else '—'
                resource_cells += f'<td>{value}</td>' 
            rows.append(f'<tr><th scope="row">{escape(case)}</th><td>{escape(client.title())}</td><td>{median}</td><td>{cv}</td><td>{len(good)}/{len(runs)}</td>{latency}{resource_cells}</tr>')
        if rows:
            latency = '<th scope="col">p99 (ms)</th>' if operation == 'producer' else ''
            sections.append(f'<section><h2>{operation.title()}</h2><div class="table-wrap"><table><caption>Median throughput in messages per second</caption><thead><tr><th scope="col">Case</th><th scope="col">Client</th><th scope="col">msg/s</th><th scope="col">CV</th><th scope="col">Passed</th>{latency}<th scope="col">CPU s / 1M</th><th scope="col">Cores</th><th scope="col">Memory MiB</th><th scope="col">Throttled s</th></tr></thead><tbody>{"".join(rows)}</tbody></table></div></section>')
    env = result['environment']
    clients = ' · '.join(f'<a href="{url}">{name}</a> <small>{escape(env.get("client_versions", {}).get(key, "unknown"))}</small>' for key, (name, url) in CLIENTS.items())
    failed = sum(bool(r['errors']) for r in result['runs'])
    status = f'{result["status"]} · {len(result["runs"])} / {result["expected_runs"]} runs recorded · {failed} failed'
    notes = result.get('notes', '')
    if result.get('error'):
        notes += ' ' + result['error']
    settings = escape(json.dumps({'cases': result['cases'], 'container_limits': env.get('limits'), 'docker': env.get('docker')}, indent=2))
    replacements = {'@CLIENTS@': clients, '@RESULTS@': ''.join(sections) or '<p>No measurements recorded.</p>',
                    '@STATUS@': escape(status), '@DATE@': escape(result['started_at']),
                    '@ENVIRONMENT@': escape(' · '.join(str(env[k]) for k in ('host_cpu', 'platform', 'logical_cpus') if k in env)),
                    '@SETTINGS@': settings, '@NOTES@': escape(notes)}
    html = (ROOT / 'docs/index.html').read_text()
    for key, value in replacements.items():
        html = html.replace(key, value)
    return html


def main():
    result = json.loads((ROOT / 'results.json').read_text())
    output = ROOT / '_site'
    output.mkdir(exist_ok=True)
    (output / 'index.html').write_text(render(result))
    shutil.copy2(ROOT / 'results.json', output / 'results.json')
    print(f'Built {output / "index.html"}')


if __name__ == '__main__':
    main()
