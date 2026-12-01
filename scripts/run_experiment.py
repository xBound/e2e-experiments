"""Run an experiment with a saved lower-bound export."""
import argparse
import hashlib
import json
import os
import re
from pathlib import Path
import subprocess
import sys
import tomllib

ROOT = Path(__file__).resolve().parents[1]

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('experiment', choices=('spilling', 'build_probe'))
    parser.add_argument('config', type=Path)
    parser.add_argument('--bounds', type=Path, help='Override the saved lower-bound file in the config.')
    parser.add_argument('--dry-run', action='store_true', help='Check inputs and show the schedule without executing queries.')
    args = parser.parse_args()
    config = tomllib.loads(args.config.read_text())
    bounds = (ROOT / (args.bounds or config['xbound_estimates'])).resolve(strict=True)
    label = config.get('database_name')
    exported_label = re.match(r'xbound::([^:]+)::', bounds.name)
    if label and exported_label and exported_label.group(1) != label:
        parser.error(f'Bounds belong to {exported_label.group(1)}, but the config selects {label}.')
    records = [json.loads(l) for l in bounds.read_text().splitlines() if l.strip()]
    if not records or any('val' not in r.get('meta', {}).get('best', {}) for r in records):
        parser.error('Select a lower-bound export, not an actual-count file.')
    digest = hashlib.sha256(bounds.read_bytes()).hexdigest()[:12]
    config['xbound_estimates'] = str(bounds)
    # Parameter settings identify saved data; the artifact never invokes an estimator.
    config.pop('xbound_args', None)
    if args.experiment == 'build_probe':
        config['output'] = f'results/build_probe/{{benchmark}}/{{hostname}}/replay-{digest}'
    print(f"{args.experiment}: {config['workload']} | {len(records)} saved bounds | {bounds.relative_to(ROOT) if bounds.is_relative_to(ROOT) else bounds}", flush=True)
    if args.dry_run:
        print('No queries executed. Database, engine, and physical input coverage are checked when running.')
        return
    generated = ROOT / '.runs' / f'{args.experiment}-{digest}.toml'
    generated.parent.mkdir(exist_ok=True)
    generated.write_text('\n'.join(f'{key} = {json.dumps(value)}' for key, value in config.items()) + '\n')
    env = dict(os.environ)
    env['PYTHONPATH'] = str(ROOT / 'src')
    def run(*command):
        subprocess.run([sys.executable, *map(str, command)], cwd=ROOT, env=env, check=True)
    if args.experiment == 'build_probe':
        run(ROOT / 'src/build_probe_exp/prepare.py', generated, '--extract-only')
        sys.path.insert(0, str(ROOT / 'src'))
        from build_probe_exp.utils.config import read_config
        from build_probe_exp.prepare import input_path
        prepared = read_config(generated)
        wanted = {str(json.loads(line)['tag']) for line in input_path(prepared).read_text().splitlines() if line.strip()}
        selected = [record for record in records if str(record['tag']) in wanted]
        if not selected:
            parser.error('The saved export has no bounds for this physical plan.')
        selected_path = prepared['output'] / 'lower_bounds.jsonl'
        selected_path.write_text(''.join(json.dumps(record) + '\n' for record in selected))
        selected_path.with_suffix('.manifest.json').write_text(json.dumps({
            'source': str(bounds), 'source_sha256': hashlib.sha256(bounds.read_bytes()).hexdigest(),
            'selected_records': len(selected), 'required_inputs': len(wanted)}, indent=2) + '\n')
        config['xbound_estimates'] = str(selected_path)
        generated.write_text('\n'.join(f'{key} = {json.dumps(value)}' for key, value in config.items()) + '\n')
        # Compute only missing counts on the selected database; workload definitions stay untouched.
        run(ROOT / 'scripts/compute_actuals.py', '--config', generated)
        run(ROOT / 'src/build_probe_exp/run.py', generated)
    else:
        env['DUCKDB_MEMORY_BUILD_DIR'] = os.environ.get('DUCKDB_MEMORY_BUILD_DIR', str(ROOT / 'duckdb/.build/bindings/build/spill-direct-io'))
        sys.path.insert(0, str(ROOT / 'src'))
        from global_utils.cache import get_sudo_password
        password = get_sudo_password()
        try:
            if password is not None:
                env['SUDO_PASSWORD'] = password
            run(ROOT / 'src/spilling_exp/run.py', generated, '--references-only')
            run(ROOT / 'src/spilling_exp/run.py', generated, '--budgets-only')
            run(ROOT / 'src/spilling_exp/run_query_suite.py', generated)
        finally:
            env.pop('SUDO_PASSWORD', None)
            password = None

if __name__ == '__main__':
    main()
