"""Extract optimized DuckDB plans and build/probe inputs using the run config."""

import argparse
from pathlib import Path
import shlex
import sys

ROOT = Path(__file__).resolve().parents[2]
if __package__ in (None, ''):
    for location in (ROOT / 'src', ROOT / 'src'):
        sys.path.insert(0, str(location))

import duckdb

from build_probe_exp.utils.config import read_config
from build_probe_exp.utils.inputs import bound_inputs_path, extract_inputs
from build_probe_exp.utils.data import read_jsonl
from build_probe_exp.utils.plans import cardinality
from global_utils.database_variants import positive_count
from global_utils.actuals import actuals_file, attach_actuals, write_actuals


def input_path(config):
    benchmark = config['workload'].stem.split('-')[0]
    return config['output'] / f'{benchmark}-build_probe_inputs.jsonl'


def actuals_path(config):
    return config['output'] / actuals_file(input_path(config), database=config['database']).name


def bounds_input_path(config):
    path = input_path(config)
    return bound_inputs_path(path) if 'optimal' in config['modes'] else path


def extract_config(config):
    if config['subexpressions'] is None:
        raise ValueError('Configure subexpressions and xbound_estimates before extracting inputs.')
    variant = config.get('is_variant', config.get('feather') is not None)
    records = extract_inputs(
        config['workload'], database=config['database'], threads=config['threads'],
        limit=config['limit'], subexpressions=config['subexpressions'],
        output=input_path(config), plans_output=config['output'] / 'plans',
        reuse_actuals=not variant, optimal='optimal' in config['modes'])
    records = attach_actuals(records, input_path(config), database=config['database'],
                             extra_paths=[actuals_path(config),
                                          actuals_file(config['subexpressions'], database=config['database'])],
                             allow_embedded=not variant)
    write_actuals(actuals_path(config), [row for row in records if has_actual(row)],
                  database=config['database'], workload=input_path(config))
    return records


def has_actual(row):
    try:
        cardinality(row.get('act'))
        return True
    except (TypeError, ValueError):
        return False


def require_actuals(config, records):
    if not set(config['modes']) & {'actual', 'optimal'}:
        return
    missing = sum(not has_actual(row) for row in records)
    if not missing:
        return
    command = shlex.join([
        str(ROOT / '.venv/bin/python'), str(ROOT / 'src/scripts/py/run/compute-acts.py'),
        str(input_path(config)), '--database', str(config['database']), '--num-splits', '1',
        '--output', str(actuals_path(config))])
    raise ValueError(
        f'{missing} of {len(records)} required build/probe inputs have no saved actual.\n'
        'Exported the required inputs (all connected subsets for optimal mode). Compute their missing actuals with:\n\n'
        f'  {command}\n\n'
        'Then rerun run.sh with the same config (without --fresh). '
        'Preparation will load the resulting act:: counts without changing the workload.')


def main(*, xbound_index=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('config', help='The same TOML configuration passed to run.py.')
    parser.add_argument('--feather', type=positive_count, metavar='H')
    phase = parser.add_mutually_exclusive_group()
    phase.add_argument('--extract-only', action='store_true', help='Export inputs without requiring actuals.')
    phase.add_argument('--check-actuals', action='store_true', help='Report bounds, then check saved actuals without extracting again.')
    args = parser.parse_args()
    try:
        # The bounds file is an output of preparation and need not exist yet.
        config = read_config(args.config, require_estimates=False, feather=args.feather, xbound_index=xbound_index)
        if args.check_actuals:
            variant = config.get('is_variant', config.get('feather') is not None)
            records = attach_actuals(
                read_jsonl(input_path(config)), input_path(config), database=config['database'],
                extra_paths=[actuals_path(config),
                             actuals_file(config['subexpressions'], database=config['database'])],
                allow_embedded=not variant)
            from build_probe_exp.bounds_diagnostic import write_diagnostic
            write_diagnostic(config, records)
        else:
            records = extract_config(config)
        if not args.extract_only:
            require_actuals(config, records)
    except (ValueError, KeyError, OSError, duckdb.Error) as exc:
        parser.exit(1, f'Error: {exc}\n')


if __name__ == '__main__':
    main()
