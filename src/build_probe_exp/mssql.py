"""SQL Server fixed-tree replay using exported lower bounds only."""
import argparse
import hashlib
import os
from pathlib import Path
import re
import socket
import time
import tomllib

from build_probe_exp.utils import showplan_plans as plans
from build_probe_exp.utils.data import ExpressionIndex, read_jsonl
from global_utils.cross_join import ROOT, workload_path


def resolve(value):
    path = Path(value).expanduser()
    return path if path.is_absolute() else ROOT / path


def read_config(path, bounds=None):
    config = tomllib.loads(Path(path).read_text())
    if config.get('engine') != 'mssql':
        raise ValueError('Expected engine = "mssql".')
    if {'server', 'catalog'} & config.keys():
        raise ValueError('Supply connection details through MSSQL_SERVER and MSSQL_DATABASE, not TOML.')
    if 'xbound_args' in config:
        raise ValueError('MSSQL reads saved bounds; xbound_args is unsupported.')
    from build_probe_exp.tsql import CONFIG_KEYS
    if unknown := config.keys() - (CONFIG_KEYS | {'xbound_estimates', 'nn_estimates'}):
        raise ValueError(f'Unknown config fields: {sorted(unknown)}')
    for key in ('schema', 'database_name'):
        if not re.fullmatch(r'[A-Za-z_][A-Za-z_0-9-]*', config[key]):
            raise ValueError(f'Invalid {key}.')
    config['workload'] = workload_path(config['workload']).resolve(strict=True)
    config['subexpressions'] = resolve(config['subexpressions']).resolve(strict=True)
    config['xbound_estimates'] = resolve(bounds or config['xbound_estimates']).resolve(strict=True)
    label = re.match(r'xbound::([^:]+)::', config['xbound_estimates'].name)
    if label and label[1] != config['database_name']:
        raise ValueError('Bounds and database_name select different datasets.')
    config.setdefault('modes', ['estimated', 'min_estimate', 'actual', 'clipped'])
    if not config['modes'] or set(config['modes']) - set(plans.MODES):
        raise ValueError(f'modes must be selected from {plans.MODES}.')
    for key, default, minimum in [('warmups', 1, 0), ('repetitions', 3, 1)]:
        config.setdefault(key, default)
        if type(config[key]) is not int or config[key] < minimum:
            raise ValueError(f'Invalid {key}.')
    config.setdefault('timeout', 1800)
    if type(config['timeout']) is not int or config['timeout'] <= 0:
        raise ValueError('timeout must be a positive integer in seconds.')
    if config.get('limit') is not None and (type(config['limit']) is not int or config['limit'] < 1):
        raise ValueError('limit must be a positive integer.')
    return config


def run(config, *, dry_run=False, nn_bounds=None, audit_only=False, prepare_only=False, validate_only=False):
    from build_probe_exp import tsql
    index = ExpressionIndex(config['subexpressions'], config['xbound_estimates'], require_actuals=False)
    rows = read_jsonl(config['workload'], workload=True)
    if config.get('limit'):
        rows = rows[:config['limit']]
    for row in rows:
        plans.Query.parse(row['sql'], config['schema'], barrier=True)
    digest = hashlib.sha256(config['xbound_estimates'].read_bytes()).hexdigest()
    augmented = resolve(nn_bounds or config['nn_estimates']).resolve(strict=True) if nn_bounds or config.get('nn_estimates') else None
    if augmented:
        config.update(implied_not_null='plan', nn_bounds=True)
        # Validate the format even in dry-run; physical identities are matched by the SQL Server runner.
        for row in read_jsonl(augmented):
            from build_probe_exp.utils.plans import cardinality
            cardinality(row['meta']['best']['val'])
    print(f'MSSQL: {len(rows)} queries | {len(index.bounds)} saved bounds | {config["xbound_estimates"]}', flush=True)
    if dry_run:
        print('Inputs validated; no connection or queries executed. Physical input coverage is checked when running.')
        return
    selected = {k: v for k, v in config.items() if k not in ('xbound_estimates', 'nn_estimates')}
    for key in ('workload', 'subexpressions'):
        selected[key] = str(selected[key])
    for key, env in [('server', 'MSSQL_SERVER'), ('catalog', 'MSSQL_DATABASE')]:
        selected[key] = os.environ.get(env, '')
        if not selected[key]:
            raise ValueError(f'Set {env} in your environment.')
    if selected.get('nn_bounds') and not augmented and not audit_only:
        raise ValueError('This config needs the matching saved NULL-aware export: --nn-bounds PATH.')
    target = hashlib.sha256((selected['server'] + '/' + selected['catalog']).encode()).hexdigest()[:12]
    output = ROOT / 'results/build_probe/mssql' / config['workload'].stem / socket.gethostname() / target / f'replay-{digest[:12]}' / str(time.time_ns())
    selected['output'] = str(output)
    jobs = []
    result = tsql.run(selected, output, bounds_file=config['xbound_estimates'], nn_bounds_file=augmented,
                      audit_only=audit_only, prepare_only=prepare_only, validate_only=validate_only,
                      timing_jobs=jobs)
    if jobs:
        tsql.time_grid(jobs)
    print(f'{result["status"]}: {output}')


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('config', type=Path)
    parser.add_argument('--bounds', type=str)
    parser.add_argument('--nn-bounds', type=str, help="Matching augmented input dump for the NULL-aware mode.")
    parser.add_argument('--dry-run', action='store_true')
    parser.add_argument('--limit', type=int)
    phase = parser.add_mutually_exclusive_group()
    phase.add_argument('--audit-only', action='store_true')
    phase.add_argument('--prepare-only', action='store_true')
    phase.add_argument('--validate-only', action='store_true')
    args = parser.parse_args(argv)
    config = read_config(args.config, args.bounds)
    if args.limit is not None:
        if args.limit < 1:
            parser.error('--limit must be positive.')
        config['limit'] = args.limit
    run(config, dry_run=args.dry_run, nn_bounds=args.nn_bounds, audit_only=args.audit_only,
        prepare_only=args.prepare_only, validate_only=args.validate_only)


if __name__ == '__main__':
    main()
