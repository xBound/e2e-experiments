"""Shared successful suite trials, keyed by the execution rather than xBound settings."""

import hashlib
import json
from pathlib import Path
import shutil
from urllib.parse import quote

from spilling_exp.utils.results import save_results


CACHE_POLICY = 'sync; drop_caches=3 before every trial, outside query timing'


def trial_identity(case, policy, engine):
    settings, query = case['settings'], case['query']
    return {
        'version': 1, 'hostname': settings.get('hostname'),
        'database': str(Path(settings['database']).resolve()),
        'database_size_bytes': settings.get('database_size_bytes'),
        'database_mtime_ns': settings.get('database_mtime_ns'),
        # Reference-compatible engines need not have identical execution behavior.
        'native_sha256': engine.get('native_sha256'),
        'sql': query['sql'], 'plan_signature': query['plan_signature'],
        'policy': policy, 'budget_bytes': query['budgets'][policy],
        'threads': settings['threads'], 'timeout': float(case['timeout']),
        'memory_overhead': float(settings.get('memory_overhead', 0)),
        'minimum_memory_bytes': settings.get('minimum_memory_bytes', 1),
        'disabled_optimizers': settings['disabled_optimizers'],
        'spill_direct_io': True, 'allocation_logging': False, 'profiling': 'json',
        'cache_policy': CACHE_POLICY,
    }


def trial_key(identity):
    return hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()


def valid_trial_budget(case, row, measurement):
    """A success belongs to its requested budget and exact doubling sequence."""
    initial = case['query']['budgets'][row['policy']]
    retries = row.get('oom_retries', 0)
    budget = row['budget_bytes']
    starting = row.get('starting_budget_bytes', initial)
    if type(starting) is not int or starting < initial or starting % initial:
        return False
    factor = starting // initial
    return (factor & (factor - 1) == 0
            and type(retries) is int and 0 <= retries <= 63
            and type(budget) is int and 0 < budget < (1 << 63)
            and budget == starting << retries
            and row.get('initial_budget_bytes', initial) == initial
            and measurement.get('memory_limit_bytes', budget) == budget
            and measurement.get('initial_budget_bytes', initial) == initial
            and measurement.get('starting_budget_bytes', initial) == starting
            and measurement.get('oom_retries', retries) == retries)


class TrialCache:
    def __init__(self, root):
        self.root = Path(root).resolve()

    def lookup(self, case, policy, repeat, engine):
        identity = trial_identity(case, policy, engine)
        path = self.root / trial_key(identity) / f'{repeat:02d}' / 'entry.json'
        if not path.is_file():
            return None
        try:
            entry = json.loads(path.read_text())
            row = entry['row']
            directory = path.parent / 'artifacts'
            measurement = json.loads((directory / 'measurement.json').read_text())
            answer = case.get('reference_result_sha256')
            if (entry['identity'] != identity or row['status'] != 'ok'
                    or not valid_trial_budget(case, row, measurement)
                    or measurement.get('status') != 'ok'
                    or measurement.get('spill_direct_io') is not True
                    or measurement.get('plan_signature') != case['query']['plan_signature']
                    or not row.get('result_sha256')
                    or measurement.get('result_sha256') != row['result_sha256']
                    or (answer and answer != row['result_sha256'])):
                return None
        except (OSError, ValueError, KeyError, TypeError):
            return None
        return {**row, 'query_tag': case['query']['tag'], 'repeat': repeat, 'policy': policy,
                'directory': str(directory), 'reused': True, 'cache_key': trial_key(identity)}

    def store(self, case, row, engine):
        if row['status'] != 'ok':
            return False
        identity = trial_identity(case, row['policy'], engine)
        key = trial_key(identity)
        target = self.root / key / f"{row['repeat']:02d}"
        existing = self.lookup(case, row['policy'], row['repeat'], engine)
        if existing and existing['budget_bytes'] >= row['budget_bytes']:
            return False
        source = Path(row['directory']).resolve()
        if source.is_relative_to(target):
            return False
        measurement_path = source / 'measurement.json'
        if not measurement_path.is_file():
            return False
        measurement = json.loads(measurement_path.read_text())
        if not valid_trial_budget(case, row, measurement):
            return False
        # Copies survive replacement of the originating parameter-based suite.
        # Publish entry.json last, so an interrupted copy is never a cache hit.
        if target.exists():
            shutil.rmtree(target)
        artifacts = target / 'artifacts'
        shutil.copytree(source, artifacts)
        for path in artifacts.rglob('*'):
            if path.is_file() and path.suffix in ('.json', '.log', '.csv', '.txt', '.sql'):
                data = path.read_bytes()
                updated = data.replace(str(source).encode(), str(artifacts).encode())
                if updated != data:
                    path.write_bytes(updated)
        save_results(target / 'entry.json', {
            'identity': identity, 'origin_directory': str(source),
            'row': {**row, 'directory': str(artifacts), 'cache_key': key},
        })
        return True

    def import_suites(self, base, extra=()):
        """Seed from full historical manifests; compact exports lack execution identity."""
        paths = set(Path(base).glob('query-suite/*/*/*/results.json'))
        paths.update(Path(path) / 'results.json' for path in extra)
        imported = 0
        for path in sorted(paths):
            if not path.is_file():
                continue
            try:
                manifest = json.loads(path.read_text())
                engine = manifest['engine']
                if (not engine.get('native_sha256') or manifest.get('spill_direct_io') is not True
                        or manifest.get('allocation_logging') is not False
                        or manifest.get('profiling') != 'json'
                        or manifest.get('cache_policy') != CACHE_POLICY):
                    continue
                cases = {case['query']['tag']: case for case in manifest['cases']}
                for row in manifest['trials']:
                    if row['condition'] != 'direct_io' or row['policy'] not in ('estimated', 'actual', 'clipped'):
                        continue
                    case = cases[row['query_tag']]
                    directory = Path(row['directory'])
                    # Recover artifacts from a suite moved without rewriting its paths.
                    if not directory.is_dir():
                        directory = (path.parent / f"q{quote(row['query_tag'], safe='')}" / 'direct_io'
                                     / f"{row['repeat']:02d}-{row['policy']}")
                        if row.get('oom_retries'):
                            directory = directory.with_name(directory.name + f"_retry={row['oom_retries']}")
                    measurement_path = directory / 'measurement.json'
                    if not measurement_path.is_file():
                        continue
                    measurement = json.loads(measurement_path.read_text())
                    if (not valid_trial_budget(case, row, measurement)
                            or measurement.get('status') != 'ok'
                            or measurement.get('spill_direct_io') is not True
                            or measurement.get('plan_signature') != case['query']['plan_signature']
                            or not row.get('result_sha256')
                            or measurement.get('result_sha256') != row['result_sha256']):
                        continue
                    imported += self.store(case, {**row, 'directory': str(directory)}, engine)
            except (OSError, ValueError, KeyError, TypeError):
                # An incomplete historical run must not prevent fresh execution.
                continue
        return imported
