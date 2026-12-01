"""Share recorded Estimated/Actual measurements, including timeouts, across configurations."""

import hashlib
import json
import math
import os
from pathlib import Path
import platform
import sys
import tempfile

from global_utils.cross_join import ROOT


CACHE_ROOT = ROOT / 'results/build_probe/baselines'
MODES = ('estimated', 'actual')


def fingerprint(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, allow_nan=False).encode()).hexdigest()


def implementation_fingerprint():
    package = Path(__file__).resolve().parents[1]
    paths = [p for p in package.rglob('*.py')
             if 'tests' not in p.relative_to(package).parts and 'results' not in p.relative_to(package).parts]
    paths += [ROOT / 'src/global_utils' / name for name in
              ('cache.py', 'cross_join.py', 'actuals.py', 'database_variants.py')]
    return fingerprint({str(p.relative_to(ROOT)): hashlib.sha256(p.read_bytes()).hexdigest()
                        for p in sorted(paths)})


class BaselineCache:
    def __init__(self, results):
        settings = results['settings']
        # Keep new execution settings in the identity by default. Bounds, output
        # paths, and generated input files are represented by the prepared SQL
        # and resolved actual counts instead of their run-specific locations.
        excluded = {'modes', 'prepared_modes', 'output', 'config_file', 'started_at', 'finished_at',
                    'subexpressions', 'subexpressions_sha256', 'input_workload', 'input_workload_sha256',
                    'input_actuals', 'input_actuals_sha256', 'baseline_sources', 'measured_modes'}
        self.context = {key: value for key, value in settings.items()
                        if key not in excluded and not key.startswith('xbound')}
        self.context.update(implementation_sha256=implementation_fingerprint(),
                            platform=platform.uname()._asdict(), python=sys.version,
                            cpu_count=os.cpu_count())
        if hasattr(os, 'sched_getaffinity'):
            try:
                self.context['cpu_affinity'] = sorted(os.sched_getaffinity(0))
            except OSError:
                pass
        self.results = results
        benchmark = Path(settings['workload']).stem.split('-')[0]
        self.directory = (CACHE_ROOT / benchmark / settings['hostname'] /
                          f'stock-{settings["duckdb_version"]}_threads={settings["effective_threads"]}')

    def identity(self, mode):
        queries = []
        for query in self.results['queries']:
            entry = query['modes'][mode]
            row = {key: query[key] for key in
                   ('tag', 'original_sql', 'expected_actual', 'optimized_plan_sha256')}
            row.update(sql=entry['sql'], plan_sha256=entry['plan_sha256'])
            if mode == 'actual':
                row['actual_inputs'] = [
                    [[d[side]['aliases'], d[side]['actual_rows']]
                     for side in ('original_probe', 'original_build')]
                    for d in entry['decisions']]
            queries.append(row)
        return {'version': 1, 'mode': mode, 'context': self.context, 'queries': queries}

    def path(self, mode):
        return self.directory / f'{mode}-{fingerprint(self.identity(mode))}.json'

    def complete(self, payload, mode):
        settings = self.results['settings']
        if not isinstance(payload['source_results'], str) or not isinstance(payload['measured_at'], str):
            return False
        queries = payload['queries']
        if set(queries) != {q['tag'] for q in self.results['queries']}:
            return False
        for entry in queries.values():
            digests = set()
            phases = [('runs', settings['repetitions']), ('warmups', settings['warmups'])]
            if settings.get('cache_states'):
                phases.append(('warm_runs', settings['repetitions']))
            for phase, count in phases:
                measurements = entry[phase]
                if (len(measurements) != count or
                        {r['repetition'] for r in measurements} != set(range(count))):
                    return False
                for measurement in measurements:
                    seconds = measurement['execution_time_s']
                    if (measurement['status'] not in ('ok', 'timeout') or
                            not math.isfinite(seconds) or seconds < 0):
                        return False
                    if measurement['status'] == 'ok':
                        if not measurement['result_digest']:
                            return False
                        digests.add(measurement['result_digest'])
            if len(digests) > 1:
                return False
        return payload['identity'] == self.identity(mode)

    def load(self, mode):
        path = self.path(mode)
        try:
            payload = json.loads(path.read_text())
            if self.complete(payload, mode):
                return payload
        except FileNotFoundError:
            return None
        except (ValueError, KeyError, TypeError, AttributeError):
            pass
        print(f'[{mode}] Ignoring invalid baseline cache: {path}', flush=True)
        return None

    def store(self, mode):
        payload = {
            'identity': self.identity(mode),
            'source_results': str(Path(self.results['settings']['output']) / 'results.json'),
            'measured_at': self.results['settings']['started_at'],
            'queries': {q['tag']: {
                phase: [{key: r[key] for key in
                         ('status', 'execution_time_s', 'repetition', 'result_digest', 'error') if key in r}
                        for r in q['modes'][mode][phase]]
                for phase in (('runs', 'warm_runs', 'warmups') if self.results['settings'].get('cache_states')
                              else ('runs', 'warmups'))} for q in self.results['queries']},
        }
        if not self.complete(payload, mode):
            return None
        path = self.path(mode)
        path.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(mode='w', dir=path.parent, suffix='.tmp', delete=False) as file:
            temporary = Path(file.name)
            try:
                json.dump(payload, file, allow_nan=False)
                file.write('\n')
                file.close()
                temporary.replace(path)
            finally:
                temporary.unlink(missing_ok=True)
        return payload

    def provenance(self, payload, mode, *, reused):
        return {'reused': reused, 'cache_key': self.path(mode).stem,
                'source_results': payload['source_results'], 'measured_at': payload['measured_at']}
