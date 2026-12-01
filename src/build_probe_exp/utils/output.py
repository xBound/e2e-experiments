"""Validate the experiment directory before replacing a previous run."""

from pathlib import Path
import tempfile

from global_utils.cross_join import ROOT


def validate_output(config, *, fresh=False):
    output = config['output'].resolve()
    if any(char in str(output) for char in '\r\n\0'):
        raise ValueError('output must be a single-line directory path.')
    if output.exists() and not output.is_dir():
        raise ValueError(f'{output} is not a directory.')
    if fresh:
        protected = [ROOT, ROOT / '.git', ROOT / 'results/build_probe',
                     ROOT / 'results/build_probe', ROOT / 'results/build_probe/postgres',
                     Path.home(), Path(tempfile.gettempdir()), config['config_file'], config['workload'],
                     config['database'], config['subexpressions']]
        if (config['output'].is_symlink() or output.is_relative_to(ROOT / '.git') or
                any(path is not None and (output == Path(path).resolve() or
                                          output in Path(path).resolve().parents)
                    for path in protected)):
            raise ValueError(f'Refusing to clear protected directory {output}.')
    elif (output / 'results.json').exists():
        raise ValueError(f'{output / "results.json"} already exists; rerun with --fresh to replace it.')
    return output
