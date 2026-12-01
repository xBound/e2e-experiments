"""Select the experiment backend from its TOML configuration."""

from pathlib import Path
import tomllib


def engine_for_arguments(arguments):
    for argument in arguments:
        path = Path(argument)
        if path.suffix == '.toml' and path.is_file():
            config = tomllib.loads(path.read_text())
            engine = config.get('engine', 'postgres' if path.parent.name == 'postgres' else 'duckdb')
            if engine not in ('duckdb', 'postgres'):
                raise ValueError(f'Unknown experiment engine: {engine}')
            return engine
    return 'duckdb'
