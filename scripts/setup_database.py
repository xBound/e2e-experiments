"""Load a benchmark from local CSV files using the supplied schema and COPY statements."""
import argparse
from pathlib import Path
import re
import sys
import tempfile
import duckdb
ROOT = Path(__file__).resolve().parents[1]

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('dataset', choices=('imdb','stats','so_dba','so_full'))
    parser.add_argument('csv_directory', type=Path)
    parser.add_argument('--output', type=Path)
    args = parser.parse_args()
    source = args.csv_directory.resolve(strict=True)
    output = (args.output or ROOT / 'databases/dbs' / f'{args.dataset}::base.duckdb').resolve()
    if output.exists():
        parser.error(f'Destination already exists: {output}')
    folder = ROOT / 'databases' / args.dataset
    schema = folder / f'duckdb-{args.dataset}-schema.sql'
    load = folder / f'duckdb-{args.dataset}-sf1-load.sql'
    def csv_path(match):
        original = Path(match.group(1)).name
        candidates = [p for p in source.iterdir() if p.name.casefold() == original.casefold()]
        if len(candidates) != 1:
            raise FileNotFoundError(f'Expected {original} in {source}')
        return "FROM '" + str(candidates[0]).replace("'", "''") + "'"
    sql = re.sub(r"\bfrom\s+'([^']+)'", csv_path, load.read_text(), flags=re.I)
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=output.parent) as tmp:
        temporary = Path(tmp) / 'base.duckdb'
        with duckdb.connect(str(temporary)) as con:
            con.execute(schema.read_text())
            con.execute(sql)
            con.execute('ANALYZE')
            con.execute('CHECKPOINT')
        temporary.replace(output)
    print(output)

if __name__ == '__main__':
    main()
