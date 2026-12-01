"""Fill missing build/probe actual counts using the selected base database."""
import argparse
from pathlib import Path
import sys
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))
import duckdb
from build_probe_exp.utils.config import read_config
from build_probe_exp.prepare import input_path, actuals_path
from build_probe_exp.utils.data import read_jsonl
from global_utils.actuals import attach_actuals, has_actual, write_actuals, actuals_file

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', required=True)
    args = parser.parse_args()
    config = read_config(args.config)
    if not set(config['modes']) & {'actual', 'optimal'}:
        return
    path = input_path(config)
    rows = attach_actuals(read_jsonl(path), path, database=config['database'],
                         extra_paths=[actuals_path(config), actuals_file(config['subexpressions'], database=config['database'])],
                         allow_embedded=False)
    with duckdb.connect(str(config['database']), read_only=True) as con:
        con.execute('SET threads = ?', [config['threads']])
        for row in rows:
            if has_actual(row):
                continue
            result = con.execute(row['sql']).fetchall()
            if len(result) != 1 or len(result[0]) != 1 or type(result[0][0]) is not int or result[0][0] < 0:
                raise ValueError(f"Expected a nonnegative COUNT(*) for {row['tag']}")
            row['act'] = result[0][0]
            write_actuals(actuals_path(config), rows)
            print(f"Actual {row['tag']}: {row['act']}", flush=True)
    write_actuals(actuals_path(config), rows)

if __name__ == '__main__':
    main()
