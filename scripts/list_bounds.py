"""List saved lower-bound files and their coverage."""
import argparse
import json
from pathlib import Path
ROOT = Path(__file__).resolve().parents[1]
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('benchmark')
parser.add_argument('--scale', default=None)
args = parser.parse_args()
for row in json.loads((ROOT / 'est/index.json').read_text()):
    parts = Path(row['path']).parts
    if row['kind'] != 'lower_bounds' or args.benchmark not in parts:
        continue
    if args.scale and args.scale not in parts:
        continue
    print(f"{row['records']:7d} records | {row['path']}")
