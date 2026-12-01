"""Workload I/O shared by the experiment runners."""
import json
from pathlib import Path

def read_jsonl(path, **kwargs):
    with Path(path).open() as source:
        return [json.loads(line) for line in source if line.strip() and not line.lstrip().startswith('//')]

def write_jsonl(path, rows):
    with Path(path).open('w') as destination:
        for row in rows:
            destination.write(json.dumps(row, ensure_ascii=False, allow_nan=False) + '\n')

def filter_workload(rows, *, tags=None, limit=None, skip_0_join=False):
    rows = [r for r in rows if (tags is None or r['tag'] in tags) and (not skip_0_join or len(r['config']) > 1)]
    return rows[:limit] if isinstance(limit, int) else rows[limit] if isinstance(limit, slice) else rows
