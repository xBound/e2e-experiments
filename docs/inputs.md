# Inputs

Each JSONL line is one record. Query definitions contain a tag, SQL and aliases:

```json
{"tag":"1","sql":"SELECT COUNT(*) FROM a, b WHERE a.id = b.id;","config":["a","b"]}
```

Subexpression tags have the form `1->3`: parent query 1, subexpression 3.
Matching uses the tag, SQL and alias set. Workloads contain no actual counts.
For reading and writing them:

```python
import json
from pathlib import Path

path = Path("workloads/joblight/joblight-queries.jsonl")
rows = [json.loads(line) for line in path.read_text().splitlines() if line.strip()]
with Path("queries.jsonl").open("w") as output:
    for row in rows:
        output.write(json.dumps(row) + "\n")
```

Lower-bound records retain the same identity fields and `meta.best.val`:

```json
{"tag":"1->3","sql":"SELECT COUNT(*) FROM a, b WHERE a.id = b.id;","config":["a","b"],"meta":{"best":{"val":100}}}
```

The clipping rule is `max(DuckDB estimate, lower bound)`. A missing bound leaves
the estimate unchanged (the neutral lower bound is zero). Actual cardinalities
never substitute for missing lower bounds. Actual-count files use `act` instead
of `meta`, and are stored separately under filenames beginning with `act::`.

`est/index.json` lists every exported file, its record count and SHA-256 checksum.
Filenames identify the original dataset, scale and parameters. `l0-theta` and
`hh-theta` are sketch precisions, `heavy-limit` is K, `parts` is the partition
count and `max-p` is the maximum norm order. Hostnames describe provenance and
do not restrict which machine may consume the bounds.

List the supplied parameter settings:

```bash
python scripts/list_bounds.py joblight --scale sf10
python scripts/list_bounds.py stats_ceb
```

Full-subexpression exports include JOBlight SF10 at theta 5/8/12 and STATS at
K=64/256/1024. Historical exports also include partial and single-query sets;
`unbounded_source_records` in the index counts source records without a bound.
The inventory describes saved coverage, not every possible parameter combination.
Use matching database variants and scale factors. Runners match bounds to canonical workload tags and aliases; build/probe replay
also checks the saved SQL.

Both experiment entrypoints accept `--bounds 'est/...jsonl'` to select a saved
parameter setting. The default files are set in their TOML configs.
