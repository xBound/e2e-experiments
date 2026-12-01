# Validation

From the repository root:

```bash
PYTHONPATH=src python -m unittest discover -s src/build_probe_exp/tests -q
PYTHONPATH=src python -m unittest discover -s src/spilling_exp/tests -q
```

The regression suites cover replay
plans, bound matching, actuals, scan aliases, memory models, worker isolation and
suite accounting. Tests that execute direct spill I/O require the patched engine;
they are skipped on stock DuckDB.

Build/probe replay was exercised with small generated databases on stock DuckDB
1.5.6. Full benchmark execution and a fresh Linux direct-I/O build were not run
while preparing this export.
