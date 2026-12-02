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

SQL Server tests cover saved-dump identity, v2 metadata, orientation verification
and entrypoint wiring. All supplied MSSQL configs are dry-run validated. Live
SQL Server validation requires ODBC Driver 18 and an authorized Azure CLI login.
The live one-query check attempted on 2026-12-02 was blocked by Azure tenant
authorization (AADSTS50020); no live query validation or timings were obtained.
The local environment also had no registered ODBC Driver 18.

MSSQL regression tests also check that the supplied configs disable feedback
for both reference and replay, and that normalized and legacy native checkpoints
export through the portable-results command with matching workload timings.
