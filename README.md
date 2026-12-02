# The Case for Cardinality Lower Bounds

In this repository, we open source xBound's experiments on DuckDB: (i) safely reducing spilling and (ii) correct build-probe decisions in an already optimized plan. To this end, we also release the lower bounds computed for the benchmarks used in the paper.

Use Python 3.11 or newer:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## Setup

[Prepare the database](docs/databases.md), then run:

## Build-Probe Experiment

```bash
bash experiments/build_probe/run.sh experiments/build_probe/configs/joblight_sf10.toml
```

SQL Server uses the T-SQL runner with saved bounds only. See
[SQL Server setup and configs](experiments/build_probe/mssql/README.md).

```bash
bash experiments/build_probe/mssql/run.sh experiments/build_probe/mssql/configs/joblight_sf10.toml --dry-run
```

## Spilling Experiment

```bash
# Spilling requires Linux and the patched DuckDB build.
bash duckdb/build.sh
bash experiments/spilling/run.sh experiments/spilling/configs/joblight_sf10.toml
```

Both commands accept `--bounds PATH` to select another saved parameter setting,
and `--dry-run` to inspect the selected inputs. Linux execution clears OS caches between
cold trials and requires sudo; macOS skips cache clearing. Spilling uses direct I/O for temporary files.

`workloads/` contains SQL and subexpression definitions; `est/` contains bounds
and separate actual counts. Experiment runs write measurements to `results/`. Shared runner code lives in `src/`.

See [input formats and available bounds](docs/inputs.md) and
[validation](docs/validation.md).