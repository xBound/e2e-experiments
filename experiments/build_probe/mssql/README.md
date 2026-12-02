# SQL Server build/probe experiment

The SQL Server experiment extracts optimized plans, forces build/probe
orientations, checks executed plans using `SET STATISTICS XML`, and measures warm
query execution. It reads saved lower bounds without running an estimator or
collecting statistics.

The DuckDB entrypoint remains `experiments/build_probe/run.sh`; SQL Server is
under `experiments/build_probe/mssql/`.

## Setup

Install Microsoft ODBC Driver 18 for SQL Server and the Python dependencies:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r experiments/build_probe/mssql/requirements.txt
az login
```

On macOS, Driver 18 can be installed with Homebrew:

```bash
brew tap microsoft/mssql-release https://github.com/Microsoft/homebrew-mssql-release
HOMEBREW_ACCEPT_EULA=Y brew install msodbcsql18
```

Connection details are supplied only through `MSSQL_SERVER` and
`MSSQL_DATABASE` environment variables. No server address, database catalog,
connection string, password or token is included in the repository. Authentication
uses the signed-in Azure CLI account. Set both variables privately in your shell
before connecting; the target must contain the same dataset and scale as the
saved bounds. Dry runs do not require connection details.

## Run

From the repository root:

```bash
bash experiments/build_probe/mssql/run.sh experiments/build_probe/mssql/configs/joblight_sf10.toml --dry-run
bash experiments/build_probe/mssql/run.sh experiments/build_probe/mssql/configs/joblight_sf10.toml --limit 1 --validate-only
bash experiments/build_probe/mssql/run.sh experiments/build_probe/mssql/configs/joblight_sf10.toml
```

`--audit-only` extracts reference plans; `--prepare-only` also verifies compiled
rewrites; `--validate-only` executes and checks the rewrites without timing.
The default run measures query execution, with warmups and interleaved repetitions.
Modes are `estimated`, `min_estimate`, `actual` and `clipped`.
The supplied configs disable batch mode, row-mode memory-grant feedback and CE
feedback in both reference and replay statements.
Missing actual counts may be computed with read-only `COUNT_BIG` queries.
Results and plan artifacts are written under `results/build_probe/mssql/`.
`results.json` uses the common build/probe schema; `plot_results.json` contains
portable measurements and can be regenerated with the repository exporter.
`PYTHON` can select an existing Python environment instead of `.venv/bin/python`.

## Saved bounds, including v2

`xbound_estimates` in each config selects an existing JSONL dump; `--bounds PATH`
overrides it. Bounds are matched by SQL, tag and aliases. Full-subexpression dumps
may contain extra inputs; every required physical input must have a matching
bound. The source file and its SHA-256 are recorded by the runner. No estimator
can be invoked by this export.

xboundv2 dumps use this same interface. This folder does not currently contain
exports identified as v2/NULL-aware; pointing at a v1 file does not convert it.
The existing NULL-aware mode also needs the matching augmented `:nn:` dump:

```bash
bash experiments/build_probe/mssql/run.sh experiments/build_probe/mssql/configs/stats_ceb.toml \
  --bounds /path/to/saved-v2-input-bounds.jsonl \
  --nn-bounds /path/to/saved-v2-augmented-bounds.jsonl
```

The STATS and SO-Dba configs preserve the existing `implied_not_null = "plan"` and
`nn_bounds = true` settings and require that second dump before connecting.
`nn_estimates` may set its path in the config. The runner reads these dumps directly; it does not compute NULL-aware bounds.
