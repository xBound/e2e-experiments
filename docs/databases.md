# Databases

Run commands from the repository root. Loading uses stock DuckDB 1.5.6.
The SQL schemas and COPY statements are in `databases/<dataset>/`.

For IMDb:

```bash
bash scripts/download_imdb.sh
python scripts/setup_database.py imdb scripts/datasets/imdb/sf1
python scripts/scale_imdb.py \
  'databases/dbs/imdb::base.duckdb' \
  'databases/dbs/imdb-sf10::base.duckdb' --scale-factor 10
```

SF10 replicates `title` and tables with `movie_id`, shifting IDs while sharing
other dimensions. It is the experiment's IMDb scaling procedure.

For STATS, use the eight CSV files in the
[LpBound dataset repository](https://github.com/fdbresearch/LpBound/tree/main/data/datasets/stats):

```bash
bash scripts/download_stats.sh
python scripts/setup_database.py stats datasets/stats/sf1
```

For SO-Dba, use the [Stack Overflow DBA archive](https://db.in.tum.de/~schmidt/data/stackoverflow_dba.tar.gz):

```bash
bash scripts/download_so_dba.sh
python scripts/setup_database.py so_dba datasets/so_dba/sf1
```

The loader also accepts `so_full`. It checks filenames
against the supplied COPY statements and refuses to replace an existing database.
The default destination is `databases/dbs/<dataset>::base.duckdb`.
The data files are not included.

Build/probe preparation reuses matching saved actual counts and computes missing
counts with COUNT(*) queries. These counts are separate from lower bounds.
A prepared feather database can be selected with `feather = H` in a config; it
requires bounds and counts for that exact database variant. Prepare the feather
database separately before running the experiment.

For spilling, build the instrumented engine with `bash duckdb/build.sh`.
This fetches DuckDB and its Python bindings at v1.5.6, applies the six included
patches and writes a build manifest. It requires a C++ compiler, Ninja and Linux
for direct spill I/O. `DUCKDB_MEMORY_JOBS` controls build parallelism.
`DUCKDB_MEMORY_BUILD_DIR` selects another build directory.
The build/probe experiment uses the stock Python package, in a separate process.
