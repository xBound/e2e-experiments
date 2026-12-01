from pathlib import Path
import sys

class GlobalPaths:
  # Base paths
  PROJ_ROOT_DIR: Path = Path(__file__).resolve().parent.parent.parent

  DATA_DIR: Path = PROJ_ROOT_DIR / "data"
  DATASETS_DIR: Path = DATA_DIR / "datasets"

  BENCHMARKS_DIR: Path = PROJ_ROOT_DIR
  WORKLOADS_DIR: Path = BENCHMARKS_DIR / "workloads"
  ESTIMATES_DIR: Path = BENCHMARKS_DIR / 'est'
  META_PLANS_DIR: Path = BENCHMARKS_DIR / 'plans' / 'meta'
  RAW_PLANS_DIR: Path = BENCHMARKS_DIR / 'plans' / 'raw'
  SCHEMAS_DIR: Path = BENCHMARKS_DIR / "schemas"
  DATABASES_DIR: Path = BENCHMARKS_DIR / "databases"

  OUTPUT_DIR: Path = PROJ_ROOT_DIR / "output"
  RESULTS_DIR: Path = PROJ_ROOT_DIR / "results"

  GENERATED_SQL_DIR: Path = OUTPUT_DIR / "statistics_sql"
  DUMP_DIR: Path = PROJ_ROOT_DIR / "src" / "dump"

  # The metadata related to the join pools.
  JOIN_POOL_METADATA = PROJ_ROOT_DIR / 'metadata'

  # used for duckdb to find the csv data directory
  CSV_DATA_DIR_MAP: dict[str, str] = {
    'job': 'imdb',
    'joblight': 'imdb',
    'jobrange': 'imdb',
    'stats_ceb': 'stats',

    # IMDb-CEB.
    'imdb_ceb': 'imdb',

    # MSSales45.
    'mssales45': 'mssales45',

    # StackOverflow.
    'so_dba_ceb': 'so_dba',
    'so_dba_ceb00': 'so_dba',
    'so_dba_ceb11': 'so_dba',
    'so_dba_stats_ceb': 'so_dba',
    'so_full_ceb': 'so_full',

    # Stack.
    'stack': 'stack',

    # LSQB.
    'lsqb': 'lsqb',

  }

  # Used for duckdb to find the database name
  BENCHMARK_TO_DB_MAP: dict[str, str] = {
    'job': 'imdb::job',
    'joblight': 'imdb::joblight',
    'jobrange': 'imdb::jobrange',
    'math_ceb': 'math::math_ceb',
    'stats_ceb': 'stats::stats_ceb',

    # IMDb-CEB.
    'imdb_ceb': 'imdb::imdb_ceb',

    # MSSales45.
    'mssales45': 'mssales45::mssales45',

    # MSSales476.
    'mssales476': 'mssales476::mssales476',

    # StackOverflow.
    'so_dba_ceb': 'so_dba::so_dba_ceb',
    'so_dba_ceb00': 'so_dba::so_dba_ceb00',
    'so_dba_ceb11': 'so_dba::so_dba_ceb11',
    'so_dba_stats_ceb': 'so_dba::so_dba_stats_ceb',
    'so_full_ceb': 'so_full::so_full_ceb',

    # Stack.
    'stack': 'stack::stack',

    # LSQB.
    'lsqb': 'lsqb::lsqb',

  }

  @classmethod
  def ensure_directories(cls):
    """Ensure all necessary directories exist."""
    cls.DATA_DIR.mkdir(exist_ok=True)
    cls.DATASETS_DIR.mkdir(exist_ok=True)
    cls.BENCHMARKS_DIR.mkdir(exist_ok=True)
    cls.WORKLOADS_DIR.mkdir(exist_ok=True)
    cls.OUTPUT_DIR.mkdir(exist_ok=True)
    cls.RESULTS_DIR.mkdir(exist_ok=True)
    cls.GENERATED_SQL_DIR.mkdir(exist_ok=True)

  @classmethod
  def setup_python_path(cls):
    """Add the project root to Python path if it's not already there."""

    proj_paths = [str(p) for p in [cls.PROJ_ROOT_DIR]]
    for proj_path in proj_paths:
      if proj_path not in sys.path:
        sys.path.insert(0, proj_path)

# Ensure directories exist when the module is imported
GlobalPaths.ensure_directories()

# Set up Python path
GlobalPaths.setup_python_path()
