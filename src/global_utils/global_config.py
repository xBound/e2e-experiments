from global_utils.global_paths import GlobalPaths
from pathlib import Path
import os
from global_utils.database_variants import database_name, dataset_name, is_variant, positive_count

class GlobalConfig:
  def __init__(
    self,
    benchmark_name: str = 'joblight',
    # A benchmark could have many workloads attached to it, e.g., `joblight-subqueries`, `joblight-joins`.
    workload_file_path: str | None = None,
    num_mcvs: int = 1024,
    num_buckets: int = 128,
    max_p: int = 10,
    include_l0: bool = True,
    include_l_inf: bool = True,
    cache_l_inf: bool = False,
    enable_groupby: bool = False,
    verbose: bool = False,
    feather: int | None = None,
    database_name: str | None = None,
  ):
    self.benchmark_name: str = benchmark_name
    self.workload_file_path: str = workload_file_path
    self.num_mcvs: int = num_mcvs
    self.num_buckets: int = num_buckets
    self.min_p: int = 1
    self.max_p: int = max_p
    self.include_l0: bool = include_l0
    self.include_l_inf: bool = include_l_inf
    self.cache_l_inf: bool = cache_l_inf
    self.enable_groupby: bool = enable_groupby
    self.verbose: bool = verbose
    self.feather = positive_count(feather) if feather is not None else None
    self.database_name = database_name or (os.environ.get('GSL_DATABASE_NAME') if feather is None else None)

    # Read the databases that are stored on `/space`.
    with open(Path(__file__).resolve().parent / 'dbs-on-space.txt', 'r') as f:
      self.dbs_on_spaces = [x.strip() for x in f.readlines() if x.strip()]

  def is_on_space(self):
    assert self.benchmark_name is not None
    assert self.dbs_on_spaces is not None
    return dataset_name(self) in self.dbs_on_spaces

  def get_path_prefix(self):
    if self.is_on_space():
      return '/space/dbs'
    return str(GlobalPaths.PROJ_ROOT_DIR / 'databases' / 'dbs')

  def get_base_database_path(self):
    if self.verbose:
      print(f'[get_base_database_path] benchmark_name={self.benchmark_name}')

    # And return.
    label = database_name(self)
    return os.path.join(
      self.get_path_prefix(),
      f'{label}::base.duckdb'
    )

  def get_benchmark_database_path(self):
    if self.verbose:
      print(f'[get_benchmark_database_path] benchmark_name={self.benchmark_name}')

    # And return.
    return os.path.join(
      self.get_path_prefix(),
      f'{database_name(self)}::{self.benchmark_name}.duckdb' if is_variant(self) else f'{GlobalPaths.BENCHMARK_TO_DB_MAP[self.benchmark_name]}.duckdb'
    )
  
  def get_benchmark_cache_database_path(self):
    if self.verbose:
      print(f'[get_benchmark_cache_database_path] benchmark_name={self.benchmark_name}')

    # And return.
    return os.path.join(
      self.get_path_prefix(),
      f'{database_name(self)}::{self.benchmark_name}::autocache.duckdb' if is_variant(self) else f'{GlobalPaths.BENCHMARK_TO_DB_MAP[self.benchmark_name]}::autocache.duckdb'
    )

  def __str__(self):
    return f'''
      benchmark_name={self.benchmark_name}
      workload_file_path={self.workload_file_path}
      max_p={self.max_p}
    '''
