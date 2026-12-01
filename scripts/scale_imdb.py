"""Replicate IMDb's movie_id tables and title, keeping other dimensions shared."""

import argparse
from pathlib import Path
import tempfile

import duckdb


def identifier(value):
    return '"' + value.replace('"', '""') + '"'


def literal(value):
    return "'" + str(value).replace("'", "''") + "'"


def identity(path):
    stat = path.stat()
    return stat.st_size, stat.st_mtime_ns


def positive_integer(value):
    count = int(value)
    if count < 1:
        raise argparse.ArgumentTypeError('Scale factor must be a positive integer.')
    return count


def scale_imdb(source, destination, scale_factor=10, *, dry_run=False, memory_limit=None):
    """Create SF copies numbered 0..SF-1, always reading the original snapshot.

    Shift title.id and every movie_id by copy * (max(title.id) + 1).
    Replicated tables' own row IDs use their own max(id) + 1 stride to preserve
    primary keys. All other columns (including linked_movie_id/episode_of_id)
    retain their values. Tables without movie_id, except title, are copied once.
    """
    if type(scale_factor) is not int or scale_factor < 1:
        raise ValueError('Scale factor must be a positive integer.')
    source = Path(source).resolve(strict=True)
    destination = Path(destination).resolve()
    if source == destination:
        raise ValueError('The destination must differ from the source database.')
    if destination.exists():
        raise FileExistsError(f'Destination already exists: {destination}')
    for path in (source, destination):
        if Path(str(path) + '.wal').exists():
            raise ValueError(f'Checkpoint and close {path} before scaling (WAL exists).')
    source_identity = identity(source)
    settings = {'threads': 1}
    if memory_limit is not None:
        settings['memory_limit'] = memory_limit
    with duckdb.connect(config=settings) as con:
        con.execute(f'ATTACH {literal(source)} AS source_db (READ_ONLY)')
        minimum, maximum = con.execute('SELECT min(id), max(id) FROM source_db.main.title').fetchone()
        if maximum is None or minimum < 0:
            raise ValueError('title.id must contain nonnegative integers and title must not be empty.')
        movie_stride = maximum + 1
        print(f'[scale] SF{scale_factor}: movie stride = max(title.id) + 1 = {movie_stride:,}',
              flush=True)
        tables = con.execute('''
            SELECT schema_name, table_name FROM duckdb_tables()
            WHERE database_name = 'source_db' ORDER BY schema_name, table_name
        ''').fetchall()
        plan = []
        for schema, table in tables:
            name = f'{identifier(schema)}.{identifier(table)}'
            columns = con.execute('''
                SELECT column_name, data_type FROM duckdb_columns()
                WHERE database_name = 'source_db' AND schema_name = ? AND table_name = ?
                ORDER BY column_index
            ''', [schema, table]).fetchall()
            by_name = {column.lower(): column for column, _ in columns}
            is_title = schema == 'main' and table.lower() == 'title'
            replicated = is_title or 'movie_id' in by_name
            shifted = {}
            if replicated:
                for key in ('id', 'movie_id'):
                    if key not in by_name:
                        continue
                    column = by_name[key]
                    dtype = next(dtype for col, dtype in columns if col == column)
                    if dtype not in ('TINYINT', 'SMALLINT', 'INTEGER', 'BIGINT', 'HUGEINT',
                                     'UTINYINT', 'USMALLINT', 'UINTEGER', 'UBIGINT', 'UHUGEINT'):
                        raise ValueError(f'{schema}.{table}.{column} must have an integer type.')
                    lo, hi = con.execute(
                        f'SELECT min({identifier(column)}), max({identifier(column)}) '
                        f'FROM source_db.{name}').fetchone()
                    if lo is not None and lo < 0:
                        raise ValueError(f'{schema}.{table}.{column} must be nonnegative.')
                    if key == 'movie_id' and hi is not None and hi >= movie_stride:
                        raise ValueError(f'{schema}.{table}.{column} exceeds max(title.id); '
                                         'movie copy ranges would overlap.')
                    shifted[column] = movie_stride if key == 'movie_id' or is_title else (hi or 0) + 1
            rows = con.execute(f'SELECT count(*) FROM source_db.{name}').fetchone()[0]
            copies = scale_factor if replicated else 1
            plan.append((name, columns, shifted, rows, copies))
            print(f'[scale] {schema}.{table}: {rows:,} -> {rows * copies:,} rows '
                  f'({copies} copies)', flush=True)
        if dry_run:
            return destination

        destination.parent.mkdir(parents=True, exist_ok=True)
        # Publish only a completed database; failures leave no partial destination.
        with tempfile.TemporaryDirectory(prefix='.imdb-scale-', dir=destination.parent) as directory:
            temporary = Path(directory) / 'scaled.duckdb'
            con.execute(f'ATTACH {literal(temporary)} AS scaled_db')
            con.execute('COPY FROM DATABASE source_db TO scaled_db (SCHEMA)')
            for name, columns, shifted, rows, copies in plan:
                inserted = 0
                for copy in range(copies):
                    expressions = []
                    for column, dtype in columns:
                        expression = identifier(column)
                        if copy and column in shifted:
                            # Widen arithmetic before adding, then retain the source type.
                            # A scale exceeding that type's range fails atomically.
                            expression = (f'CAST(CAST({expression} AS HUGEINT) + '
                                          f'{copy * shifted[column]} AS {dtype})')
                        expressions.append(expression)
                    inserted += con.execute(
                        f'INSERT INTO scaled_db.{name} SELECT {", ".join(expressions)} '
                        f'FROM source_db.{name}').fetchone()[0]
                    print(f'[scale] {name}: copied {copy + 1}/{copies}', flush=True)
                if inserted != rows * copies:
                    raise AssertionError(f'Unexpected inserted row count for {name}: {inserted}')
            con.execute('USE scaled_db')
            con.execute('ANALYZE')
            con.execute('CHECKPOINT')
            con.execute('USE memory')
            con.execute('DETACH scaled_db')
            if identity(source) != source_identity:
                raise ValueError('Source database changed during scaling; retry with stable inputs.')
            if destination.exists():
                raise FileExistsError(f'Destination appeared during scaling: {destination}')
            temporary.replace(destination)
    print(f'[scale] Ready: {destination}', flush=True)
    return destination


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('source', type=Path, help='Original imdb::base.duckdb (or a feather base).')
    parser.add_argument('destination', type=Path, help='New DuckDB file; must not already exist.')
    parser.add_argument('--scale-factor', type=positive_integer, default=10,
                        help='Total copies, including the original (default: 10).')
    parser.add_argument('--dry-run', action='store_true', help='Print offsets/counts without writing.')
    parser.add_argument('--memory-limit', help='Optional DuckDB limit, e.g. 4GB.')
    args = parser.parse_args()
    scale_imdb(args.source, args.destination, args.scale_factor,
               dry_run=args.dry_run, memory_limit=args.memory_limit)


if __name__ == '__main__':
    main()
