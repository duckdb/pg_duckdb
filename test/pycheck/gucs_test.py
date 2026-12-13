import os
import subprocess
from pathlib import Path

import pytest

from .utils import LINUX, MACOS, Cursor, Postgres


@pytest.mark.parametrize(
    "name", ["duckdb.temporary_directory", "duckdb.extension_directory"]
)
def test_directory_guc_reset_on_reload(pg: Postgres, cur: Cursor, name: str):
    """Removing the GUC from the config used to reset it to garbage in running backends (#1005)"""
    default = cur.sql(f"SHOW {name}")

    pg.configure(f"{name} = '/tmp/pg_duckdb_custom_dir'")
    pg.reload()
    assert cur.sql(f"SHOW {name}") == "/tmp/pg_duckdb_custom_dir"

    # Without the setting in the config, the running backend resets it to its
    # built-in default
    pg.configure("")
    pg.reload()
    assert cur.sql(f"SHOW {name}") == default


def count_threads(pid: int) -> int:
    """Returns the number of OS threads of a process"""
    if LINUX:
        return len(os.listdir(f"/proc/{pid}/task"))
    # One line per thread after the header
    output = subprocess.run(
        ["ps", "-M", "-p", str(pid)], check=True, capture_output=True, text=True
    ).stdout
    return len(output.splitlines()) - 1


@pytest.mark.skipif(not (LINUX or MACOS), reason="Needs a way to count threads")
def test_async_threads(pg: Postgres, tmp_path: Path):
    """duckdb.async_threads set in the Postgres configuration limits the
    asynchronous I/O threads that DuckDB starts in a backend (#1156)"""

    def duckdb_threads_started(async_threads: int) -> int:
        pg.configure(f"duckdb.threads = 2\nduckdb.async_threads = {async_threads}")
        pg.reload()
        with pg.cur() as cur:
            assert cur.sql("SHOW duckdb.async_threads") == str(async_threads)
            pid = cur.sql("SELECT pg_backend_pid()")
            threads_before = count_threads(pid)
            # The first DuckDB query creates the DuckDB instance of the
            # backend, which starts all the threads of both of its pools.
            assert (
                cur.sql(
                    "SELECT * FROM duckdb.query($$ SELECT current_setting('async_threads')::INT $$)"
                )
                == async_threads
            )

            # File I/O works with any size of the pool, also without one.
            parquet_path = tmp_path / f"async_threads_{async_threads}.parquet"
            cur.sql(
                f"COPY (SELECT g AS id FROM generate_series(1, 10000) g) TO '{parquet_path}'"
            )
            assert cur.sql(
                f"SELECT count(*), sum(r['id']) FROM read_parquet('{parquet_path}') r"
            ) == (10000, 50005000)

            return count_threads(pid) - threads_before

    try:
        without_async_threads = duckdb_threads_started(0)
        # The regular pool is not affected by the setting, so any difference
        # comes from the asynchronous I/O pool.
        assert duckdb_threads_started(3) - without_async_threads == 3
        assert duckdb_threads_started(13) - without_async_threads == 13
    finally:
        pg.configure("")
        pg.reload()
