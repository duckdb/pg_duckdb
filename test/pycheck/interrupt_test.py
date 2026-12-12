"""
Interrupts of DuckDB execution that does not run any Postgres code: query
cancel requests, statement_timeout, transaction_timeout and the termination of
the backend.

Postgres only notices such an interrupt when its own code checks for one. The
main thread does not run Postgres code while it drives a DuckDB query that
reads no Postgres table, so pg_duckdb has to check for interrupts itself in
between the DuckDB tasks. Where it did not, the interrupt only took effect
once DuckDB was done.
"""

import threading
import time
from pathlib import Path

import psycopg
import pytest

from .utils import PG_MAJOR_VERSION, Cursor, Postgres, wait_until

# The queries below sleep in one row of every vector of 2048 rows, so they do
# about a minute of work in small steps, on any machine. A test fails when its
# interrupt only takes effect once that work is done.
SLEEP_STEPS = 5000

# Returns its only row at the end
BLOCKING_QUERY = f"""
    SELECT count(CASE WHEN range % 2048 = 0 THEN sleep_ms(10) END) AS n
    FROM range(2048 * {SLEEP_STEPS})
"""

# Returns its first 2048 rows after the first few steps, and nothing else until
# the end
STREAMING_QUERY = f"""
    SELECT range AS i FROM range(2048 * {SLEEP_STEPS})
    WHERE CASE WHEN range < 2048 THEN true
               WHEN range % 2048 = 0 THEN sleep_ms(10) IS NOT NULL
               ELSE false END
"""

# How long a statement runs before it is cancelled or its backend terminated
INTERRUPT_DELAY = 1
# The timeouts are longer, because some statements need a setup that the
# timeouts already apply to
TIMEOUT = "2s"
# How long the interrupt may take, including the time before it
MAX_SECONDS = 20


def duckdb_query(cur: Cursor, tmp_path: Path):
    """Postgres waits for the first rows of a DuckDB query"""
    return f"SELECT * FROM duckdb.query($$ {BLOCKING_QUERY} $$)"


def streamed_result(cur: Cursor, tmp_path: Path):
    """Postgres got the first rows of a streamed DuckDB result, and waits for more"""
    cur.sql("BEGIN")
    cur.sql(f"DECLARE c CURSOR FOR SELECT * FROM duckdb.query($$ {STREAMING_QUERY} $$)")
    assert cur.sql("FETCH 1 FROM c") == 0
    # One more row than the first vector still has
    return "FETCH 2048 FROM c"


def copy_to_file(cur: Cursor, tmp_path: Path):
    """DuckDB executes a COPY"""
    return f"COPY (SELECT * FROM duckdb.query($$ {BLOCKING_QUERY} $$)) TO '{tmp_path}/out.parquet'"


def create_table_as(cur: Cursor, tmp_path: Path):
    """DuckDB fills a new DuckDB table"""
    return f"""
        CREATE TEMP TABLE filled USING duckdb AS
        SELECT r['n']::bigint AS n FROM duckdb.query($$ {BLOCKING_QUERY} $$) r
    """


def raw_query(cur: Cursor, tmp_path: Path):
    """DuckDB executes a statement of duckdb.raw_query()"""
    return f"SELECT duckdb.raw_query($$ {BLOCKING_QUERY} $$)"


# The errors that Postgres raises for the interrupts. They must reach the client
# with their SQLSTATE, which psycopg maps to the error class.
ERRORS = {
    "cancel": (
        psycopg.errors.QueryCanceled,
        "canceling statement due to user request",
    ),
    "statement_timeout": (
        psycopg.errors.QueryCanceled,
        "canceling statement due to statement timeout",
    ),
    "terminate": (
        psycopg.errors.AdminShutdown,
        "terminating connection due to administrator command",
    ),
    "transaction_timeout": (
        psycopg.errors.TransactionTimeout,
        "terminating connection due to transaction timeout",
    ),
}


@pytest.mark.timeout(180)
@pytest.mark.parametrize("interrupt", list(ERRORS))
@pytest.mark.parametrize(
    "statement",
    [duckdb_query, streamed_result, copy_to_file, create_table_as, raw_query],
    ids=lambda statement: statement.__name__,
)
def test_interrupt(pg: Postgres, tmp_path: Path, statement, interrupt):
    if interrupt == "transaction_timeout" and PG_MAJOR_VERSION < 17:
        pytest.skip("transaction_timeout needs Postgres 17")

    ends_session = interrupt in ("terminate", "transaction_timeout")
    with pg.cur() as cur, pg.cur() as admin:
        pid = cur.connection.info.backend_pid
        # The first DuckDB query of a session creates its DuckDB instance. On
        # a server that just started, on a busy machine, that alone can take
        # longer than the timeouts, which are meant for the statements below.
        cur.sql("SELECT * FROM duckdb.query($$ SELECT 1 $$)")
        if interrupt.endswith("_timeout"):
            cur.sql(f"SET {interrupt} = '{TIMEOUT}'")
        query = statement(cur, tmp_path)

        timer = None
        if not interrupt.endswith("_timeout"):
            function = (
                "pg_cancel_backend" if interrupt == "cancel" else "pg_terminate_backend"
            )
            timer = threading.Timer(
                INTERRUPT_DELAY, lambda: admin.sql(f"SELECT {function}(%s)", (pid,))
            )
            timer.start()

        error_class, error_message = ERRORS[interrupt]
        start = time.monotonic()
        try:
            with pytest.raises(error_class, match=error_message):
                cur.sql(query)
        finally:
            if timer:
                timer.cancel()
                timer.join()
        elapsed = time.monotonic() - start
        assert elapsed < MAX_SECONDS, (
            f"the interrupt only took effect after {elapsed:.1f}s"
        )

        if ends_session:
            assert cur.connection.closed
            for _ in wait_until("The backend did not exit", interval=0.1):
                if not admin.sql(
                    "SELECT count(*) FROM pg_stat_activity WHERE pid = %s", (pid,)
                ):
                    break
        else:
            # The session and its DuckDB connection still work, and the
            # interrupt does not hit the next statement
            cur.sql("ROLLBACK")
            assert cur.sql("SELECT * FROM duckdb.query($$ SELECT 42 $$)") == 42
