import os
import threading
import time

import psycopg
import psycopg.sql
import pytest

from .utils import Cursor, Postgres


def test_repeated_parallel_postgres_scan(cur: Cursor):
    """
    Repeatedly run a DuckDB query that scans a Postgres table using Postgres
    parallel workers.

    On macOS the Postgres code that sets up the parallel scan saves and
    restores the signal mask with sigprocmask(), which changes the mask of all
    threads of the process. When that code ran on a DuckDB thread, the backend
    main thread ended up with all signals blocked, so the notification that a
    parallel worker finished was never handled and the query hung forever.
    Which thread runs the scan setup varies between runs, so the query is
    repeated to make hitting the problematic case very likely.
    """
    cur.sql("CREATE TABLE t (a int, b text)")
    cur.sql(
        "INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'), (5, 'e'), (2, 'f'), (3, 'g'), (4, 'h')"
    )
    cur.sql("SET duckdb.force_execution = true")
    for _ in range(50):
        assert cur.sql(
            "SELECT approx_count_distinct(a), approx_count_distinct(b) FROM t"
        ) == (5, 8)


@pytest.mark.timeout(240)
def test_parallel_worker_errors_in_many_scans(pg: Postgres):
    """
    Fail a query that scans many Postgres tables at once with errors raised in
    the Postgres parallel workers of those scans.

    Postgres reads the messages of all parallel workers of the backend in one
    go and stops at the first error. Postgres then aborts the transaction,
    but pg_duckdb catches the error and continues with the other scans. Their
    cleanup used to wait forever for messages of their own workers that were
    never read, so the query hung in ParallelFinish. Logging the failed
    cleanup could also raise the error again outside of any error handling.
    """
    pg.create_user("scan_reader", psycopg.sql.SQL("IN ROLE duckdb_group"))
    pg.sql(
        psycopg.sql.SQL("GRANT USAGE ON SCHEMA {} TO scan_reader").format(
            psycopg.sql.Identifier(pg.sql("SELECT current_schema()"))
        )
    )
    pg.sql("CREATE TABLE lockme (x int)")
    pg.sql("INSERT INTO lockme VALUES (1)")
    # The policy function takes a lock, so it fails in the workers when another session holds a conflicting lock
    pg.sql("""
        CREATE FUNCTION chk(id bigint) RETURNS boolean
        LANGUAGE plpgsql STABLE PARALLEL SAFE SECURITY DEFINER
        AS $$ BEGIN RETURN EXISTS (SELECT 1 FROM lockme); END $$
    """)
    num_tables = 40
    for i in range(num_tables):
        pg.sql(
            f"CREATE TABLE p{i} AS SELECT g::bigint AS id FROM generate_series(1, 2000) g"
        )
        pg.sql(f"ALTER TABLE p{i} ENABLE ROW LEVEL SECURITY")
        pg.sql(f"CREATE POLICY r ON p{i} FOR SELECT USING (chk(id))")
        pg.sql(f"GRANT SELECT ON p{i} TO scan_reader")
    pg.sql("ANALYZE")
    query = (
        "SELECT count(*) FROM ("
        + " UNION ALL ".join(f"SELECT id FROM p{i}" for i in range(num_tables))
        + ") x"
    )

    with pg.cur() as locker, pg.cur() as reader, pg.cur() as killer:
        reader.sql("SET ROLE scan_reader")
        reader.sql("SET duckdb.force_execution = true")
        reader.sql("SET lock_timeout = '100ms'")
        reader_pid = reader.sql("SELECT pg_backend_pid()")

        # A hanging query ignores cancellation, so terminate it to fail the test instead of blocking the test run
        hung = threading.Event()

        def terminate_reader():
            hung.set()
            killer.sql("SELECT pg_terminate_backend(%s)", (reader_pid,))

        locker.sql("BEGIN")
        locker.sql("LOCK lockme IN ACCESS EXCLUSIVE MODE")
        for _ in range(10):
            watchdog = threading.Timer(60, terminate_reader)
            watchdog.start()
            try:
                with pytest.raises(psycopg.Error) as exc_info:
                    reader.sql(query)
            finally:
                watchdog.cancel()
            assert not hung.is_set(), "the query hung"
            # The error must come through pg_duckdb's error handling
            assert "(PGDuckDB/" in str(exc_info.value)
            assert "lock timeout" in str(
                exc_info.value
            ) or "lost connection to parallel worker" in str(exc_info.value)
        locker.sql("COMMIT")

        # The backend still works fine afterwards
        assert reader.sql(query) == num_tables * 2000


@pytest.mark.timeout(240)
def test_parallel_worker_error_while_leader_waits_for_lock(pg: Postgres):
    """
    Raise an error in the Postgres parallel worker of a scan while the backend
    itself waits for a lock, for another scan of the same query.

    Postgres raises the error of the worker in the backend while it waits for
    the lock. pg_duckdb catches it, and the backend used to stay in the wait
    queue of the lock. The next scan that waited for the same lock queued the
    backend a second time. Then the backend crashed when lock_timeout ended
    that wait, or never returned from the deadlock check, which blocked the
    lock manager for all sessions.

    That next scan should not run at all: the query failed already. The
    backend used to run the Postgres code that other DuckDB threads had
    queued until DuckDB aborted the query, so the query only reported the
    error of the worker once the wait for the lock ended.
    """
    pg.create_user("wait_reader", psycopg.sql.SQL("IN ROLE duckdb_group"))
    pg.sql(
        psycopg.sql.SQL("GRANT USAGE ON SCHEMA {} TO wait_reader").format(
            psycopg.sql.Identifier(pg.sql("SELECT current_schema()"))
        )
    )
    pg.sql("CREATE TABLE lockme (x int)")
    pg.sql("INSERT INTO lockme VALUES (1)")
    # The backend takes a lock in the policy function, for the scans that it runs itself. The parallel worker returns
    # rows until it sees the backend wait for that lock, and then fails.
    pg.sql("""
        CREATE FUNCTION chk(id bigint) RETURNS boolean
        LANGUAGE plpgsql STABLE PARALLEL SAFE SECURITY DEFINER
        AS $$
        DECLARE
            leader_pid int := current_setting('test.leader_pid')::int;
        BEGIN
            IF pg_backend_pid() = leader_pid THEN
                RETURN EXISTS (SELECT 1 FROM lockme);
            END IF;
            IF EXISTS (SELECT 1 FROM pg_locks WHERE pid = leader_pid AND NOT granted) THEN
                RAISE EXCEPTION 'error in parallel worker';
            END IF;
            RETURN true;
        END $$
    """)
    num_tables = 6
    for i in range(num_tables):
        pg.sql(
            f"CREATE TABLE p{i} AS SELECT g::bigint AS id FROM generate_series(1, 6000) g"
        )
        pg.sql(f"ALTER TABLE p{i} ENABLE ROW LEVEL SECURITY")
        pg.sql(f"CREATE POLICY r ON p{i} FOR SELECT USING (chk(id))")
        pg.sql(f"GRANT SELECT ON p{i} TO wait_reader")
    pg.sql("ANALYZE")
    query = (
        "SELECT count(*) FROM ("
        + " UNION ALL ".join(f"SELECT id FROM p{i}" for i in range(num_tables))
        + ") x"
    )

    with pg.cur() as locker, pg.cur() as reader, pg.cur() as killer:
        # No deadlock check during the test: if the backend is in the wait queue twice, the check never returns and
        # blocks the server, instead of the backend crashing at the lock timeout
        reader.sql("SET deadlock_timeout = '60s'")
        reader.sql("SET ROLE wait_reader")
        reader.sql("SET duckdb.force_execution = true")
        # A single scan gets a parallel worker, the backend runs the others itself
        reader.sql("SET max_parallel_workers = 1")
        # Much longer than it takes the worker to fail, so a query that waits for the lock again is noticed
        reader.sql("SET lock_timeout = '10s'")
        reader.sql(
            "SELECT set_config('test.leader_pid', pg_backend_pid()::text, false)"
        )
        reader_pid = reader.sql("SELECT pg_backend_pid()")

        # A hanging query ignores cancellation, so terminate it to fail the test instead of blocking the test run
        hung = threading.Event()

        def terminate_reader():
            hung.set()
            killer.sql("SELECT pg_terminate_backend(%s)", (reader_pid,))

        locker.sql("BEGIN")
        locker.sql("LOCK lockme IN ACCESS EXCLUSIVE MODE")
        # DuckDB decides when it starts which scan. Now and then the worker finishes its scan before the backend
        # waits for the lock, so the backend runs into its own lock timeout. Such a query tests nothing here, so it
        # is not counted.
        worker_failures = 0
        for _ in range(8):
            watchdog = threading.Timer(60, terminate_reader)
            watchdog.start()
            start = time.monotonic()
            try:
                with pytest.raises(psycopg.Error) as exc_info:
                    reader.sql(query)
            finally:
                watchdog.cancel()
            elapsed = time.monotonic() - start
            assert not hung.is_set(), "the query hung"
            # The error must come through pg_duckdb's error handling
            assert "(PGDuckDB/" in str(exc_info.value)
            if "lock timeout" in str(exc_info.value):
                continue
            assert "error in parallel worker" in str(
                exc_info.value
            ) or "lost connection to parallel worker" in str(exc_info.value)
            # It fails when the worker does, without waiting for the lock again
            assert elapsed < 5, f"the failed query took {elapsed:.1f}s"
            worker_failures += 1
            if worker_failures == 5:
                break
        assert worker_failures > 0, "no parallel worker failed while the backend waited"
        locker.sql("COMMIT")

        # The backend still works fine afterwards
        assert reader.sql("SELECT pg_backend_pid()") == reader_pid
        assert reader.sql(query) == num_tables * 6000


def test_parallel_worker_error_after_limit(pg: Postgres):
    """
    Raise an error in the Postgres parallel worker of a scan after DuckDB
    already got the rows it needs for a LIMIT.

    The cleanup of the scan then catches that error, and the query continues.
    Postgres resets the interrupt holdoff counts when it raises an error,
    which used to leave the cancel interrupts that are held during DuckDB
    execution unheld and failed an assertion at the end of the scan. The rest
    of the cleanup was also skipped, which left the transaction in parallel
    mode, so later writes in the same transaction failed.
    """
    pg.create_user("limit_reader", psycopg.sql.SQL("IN ROLE duckdb_group"))
    pg.sql(
        psycopg.sql.SQL("GRANT USAGE ON SCHEMA {} TO limit_reader").format(
            psycopg.sql.Identifier(pg.sql("SELECT current_schema()"))
        )
    )
    # Fails in the parallel worker only, once it has sent more rows than DuckDB fetches at once
    pg.sql("""
        CREATE FUNCTION chk(id bigint) RETURNS boolean
        LANGUAGE plpgsql STABLE PARALLEL SAFE
        AS $$ BEGIN
            IF id > 2049 AND pg_backend_pid() <> current_setting('test.leader_pid')::int THEN
                RAISE EXCEPTION 'error in parallel worker';
            END IF;
            RETURN true;
        END $$
    """)
    pg.sql("CREATE TABLE t AS SELECT g::bigint AS id FROM generate_series(1, 60000) g")
    pg.sql("ALTER TABLE t ENABLE ROW LEVEL SECURITY")
    pg.sql("CREATE POLICY r ON t FOR SELECT USING (chk(id))")
    pg.sql("GRANT SELECT ON t TO limit_reader")
    pg.sql("ANALYZE t")
    pg.sql("CREATE TABLE w (x int)")
    pg.sql("GRANT INSERT, SELECT ON w TO limit_reader")

    with pg.log_path.open() as log:
        log.seek(0, os.SEEK_END)
        with pg.cur() as cur:
            notices = []
            cur.connection.add_notice_handler(
                lambda diag: notices.append(diag.message_primary)
            )
            cur.sql("SET ROLE limit_reader")
            cur.sql("SET duckdb.force_execution = true")
            cur.sql(
                "SELECT set_config('test.leader_pid', pg_backend_pid()::text, false)"
            )
            committed = 0
            for _ in range(20):
                cur.sql("BEGIN")
                try:
                    # Depending on timing the worker error is caught in the cleanup or fails the query
                    assert cur.sql("SELECT id FROM t LIMIT 1") == 1
                except psycopg.errors.RaiseException:
                    # The error keeps the SQLSTATE that the worker raised it with
                    cur.sql("ROLLBACK")
                    continue
                # The transaction must still be usable for writes
                cur.sql("INSERT INTO w VALUES (1)")
                cur.sql("COMMIT")
                committed += 1
            assert cur.sql("SELECT count(*) FROM w") == committed
            # Nothing of the scans is left behind
            assert notices == []
        # Make sure that the test hit the case of a worker error that is caught in the cleanup
        assert "Failed to clean up Postgres scan" in log.read()


@pytest.mark.timeout(60)
def test_cancel_while_parallel_worker_waits_for_lock(pg: Postgres):
    """
    Cancel a query (here with a statement timeout) while the Postgres parallel
    worker of its scan waits for a lock.

    The cancel was raised on time, but the cleanup of the scan then waited for
    the worker to finish, i.e. until the lock was released, and the query
    could not be cancelled during that wait. The cleanup after a failed query
    now terminates the workers instead.
    """
    pg.create_user("lock_reader", psycopg.sql.SQL("IN ROLE duckdb_group"))
    pg.sql(
        psycopg.sql.SQL("GRANT USAGE ON SCHEMA {} TO lock_reader").format(
            psycopg.sql.Identifier(pg.sql("SELECT current_schema()"))
        )
    )
    pg.sql("CREATE TABLE lockme (x int)")
    pg.sql("INSERT INTO lockme VALUES (1)")
    # The policy function takes a lock, so the worker waits when another session holds a conflicting lock
    pg.sql("""
        CREATE FUNCTION chk(id bigint) RETURNS boolean
        LANGUAGE plpgsql STABLE PARALLEL SAFE SECURITY DEFINER
        AS $$ BEGIN RETURN EXISTS (SELECT 1 FROM lockme); END $$
    """)
    pg.sql("CREATE TABLE p AS SELECT g::bigint AS id FROM generate_series(1, 200000) g")
    pg.sql("ALTER TABLE p ENABLE ROW LEVEL SECURITY")
    pg.sql("CREATE POLICY r ON p FOR SELECT USING (chk(id))")
    pg.sql("GRANT SELECT ON p TO lock_reader")
    pg.sql("ANALYZE p")

    with pg.cur() as locker, pg.cur() as reader:
        reader.sql("SET ROLE lock_reader")
        reader.sql("SET duckdb.force_execution = true")
        reader.sql("SET duckdb.max_workers_per_postgres_scan = 2")
        locker.sql("BEGIN")
        locker.sql("LOCK lockme IN ACCESS EXCLUSIVE MODE")
        # If the query waits for the lock, release it after a while, so that the test fails instead of hanging
        released = threading.Event()

        def release_lock():
            if not released.is_set():
                released.set()
                locker.sql("COMMIT")

        watchdog = threading.Timer(15, release_lock)
        watchdog.start()
        try:
            reader.sql("SET statement_timeout = '500ms'")
            start = time.monotonic()
            with pytest.raises(
                psycopg.errors.QueryCanceled,
                match="canceling statement due to statement timeout",
            ):
                reader.sql("SELECT count(*) FROM p")
            elapsed = time.monotonic() - start
            reader.sql("RESET statement_timeout")
        finally:
            watchdog.cancel()
            release_lock()
        assert elapsed < 10, f"the cancelled query took {elapsed:.1f}s"

        # The backend still works
        assert reader.sql("SELECT count(*) FROM p") == 200000
