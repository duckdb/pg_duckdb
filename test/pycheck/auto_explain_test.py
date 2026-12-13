import psycopg.errors
import pytest

from .utils import Cursor, Postgres


@pytest.mark.parametrize(
    "query, scan_query",
    [
        (
            "SELECT grp, count(DISTINCT buyer) FROM t GROUP BY grp",
            r"SELECT grp, buyer FROM \S+\.t",
        ),
        # A scan that only counts tuples
        ("SELECT count(*) FROM t", r"SELECT COUNT\(\*\) FROM \S+\.t"),
    ],
    ids=["group_by", "count"],
)
def test_auto_explain_logs_postgres_scan(pg: Postgres, cur: Cursor, query, scan_query):
    """
    auto_explain logs the Postgres scans of EXPLAIN ANALYZE with their query text (#1150)

    For EXPLAIN ANALYZE, DuckDB runs the query and its Postgres scans outside
    of the executor, so auto_explain logs the scans as top-level queries when
    they end. The query text of a scan used to be freed before that, which is
    only reported on ASan builds: without ASan the freed memory usually still
    holds the text.
    """
    try:
        cur.sql("LOAD 'auto_explain'")
    except psycopg.errors.UndefinedFile:
        pytest.skip("auto_explain is not installed")
    cur.sql("CREATE TABLE t (grp int, buyer int)")
    cur.sql("INSERT INTO t VALUES (1, 1), (1, 1), (1, 2), (2, 3)")
    cur.sql("SET auto_explain.log_min_duration = 0")
    cur.sql("SET auto_explain.log_format = json")
    cur.sql("SET duckdb.force_execution = true")
    # The scan is logged with the right query text
    with pg.log_contains(f'"Query Text": "{scan_query}"'):
        cur.sql(f"EXPLAIN (ANALYZE, FORMAT JSON) {query}")


def test_auto_explain_analyze_of_postgres_scan(cur: Cursor):
    """
    auto_explain with log_analyze instruments the Postgres scans, including the
    plan node that the parallel workers of a scan use to send their rows in
    batches.

    The leader never executes that node itself, so it used to have no
    instrumentation, and collecting the instrumentation of the workers at the
    end of the scan crashed the backend.
    """
    try:
        cur.sql("LOAD 'auto_explain'")
    except psycopg.errors.UndefinedFile:
        pytest.skip("auto_explain is not installed")
    cur.sql("CREATE TABLE t (grp int, buyer int)")
    cur.sql("INSERT INTO t VALUES (1, 1), (1, 1), (1, 2), (2, 3)")
    cur.sql("SET auto_explain.log_min_duration = 0")
    cur.sql("SET auto_explain.log_analyze = on")
    cur.sql("SET duckdb.force_execution = true")
    # For EXPLAIN ANALYZE, DuckDB runs the scan outside of the executor, so auto_explain instruments it as a top-level
    # query
    cur.sql("EXPLAIN ANALYZE SELECT grp, count(DISTINCT buyer) FROM t GROUP BY grp")


@pytest.mark.parametrize("nested", [False, True], ids=["top_level", "nested"])
def test_auto_explain_analyze_of_duckdb_query(pg: Postgres, cur: Cursor, nested):
    """
    auto_explain with log_analyze logs a query that DuckDB executes.

    The plan of the query is logged after the query is done, and printing the
    DuckDB plan executed the query again, which crashed because the snapshot
    of the query was gone by then.
    """
    try:
        cur.sql("LOAD 'auto_explain'")
    except psycopg.errors.UndefinedFile:
        pytest.skip("auto_explain is not installed")
    cur.sql("CREATE TABLE t (grp int, buyer int)")
    cur.sql("INSERT INTO t VALUES (1, 1), (1, 1), (1, 2), (2, 3)")
    cur.sql("SET auto_explain.log_min_duration = 0")
    cur.sql("SET auto_explain.log_analyze = on")
    cur.sql(f"SET auto_explain.log_nested_statements = {'on' if nested else 'off'}")
    cur.sql("SET duckdb.force_execution = true")
    query = "SELECT grp, count(DISTINCT buyer) FROM t GROUP BY grp ORDER BY grp"
    with pg.log_contains(r"Custom Scan \(DuckDBScan\)"):
        assert cur.sql(query) == [(1, 2), (2, 1)]
