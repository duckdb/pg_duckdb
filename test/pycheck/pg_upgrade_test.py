from pathlib import Path

import pytest

from .utils import PG_MAJOR_VERSION, Postgres, pg_bin, run


@pytest.fixture
def clusters(tmp_path: Path):
    """Two clusters to upgrade from and to, only the old one has pg_duckdb installed"""
    old = Postgres(tmp_path / "old")
    new = Postgres(tmp_path / "new")
    try:
        for pg in (old, new):
            pg.initdb()
        old.start()
        old.sql("CREATE ROLE duckdb_group")
        old.sql("CREATE EXTENSION pg_duckdb")
        yield old, new
    finally:
        old.cleanup()
        new.cleanup()


def pg_upgrade(old: Postgres, new: Postgres, cwd: Path):
    old.stop()
    # pg_upgrade writes its output files to the current directory. The sockets
    # can't be there, because the path would be too long.
    run(
        [
            pg_bin("pg_upgrade"),
            *("--old-bindir", pg_bin("")),
            *("--new-bindir", pg_bin("")),
            *("--old-datadir", old.pgdata),
            *("--new-datadir", new.pgdata),
            *("--old-port", old.port),
            *("--new-port", new.port),
            *("--socketdir", "/tmp"),
            *("--username", "postgres"),
            *(["--no-sync"] if PG_MAJOR_VERSION >= 15 else []),
        ],
        cwd=cwd,
    )
    new.start()


@pytest.mark.timeout(120)
def test_pg_upgrade(clusters: tuple[Postgres, Postgres], tmp_path: Path):
    """pg_upgrade creates the objects of the extension one by one, so while it
    restores the schema the extension exists but is not complete (#1194)"""
    old, new = clusters
    csv_path = tmp_path / "data.csv"
    csv_path.write_text("a,b\n1,x\n2,y\n")
    old.install_httpfs()

    with old.cur() as cur:
        # Objects that have nothing to do with DuckDB
        cur.sql("CREATE SCHEMA app")
        cur.sql("CREATE ROLE app_owner")
        cur.sql("CREATE TABLE app.t (id serial PRIMARY KEY, val text)")
        cur.sql("INSERT INTO app.t (val) VALUES ('one'), ('two')")
        cur.sql("CREATE VIEW app.v AS SELECT 1 AS x")
        cur.sql("ALTER VIEW app.v OWNER TO app_owner")
        cur.sql("CREATE MATERIALIZED VIEW app.mv AS SELECT count(*) AS c FROM app.t")

        # Objects that use types, functions and servers of pg_duckdb
        cur.sql(
            f"CREATE VIEW app.csv AS SELECT r['a'] AS a, r['b'] AS b FROM read_csv('{csv_path}') r"
        )
        cur.sql(
            "CREATE VIEW app.nested AS SELECT r['m']['k'] AS k FROM duckdb.query($$ SELECT MAP {'k': 42} AS m $$) r"
        )
        cur.sql(
            f"CREATE FOREIGN TABLE app.ft () SERVER duckdb OPTIONS (location '{csv_path}')"
        )
        cur.sql("SELECT duckdb.create_simple_secret('S3', 'my key', 'my secret')")

    queries = [
        "SELECT * FROM app.t ORDER BY id",
        "SELECT * FROM app.v",
        "SELECT * FROM app.mv",
        "SELECT * FROM app.csv ORDER BY a",
        "SELECT * FROM app.nested",
        "SELECT * FROM app.ft ORDER BY a",
        "SELECT name, autoload FROM duckdb.extensions",
        "SELECT srvname, srvtype, srvoptions FROM pg_foreign_server ORDER BY srvname",
        "SELECT srvname, umoptions FROM pg_user_mappings ORDER BY srvname",
        "SELECT r['name'], r['type'] FROM duckdb.query($$ FROM duckdb_secrets() $$) r",
        "SELECT viewowner FROM pg_views WHERE viewname = 'v'",
        "SELECT pg_get_viewdef('app.csv'::regclass)",
        "SELECT extversion FROM pg_extension WHERE extname = 'pg_duckdb'",
    ]
    expected = [old.sql(query) for query in queries]
    assert expected[1] == 1
    assert expected[3] == [(1, "x"), (2, "y")]

    pg_upgrade(old, new, tmp_path)

    assert [new.sql(query) for query in queries] == expected
    # The upgraded extension is fully functional
    with new.cur() as cur:
        cur.sql("INSERT INTO app.t (val) VALUES ('three')")
        cur.sql("CREATE TEMP TABLE d USING duckdb AS SELECT * FROM app.t")
        assert cur.sql("SELECT count(*) FROM d") == 3
