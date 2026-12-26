-- Issue #1191: a DuckDB table is created, and filled, by an event trigger that
-- only runs for CREATE TABLE and CREATE TABLE AS. CREATE MATERIALIZED VIEW and
-- SELECT INTO with the duckdb access method created a relation in Postgres
-- that had no table in DuckDB, and failed an assertion in SPI when they were
-- executed in PL/pgSQL. They are rejected now.
CREATE TABLE issue_1191_source AS SELECT i AS a FROM generate_series(1, 3) i;

-- The access method of the statement
CREATE MATERIALIZED VIEW issue_1191_matview USING duckdb AS SELECT * FROM issue_1191_source;
CREATE MATERIALIZED VIEW issue_1191_matview USING duckdb AS SELECT * FROM issue_1191_source WITH NO DATA;

-- The default access method
SET default_table_access_method = 'duckdb';
CREATE MATERIALIZED VIEW issue_1191_matview AS SELECT * FROM issue_1191_source;
CREATE MATERIALIZED VIEW issue_1191_matview AS SELECT * FROM duckdb.query('SELECT 42 AS answer');
CREATE MATERIALIZED VIEW issue_1191_matview AS SELECT * FROM issue_1191_source WITH NO DATA;
CREATE MATERIALIZED VIEW IF NOT EXISTS issue_1191_matview AS SELECT * FROM issue_1191_source;
SELECT a INTO TEMP issue_1191_into FROM issue_1191_source;
SELECT a INTO issue_1191_into FROM issue_1191_source;

-- The same statements from PL/pgSQL, where SPI executes them
DO $$
BEGIN
    CREATE MATERIALIZED VIEW issue_1191_matview AS SELECT * FROM duckdb.query('SELECT 42 AS answer');
END
$$;
DO $$
BEGIN
    EXECUTE 'CREATE MATERIALIZED VIEW issue_1191_matview AS SELECT * FROM issue_1191_source';
END
$$;
DO $$
BEGIN
    EXECUTE 'SELECT a INTO TEMP issue_1191_into FROM issue_1191_source';
END
$$;

-- Nothing was created
SELECT relname FROM pg_class WHERE relname IN ('issue_1191_matview', 'issue_1191_into');

-- A materialized view that is stored in Postgres can still be created, also
-- from PL/pgSQL and from a query that DuckDB executes
CREATE MATERIALIZED VIEW issue_1191_matview USING heap AS SELECT * FROM duckdb.query('SELECT 42 AS answer');
SELECT * FROM issue_1191_matview;
REFRESH MATERIALIZED VIEW issue_1191_matview;
SELECT * FROM issue_1191_matview;
DROP MATERIALIZED VIEW issue_1191_matview;
DO $$
DECLARE
    n bigint;
BEGIN
    FOR i IN 1..2 LOOP
        CREATE MATERIALIZED VIEW issue_1191_matview USING heap AS SELECT * FROM issue_1191_source;
        SELECT count(*) INTO n FROM issue_1191_matview;
        RAISE NOTICE 'materialized view %: % rows', i, n;
        DROP MATERIALIZED VIEW issue_1191_matview;
    END LOOP;
END
$$;

-- And so can a DuckDB table with CREATE TABLE AS
CREATE TEMP TABLE issue_1191_ctas AS SELECT * FROM issue_1191_source;
SELECT * FROM issue_1191_ctas ORDER BY a;
DROP TABLE issue_1191_ctas;
DO $$
DECLARE
    reported bigint;
    n bigint;
BEGIN
    FOR i IN 1..2 LOOP
        CREATE TEMP TABLE issue_1191_ctas AS SELECT * FROM issue_1191_source;
        GET DIAGNOSTICS reported = ROW_COUNT;
        SELECT count(*) INTO n FROM issue_1191_ctas;
        RAISE NOTICE 'duckdb table %: % rows reported, % rows', i, reported, n;
        DROP TABLE issue_1191_ctas;
    END LOOP;
END
$$;

-- With another default access method both statements work as before
RESET default_table_access_method;
SELECT a INTO TEMP issue_1191_into FROM issue_1191_source;
SELECT * FROM issue_1191_into ORDER BY a;
DO $$
BEGIN
    CREATE MATERIALIZED VIEW issue_1191_matview AS SELECT * FROM duckdb.query('SELECT 42 AS answer');
END
$$;
SELECT * FROM issue_1191_matview;
SELECT relname, amname FROM pg_class JOIN pg_am ON pg_am.oid = relam
WHERE relname IN ('issue_1191_matview', 'issue_1191_into') ORDER BY relname;

DROP MATERIALIZED VIEW issue_1191_matview;
DROP TABLE issue_1191_into;
DROP TABLE issue_1191_source;
