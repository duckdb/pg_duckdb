-- A utility statement in a PL/pgSQL block is kept in a cached plan and is
-- executed again in the next iteration. pg_duckdb changes some of the
-- statements before Postgres executes them, which should not have an effect on
-- the next execution.
CREATE TEMP TABLE cached_source (a int, b text) USING duckdb;
INSERT INTO cached_source VALUES (1, 'x'), (2, 'y'), (3, 'z');

-- The location and the reader are added to the options of a foreign table
DO $$
DECLARE
    n bigint;
BEGIN
    FOR i IN 1..3 LOOP
        CREATE FOREIGN TABLE cached_foreign () SERVER duckdb OPTIONS (location '../../data/iris.parquet');
        SELECT count(*) INTO n FROM cached_foreign;
        RAISE NOTICE 'foreign table %: % rows', i, n;
        DROP FOREIGN TABLE cached_foreign;
    END LOOP;
END
$$;

-- Postgres is told to skip the data of a DuckDB table, DuckDB inserts it. The
-- inserted rows are reported like the ones of a Postgres table.
DO $$
DECLARE
    reported bigint;
    n bigint;
BEGIN
    FOR i IN 1..3 LOOP
        CREATE TEMP TABLE cached_ctas USING duckdb AS SELECT * FROM cached_source;
        GET DIAGNOSTICS reported = ROW_COUNT;
        SELECT count(*) INTO n FROM cached_ctas;
        RAISE NOTICE 'duckdb table %: % rows reported, % rows', i, reported, n;
        DROP TABLE cached_ctas;
    END LOOP;
END
$$;

DO $$
DECLARE
    reported bigint;
    n bigint;
BEGIN
    FOR i IN 1..3 LOOP
        CREATE TEMP TABLE cached_ctas USING duckdb AS SELECT * FROM cached_source WITH NO DATA;
        GET DIAGNOSTICS reported = ROW_COUNT;
        SELECT count(*) INTO n FROM cached_ctas;
        RAISE NOTICE 'duckdb table without data %: % rows reported, % rows', i, reported, n;
        DROP TABLE cached_ctas;
    END LOOP;
END
$$;

-- The query of a materialized view is wrapped in a duckdb.query() call
DO $$
DECLARE
    n bigint;
BEGIN
    FOR i IN 1..3 LOOP
        CREATE MATERIALIZED VIEW cached_matview AS SELECT * FROM duckdb.query('SELECT 42 AS answer');
        SELECT count(*) INTO n FROM cached_matview;
        -- Only the FROM clause, the rest depends on the Postgres version
        RAISE NOTICE 'materialized view %: % rows, selected %', i, n,
            substring(pg_get_viewdef('cached_matview'::regclass) from 'FROM .*');
        DROP MATERIALIZED VIEW cached_matview;
    END LOOP;
END
$$;

DROP TABLE cached_source;
