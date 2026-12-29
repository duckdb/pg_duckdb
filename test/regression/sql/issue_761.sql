-- Subtransactions in a transaction that uses DuckDB. A PL/pgSQL block with an
-- EXCEPTION clause starts one, and since Postgres 17 an error while doing that
-- terminates the backend.
CREATE TABLE t_761 (id int, location point);
INSERT INTO t_761 SELECT g, NULL FROM generate_series(1, 5) g;
CREATE TEMP TABLE t_761_ddb (a int) USING duckdb;
CREATE FUNCTION safe_div(a int, b int) RETURNS int LANGUAGE plpgsql AS $$
BEGIN
    RETURN a / b;
EXCEPTION WHEN division_by_zero THEN
    RETURN NULL;
END;
$$;

SET duckdb.force_execution = TRUE;

DO $$
DECLARE
    objtype text;
BEGIN
    FOR objtype IN VALUES ('toast table'), ('index column'), ('sequence column'),
        ('toast table column'), ('view column'), ('materialized view column')
    LOOP
        BEGIN
            PERFORM pg_get_object_address(objtype, '{one}', '{}');
        EXCEPTION WHEN invalid_parameter_value THEN
            RAISE WARNING 'error for %: %', objtype, sqlerrm;
        END;
    END LOOP;
END;
$$;

-- A DO block after a DuckDB query in the same transaction
BEGIN;
SELECT count(id) FROM t_761
WHERE id = ANY ((SELECT array_agg(i) FROM generate_series(1, 100, 15) i)::int[]);
DO $$
BEGIN
    SET effective_io_concurrency = 0;
EXCEPTION WHEN invalid_parameter_value THEN
END;
$$;
SELECT count(id) FROM t_761;
COMMIT;

-- The same with a query that needs DuckDB, and a function
SET duckdb.force_execution = FALSE;
BEGIN;
SELECT * FROM duckdb.query($$ SELECT 42 AS a $$);
SELECT safe_div(1, 0), safe_div(4, 2);
SELECT * FROM duckdb.query($$ SELECT 43 AS a $$);
COMMIT;

-- Changes that DuckDB makes before and after a subtransaction are kept, no
-- matter whether that is rolled back
BEGIN;
INSERT INTO t_761_ddb VALUES (1);
SELECT safe_div(1, 0);
INSERT INTO t_761_ddb VALUES (2);
SELECT safe_div(1, 1);
INSERT INTO t_761_ddb VALUES (3);
COMMIT;
SELECT * FROM t_761_ddb ORDER BY a;
-- ...and are rolled back with the transaction
BEGIN;
INSERT INTO t_761_ddb VALUES (4);
SELECT safe_div(1, 0);
INSERT INTO t_761_ddb VALUES (5);
ROLLBACK;
SELECT * FROM t_761_ddb ORDER BY a;

-- DuckDB can't roll back to a savepoint, so it can't be used in a
-- subtransaction. That's an error that can be caught, and it's raised before
-- DuckDB changes anything.
BEGIN;
INSERT INTO t_761_ddb VALUES (10);
DO $$
BEGIN
    BEGIN
        INSERT INTO t_761_ddb VALUES (11);
    EXCEPTION WHEN feature_not_supported OR internal_error THEN
        RAISE NOTICE 'INSERT: %', sqlerrm;
    END;
    BEGIN
        PERFORM * FROM duckdb.query('SELECT 1');
    EXCEPTION WHEN OTHERS THEN
        RAISE NOTICE 'duckdb.query: %', sqlerrm;
    END;
    BEGIN
        PERFORM duckdb.raw_query('INSERT INTO pg_temp.main.t_761_ddb VALUES (12)');
    EXCEPTION WHEN OTHERS THEN
        RAISE NOTICE 'duckdb.raw_query: %', sqlerrm;
    END;
END;
$$;
INSERT INTO t_761_ddb VALUES (13);
COMMIT;
SELECT * FROM t_761_ddb ORDER BY a;
-- Same for DDL
BEGIN;
SELECT count(*) FROM t_761_ddb;
DO $$
BEGIN
    BEGIN
        CREATE TEMP TABLE t_761_ddb2 (a int) USING duckdb;
    EXCEPTION WHEN OTHERS THEN
        RAISE NOTICE 'CREATE TABLE: %', sqlerrm;
    END;
    BEGIN
        ALTER TABLE t_761_ddb ADD COLUMN b int;
    EXCEPTION WHEN OTHERS THEN
        RAISE NOTICE 'ALTER TABLE: %', sqlerrm;
    END;
    BEGIN
        TRUNCATE t_761_ddb;
    EXCEPTION WHEN OTHERS THEN
        RAISE NOTICE 'TRUNCATE: %', sqlerrm;
    END;
    BEGIN
        DROP TABLE t_761_ddb;
    EXCEPTION WHEN OTHERS THEN
        RAISE NOTICE 'DROP TABLE: %', sqlerrm;
    END;
END;
$$;
SELECT count(*) FROM t_761_ddb;
COMMIT;
SELECT count(*) FROM t_761_ddb;

-- An error in a Postgres query that is caught doesn't affect later DuckDB
-- queries of the transaction
CREATE TABLE t_761_pk (id int PRIMARY KEY);
INSERT INTO t_761_pk VALUES (1);
BEGIN;
SELECT * FROM duckdb.query('SELECT 1 AS a');
DO $$
BEGIN
    FOR i IN 1..2 LOOP
        BEGIN
            INSERT INTO t_761_pk VALUES (i);
        EXCEPTION WHEN unique_violation THEN
            RAISE NOTICE 'duplicate %', i;
        END;
    END LOOP;
END;
$$;
SELECT * FROM duckdb.query('SELECT id FROM pgduckdb.public.t_761_pk') r ORDER BY r['id'];
SAVEPOINT s;
INSERT INTO t_761_pk VALUES (1);
ROLLBACK TO s;
RELEASE s;
SELECT * FROM duckdb.query('SELECT 2 AS a');
COMMIT;
DROP TABLE t_761_pk;

-- A prepared statement that was planned before
PREPARE p_761 AS INSERT INTO t_761_ddb VALUES (20);
SET plan_cache_mode = force_generic_plan;
EXECUTE p_761;
BEGIN;
SAVEPOINT s;
EXECUTE p_761;
ROLLBACK;
EXECUTE p_761;
RESET plan_cache_mode;
SELECT count(*) FROM t_761_ddb WHERE a = 20;

-- Savepoints
BEGIN;
INSERT INTO t_761_ddb VALUES (30);
SAVEPOINT s1;
SELECT count(*) FROM t_761;
SAVEPOINT s2;
INSERT INTO t_761_ddb VALUES (31);
-- This keeps the savepoint, so DuckDB still can't be used
ROLLBACK TO s2;
INSERT INTO t_761_ddb VALUES (31);
ROLLBACK TO s2;
RELEASE s1;
INSERT INTO t_761_ddb VALUES (32);
COMMIT;
SELECT * FROM t_761_ddb WHERE a >= 30 ORDER BY a;

-- Writes to Postgres tables in a subtransaction still can't be mixed with
-- writes to DuckDB tables
BEGIN;
INSERT INTO t_761_ddb VALUES (40);
SAVEPOINT s;
INSERT INTO t_761 VALUES (40);
ROLLBACK;
BEGIN;
SELECT count(*) FROM t_761_ddb;
SAVEPOINT s;
INSERT INTO t_761 VALUES (6);
ROLLBACK TO s;
INSERT INTO t_761 VALUES (7);
COMMIT;
SELECT id FROM t_761 WHERE id > 5;

-- A cursor over a DuckDB result can be used in a subtransaction, once DuckDB
-- executed its query
DO $$
DECLARE
    c refcursor;
    r int;
BEGIN
    OPEN c FOR SELECT q['a']::int FROM duckdb.query('FROM range(10000) t(a)') q;
    FETCH c INTO r;
    RAISE NOTICE 'fetched %', r;
    FOR i IN 1..2 LOOP
        BEGIN
            FETCH c INTO r;
            RAISE NOTICE 'fetched %', r;
            PERFORM 1 / 0;
        EXCEPTION WHEN division_by_zero THEN
            RAISE NOTICE 'caught %', sqlerrm;
        END;
    END LOOP;
    BEGIN
        MOVE FORWARD 9000 FROM c;
    EXCEPTION WHEN division_by_zero THEN
    END;
    FETCH c INTO r;
    RAISE NOTICE 'fetched %', r;
    CLOSE c;
END;
$$;
-- ...but its query can't be executed there
BEGIN;
DECLARE c CURSOR FOR SELECT * FROM duckdb.query('SELECT 1 AS a');
SAVEPOINT s;
FETCH c;
ROLLBACK TO s;
RELEASE s;
CLOSE c;
SELECT 'still works';
COMMIT;

-- The Postgres scan of a streamed result can't cross the start of a
-- subtransaction
CREATE TABLE t_761_big AS SELECT g AS id FROM generate_series(1, 300000) g;
ANALYZE t_761_big;
SET duckdb.max_workers_per_postgres_scan = 0;
BEGIN;
DECLARE c CURSOR FOR SELECT * FROM duckdb.query('SELECT id FROM pgduckdb.public.t_761_big');
MOVE 3 IN c;
SAVEPOINT s;
ROLLBACK;
-- ...once the scan is done it can
BEGIN;
DECLARE c CURSOR FOR SELECT * FROM duckdb.query('SELECT id FROM pgduckdb.public.t_761_big');
MOVE FORWARD ALL IN c;
SAVEPOINT s;
FETCH c;
CLOSE c;
RELEASE s;
COMMIT;
-- ...nor can such a scan start in a subtransaction
BEGIN;
DECLARE c CURSOR FOR SELECT * FROM duckdb.query($$
    SELECT range::int AS id FROM range(1000000) UNION ALL SELECT id FROM pgduckdb.public.t_761_big
$$);
MOVE 3 IN c;
SAVEPOINT s;
MOVE FORWARD ALL IN c;
ROLLBACK;
RESET duckdb.max_workers_per_postgres_scan;
-- A regular query that scans a Postgres table is executed as a whole, so its
-- rows can be used in blocks with an EXCEPTION clause
SET duckdb.force_execution = TRUE;
DO $$
DECLARE
    r int;
    n int = 0;
    failed int = 0;
BEGIN
    FOR r IN SELECT id FROM t_761_big LOOP
        BEGIN
            n = n + 1;
            IF r % 100000 = 0 THEN
                RAISE EXCEPTION 'fail';
            END IF;
        EXCEPTION WHEN raise_exception THEN
            failed = failed + 1;
        END;
    END LOOP;
    RAISE NOTICE 'rows: %, failed: %', n, failed;
END;
$$;
SET duckdb.force_execution = FALSE;

-- A subtransaction that starts and ends while Postgres scans a table for DuckDB
-- (before Postgres 17 this is not possible with parallel workers)
SET duckdb.max_workers_per_postgres_scan = 0;
CREATE VIEW v_761 AS SELECT id, safe_div(12, id - 3) AS d FROM t_761 WHERE id <= 5;
SELECT * FROM duckdb.query('SELECT * FROM pgduckdb.public.v_761') r ORDER BY r['id'];

RESET duckdb.max_workers_per_postgres_scan;
DROP VIEW v_761;
DROP TABLE t_761, t_761_big;
DROP TABLE t_761_ddb;
DROP FUNCTION safe_div;
