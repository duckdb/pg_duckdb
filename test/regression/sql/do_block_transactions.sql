-- The statements of a DO block or a procedure are executed in a single
-- transaction, so DuckDB can't commit them one by one
CREATE TEMP TABLE do_ddb (a int) USING duckdb;
CREATE TABLE do_pg (a int);

DO $$
BEGIN
    INSERT INTO do_ddb VALUES (1);
    INSERT INTO do_ddb VALUES (2);
    RAISE EXCEPTION 'fail';
END;
$$;
SELECT * FROM do_ddb ORDER BY a;
-- Without an error all changes are kept
DO $$
BEGIN
    INSERT INTO do_ddb VALUES (3);
    INSERT INTO do_ddb VALUES (4);
END;
$$;
SELECT * FROM do_ddb ORDER BY a;
DO $$
BEGIN
    UPDATE do_ddb SET a = a + 10;
    DELETE FROM do_ddb WHERE a = 13;
    RAISE EXCEPTION 'fail';
END;
$$;
SELECT * FROM do_ddb ORDER BY a;
-- The state of a failed block doesn't affect later statements
INSERT INTO do_ddb VALUES (5);
SELECT * FROM do_ddb ORDER BY a;

-- Dynamic SQL, prepared statements and nested blocks
PREPARE do_insert AS INSERT INTO do_ddb VALUES (6);
DO $$
BEGIN
    EXECUTE 'INSERT INTO do_ddb VALUES (7)';
    EXECUTE 'EXECUTE do_insert';
    EXECUTE 'DO $i$ BEGIN INSERT INTO do_ddb VALUES (8); END $i$';
    INSERT INTO do_ddb VALUES (9);
    RAISE EXCEPTION 'fail';
END;
$$;
SELECT * FROM do_ddb ORDER BY a;
DEALLOCATE do_insert;

-- Procedures
CREATE PROCEDURE do_proc(fail boolean) LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO do_ddb VALUES (20);
    IF fail THEN
        RAISE EXCEPTION 'fail';
    END IF;
END;
$$;
CALL do_proc(true);
SELECT * FROM do_ddb ORDER BY a;
CALL do_proc(false);
SELECT * FROM do_ddb ORDER BY a;
CREATE PROCEDURE do_sql_proc() LANGUAGE sql AS $$
    INSERT INTO do_ddb VALUES (21);
    SELECT 1 / count(*) FROM do_pg;
$$;
\set VERBOSITY terse
CALL do_sql_proc();
\set VERBOSITY default
SELECT * FROM do_ddb ORDER BY a;

-- COMMIT and ROLLBACK start a new transaction, which is not a top level
-- statement either
TRUNCATE do_ddb;
DO $$
BEGIN
    INSERT INTO do_ddb VALUES (1);
    COMMIT;
    INSERT INTO do_ddb VALUES (2);
    ROLLBACK;
    INSERT INTO do_ddb VALUES (3);
    COMMIT;
    INSERT INTO do_ddb VALUES (4);
    RAISE EXCEPTION 'fail';
END;
$$;
SELECT * FROM do_ddb ORDER BY a;
CREATE PROCEDURE do_commit_proc() LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO do_ddb VALUES (5);
    COMMIT;
    INSERT INTO do_ddb VALUES (6);
END;
$$;
DO $$
BEGIN
    CALL do_commit_proc();
    INSERT INTO do_ddb VALUES (7);
    RAISE EXCEPTION 'fail';
END;
$$;
SELECT * FROM do_ddb ORDER BY a;

-- Like in a function, writes to DuckDB and Postgres can't be mixed, because
-- they can't be committed together
DO $$
BEGIN
    INSERT INTO do_ddb VALUES (30);
    INSERT INTO do_pg VALUES (30);
END;
$$;
DO $$
BEGIN
    INSERT INTO do_pg VALUES (31);
    INSERT INTO do_ddb VALUES (31);
END;
$$;
-- ...unless they are in different transactions
DO $$
BEGIN
    INSERT INTO do_ddb VALUES (32);
    COMMIT;
    INSERT INTO do_pg VALUES (32);
    COMMIT;
    INSERT INTO do_ddb VALUES (33);
END;
$$;
SELECT * FROM do_pg ORDER BY a;
SELECT * FROM do_ddb WHERE a >= 30 ORDER BY a;

-- Statements at the top level after a block are committed one by one again, so
-- they can write to both
INSERT INTO do_ddb VALUES (40);
INSERT INTO do_pg VALUES (40);
DROP TABLE do_ddb, do_pg;
-- This procedure can only be called at the top level
CALL duckdb.recycle_ddb();
-- (the message depends on the Postgres version)
\set VERBOSITY sqlstate
DO $$ BEGIN CALL duckdb.recycle_ddb(); END $$;
\set VERBOSITY default

DROP PROCEDURE do_proc, do_sql_proc, do_commit_proc;
