-- Cursors over DuckDB queries that scan Postgres tables. The table is hidden in
-- the duckdb.query() string, so DuckDB streams the result, and the scan is still
-- running when the transaction ends.
CREATE TABLE cursor_scan AS SELECT g AS id, md5(g::text) AS t FROM generate_series(1, 1000000) g;
ANALYZE cursor_scan;
SET duckdb.max_workers_per_postgres_scan = 0;
-- Rolling back with an open cursor used to crash the backend, because the scan
-- was torn down after the abort had already released its resources
BEGIN;
DECLARE c CURSOR FOR SELECT * FROM duckdb.query($$ SELECT id, t FROM pgduckdb.public.cursor_scan $$);
MOVE 3 IN c;
SELECT pg_sleep(0.1);
ROLLBACK;
-- Same for an error in the transaction
BEGIN;
DECLARE c CURSOR FOR SELECT * FROM duckdb.query($$ SELECT id, t FROM pgduckdb.public.cursor_scan $$);
MOVE 3 IN c;
SELECT 1 / 0;
ROLLBACK;
-- Without Postgres parallel workers the scan doesn't keep the transaction in
-- parallel mode, so the cursor can be moved and closed
BEGIN;
DECLARE c CURSOR FOR SELECT * FROM duckdb.query($$ SELECT id, t FROM pgduckdb.public.cursor_scan $$);
MOVE 3 IN c;
MOVE FORWARD ALL IN c;
CLOSE c;
COMMIT;
BEGIN;
DECLARE c CURSOR FOR SELECT * FROM duckdb.query($$ SELECT id, t FROM pgduckdb.public.cursor_scan $$);
MOVE 3 IN c;
COMMIT;
-- With Postgres parallel workers
RESET duckdb.max_workers_per_postgres_scan;
BEGIN;
DECLARE c CURSOR FOR SELECT * FROM duckdb.query($$ SELECT id, t FROM pgduckdb.public.cursor_scan $$);
MOVE 3 IN c;
ROLLBACK;
BEGIN;
DECLARE c CURSOR FOR SELECT * FROM duckdb.query($$ SELECT id, t FROM pgduckdb.public.cursor_scan $$);
MOVE 3 IN c;
SELECT 1 / 0;
ROLLBACK;
BEGIN;
DECLARE c CURSOR FOR SELECT * FROM duckdb.query($$ SELECT id, t FROM pgduckdb.public.cursor_scan $$);
MOVE 3 IN c;
COMMIT;
-- A PL/pgSQL loop over a parallel scan that exits early closes its cursor
-- before the end of the scan, which is cleaned up like a failed query: the
-- workers are terminated, and the transaction leaves parallel mode, so it can
-- write again
CREATE TABLE cursor_scan_log (n int);
DO $do$
DECLARE
    r record;
BEGIN
    FOR r IN SELECT * FROM duckdb.query($$ SELECT id FROM pgduckdb.public.cursor_scan $$) LOOP
        EXIT;
    END LOOP;
    INSERT INTO cursor_scan_log VALUES (1);
    FOR r IN SELECT * FROM duckdb.query($$ SELECT id FROM pgduckdb.public.cursor_scan $$) LOOP
        EXIT;
    END LOOP;
    INSERT INTO cursor_scan_log VALUES (2);
END
$do$;
SELECT * FROM cursor_scan_log ORDER BY n;
DROP TABLE cursor_scan_log;
-- The session still works
SELECT count(*) FROM duckdb.query($$ SELECT id FROM pgduckdb.public.cursor_scan $$);
DROP TABLE cursor_scan;
