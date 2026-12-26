-- A row whose values add up to more than 1GB. The Postgres parallel workers of a scan send their rows to the backend
-- in batches, each a bytea in a message of a tuple queue, which are both limited to 1GB. A row can't be split over
-- batches, so a batch with this row has to be sent in several messages. The values compress well, so they don't need
-- much disk space, but the worker detoasts them.
SET duckdb.force_execution = false;
CREATE TABLE huge (id int, a text, b text);
-- Postgres can't create a tuple of more than 1GB before it compresses its values, so the second value is added with an
-- UPDATE, which keeps the first one compressed.
INSERT INTO huge VALUES (1, repeat('x', 520 * 1024 * 1024), 'y');
UPDATE huge SET b = repeat('y', 520 * 1024 * 1024) WHERE id = 1;
-- Enough rows for two workers, so that the other worker sends batches while the leader receives the pieces of the
-- large one
INSERT INTO huge SELECT g, 'small', 'row' FROM generate_series(2, 100000) g;
ANALYZE huge;
SET duckdb.force_execution = true;
-- Shows that the scan runs in parallel workers
SET duckdb.log_pg_explain = true;
SELECT count(*), sum(length(a)), sum(length(b)), max(right(a, 3)), max(right(b, 3)) FROM huge;
RESET duckdb.log_pg_explain;
DROP TABLE huge;
