-- duckdb.async_threads is passed to the DuckDB setting async_threads when the
-- DuckDB instance of the backend is created (#1156)

-- By default DuckDB chooses the size of its asynchronous I/O pool, which
-- depends on the number of CPU cores
SHOW duckdb.async_threads;
SELECT * FROM duckdb.query($$ SELECT current_setting('async_threads') > 0 AS default_is_positive $$);

-- The threads of the pool are started together with the DuckDB instance, so
-- like duckdb.threads it can't be changed after that
SET duckdb.async_threads = 3;

CALL duckdb.recycle_ddb();
SET duckdb.async_threads = 3;
SELECT * FROM duckdb.query($$ SELECT current_setting('async_threads') AS async_threads $$);

-- The two pools are sized independently
CALL duckdb.recycle_ddb();
SET duckdb.threads = 2;
SET duckdb.async_threads = 5;
SELECT * FROM duckdb.query($$ SELECT current_setting('threads') AS threads, current_setting('async_threads') AS async_threads $$);

-- Without asynchronous I/O threads the files are read by the threads that run
-- the query
CALL duckdb.recycle_ddb();
SET duckdb.async_threads = 0;
SELECT * FROM duckdb.query($$ SELECT current_setting('threads') AS threads, current_setting('async_threads') AS async_threads $$);
SELECT count(*) FROM read_parquet('../../data/iris.parquet');
SELECT count(*) FROM read_csv('../../data/iris.csv');
SELECT count(*) FROM read_parquet(ARRAY['../../data/iris.parquet', '../../data/iris.parquet', '../../data/iris.parquet']);
CREATE TEMP TABLE async_threads_ddb USING duckdb AS SELECT g AS id, g::text AS t FROM generate_series(1, 10000) g;
SELECT count(*), max(id), max(t) FROM async_threads_ddb;
DROP TABLE async_threads_ddb;

-- Out of range values, -1 is the lowest one and stands for the DuckDB default
CALL duckdb.recycle_ddb();
SET duckdb.async_threads = -2;
SET duckdb.async_threads = 1025;
SET duckdb.async_threads = 1024;
SHOW duckdb.async_threads;

-- Only superusers can set it, like duckdb.threads
CREATE USER async_threads_user IN ROLE duckdb_group;
SET ROLE async_threads_user;
SET duckdb.async_threads = 1;
SET duckdb.threads = 1;
RESET ROLE;
DROP USER async_threads_user;

-- Back to the DuckDB default
RESET duckdb.threads;
RESET duckdb.async_threads;
SHOW duckdb.async_threads;
SELECT * FROM duckdb.query($$ SELECT current_setting('async_threads') > 0 AS default_is_positive $$);
