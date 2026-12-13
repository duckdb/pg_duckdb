-- DuckDB does not always derive the same type for a result column as Postgres
-- does for the same query, e.g. length(text) is a BIGINT in DuckDB and an
-- integer in Postgres (#1161). The result columns of a query should have the
-- types that Postgres derived, also when DuckDB executes it.
CREATE TABLE result_types (
    id int,
    s text,
    vc varchar(10),
    c5 char(5),
    cc text COLLATE "C",
    f4 real,
    d date,
    ts timestamp,
    ts2 timestamp(2),
    arr int[],
    j jsonb
);
INSERT INTO result_types VALUES
    (1, 'abc', 'abc', 'abc', 'abc', 1.5, '2024-01-02', '2024-01-02 03:04:05', '2024-01-02 03:04:05.678', '{1,2}', '{"a": 1}'),
    (2, 'žluťoučký', 'žluť', 'žluť', 'žluť', 2.5, '2024-02-03', '2024-02-03 04:05:06', '2024-02-03 04:05:06.123', '{3}', '[]'),
    (3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
    (4, '', '', '', '', 0, '2020-01-01', '2020-01-01 00:00:00', '2020-01-01 00:00:00', '{4,5,6}', 'null');

-- Compare the native result with the DuckDB result for the same query.
SET duckdb.force_execution = false;
SELECT id, length(s) AS len FROM result_types ORDER BY id;
CREATE TABLE result_types_postgres AS
SELECT id,
       length(s) AS length,
       strpos(s, 'b') AS strpos,
       array_length(arr, 1) AS array_length,
       cardinality(arr) AS cardinality,
       d - d AS date_diff,
       extract(year FROM ts) AS extract,
       date_part('year', ts) AS date_part,
       sign(id) AS sign,
       sum(id) OVER () AS sum_int,
       sum(f4) OVER () AS sum_real,
       avg(id) OVER () AS avg_int,
       ntile(2) OVER (ORDER BY id) AS ntile,
       NULL AS null_const,
       vc,
       c5,
       cc,
       ts2,
       j,
       ARRAY[vc, s] AS vc_array,
       s::varchar(3) AS varchar_cast,
       s::char(4) AS char_cast,
       ts::timestamp(1) AS timestamp_cast
FROM result_types;

SET duckdb.force_execution = true;
SELECT id, length(s) AS len FROM result_types ORDER BY id;
CREATE TABLE result_types_duckdb AS
SELECT id,
       length(s) AS length,
       strpos(s, 'b') AS strpos,
       array_length(arr, 1) AS array_length,
       cardinality(arr) AS cardinality,
       d - d AS date_diff,
       extract(year FROM ts) AS extract,
       date_part('year', ts) AS date_part,
       sign(id) AS sign,
       sum(id) OVER () AS sum_int,
       sum(f4) OVER () AS sum_real,
       avg(id) OVER () AS avg_int,
       ntile(2) OVER (ORDER BY id) AS ntile,
       NULL AS null_const,
       vc,
       c5,
       cc,
       ts2,
       j,
       ARRAY[vc, s] AS vc_array,
       s::varchar(3) AS varchar_cast,
       s::char(4) AS char_cast,
       ts::timestamp(1) AS timestamp_cast
FROM result_types;

-- The columns have the same type, type modifier and collation
SET duckdb.force_execution = false;
SELECT p.attname,
       format_type(p.atttypid, p.atttypmod) AS postgres_type,
       format_type(d.atttypid, d.atttypmod) AS duckdb_type,
       p.attcollation::regcollation AS postgres_collation,
       d.attcollation::regcollation AS duckdb_collation
FROM pg_attribute p JOIN pg_attribute d USING (attnum)
WHERE p.attrelid = 'result_types_postgres'::regclass AND d.attrelid = 'result_types_duckdb'::regclass AND attnum > 0
ORDER BY attnum;

-- And the same values, apart from the average that DuckDB calculates as a
-- DOUBLE. A char(n) is padded, and the result of a cast to varchar(n) is
-- truncated.
\x on
SELECT * FROM result_types_postgres ORDER BY id;
SELECT * FROM result_types_duckdb ORDER BY id;
\x off
SELECT id, octet_length(c5) AS c5, octet_length(char_cast) AS char_cast FROM result_types_postgres ORDER BY id;
SELECT id, octet_length(c5) AS c5, octet_length(char_cast) AS char_cast FROM result_types_duckdb ORDER BY id;
DROP TABLE result_types_postgres, result_types_duckdb;

SET duckdb.force_execution = true;

-- Postgres checks the result types of a prepared statement when it executes it
PREPARE result_types_stmt AS
SELECT id, length(s) AS length, sum(id) OVER () AS sum_int, avg(id) OVER () AS avg_int, vc, c5, ts2, j
FROM result_types ORDER BY id;
EXECUTE result_types_stmt;
DEALLOCATE result_types_stmt;

-- Columns that are not part of the result don't matter
SELECT length(s) AS len FROM result_types ORDER BY id DESC, length(vc);
SELECT length(s) AS len, count(*) FROM result_types GROUP BY length(s) HAVING sum(id) > 1 ORDER BY 1;

-- A cursor
BEGIN;
DECLARE result_types_cursor SCROLL CURSOR FOR SELECT id, length(s) AS len, c5 FROM result_types ORDER BY id;
FETCH 2 FROM result_types_cursor;
FETCH BACKWARD 1 FROM result_types_cursor;
COMMIT;

-- A floating point number keeps all its digits when Postgres expects a numeric
SELECT avg(x) AS avg_int, sum(x) / 7.0 AS numeric_division FROM (SELECT id + 1 AS x FROM result_types WHERE id < 4) t;

-- DuckDB only knows the types of the columns of a duckdb.row, and of the
-- result of pg_typeof()
SELECT * FROM duckdb.query($$ SELECT length('abc') AS len, 'abc' AS s $$);
SELECT r['len'], length(r['s']::text) AS length FROM duckdb.query($$ SELECT length('abc') AS len, 'abc' AS s $$) r;
SELECT pg_typeof(length(s)), pg_typeof(sum(id)) FROM result_types GROUP BY s ORDER BY s LIMIT 1;

-- A DuckDB table gets the types that DuckDB derived
CREATE TEMP TABLE result_types_duckdb_table USING duckdb AS
SELECT length(s) AS length, vc, c5, j FROM result_types;
SELECT r['column_name'], r['column_type'] FROM duckdb.query($$ DESCRIBE pg_temp.result_types_duckdb_table $$) r;
SELECT attname, format_type(atttypid, atttypmod) FROM pg_attribute
WHERE attrelid = 'result_types_duckdb_table'::regclass AND attnum > 0 ORDER BY attnum;
DROP TABLE result_types_duckdb_table;

DROP TABLE result_types;
