-- A NULL without a type in the SELECT of an INSERT ... SELECT keeps the type
-- unknown in Postgres, which does not exist in DuckDB.
CREATE TABLE untyped_null_source (id int, x text);
INSERT INTO untyped_null_source VALUES (1, 'x1'), (2, 'x2');
CREATE TEMP TABLE untyped_null (a int, b text DEFAULT 'def', c text DEFAULT 'def') USING duckdb;

INSERT INTO untyped_null SELECT 1, NULL, NULL;
INSERT INTO untyped_null (a, b) SELECT 2, NULL;
INSERT INTO untyped_null (a, b, c) SELECT id + 2, NULL, x FROM untyped_null_source;
INSERT INTO untyped_null (a, b) SELECT id + 4, NULL FROM untyped_null_source ORDER BY id DESC LIMIT 1;
INSERT INTO untyped_null (a, b) SELECT DISTINCT 7, NULL FROM untyped_null_source;
INSERT INTO untyped_null (a, b) SELECT 8, NULL UNION ALL SELECT 9, 'b9';
INSERT INTO untyped_null (a, b) WITH c AS (SELECT 10 AS a, NULL AS b) SELECT * FROM c;
INSERT INTO untyped_null (a, b) SELECT 11, NULL::text;
INSERT INTO untyped_null (a, b) VALUES (12, NULL), (13, 'b13');
INSERT INTO untyped_null (a, b) VALUES (14, NULL);
-- Other untyped constants
INSERT INTO untyped_null (a, b) SELECT '15', 'b15';
INSERT INTO untyped_null (a, b) SELECT NULL, 'a is null';
PREPARE untyped_null_insert(int) AS INSERT INTO untyped_null (a, b) SELECT $1, NULL;
EXECUTE untyped_null_insert(16);
SELECT * FROM untyped_null ORDER BY a;
DEALLOCATE untyped_null_insert;
DROP TABLE untyped_null;

-- Columns of other types
CREATE TEMP TABLE untyped_null (
    id int, c_bool bool, c_int2 smallint, c_int8 bigint, c_float4 real, c_float8 double precision,
    c_numeric numeric(10, 2), c_varchar varchar(3), c_bytea bytea, c_date date, c_time time,
    c_timestamp timestamp, c_timestamptz timestamptz, c_interval interval, c_uuid uuid, c_json json,
    c_int_array int[], c_text_array text[]
) USING duckdb;
INSERT INTO untyped_null
SELECT id, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL
FROM untyped_null_source;
INSERT INTO untyped_null (id, c_date, c_int_array) SELECT id + 2, NULL, NULL FROM untyped_null_source ORDER BY id LIMIT 1;
\x on
\pset null '(null)'
SELECT * FROM untyped_null WHERE id = 1;
\x off
SELECT id, c_date, c_int_array FROM untyped_null ORDER BY id;
\pset null ''
DROP TABLE untyped_null;

-- A Postgres table that is filled by a query that DuckDB executes
CREATE TABLE untyped_null (a int, b text DEFAULT 'def', c date DEFAULT '2020-01-01', d int[] DEFAULT '{1}');
INSERT INTO untyped_null SELECT r['a']::int, NULL, NULL, NULL FROM duckdb.query($$ SELECT 1 AS a $$) r;
INSERT INTO untyped_null (d, c, b, a) SELECT NULL, NULL, NULL, r['a']::int FROM duckdb.query($$ SELECT 2 AS a $$) r;
INSERT INTO untyped_null (b, a) SELECT 'b', r['a']::int FROM duckdb.query($$ SELECT 3 AS a $$) r;
SELECT * FROM untyped_null ORDER BY a;
DROP TABLE untyped_null;

DROP TABLE untyped_null_source;
