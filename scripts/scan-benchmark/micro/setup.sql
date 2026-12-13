CREATE EXTENSION IF NOT EXISTS pg_duckdb;

DROP TABLE IF EXISTS safe_t, jsonb_t, arr_t, toast_t;

-- Only types that DuckDB threads can convert without Postgres code
CREATE TABLE safe_t AS
SELECT g::bigint AS id, (g % 1000)::int AS a, g * 1.5::float8 AS b, md5(g::text) AS c,
       '2020-01-01'::timestamptz + g * interval '1 second' AS d
FROM generate_series(1, 10000000) g;

-- Same safe columns plus one jsonb column, which needs Postgres code to convert
CREATE TABLE jsonb_t AS
SELECT g::bigint AS id, (g % 1000)::int AS a, g * 1.5::float8 AS b, md5(g::text) AS c,
       '2020-01-01'::timestamptz + g * interval '1 second' AS d,
       jsonb_build_object('k', g, 's', 'abc', 'arr', jsonb_build_array(1, 2, 3)) AS j
FROM generate_series(1, 5000000) g;

-- Same safe columns plus one int[] column (LIST), which needs Postgres code to convert
CREATE TABLE arr_t AS
SELECT g::bigint AS id, (g % 1000)::int AS a, g * 1.5::float8 AS b, md5(g::text) AS c,
       '2020-01-01'::timestamptz + g * interval '1 second' AS d,
       ARRAY[g::int, g::int + 1, g::int + 2] AS arr
FROM generate_series(1, 5000000) g;

-- Large text values stored out of line, so every value needs a TOAST fetch
CREATE TABLE toast_t (id bigint, a int, big text);
ALTER TABLE toast_t ALTER COLUMN big SET STORAGE EXTERNAL;
INSERT INTO toast_t
SELECT g, g % 1000, (SELECT string_agg(md5(g::text || x::text), '') FROM generate_series(1, 128) x)
FROM generate_series(1, 300000) g;

VACUUM ANALYZE;
SELECT relname, pg_size_pretty(pg_total_relation_size(oid)) FROM pg_class
WHERE relname IN ('safe_t', 'jsonb_t', 'arr_t', 'toast_t');
