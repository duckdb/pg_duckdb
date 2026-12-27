-- Array constants in queries that DuckDB executes (#1040). Postgres writes them
-- as '{1,2}', DuckDB only reads lists that are written as [1, 2].
CREATE TABLE array_constants (id int, t text, n numeric(20, 8), d date, a int[], ta text[]);
INSERT INTO array_constants VALUES
    (1, 'a', 1.23456789, '2024-01-01', '{1,2,3}', '{a,b}'),
    (2, 'NULL', 5, '2024-05-05', '{4,NULL}', '{NULL}'),
    (3, 'q"x', -7.5, NULL, '{}', NULL);
SET duckdb.force_execution = true;

-- Next to columns of a table, and in filters
SELECT id, '{1,2,3}'::int[] AS ints, ('{7,8,9}'::int[])[2] AS second FROM array_constants ORDER BY id;
SELECT id, coalesce(ta, '{x,y}') AS texts FROM array_constants ORDER BY id;
SELECT id FROM array_constants WHERE a = '{1,2,3}' ORDER BY id;
SELECT id FROM array_constants WHERE id = ANY ('{1,3}') ORDER BY id;
SELECT id FROM array_constants WHERE id <> ALL ('{1,3}') ORDER BY id;
SELECT id FROM array_constants WHERE id <> ALL ('{1,NULL}') ORDER BY id;
SELECT id FROM array_constants WHERE id = ANY ('{}') ORDER BY id;
SELECT id FROM array_constants WHERE t = ANY ('{a,"NULL"}') ORDER BY id;
SELECT id FROM array_constants WHERE d = ANY ('{2024-01-01,2024-01-02}') ORDER BY id;
SELECT id FROM array_constants WHERE ta && '{b,c}' ORDER BY id;

-- Types whose elements need quotes, escapes or a typmod
SELECT * FROM (SELECT E'{a,"b c","d,e",f\'g,NULL,"NULL","","q\\"x","b\\\\\\\\s","[1]"}'::text[]) s(v);
SELECT * FROM (SELECT '{abcdef,gh}'::varchar(3)[]) s(v);
SELECT * FROM (SELECT '{-1,-2147483648}'::int[], '{1.5,NaN,-Infinity}'::float8[]) s(i, f);
SELECT * FROM (SELECT '{2024-01-01,infinity}'::date[], '{"2024-01-01 10:00:00.123456"}'::timestamp[]) s(d, ts);
SELECT * FROM (SELECT '{"1 day 02:00:00"}'::interval[], '{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}'::uuid[]) s(i, u);
SELECT * FROM (SELECT '{"{\"a\":[1]}"}'::json[]) s(v);
SELECT * FROM (SELECT '{{a,NULL},{"c,d",e}}'::text[], '{NULL}'::int[]) s(nested, only_null);

-- NUMERIC without a precision must not be rounded to three decimals
SELECT * FROM (SELECT '{1.23456789,2,NULL}'::numeric[]) s(v);
SELECT * FROM (SELECT '{-0.0000001,123456789012345678}'::numeric[]) s(v);
SELECT * FROM (SELECT '{100000000000000000000}'::numeric[]) s(v);
SELECT * FROM (SELECT '{{1.23456,2},{NULL,-4}}'::numeric[]) s(v);
SELECT * FROM (SELECT '{1.555,2}'::numeric(5, 2)[]) s(v);
SELECT * FROM (SELECT '{}'::numeric[], '{NULL}'::numeric[]) s(empty, only_null);
SELECT id FROM array_constants WHERE n = ANY ('{1.23456789,5}') ORDER BY id;
SELECT id FROM array_constants WHERE n > ALL ('{1.2345,-1}') ORDER BY id;
-- More than 38 digits only fit in a DOUBLE, like for a single constant
SELECT * FROM (SELECT '{12345678901234567890123456789012345678901,1}'::numeric[]) s(v);
-- DuckDB has no NUMERIC for these
SELECT * FROM (SELECT '{1.5,NaN}'::numeric[]) s(v);
SELECT * FROM (SELECT '{NaN,1.5}'::numeric[]) s(v);

-- DuckDB tables
CREATE TEMP TABLE array_constants_duckdb (id int, a int[] DEFAULT '{1,2}', ta text[]) USING duckdb;
INSERT INTO array_constants_duckdb VALUES (1, '{3,NULL}', '{"x,y",z}');
INSERT INTO array_constants_duckdb (id) VALUES (2);
SELECT * FROM array_constants_duckdb ORDER BY id;
SELECT id FROM array_constants_duckdb WHERE ta = '{"x,y",z}';

DROP TABLE array_constants_duckdb;
DROP TABLE array_constants;
