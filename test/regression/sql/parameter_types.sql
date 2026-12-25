-- DuckDB can't derive the type of these parameters from the query. It needs to
-- know them to plan the query, so we have to tell it. The queries on a DuckDB
-- table can't fall back to Postgres.
CREATE TABLE heap_params(id int, t text);
INSERT INTO heap_params VALUES (1, 'a'), (2, 'b'), (3, 'c');
CREATE TEMP TABLE duck_params USING duckdb AS SELECT * FROM heap_params;
SET duckdb.force_execution = true;

SET plan_cache_mode = 'force_generic_plan';
PREPARE duck_in(int, int) AS SELECT id FROM duck_params WHERE id IN ($1, $2) ORDER BY id;
EXECUTE duck_in(1, 3);
PREPARE duck_any(int[]) AS SELECT id FROM duck_params WHERE id = ANY($1) ORDER BY id;
EXECUTE duck_any('{2,3,9}');
EXECUTE duck_any('{}');
EXECUTE duck_any('{1,NULL}');
EXECUTE duck_any(NULL);
PREPARE duck_all(text[]) AS SELECT t FROM duck_params WHERE t <> ALL($1) ORDER BY t;
EXECUTE duck_all('{a,b}');
-- The operator is kept, this is not the same as IN
PREPARE duck_lt_any(int, int) AS SELECT id FROM duck_params WHERE id < ANY(ARRAY[$1, $2]) ORDER BY id;
EXECUTE duck_lt_any(2, 2);
PREPARE duck_select(text, int, date) AS SELECT $1 AS label, $2 + id AS sum, $3 AS d FROM duck_params ORDER BY id;
EXECUTE duck_select('x', 10, '2024-02-03');
PREPARE duck_limit(bigint, bigint) AS SELECT id FROM duck_params ORDER BY id LIMIT $1 OFFSET $2;
EXECUTE duck_limit(1, 1);

-- Same for a Postgres table and with a custom plan. There's no warning about a
-- fallback to Postgres.
SET plan_cache_mode = 'force_custom_plan';
EXECUTE duck_in(1, 3);
EXECUTE duck_any('{2,3,9}');
EXECUTE duck_select('x', 10, '2024-02-03');
PREPARE heap_in(int, int) AS SELECT id FROM heap_params WHERE id IN ($1, $2) ORDER BY id;
EXECUTE heap_in(1, 3);
PREPARE heap_any(int[]) AS SELECT id FROM heap_params WHERE id = ANY($1) ORDER BY id;
EXECUTE heap_any('{2,3,9}');

-- All types that have a known DuckDB type
PREPARE all_types(bool, int2, int8, float4, float8, varchar, bpchar, json, timestamp, timestamptz, interval, varbit,
                  time, timetz, uuid) AS
    SELECT $1 AS bool, $2 AS int2, $3 AS int8, $4 AS float4, $5 AS float8, $6 AS varchar, $7 AS bpchar, $8 AS json,
           $9 AS ts, $10 AS tstz, $11 AS interval, $12 AS varbit, $13 AS time, $14 AS timetz, $15 AS uuid
    FROM duck_params WHERE id = 1;
\x on
EXECUTE all_types(true, 1, 2, 1.5, 2.5, 'v', 'b', '{"a": 1}', '2024-01-02 03:04:05', '2024-01-02 03:04:05+00',
                  '1 day', '101', '01:02:03', '01:02:03+02', '12345678-1234-5678-1234-567812345678');
\x off

-- Arrays
PREPARE array_types(bool[], date[], timestamptz[], uuid[], text[]) AS
    SELECT $1 AS bools, $2 AS dates, $3 AS tstzs, $4 AS uuids, $5 AS texts FROM duck_params WHERE id = 1;
EXECUTE array_types('{t,f}', '{2024-01-02,NULL}', '{2024-01-02 03:04:05+00}', '{12345678-1234-5678-1234-567812345678}',
                    '{"a b","c,d"}');
-- The query is planned for an array with one dimension
PREPARE array_2d(int[]) AS SELECT count(*) FROM duck_params WHERE id = ANY($1);
EXECUTE array_2d('{{1,2},{3,4}}');

-- The type of a NUMERIC parameter depends on its value, so it's not cast: that
-- would round the value
PREPARE numeric_param(numeric) AS SELECT id FROM duck_params WHERE id < $1 ORDER BY id;
EXECUTE numeric_param(1.00004);

DEALLOCATE ALL;
RESET plan_cache_mode;
DROP TABLE heap_params, duck_params;
