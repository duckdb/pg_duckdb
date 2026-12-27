-- Postgres writes the bytes of a BYTEA constant as one hexadecimal number, DuckDB
-- needs an escape sequence for every byte.
CREATE TABLE bytea_constants (id int, b bytea);
INSERT INTO bytea_constants VALUES (1, '\x01ff'), (2, 'abc'), (3, ''), (4, NULL), (5, '\x00275c22');
SET duckdb.force_execution = true;

SELECT id, '\x01ff'::bytea AS hex, 'abc'::bytea AS text, ''::bytea AS empty, NULL::bytea AS is_null FROM bytea_constants WHERE id = 1;
-- A zero byte, a single quote, a backslash and a double quote
SELECT id, '\x00275c22'::bytea AS special FROM bytea_constants WHERE id = 1;
-- The output format of Postgres makes no difference
SET bytea_output = 'escape';
SELECT id, '\x01ff'::bytea AS escaped FROM bytea_constants WHERE id = 1;
RESET bytea_output;

-- Filters
SELECT id, b FROM bytea_constants WHERE b = '\x01ff';
SELECT id, b FROM bytea_constants WHERE b = '';
SELECT id, b FROM bytea_constants WHERE b IN ('\x00275c22', 'abc') ORDER BY id;
SELECT id, b FROM bytea_constants WHERE b > '\x00ff' AND b < '\x61626364' ORDER BY id;
SELECT id, b FROM bytea_constants WHERE b BETWEEN '\x01' AND '\xff' ORDER BY id;
-- DuckDB pushes the bounds of the join keys down to the Postgres scan
SELECT a.id, a.b FROM bytea_constants a JOIN bytea_constants b ON a.b = b.b WHERE b.id IN (1, 2) ORDER BY a.id;

-- Arrays
SELECT * FROM (SELECT '{"\\x01ff",NULL,"","\\x00275c22"}'::bytea[], '{{"\\x00"},{"\\xff"}}'::bytea[]) s(v, nested);
SELECT id, b FROM bytea_constants WHERE b = ANY ('{"\\x01ff",""}') ORDER BY id;

-- DuckDB tables
CREATE TEMP TABLE bytea_constants_duckdb (id int, b bytea DEFAULT '\xfe01') USING duckdb;
INSERT INTO bytea_constants_duckdb VALUES (1, '\x01ff');
INSERT INTO bytea_constants_duckdb (id) VALUES (2);
SELECT * FROM bytea_constants_duckdb ORDER BY id;

DROP TABLE bytea_constants_duckdb;
DROP TABLE bytea_constants;
