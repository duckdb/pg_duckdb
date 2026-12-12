-- parquet
CREATE FOREIGN TABLE external_parquet ()
  SERVER duckdb
  OPTIONS (
    location '../../data/iris.parquet',
    format   'parquet',
    options  '{"filename": true, "file_row_number": true}'
  );

SELECT "sepal.length", "file_row_number", "filename" FROM external_parquet ORDER BY "sepal.length", "file_row_number" LIMIT 5;
SELECT count(*) FROM external_parquet;

ALTER TABLE external_parquet RENAME TO external_parquet_renamed;
SELECT count(*) FROM external_parquet_renamed;

ALTER FOREIGN TABLE external_parquet_renamed RENAME TO external_parquet_renamed_1;
SELECT count(*) FROM external_parquet_renamed_1;

CREATE SCHEMA external_parquet_schema;
SET search_path to external_parquet_schema;
CREATE FOREIGN TABLE external_parquet ()
  SERVER duckdb
  OPTIONS (
    location '../../data/iris.parquet'
  );
SELECT count(*) FROM external_parquet;
DROP FOREIGN TABLE external_parquet;
RESET search_path;

-- CSV
CREATE FOREIGN TABLE external_csv ()
  SERVER duckdb
  OPTIONS (
    location '../../data/iris.csv',
    format   'csv',
    options  '{"header": true}'
  );

SELECT count(*) FROM external_csv;
SELECT min("sepal.length"), max("sepal.length") FROM external_csv;

-- JSON
CREATE FOREIGN TABLE external_json ()
  SERVER duckdb
  OPTIONS (
    location '../../data/table.json',
    format   'json'
  );

SELECT count(*) FROM external_json;
SELECT sum(a), min(b), max(c) FROM external_json;

-- CTAS from foreign table
CREATE TABLE json_tbl AS SELECT * FROM external_json;
SELECT count(*) FROM json_tbl;
SELECT sum(a), min(b), max(c) FROM json_tbl;

DROP FOREIGN TABLE external_parquet_renamed_1;
DROP FOREIGN TABLE external_csv;
DROP FOREIGN TABLE external_json;
DROP TABLE json_tbl;

-- Foreign tables are not created in DuckDB. A query reads them by calling the
-- reader function directly, so there is nothing in DuckDB that can get out of
-- sync with the Postgres catalog.
CREATE TABLE pg_varieties (variety text, code int);
INSERT INTO pg_varieties VALUES ('Setosa', 1), ('Versicolor', 2), ('Virginica', 3);
CREATE FOREIGN TABLE ft_inline ()
  SERVER duckdb
  OPTIONS (
    location '../../data/iris.parquet'
  );

-- A rolled back transaction does not break the queries after it
\c
BEGIN;
SELECT count(*) FROM ft_inline;
ROLLBACK;
SELECT count(*) FROM ft_inline;

-- Neither does a failed query
\c
SELECT variety::int FROM ft_inline LIMIT 1;
SELECT count(*) FROM ft_inline;

-- DuckDB CTAS and materialized views in a session that did not use the table yet
\c
CREATE TEMP TABLE ft_inline_ddb USING duckdb AS SELECT * FROM ft_inline;
SELECT count(*) FROM ft_inline_ddb;
DROP TABLE ft_inline_ddb;
\c
CREATE MATERIALIZED VIEW ft_inline_mv AS SELECT variety, count(*) AS cnt FROM ft_inline GROUP BY variety;
SELECT * FROM ft_inline_mv ORDER BY variety;
REFRESH MATERIALIZED VIEW ft_inline_mv;
DROP MATERIALIZED VIEW ft_inline_mv;

-- Prepared statements keep working when the DuckDB instance is replaced
PREPARE ft_inline_count AS SELECT count(*) FROM ft_inline;
EXECUTE ft_inline_count;
CALL duckdb.recycle_ddb();
EXECUTE ft_inline_count;
DEALLOCATE ft_inline_count;

-- Column references qualified with the table name or an alias, joins and subqueries
SELECT ft_inline.variety, count(*) FROM ft_inline GROUP BY ft_inline.variety ORDER BY 1;
SELECT a.variety, count(*)
FROM ft_inline a JOIN ft_inline b ON a.variety = b.variety AND a."sepal.length" > 7.5
GROUP BY a.variety ORDER BY 1;
SELECT count(*) FROM ft_inline, ft_inline AS other
WHERE ft_inline.variety = other.variety AND ft_inline."sepal.length" > 7.5;
SELECT count(*) FROM ft_inline WHERE "sepal.length" > (SELECT avg("sepal.length") FROM ft_inline);
WITH setosa AS (SELECT * FROM ft_inline WHERE variety = 'Setosa')
SELECT count(*) FROM setosa WHERE EXISTS (SELECT 1 FROM ft_inline f WHERE f.variety = setosa.variety);
SELECT pg_varieties.code, count(*)
FROM ft_inline JOIN pg_varieties ON pg_varieties.variety = ft_inline.variety
GROUP BY pg_varieties.code ORDER BY 1;
CREATE VIEW ft_inline_view AS SELECT variety, count(*) AS cnt FROM ft_inline GROUP BY variety;
SELECT * FROM ft_inline_view ORDER BY variety;

-- Renaming, moving and changing the owner are plain catalog changes
ALTER FOREIGN TABLE ft_inline RENAME TO ft_inline_renamed;
\c
SELECT count(*) FROM ft_inline_renamed;
SELECT * FROM ft_inline_view ORDER BY variety;
CREATE SCHEMA ft_inline_schema;
ALTER FOREIGN TABLE ft_inline_renamed SET SCHEMA ft_inline_schema;
SELECT count(*) FROM ft_inline_schema.ft_inline_renamed;
CREATE ROLE ft_inline_owner;
ALTER FOREIGN TABLE ft_inline_schema.ft_inline_renamed OWNER TO ft_inline_owner;
ALTER FOREIGN TABLE ft_inline_schema.ft_inline_renamed OWNER TO CURRENT_USER;
DROP ROLE ft_inline_owner;
ALTER FOREIGN TABLE ft_inline_schema.ft_inline_renamed SET SCHEMA public;
ALTER TABLE ft_inline_renamed RENAME TO ft_inline;

-- The public and main schemas of Postgres do not share their foreign tables
CREATE SCHEMA main;
CREATE FOREIGN TABLE main.ft_inline ()
  SERVER duckdb
  OPTIONS (
    location '../../data/table.json',
    format   'json'
  );
SELECT (SELECT count(*) FROM public.ft_inline) AS public_count, (SELECT count(*) FROM main.ft_inline) AS main_count;
DROP SCHEMA main CASCADE;

-- Changing the options takes effect for the next query
ALTER FOREIGN TABLE ft_inline OPTIONS (
  SET location '../../data/iris.csv',
  ADD format   'csv',
  SET reader   'read_csv',
  ADD options  '{"header": true}'
);
SELECT ftoptions FROM pg_foreign_table WHERE ftrelid = 'ft_inline'::regclass;
\c
SELECT count(*), min("sepal.length"), max("sepal.length") FROM ft_inline;
SELECT * FROM ft_inline_view ORDER BY variety;

-- Invalid options are rejected
ALTER FOREIGN TABLE ft_inline OPTIONS (SET format 'parquet');
ALTER FOREIGN TABLE ft_inline OPTIONS (SET reader 'read_text');
ALTER FOREIGN TABLE ft_inline OPTIONS (SET reader 'range(3); SELECT');
ALTER FOREIGN TABLE ft_inline OPTIONS (SET format 'xml');
ALTER FOREIGN TABLE ft_inline OPTIONS (DROP location);
ALTER FOREIGN TABLE ft_inline OPTIONS (SET options '[1, 2]');
ALTER FOREIGN TABLE ft_inline OPTIONS (ADD unknown 'value');

-- The names in "options" are the names of the parameters of the DuckDB
-- function. They are not values, so only plain identifiers are accepted, to
-- keep them from changing the query that reads the table.
CREATE FOREIGN TABLE ft_injection (variety text)
  SERVER duckdb
  OPTIONS (
    location '../../data/iris.parquet',
    options  '{"binary_as_string = false) UNION ALL SELECT version() --": 1}'
  );
ALTER FOREIGN TABLE ft_inline OPTIONS (SET options '{"header\" = true) --": 1}');
ALTER FOREIGN TABLE ft_inline OPTIONS (SET options '{"": 1}');
ALTER FOREIGN TABLE ft_inline OPTIONS (SET options '"header"');

-- Arrays and objects in "options" are passed as DuckDB lists and structs, and
-- the fields of a struct keep the order in which they are written
CREATE FOREIGN TABLE ft_nested_options ()
  SERVER duckdb
  OPTIONS (
    location '../../data/iris.csv',
    format   'csv',
    options  '{"header": false, "skip": 1, "nullstr": ["", "NA"], "quote": "\"", "escape": "\\",
               "columns": {"sepal_length": "DOUBLE", "sepal_width": "DOUBLE", "petal_length": "DOUBLE",
                           "petal_width": "DOUBLE", "kind": "VARCHAR"}}'
  );
SELECT attname, format_type(atttypid, atttypmod) FROM pg_attribute
WHERE attrelid = 'ft_nested_options'::regclass AND attnum > 0 ORDER BY attnum;
SELECT kind, count(*), max(sepal_length) FROM ft_nested_options GROUP BY kind ORDER BY kind;
DROP FOREIGN TABLE ft_nested_options;

-- Without a format the reader follows from the file extension of the location
CREATE FOREIGN TABLE ft_extension () SERVER duckdb OPTIONS (location '../../data/iris.csv');
SELECT ftoptions FROM pg_foreign_table WHERE ftrelid = 'ft_extension'::regclass;
SELECT count(*), max("sepal.length") FROM ft_extension;
-- Also when the reader that was stored for the table is dropped
ALTER FOREIGN TABLE ft_extension OPTIONS (SET location '../../data/iris.parquet', DROP reader);
SELECT ftoptions FROM pg_foreign_table WHERE ftrelid = 'ft_extension'::regclass;
SELECT count(*), max("sepal.length") FROM ft_extension;
ALTER FOREIGN TABLE ft_extension OPTIONS (SET location '../../data/iris');
DROP FOREIGN TABLE ft_extension;
CREATE FOREIGN TABLE ft_extension () SERVER duckdb OPTIONS (location '../../data/*');
CREATE FOREIGN TABLE ft_extension () SERVER duckdb OPTIONS (location '../../data/missing.JSON.gz');

-- pg_dump writes the options as they are stored, so with the reader
CREATE FOREIGN TABLE ft_dumped ("sepal.length" double precision, variety text)
  SERVER duckdb
  OPTIONS (
    location '../../data/iris.csv',
    reader   'read_csv',
    format   'csv',
    options  '{"header": true}'
  );
SELECT ftoptions FROM pg_foreign_table WHERE ftrelid = 'ft_dumped'::regclass;
SELECT count(*), max("sepal.length") FROM ft_dumped;
DROP FOREIGN TABLE ft_dumped;
CREATE FOREIGN TABLE ft_dumped ()
  SERVER duckdb
  OPTIONS (
    location '../../data/table.json',
    reader   'read_json'
  );
SELECT ftoptions FROM pg_foreign_table WHERE ftrelid = 'ft_dumped'::regclass;
SELECT count(*) FROM ft_dumped;
DROP FOREIGN TABLE ft_dumped;
CREATE FOREIGN TABLE ft_dumped () SERVER duckdb OPTIONS (location '../../data/iris.csv', reader 'read_csv', format 'json');
CREATE FOREIGN TABLE ft_dumped () SERVER duckdb OPTIONS (location '../../data/iris.csv', reader 'read_text');
CREATE FOREIGN TABLE ft_dumped () SERVER duckdb OPTIONS (location '../../data/iris.csv', reader 'read_csv', reader 'read_csv');
CREATE FOREIGN TABLE ft_dumped () SERVER duckdb OPTIONS (format 'csv');

-- A DuckDB foreign table is recognized by the type of its server, so the
-- server can have any name
ALTER SERVER duckdb RENAME TO duckdb_renamed;
SELECT count(*) FROM ft_inline;
ALTER SERVER duckdb_renamed RENAME TO duckdb;
CREATE SERVER ft_server TYPE 'foreign_table' FOREIGN DATA WRAPPER duckdb;
CREATE FOREIGN TABLE ft_other_server () SERVER ft_server OPTIONS (location '../../data/iris.parquet');
SELECT count(*) FROM ft_other_server;
ALTER SERVER ft_server OPTIONS (ADD region 'us-east-1');
CREATE USER MAPPING FOR CURRENT_USER SERVER ft_server;
DROP SERVER ft_server CASCADE;
CREATE SERVER ft_server TYPE 'foreign_table' FOREIGN DATA WRAPPER duckdb OPTIONS (region 'us-east-1');
-- The servers that hold the secrets of DuckDB are not for foreign tables
CREATE SERVER ft_secret_server TYPE 'r2' FOREIGN DATA WRAPPER duckdb;
CREATE FOREIGN TABLE ft_other_server () SERVER ft_secret_server OPTIONS (location '../../data/iris.parquet');
DROP SERVER ft_secret_server;
CREATE FOREIGN TABLE ft_other_server () SERVER ft_no_server OPTIONS (location '../../data/iris.parquet');

-- A foreign table has its own list of columns, which can be a part of the
-- columns of the file and in another order. Column aliases are assigned by
-- position in that list.
CREATE FOREIGN TABLE ft_columns (variety text, "petal.length" float8, "sepal.length" float8)
  SERVER duckdb
  OPTIONS (
    location '../../data/iris.parquet'
  );
SELECT * FROM ft_columns ORDER BY 3, 2, 1 LIMIT 2;
SELECT kind, sepal FROM ft_columns AS t(kind, petal, sepal) ORDER BY sepal DESC, kind LIMIT 2;
SELECT t.kind, count(*) FROM ft_columns AS t(kind) WHERE t.kind <> 'Setosa' GROUP BY t.kind ORDER BY t.kind;
ALTER FOREIGN TABLE ft_columns DROP COLUMN "petal.length";
SELECT kind, sepal FROM ft_columns AS t(kind, sepal) ORDER BY sepal DESC, kind LIMIT 2;
SELECT count(*) FROM ONLY ft_columns;
DROP FOREIGN TABLE ft_columns;
-- All columns of the foreign table have to be in the file
CREATE FOREIGN TABLE ft_columns (variety text, missing int)
  SERVER duckdb
  OPTIONS (
    location '../../data/iris.parquet'
  );
SELECT variety FROM ft_columns LIMIT 1;
DROP FOREIGN TABLE ft_columns;

-- The privileges of a foreign table are checked like those of any other table
CREATE ROLE ft_reader IN ROLE duckdb_group, pg_read_server_files, pg_write_server_files;
CREATE ROLE ft_view_owner IN ROLE duckdb_group, pg_read_server_files, pg_write_server_files;
SET ROLE ft_reader;
SELECT count(*) FROM ft_inline;
SELECT count(*) FROM pg_varieties WHERE variety IN (SELECT variety FROM ft_inline);
RESET ROLE;
GRANT SELECT ON pg_varieties TO ft_reader;
GRANT SELECT (variety) ON ft_inline TO ft_reader;
SET ROLE ft_reader;
SELECT count(*) FROM ft_inline;
SELECT count(*) FROM pg_varieties WHERE variety IN (SELECT variety FROM ft_inline);
SELECT variety, count(*) FROM ft_inline GROUP BY variety ORDER BY variety;
SELECT max("sepal.length") FROM ft_inline;
SELECT * FROM ft_inline LIMIT 1;
RESET ROLE;
-- A table that is read through a view is checked for the owner of the view
GRANT SELECT ON ft_inline_view TO ft_reader;
SET ROLE ft_reader;
SELECT * FROM ft_inline_view ORDER BY variety;
RESET ROLE;
ALTER VIEW ft_inline_view OWNER TO ft_view_owner;
SET ROLE ft_reader;
SELECT * FROM ft_inline_view ORDER BY variety;
RESET ROLE;
GRANT SELECT ON ft_inline TO ft_view_owner;
SET ROLE ft_reader;
SELECT * FROM ft_inline_view ORDER BY variety;
RESET ROLE;
-- A prepared statement is checked for the role that executes it
PREPARE ft_privileges AS SELECT max("sepal.length") FROM ft_inline;
EXECUTE ft_privileges;
SET ROLE ft_reader;
EXECUTE ft_privileges;
RESET ROLE;
EXECUTE ft_privileges;
DEALLOCATE ft_privileges;
ALTER VIEW ft_inline_view OWNER TO CURRENT_USER;
REVOKE ALL ON ft_inline, ft_inline_view, pg_varieties FROM ft_reader, ft_view_owner;
DROP ROLE ft_reader, ft_view_owner;

-- The location is not read for a role that is not allowed to create the table
CREATE ROLE ft_creator IN ROLE duckdb_group, pg_read_server_files, pg_write_server_files;
CREATE SCHEMA ft_private;
SET ROLE ft_creator;
CREATE FOREIGN TABLE ft_private.ft_created () SERVER duckdb OPTIONS (location '../../data/missing.parquet');
RESET ROLE;
GRANT ALL ON SCHEMA ft_private TO ft_creator;
REVOKE USAGE ON FOREIGN SERVER duckdb FROM PUBLIC;
SET ROLE ft_creator;
CREATE FOREIGN TABLE ft_private.ft_created () SERVER duckdb OPTIONS (location '../../data/missing.parquet');
RESET ROLE;
GRANT USAGE ON FOREIGN SERVER duckdb TO PUBLIC;
SET ROLE ft_creator;
CREATE FOREIGN TABLE ft_private.ft_created () SERVER duckdb OPTIONS (location '../../data/iris.parquet');
SELECT count(*) FROM ft_private.ft_created;
RESET ROLE;
DROP SCHEMA ft_private CASCADE;
DROP ROLE ft_creator;

-- Of the definition of a foreign table only the parts that are used to read
-- it can be changed
ALTER FOREIGN TABLE ft_inline RENAME COLUMN variety TO kind;
ALTER TABLE ft_inline RENAME COLUMN variety TO kind;
ALTER FOREIGN TABLE ft_inline ADD COLUMN extra int;
ALTER FOREIGN TABLE ft_inline ALTER COLUMN variety TYPE varchar(10);
ALTER FOREIGN TABLE ft_inline ALTER COLUMN variety SET NOT NULL;
ALTER FOREIGN TABLE ft_inline ALTER COLUMN variety OPTIONS (ADD column_name 'kind');
ALTER FOREIGN TABLE ft_inline ADD CONSTRAINT ft_check CHECK (variety <> '');
ALTER FOREIGN TABLE ft_inline OPTIONS (SET location '../../data/iris.parquet'), ADD COLUMN extra int;
CREATE FOREIGN TABLE ft_column_options (variety text OPTIONS (column_name 'kind'))
  SERVER duckdb
  OPTIONS (
    location '../../data/iris.parquet'
  );
CREATE FOREIGN TABLE ft_column_options (variety text NOT NULL DEFAULT 'Setosa')
  SERVER duckdb
  OPTIONS (
    location '../../data/iris.parquet'
  );
-- It cannot be read through another table either, Postgres would do that
CREATE TABLE ft_parent (variety text) PARTITION BY LIST (variety);
ALTER TABLE ft_parent ATTACH PARTITION ft_inline FOR VALUES IN ('Setosa');
DROP TABLE ft_parent;
CREATE TABLE ft_parent (variety text);
ALTER FOREIGN TABLE ft_inline INHERIT ft_parent;
ALTER TABLE ft_parent INHERIT ft_inline;
DROP TABLE ft_parent;
CREATE TABLE ft_child () INHERITS (ft_inline);
SELECT ftoptions FROM pg_foreign_table WHERE ftrelid = 'ft_inline'::regclass;

-- A Postgres table can be filled from a foreign table
CREATE TABLE ft_inserted (variety text, cnt bigint);
INSERT INTO ft_inserted SELECT variety, count(*) FROM ft_inline GROUP BY variety;
INSERT INTO ft_inserted SELECT variety, 0 FROM pg_varieties
WHERE variety NOT IN (SELECT variety FROM ft_inline WHERE variety <> 'Setosa');
WITH lengths AS (SELECT variety, max("sepal.length") AS len FROM ft_inline GROUP BY variety)
INSERT INTO ft_inserted SELECT variety, len::bigint FROM lengths WHERE variety = 'Virginica';
SELECT * FROM ft_inserted ORDER BY variety, cnt;
DROP TABLE ft_inserted;

-- COPY of a foreign table copies the result of a query on it, to the client
-- with Postgres and to a file with DuckDB
CREATE FOREIGN TABLE ft_copied () SERVER duckdb OPTIONS (location '../../data/uppercase.parquet');
COPY ft_copied TO STDOUT;
COPY ft_copied (lower, "UPPER") TO STDOUT (FORMAT csv, HEADER);
\set pwd `pwd`
\set ft_copied_path '\'' :pwd '/tmp_check/ft_copied.parquet'  '\''
COPY ft_copied (lower, "UPPER") TO :ft_copied_path;
SELECT * FROM read_parquet(:ft_copied_path);

-- The rows of a foreign table cannot be locked
SELECT * FROM ft_copied FOR UPDATE;
SELECT * FROM pg_varieties WHERE code IN (SELECT lower FROM ft_copied FOR SHARE);
DROP FOREIGN TABLE ft_copied;

-- Foreign tables are read-only
INSERT INTO ft_inline VALUES (1, 2, 3, 4, 'x');
UPDATE ft_inline SET variety = 'x';
DELETE FROM ft_inline;
TRUNCATE ft_inline;
ANALYZE ft_inline;
IMPORT FOREIGN SCHEMA ft_schema FROM SERVER duckdb INTO public;

-- Nothing was created for the foreign tables in DuckDB
SELECT * FROM duckdb.query($$ SELECT count(*) AS duckdb_views FROM duckdb_views() WHERE NOT internal $$);

DROP VIEW ft_inline_view;
DROP FOREIGN TABLE ft_inline;
DROP TABLE pg_varieties;
