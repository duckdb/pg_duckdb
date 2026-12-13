-- The C functions of the library can be called in a database that does not
-- have the extension, when functions are created for them by hand. They used
-- to check the duckdb.postgres_role, which is only known when the extension
-- is installed, and failed an assertion (#1180).
DROP EXTENSION pg_duckdb CASCADE;

-- The reproducer of the issue
CREATE SCHEMA duckdb;
CREATE PROCEDURE duckdb.recycle_ddb()
    LANGUAGE c AS 'pg_duckdb', 'pgduckdb_recycle_ddb';
CALL duckdb.recycle_ddb();
DROP SCHEMA duckdb CASCADE;

-- The same without a schema with the name of the extension schema, and for
-- the other functions that use DuckDB
CREATE SCHEMA without_extension;
CREATE PROCEDURE without_extension.recycle_ddb()
    LANGUAGE c AS 'pg_duckdb', 'pgduckdb_recycle_ddb';
CREATE FUNCTION without_extension.raw_query(text) RETURNS void
    LANGUAGE c AS 'pg_duckdb', 'pgduckdb_raw_query';
CREATE FUNCTION without_extension.install_extension(text, text) RETURNS void
    LANGUAGE c AS 'pg_duckdb', 'install_extension';
CREATE FUNCTION without_extension.load_extension(text) RETURNS void
    LANGUAGE c AS 'pg_duckdb', 'duckdb_load_extension';
CREATE PROCEDURE without_extension.force_motherduck_sync(bool)
    LANGUAGE c AS 'pg_duckdb', 'force_motherduck_sync';
CALL without_extension.recycle_ddb();
SELECT without_extension.raw_query('SELECT 1');
SELECT without_extension.install_extension('json', 'core');
SELECT without_extension.load_extension('json');
CALL without_extension.force_motherduck_sync(false);

-- Users other than superusers get the same error, instead of the one about
-- the role
CREATE ROLE without_extension_user;
GRANT USAGE ON SCHEMA without_extension TO without_extension_user;
SET ROLE without_extension_user;
SELECT without_extension.raw_query('SELECT 1');
RESET ROLE;

-- Creating the schema invalidates the metadata cache of pg_duckdb after the
-- hooks of the statement filled it
CREATE FUNCTION without_extension.create_duckdb_schema() RETURNS text LANGUAGE plpgsql AS $$
BEGIN
    EXECUTE 'CREATE SCHEMA duckdb';
    RETURN 'created';
END
$$;
SELECT without_extension.create_duckdb_schema(), without_extension.raw_query('SELECT 1');
-- The statement failed, so the schema is not there
SELECT count(*) FROM pg_namespace WHERE nspname = 'duckdb';

-- The functions work once the extension is installed
CREATE EXTENSION pg_duckdb;
CALL without_extension.recycle_ddb();
SELECT without_extension.raw_query('SELECT 42 AS answer');
CALL duckdb.recycle_ddb();
SELECT * FROM duckdb.query($$ SELECT 42 AS answer $$);

-- And fail again without it
DROP EXTENSION pg_duckdb CASCADE;
SELECT without_extension.raw_query('SELECT 1');
CALL without_extension.recycle_ddb();

DROP SCHEMA without_extension CASCADE;
DROP ROLE without_extension_user;
CREATE EXTENSION pg_duckdb;
SELECT * FROM duckdb.query($$ SELECT 42 AS answer $$);
