-- When the initialization of the DuckDB instance of the backend fails halfway,
-- the instance must not stay around. Later queries of the session would use it
-- as it is, without the settings that were not applied before the failure:
-- here the pgduckdb catalog would be missing and external access would still
-- be allowed.
SET duckdb.enable_external_access = false;
SET duckdb.default_collation = 'no_such_collation';

-- Fails while the instance is configured. The message lists similar
-- collations, so only show the SQLSTATE.
\set VERBOSITY sqlstate
SELECT * FROM duckdb.query($$ SELECT 1 $$);
\set VERBOSITY default

-- DuckDB is not initialized, so the next query initializes it completely
RESET duckdb.default_collation;
SELECT * FROM duckdb.query($$
    SELECT current_setting('enable_external_access') AS external_access,
           (SELECT count(*) FROM duckdb_databases() WHERE database_name = 'pgduckdb') AS pgduckdb_catalogs
$$);
