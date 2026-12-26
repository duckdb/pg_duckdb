-- The "duckdb" prefix is reserved with MarkGUCPrefixReserved(), so settings
-- with that prefix that pg_duckdb does not define are rejected. That function
-- was added in PG15, on PG14 such settings are still accepted as placeholders,
-- so this whole test only applies to newer versions.
SELECT current_setting('server_version_num')::int < 150000 AS pg14 \gset
\if :pg14
\q
\endif
SET duckdb.totally_bogus_setting = 'oops';
SELECT set_config('duckdb.totally_bogus_setting', 'oops', false);
ALTER DATABASE regression SET duckdb.totally_bogus_setting = 'oops';
ALTER ROLE CURRENT_USER SET duckdb.totally_bogus_setting = 'oops';
SHOW duckdb.totally_bogus_setting;

-- A misspelled name of an existing setting is rejected too
SET duckdb.force_exection = on;

-- Existing settings still work
SET duckdb.force_execution = off;
SHOW duckdb.force_execution;
RESET duckdb.force_execution;
SHOW duckdb.force_execution;

-- Other prefixes are not affected
SET duckdb_other.setting = 'ok';
SHOW duckdb_other.setting;
