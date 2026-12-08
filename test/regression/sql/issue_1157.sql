-- Issue #1157: a Postgres error that is raised while DuckDB prepares or
-- executes a query keeps its SQLSTATE, instead of being reported as XX000,
-- and its detail and hint.
CREATE USER sqlstate_user IN ROLE duckdb_group;
CREATE SCHEMA sqlstate_private;
CREATE TABLE sqlstate_private.fixture (id integer);
GRANT SELECT ON sqlstate_private.fixture TO sqlstate_user;

SET ROLE sqlstate_user;
-- Postgres reports a missing schema privilege as 42501
SELECT * FROM sqlstate_private.fixture;
\echo :SQLSTATE
-- And so does DuckDB when it looks up the table while preparing the query
SELECT * FROM duckdb.query($$ SELECT * FROM pgduckdb.sqlstate_private.fixture $$);
\echo :SQLSTATE

-- The same error when DuckDB prepares the query of a cached plan again at
-- execution time. The schema privilege comes from a role membership, because
-- revoking it from the schema would invalidate the cached plan.
RESET ROLE;
CREATE ROLE sqlstate_group;
GRANT USAGE ON SCHEMA sqlstate_private TO sqlstate_group;
GRANT sqlstate_group TO sqlstate_user;
SET ROLE sqlstate_user;
SET plan_cache_mode = force_generic_plan;
PREPARE sqlstate_stmt AS SELECT r['id']::int FROM duckdb.query($$ SELECT * FROM pgduckdb.sqlstate_private.fixture $$) r;
EXECUTE sqlstate_stmt;
RESET ROLE;
REVOKE sqlstate_group FROM sqlstate_user;
SET ROLE sqlstate_user;
EXECUTE sqlstate_stmt;
\echo :SQLSTATE
DEALLOCATE sqlstate_stmt;
RESET plan_cache_mode;
RESET ROLE;

-- A statement timeout while DuckDB executes the query is reported as 57014
SET statement_timeout = '500ms';
SELECT * FROM duckdb.query($$ SELECT sum(a.range + b.range) FROM range(1000000) a, range(1000000) b $$);
\echo :SQLSTATE
RESET statement_timeout;

-- The detail and the hint of a Postgres error are kept as well, here for an
-- error that a row level security policy raises during a Postgres scan
CREATE TABLE sqlstate_rls (id integer);
INSERT INTO sqlstate_rls VALUES (1);
CREATE FUNCTION sqlstate_policy(id integer) RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN
	RAISE EXCEPTION 'policy failed for row %', id
		USING ERRCODE = 'check_violation', DETAIL = E'The "detail"\nhas two lines.', HINT = 'The hint.';
END $$;
ALTER TABLE sqlstate_rls ENABLE ROW LEVEL SECURITY;
CREATE POLICY sqlstate_rls_policy ON sqlstate_rls FOR SELECT USING (sqlstate_policy(id));
GRANT SELECT ON sqlstate_rls TO sqlstate_user;
SET ROLE sqlstate_user;
-- Without parallel workers, so that the error is always raised at the same place
SET duckdb.max_workers_per_postgres_scan = 0;
SELECT * FROM sqlstate_rls;
\echo :SQLSTATE
RESET duckdb.max_workers_per_postgres_scan;
RESET ROLE;
DROP TABLE sqlstate_rls;
DROP FUNCTION sqlstate_policy;

-- Errors of DuckDB itself are still reported as XX000
SELECT * FROM duckdb.query($$ SELECT error('boom') $$);
\echo :SQLSTATE

DROP SCHEMA sqlstate_private CASCADE;
DROP ROLE sqlstate_user, sqlstate_group;
