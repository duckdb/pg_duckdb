-- Foreign server that DuckDB foreign tables are attached to:
--   CREATE FOREIGN TABLE ... SERVER duckdb OPTIONS (location '...', format '...')
CREATE SERVER duckdb
TYPE 'foreign_table'
FOREIGN DATA WRAPPER duckdb;

GRANT USAGE ON FOREIGN SERVER duckdb TO public;

-- ALTER FOREIGN TABLE on DuckDB foreign tables must be forwarded to DuckDB too
DROP EVENT TRIGGER IF EXISTS duckdb_alter_table_trigger;
CREATE EVENT TRIGGER duckdb_alter_foreign_table_trigger ON ddl_command_end
    WHEN tag IN ('ALTER TABLE', 'ALTER FOREIGN TABLE')
    EXECUTE FUNCTION duckdb._alter_table_trigger();
