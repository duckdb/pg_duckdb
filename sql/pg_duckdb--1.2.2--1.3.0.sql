-- Foreign server that DuckDB foreign tables are attached to:
--   CREATE FOREIGN TABLE ... SERVER duckdb OPTIONS (location '...', format '...')
CREATE SERVER duckdb
TYPE 'foreign_table'
FOREIGN DATA WRAPPER duckdb;

GRANT USAGE ON FOREIGN SERVER duckdb TO public;
