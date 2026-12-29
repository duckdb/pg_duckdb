# Transactions in pg_duckdb

Multi-statement transactions are supported in pg_duckdb. There is one important restriction on this though, which is currently necessary to ensure the expected ACID guarantees: You cannot write to both a Postgres table and a DuckDB table in the same transaction.

The statements of a function, a procedure or a `DO` block are executed in a single transaction too, so the same restriction applies to them. Procedures and `DO` blocks can use `COMMIT` between the writes to a DuckDB table and the ones to a Postgres table.

Similarly you are allowed to do DDL (like `CREATE`/`DROP TABLE`) on DuckDB tables inside a transaction, but it's not allowed to combine such statements with DDL involving Postgres objects.

## Savepoints

DuckDB does not support savepoints. You can still create them in a transaction that uses DuckDB, but DuckDB queries fail until all savepoints are released. `ROLLBACK TO SAVEPOINT` is not enough, because it keeps the savepoint: use `RELEASE SAVEPOINT` after it.

The same is true for PL/pgSQL blocks with an `EXCEPTION` clause, which use a savepoint internally: a DuckDB query fails inside of such a block, but can be executed before and after it.

```sql
BEGIN;
INSERT INTO duckdb_table VALUES (1);
SAVEPOINT s;
SELECT * FROM pg_table;
RELEASE SAVEPOINT s;
INSERT INTO duckdb_table VALUES (2);
COMMIT;
```

There's one case in which starting a savepoint or such a block fails: while the result of a `duckdb.query()` that scans a Postgres table (`pgduckdb.schema.table`) is being streamed, i.e. from an open cursor or in the body of a PL/pgSQL `FOR` loop over that query. On PostgreSQL 17 and newer the block with an `EXCEPTION` clause then terminates the connection. Query the Postgres table directly instead, or store the result in a temporary table first.

## Mixed writes

It's possible to disable the restriction on writing to both Postgres and DuckDB completely, and allow writes to both DuckDB and Postgres in the same transaction by setting `duckdb.unsafe_allow_mixed_transactions` to `true`. **This is at your own risk** and can result in the transaction being committed only in DuckDB, but not in Postgres. This can lead to inconsistencies and even data loss. For example the following code might result in deleting the `duckdb_table`, while not copying its contents to `pg_table`:

```sql
BEGIN;
SET LOCAL duckdb.unsafe_allow_mixed_transactions TO true;
CREATE TABLE pg_table AS SELECT * FROM duckdb_table;
DROP TABLE duckdb_table;
COMMIT;
```
