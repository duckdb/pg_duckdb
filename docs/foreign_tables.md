# Foreign tables

A DuckDB foreign table gives a file, or a set of files, in a data lake a name and columns in Postgres. Instead of repeating the location and the reader options in every query and using the `r['column']` syntax of the [read functions](functions.md#read-functions), you define them once and query the result like any other table:

```sql
CREATE FOREIGN TABLE reviews ()
  SERVER duckdb
  OPTIONS (location 's3://your-bucket/reviews.parquet');

SELECT product_name, avg(rating) AS average_rating
FROM reviews
GROUP BY product_name
ORDER BY average_rating DESC;
```

The table exists in the Postgres catalog only. A query that uses it is executed by DuckDB, which reads the location with `read_parquet`, `read_csv` or `read_json`. Only the columns that the query uses are read, and filters are applied while reading where the file format allows it.

## Creating a foreign table

```sql
CREATE FOREIGN TABLE table_name ( [ column_name data_type [, ...] ] )
  SERVER duckdb
  OPTIONS (location '...' [, format '...'] [, options '...']);
```

| Option | Description |
|--------|-------------|
| `location` | Required. What to read, in any form that the DuckDB read functions accept: a path, a URL, or a glob pattern such as `s3://bucket/sales/*.parquet`. |
| `format` | `parquet`, `csv` or `json`. Without it the format follows from the file extension of the location: `.parquet`, `.csv`, `.tsv`, `.json`, `.jsonl` or `.ndjson`, optionally followed by `.gz` or `.zst`. It is required for any other location. |
| `options` | A JSON object with the named parameters of the DuckDB function that reads the location, for example `'{"header": true, "delim": ";"}'` for `read_csv`. Arrays are passed as DuckDB lists and objects as structs, so `'{"types": {"price": "DECIMAL(10,2)"}}'` works as well. |

With an empty column list, the columns are read from the location when the table is created:

```sql
CREATE FOREIGN TABLE measurements ()
  SERVER duckdb
  OPTIONS (
    location 's3://your-bucket/measurements/*.csv',
    options  '{"header": true, "union_by_name": true}'
  );
```

You can also list the columns yourself. They are matched to the columns of the file by name, so the table can have a part of them, in any order. The location is not read when the table is created in that case, which is also what makes a `pg_dump` of a foreign table restorable without access to the data:

```sql
CREATE FOREIGN TABLE measurements (station text, measured_at timestamp, value double precision)
  SERVER duckdb
  OPTIONS (location 's3://your-bucket/measurements/*.csv', options '{"header": true}');
```

The column types that you give are not checked against the file when the table is created. DuckDB evaluates a query with the types that it finds in the file, and the columns of the result are then converted to the types that Postgres derived from the foreign table, which fails for a value that cannot be converted. Declare the types that the file has, or leave the column list empty.

The column names are not checked either. Every column of the foreign table has to be in the file: if one is not, for example because its name is misspelled, queries on the table fail, also the ones that don't use that column.

Accessing the location works the same as for the read functions: DuckDB uses the [secrets](secrets.md) of the role that runs the query, and reading local files needs the same privileges.

## Using a foreign table

A foreign table can be used wherever a query is executed by DuckDB: in joins with Postgres tables and other foreign tables, in views, in `CREATE TABLE ... AS`, in materialized views, and as the source of an `INSERT` into a Postgres table. `COPY table_name TO` works too.

```sql
-- Join with a Postgres table
SELECT c.name, sum(s.amount)
FROM sales s JOIN customers c ON c.id = s.customer_id
GROUP BY c.name;

-- Load into Postgres
INSERT INTO sales_2025 SELECT * FROM sales WHERE sold_at >= '2025-01-01';
```

Foreign tables are read-only: `INSERT`, `UPDATE`, `DELETE`, `COPY ... FROM` and `TRUNCATE` on them are errors.

## Changing a foreign table

```sql
ALTER FOREIGN TABLE measurements OPTIONS (SET location 's3://other-bucket/measurements/*.csv');
ALTER FOREIGN TABLE measurements RENAME TO station_measurements;
ALTER FOREIGN TABLE measurements SET SCHEMA lake;
ALTER FOREIGN TABLE measurements OWNER TO analyst;
ALTER FOREIGN TABLE measurements DROP COLUMN value;
```

A changed option is used by the next query, in every session. Other changes are not supported, among them adding and renaming columns and changing their type; create the table again for those. Dropping the table also drops the privileges that were granted on it, and needs `CASCADE` when views use the table.

The columns of a foreign table are set when it is created, they do not follow the file. A column that is added to the file does not show up in the table, and once the file no longer has a column of the table, queries on the table fail.

The DuckDB function that reads the table is stored with the table, in an option called `reader`. To change the format of a table, change both: `OPTIONS (SET format 'csv', SET reader 'read_csv')`, with `ADD` instead of `SET` for an option that the table does not have yet. Changing only the location keeps the reader, also when the new location has another file extension.

## Privileges

The privileges of a foreign table are checked like those of other tables: reading it needs `SELECT` on the table or on the columns that are used, and a table that is read through a view is checked for the owner of the view.

These privileges restrict who can use the table. They do not give access to the data: DuckDB reads the location with the file access and the secrets of the role that runs the query, so a role that can read a foreign table can also read its location directly with a read function. The location is visible to every role in `pg_foreign_table`.

Extensions that add their own rules to the permission checks of Postgres, such as `sepgsql`, are not asked about foreign tables.

Creating a foreign table needs `USAGE` on its server. The `duckdb` server is created with the extension and its `USAGE` is granted to `PUBLIC`. To let only some roles create foreign tables, revoke that, or create more servers of the same kind:

```sql
CREATE SERVER lake TYPE 'foreign_table' FOREIGN DATA WRAPPER duckdb;
GRANT USAGE ON FOREIGN SERVER lake TO analyst;
```

## Limitations

- Only Parquet, CSV and JSON files are supported, with one `location` per table. Use a glob pattern for more than one file. Iceberg and Delta datasets can only be read with the [`iceberg_scan`](functions.md#iceberg_scan) and [`delta_scan`](functions.md#delta_scan) functions.
- Like all DuckDB execution, queries on foreign tables do not run inside functions, unless `duckdb.unsafe_allow_execution_inside_functions` is enabled.
- Foreign tables cannot be partitions or take part in inheritance, and their columns cannot have constraints or defaults.
- Row locking clauses (`FOR UPDATE`, `FOR SHARE`), system columns such as `ctid`, and references to a whole row (`SELECT t FROM t`) are not supported.
- Triggers can be created on a foreign table, but they never fire.
- `ANALYZE` skips foreign tables.
- Updating the extension to the version that adds foreign tables fails when the database already has a foreign server called `duckdb`. Rename that server before the update.
