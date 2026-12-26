# Settings

`pg_duckdb` settings are configured in the `postgresql.conf` file. Many of these settings are used to configure specific [DuckDB settings](https://duckdb.org/docs/configuration/overview.html). If there's a setting from DuckDB that you'd like to see added, please open an issue or pull request.

The `duckdb.` prefix is reserved for `pg_duckdb`. On PostgreSQL 15 and newer, a setting with this prefix that `pg_duckdb` does not define, e.g. a misspelled one or one that was removed in an earlier release, is rejected instead of being silently accepted and ignored:

```sql
SET duckdb.force_exection = true;
-- ERROR:  invalid configuration parameter name "duckdb.force_exection"
-- DETAIL:  "duckdb" is a reserved prefix.
```

Before upgrading from a `pg_duckdb` version that accepted such settings, check where they may be left over:

- In `postgresql.conf` (or set with `ALTER SYSTEM`) they do not prevent the server from starting: they are dropped with a warning in the server log, and reported again as an error on every configuration reload, while other changes are still applied.
- Connections that pass them in the startup options, e.g. `options='-c duckdb.<name>=<value>'`, are rejected.

On PostgreSQL 14 such settings are still accepted and have no effect. Only those in `postgresql.conf` are reported, with a warning in the server log when the server starts.

## General

### `duckdb.force_execution`

Forces queries to use DuckDB execution. This is only necessary when accessing only Postgres tables in a query. As soon as you use a DuckDB-only feature, DuckDB execution will be used automatically. DuckDB-only features include reading from DuckDB/MotherDuck tables, using DuckDB functions (like `read_parquet`), or `COPY` to remote storage (e.g., `s3://`). If you use PgBouncer you can add this setting to `track_extra_parameters` to make sure that PgBouncer correctly syncs this value across server connections based on what the client has set it to.

- **Default**: `false`
- **Access**: General


### `duckdb.default_collation`

Sets the default collation to use for DuckDB string operations and sorting. This allows you to configure locale-specific string comparison behavior.

- **Examples**: `"en_us"`, `"de_de"`, `"C"`
- **Default**: `""` (empty - uses DuckDB default)
- **Access**: Superuser-only

### `duckdb.ieee_floating_point_ops`

Determines what floating point operations without a finite result do under DuckDB execution, and is passed to DuckDB's setting of the same name. Unlike in DuckDB, it is off by default, because that is how PostgreSQL behaves:

| Query | `false` (default), like PostgreSQL | `true`, like DuckDB |
|---|---|---|
| `SELECT x / y` (`double precision`, `y` is `0`) | error: division by zero | `Infinity` |
| `SELECT ln(0::float8)` | error | `-Infinity` |
| `SELECT sqrt(-1::float8)` | error | `NaN` |

This covers the division, `sqrt`, `ln`, `log`, `power` of zero with a negative exponent, and the trigonometric functions. It also covers the division of `numeric` values, which DuckDB divides as `double precision`. Operations on `Infinity` and `NaN` values, like `'Infinity'::float8 + 1`, have the same result with both values of the setting. Two cases are not covered and return a value with both of them, while PostgreSQL raises an error: an overflow in `exp` returns `Infinity`, and `power` with a negative base and a non-integer exponent returns `NaN`. In the other direction, `cot(0)` and a division of `NaN` by zero raise an error when the setting is off, while PostgreSQL returns `Infinity` and `NaN`.

When the setting is off, some queries that guard an operation against such an input fail in DuckDB, while they succeed in PostgreSQL. DuckDB evaluates the argument of an aggregate before its `FILTER` clause, and both sides of `AND` and `OR` in a result column:

```sql
SELECT sum(x / y) FILTER (WHERE y <> 0) FROM t;  -- fails if y is 0 in some row
SELECT y <> 0 AND x / y > 1 FROM t;              -- fails if y is 0 in some row
```

A guard in `WHERE` or `HAVING`, a `CASE` expression, or `nullif` works like in PostgreSQL, e.g. `sum(CASE WHEN y <> 0 THEN x / y END)` or `x / nullif(y, 0)`. The division of integers always raises an error on a division by zero, the setting does not change that.

Like other settings that are passed to DuckDB, it cannot be changed after DuckDB has been initialized in the session. Set it in `postgresql.conf`, with `ALTER ROLE ... SET` or `ALTER DATABASE ... SET`, or at the start of the session. To change it later, reset the DuckDB instance with `CALL duckdb.recycle_ddb()` first.

- **Default**: `false`
- **Access**: General

## Security

### `duckdb.postgres_role`

Specifies the Postgres role that is allowed to use DuckDB execution, manage secrets, and create MotherDuck tables. Defaults to superusers only. If this is configured, but the role does not exist when running `CREATE EXTENSION pg_duckdb`, it will be created automatically. This role will have access to DuckDB secrets and data in MotherDuck.

- **Default**: `""`
- **Access**: Requires restart

### `duckdb.disabled_filesystems`

Disables specific file systems, preventing access for all users, including superusers. For non-superusers who are not members of both the `pg_read_server_files` and `pg_write_server_files` roles, the `LocalFileSystem` is always disabled. If you add `LocalFileSystem` to this setting, superusers will also be unable to access the local file system through DuckDB.

The system CA certificate bundles that `httpfs` uses to verify `https://` and `s3://` connections stay readable when `LocalFileSystem` is disabled: they are served read-only by `PgDuckDBCACertificateFileSystem`, which only handles those exact paths (`/etc/ssl/certs/ca-certificates.crt`, `/etc/pki/ca-trust/extracted/pem/tls-ca-bundle.pem`, `/etc/pki/tls/certs/ca-bundle.crt`, `/etc/ssl/ca-bundle.pem` and `/etc/ssl/cert.pem`). Add `PgDuckDBCACertificateFileSystem` to this setting to disable it as well, which makes TLS connections that verify the server certificate fail for those users.

- **Default**: `""`
- **Access**: Superuser-only

### `duckdb.autoinstall_known_extensions`

Determines whether known extensions are allowed to be automatically installed when a DuckDB query depends on them.

- **Default**: `true`
- **Access**: Superuser-only

### `duckdb.autoload_known_extensions`

Determines whether known extensions are allowed to be automatically loaded when a DuckDB query depends on them.

- **Default**: `true`
- **Access**: Superuser-only

### `duckdb.allow_community_extensions`

Determines whether community extensions can be installed.

- **Default**: `false`
- **Access**: Superuser-only

### `duckdb.allow_unredacted_secrets`

Allows showing unredacted secrets, and is passed to DuckDB's setting of the same name. When enabled:

- DuckDB allows `duckdb_secrets(redact := false)`, which shows the secret values.
- pg_duckdb writes statements to the server log as is. By default it redacts statements that may contain secrets, see [Secrets in logs and query statistics](secrets.md#secrets-in-logs-and-query-statistics).
- pg_duckdb no longer hides `CREATE/ALTER USER MAPPING` statements for `duckdb` servers and `CALL duckdb.enable_motherduck(...)` from `pg_stat_statements`, so it records them with their secrets.

Like other settings that are passed to DuckDB, it cannot be changed after DuckDB has been initialized in the session.

- **Default**: `false`
- **Access**: Superuser-only

### `duckdb.unsafe_allow_execution_inside_functions`

Allows DuckDB execution inside PostgreSQL functions. This feature can cause crashes in rare cases and is disabled by default. Use with caution.

- **Default**: `false`
- **Access**: Superuser-only


### `duckdb.enable_external_access`

Allows DuckDB to access external resources (e.g., the local file system, HTTP, S3, Azure). When set to `false`, DuckDB can no longer read from or write to any file or remote location. This is a powerful way to lock down what `pg_duckdb` is allowed to touch.

> [!WARNING]
> Disabling this setting blocks **all** external access, including S3 and Azure. So things like `read_parquet('s3://...')` will stop working. To keep specific locations accessible while everything else stays blocked, add them to [`duckdb.allowed_directories`](#duckdballowed_directories).

- **Default**: `true`
- **Access**: Superuser-only

### `duckdb.allowed_directories`

A comma-separated list of directories and URL prefixes that are always allowed for file access, even when [`duckdb.enable_external_access`](#duckdbenable_external_access) is `false`. This lets you keep external access disabled by default while still allowing a specific allowlist of locations. Entries can be local directories as well as remote prefixes such as `s3://` or `https://` URLs.

For example, to block all access except a single S3 bucket and a local data directory:

```sql
SET duckdb.allowed_directories = 's3://my-bucket/, /var/lib/data/';
SET duckdb.enable_external_access = false;
```

Like `duckdb.enable_external_access`, this setting can only be changed before DuckDB is initialized in the current session. If DuckDB has already been used, reconnect or run `CALL duckdb.recycle_ddb()` first.

- **Default**: `""` (empty)
- **Access**: Superuser-only

### `duckdb.azure_transport_option_type`

Sets the azure_transport_option_type for DuckDB Azure extension. Can be used to workaround [issue #882](https://github.com/duckdb/pg_duckdb/issues/882) by setting it to `'curl'`. Only affects connections when the Azure extension is loaded.

- **Default**: `""` (empty string)
- **Access**: Superuser-only

## Resource Management

Since any connection that uses DuckDB will have its own DuckDB instance, these settings are per-connection. When using `pg_duckdb` in many concurrent connections, it can be a good idea to set some of these more conservatively than their defaults.

A query that runs in DuckDB can use three kinds of threads and processes, and each of them has its own limit:

| Kind | Setting | Used for |
| :--- | :--- | :--- |
| DuckDB worker threads | `duckdb.threads` | Executing the query: scans, joins, aggregations, sorts. |
| DuckDB asynchronous I/O threads | `duckdb.async_threads` | Reading and writing files in the background, e.g. reading ahead in Parquet files or writing the output of `COPY ... TO`. |
| PostgreSQL scan workers | `duckdb.max_workers_per_postgres_scan` | Reading a Postgres table for DuckDB. These are Postgres parallel worker processes, not threads. |

The DuckDB threads of both kinds live in the Postgres backend process of the connection. All of them are started when the connection uses DuckDB for the first time, and they stay until the connection is closed or `duckdb.recycle_ddb()` is called, whether or not they have work to do. The PostgreSQL scan workers are started for a single scan and stop when it ends.

### `duckdb.max_memory` / `duckdb.memory_limit`

The maximum memory DuckDB can use within a single Postgres connection, comparable to Postgres's `work_mem` setting. The value is specified in megabytes. When set to 0, this will use DuckDB's default, which is 80% of RAM.

- **Examples**: `4096` (4GB), `8192` (8GB), `1024` (1GB)
- **Default**: `4096` (4GB)
- **Access**: Superuser-only

### `duckdb.threads` / `duckdb.worker_threads`

The maximum number of DuckDB worker threads per Postgres connection. A value of `-1` uses DuckDB's default, which is the number of CPU cores on the machine.

This setting does not limit the asynchronous I/O threads, see `duckdb.async_threads`.

- **Default**: `-1`
- **Access**: Superuser-only

### `duckdb.async_threads`

The number of DuckDB asynchronous I/O threads per Postgres connection. DuckDB uses them for file I/O that it does in the background, in addition to the worker threads that `duckdb.threads` controls.

A value of `-1` uses DuckDB's default, which is four times the number of CPU cores on the machine, with a maximum of 256. That default does not depend on `duckdb.threads`: on a machine with 16 CPU cores, a connection with `duckdb.threads = 2` still starts 64 asynchronous I/O threads. So to limit the number of threads of a connection, set both:

```ini
duckdb.threads = 4
duckdb.async_threads = 8
```

A value of `0` disables the pool. DuckDB then does all file I/O on the threads that run the query, without reading ahead.

Like `duckdb.threads`, this setting cannot be changed after DuckDB has been initialized in the connection. Set it in `postgresql.conf`, with `ALTER ROLE ... SET` or `ALTER DATABASE ... SET`, or at the start of the session. To change it later, call `duckdb.recycle_ddb()` first.

- **Default**: `-1`
- **Access**: Superuser-only

### `duckdb.max_workers_per_postgres_scan`

The maximum number of PostgreSQL workers used for a single Postgres scan, similar to Postgres's `max_parallel_workers_per_gather` setting.

- **Default**: `2`
- **Access**: General

### `duckdb.threads_for_postgres_scan`

The maximum number of DuckDB threads used for a single Postgres scan. This setting controls parallelism within DuckDB when scanning PostgreSQL tables.

- **Default**: `2`
- **Access**: General

### `duckdb.max_worker_batch_size`

The PostgreSQL workers of a Postgres scan convert the rows to DuckDB's format and send them to the backend in batches of up to 2048 rows. A batch ends earlier once its values add up to about this size, as measured before converting them. Larger batches use more memory for tables with large values, and in benchmarks they were also slower, because a worker waits until the backend received a whole batch. A row that makes a batch reach this size still goes in that batch, so a batch can be larger than this by up to one row.

- **Examples**: `'1MB'`, `'16MB'`
- **Default**: `4MB`
- **Access**: General

## MotherDuck

### `duckdb.force_motherduck_views`

Forces all views to be created in MotherDuck, even if they don't use MotherDuck tables. This setting is useful when you want to ensure all views are stored in the cloud database for consistency.

- **Default**: `false`
- **Access**: General

### `duckdb.motherduck_session_hint`

The session hint to use for MotherDuck connections. This setting allows you to provide additional connection parameters or hints for MotherDuck integration.

- **Default**: `""` (empty string)
- **Access**: General

## Advanced Usage

### `duckdb.convert_unsupported_numeric_to_double`

Converts `NUMERIC` types with unsupported precision/scale to `DOUBLE` instead of throwing an error. DuckDB supports `NUMERIC`/`DECIMAL` with precision 1-38 and scale 0-38 (where scale ≤ precision). For `NUMERIC`s outside these limits, this setting controls the behavior.

- **When `true`**: Unsupported `NUMERIC`s are converted to `DOUBLE` (may cause precision loss).
- **When `false`**: Unsupported `NUMERIC`s cause an error.

- **Default**: `false`
- **Access**: General

### `duckdb.unsafe_allow_mixed_transactions`

Allows mixed transactions between DuckDB and PostgreSQL. This experimental setting enables transactions that modify data in both databases, but it may cause consistency issues and is not recommended for production use.

- **Default**: `false`
- **Access**: General

### `duckdb.custom_user_agent`

Appends a custom string to the DuckDB user agent (this is appended after `pg_duckdb`).

- **Default**: `""` (empty string)
- **Access**: Superuser-only

## File System and Storage

### `duckdb.temporary_directory`

Sets the directory where DuckDB writes temporary files. By default, DuckDB uses a directory under the PostgreSQL data directory (`DataDir/pg_duckdb/temp`). This can be useful for pointing to faster storage (e.g., an SSD) or managing disk space more effectively.

- **Default**: `"DataDir/pg_duckdb/temp"`
- **Access**: Superuser-only

### `duckdb.max_temp_directory_size`

The maximum amount of data that can be stored in DuckDB's temporary directory. This setting helps prevent runaway queries from consuming all available disk space. When set to an empty string, no limit is enforced.

- **Examples**: `"10GB"`, `"500MB"`, `"2TB"`
- **Default**: `""` (no limit)
- **Access**: Superuser-only

### `duckdb.extension_directory`

Sets the directory where DuckDB stores its extensions. By default, extensions are stored under the PostgreSQL data directory (`DataDir/pg_duckdb/extensions`). This is useful for managing extension storage or sharing extensions across multiple PostgreSQL instances.

- **Default**: `"DataDir/pg_duckdb/extensions"`
- **Access**: Superuser-only

## Developer Settings

### `duckdb.allow_unsigned_extensions`

Allows DuckDB to load extensions with invalid or missing signatures. This is mostly useful for the development of DuckDB extensions.

- **Default**: `false`
- **Access**: Superuser-only

### `duckdb.log_pg_explain`

Logs the EXPLAIN plan of a PostgreSQL scan at the NOTICE log level. This is useful for debugging query execution and understanding how DuckDB interacts with PostgreSQL tables.

- **Default**: `false`
- **Access**: General
