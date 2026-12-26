-- Tables whose rows are wide but cheap to scan (plain text), to find out whether the small DataChunks that
-- duckdb.max_worker_batch_size causes for them slow down DuckDB operators on narrow columns.

DROP TABLE IF EXISTS wide_t, widecols_t, keys_t;

-- A narrow key next to a 32kB text value, stored uncompressed out of line
CREATE TABLE wide_t (id bigint, k int, payload text);
ALTER TABLE wide_t ALTER COLUMN payload SET STORAGE EXTERNAL;
INSERT INTO wide_t SELECT g, g % 1000, repeat(md5(g::text), 1024) FROM generate_series(1, 60000) g;

-- Many moderately sized columns: 40 text columns of 256 bytes, ~10kB per row
SELECT format('CREATE TABLE widecols_t AS SELECT g AS id, g %% 1000 AS k, %s FROM generate_series(1, 100000) g',
              string_agg(format('repeat(md5((g + %s)::text), 8) AS c%s', i, i), ', '))
FROM generate_series(1, 40) i \gexec

CREATE TABLE keys_t AS SELECT g AS k, 'key ' || g AS name FROM generate_series(0, 999) g;

VACUUM ANALYZE wide_t, widecols_t, keys_t;
SELECT relname, pg_size_pretty(pg_total_relation_size(oid)) FROM pg_class
WHERE relname IN ('wide_t', 'widecols_t', 'keys_t');
