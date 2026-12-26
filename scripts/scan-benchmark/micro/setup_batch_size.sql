-- Tables with very large rows for micro/batch_size.sh, to see how duckdb.max_worker_batch_size affects speed and
-- memory use when a single row is close to or larger than the batch size. toast_t from setup.sql is used too.

DROP TABLE IF EXISTS big_t, widejson_t;

-- 1MB text values, stored uncompressed out of line
CREATE TABLE big_t (id int, big text);
ALTER TABLE big_t ALTER COLUMN big SET STORAGE EXTERNAL;
INSERT INTO big_t SELECT g, repeat(md5(g::text), 32768) FROM generate_series(1, 1500) g;

-- ~80kB jsonb values
CREATE TABLE widejson_t AS
SELECT g AS id, (SELECT jsonb_agg(jsonb_build_object('k', x, 's', md5(x::text))) FROM generate_series(g, g + 1500) x) AS j
FROM generate_series(1, 10000) g;

ANALYZE big_t, widejson_t;
