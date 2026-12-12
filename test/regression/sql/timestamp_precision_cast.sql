-- A cast to timestamp(p) rounds the fractional seconds to p digits. DuckDB
-- only rounds them to 0, 3 or 6 digits for such a cast, and does not accept a
-- precision for timestamptz, so the cast needs to be converted to an
-- expression that rounds like Postgres does (#1160).
SET TimeZone = 'America/Los_Angeles';
CREATE TABLE timestamp_precision_cast (id int, ts timestamp, tstz timestamptz, tx text, d date);
INSERT INTO timestamp_precision_cast VALUES
    (1, '2024-11-03 01:30:00.1234', '2024-11-03 01:30:00.1234+00', '2024-11-03 01:30:00.1234', '2024-11-03'),
    (2, '2024-11-03 01:30:00.4321', '2024-11-03 01:30:00.4321+00', '2024-11-03 01:30:00.4321', '2024-11-03'),
    (3, NULL, NULL, NULL, NULL),
    (4, '2024-11-03 01:30:00.678951', '2024-11-03 01:30:00.678951+05:30', '2024-11-03 01:30:00.678951', '2024-11-04'),
    -- Rounding twice, first to milliseconds, gives another result
    (5, '2024-11-03 01:30:00.124999', '2024-11-03 01:30:00.124999+00', '2024-11-03 01:30:00.124999', '2024-11-03'),
    (6, '2024-11-03 01:30:00.949999', '2024-11-03 01:30:00.949999+00', '2024-11-03 01:30:00.949999', '2024-11-03'),
    -- Exactly halfway, after and before 2000-01-01
    (7, '2024-01-01 00:00:00.5', '2024-01-01 00:00:00.5+00', '2024-01-01 00:00:00.5', '2024-01-01'),
    (8, '2024-01-01 00:00:00.000005', '2024-01-01 00:00:00.000005+00', '2024-01-01 00:00:00.000005', '2024-01-01'),
    (9, '1985-01-01 00:00:00.5', '1985-01-01 00:00:00.5+00', '1985-01-01 00:00:00.5', '1985-01-01'),
    (10, '1985-01-01 00:00:00.000005', '1985-01-01 00:00:00.000005+00', '1985-01-01 00:00:00.000005', '1985-01-01'),
    (11, '0044-03-15 12:00:00.555555 BC', '0044-03-15 12:00:00.555555+00 BC', '1944-03-15 12:00:00.555555', '0044-03-15 BC'),
    (12, '1600-02-29 23:59:59.999995', '1600-02-29 23:59:59.999995+00', '1600-02-29 23:59:59.999995', '1600-02-29'),
    (13, 'infinity', 'infinity', 'infinity', 'infinity'),
    (14, '-infinity', '-infinity', '-infinity', '-infinity');

-- Compare the native result with the DuckDB result for the same query.
SET duckdb.force_execution = false;
SELECT id, ts::timestamp(2) AS value FROM timestamp_precision_cast ORDER BY id;
SELECT id, ts::timestamp(0) AS p0, ts::timestamp(1) AS p1, ts::timestamp(3) AS p3 FROM timestamp_precision_cast ORDER BY id;
SELECT id, ts::timestamp(4) AS p4, ts::timestamp(5) AS p5, ts::timestamp(6) AS p6 FROM timestamp_precision_cast ORDER BY id;
SELECT id, tstz::timestamptz(0) AS p0, tstz::timestamptz(2) AS p2 FROM timestamp_precision_cast ORDER BY id;
SELECT id, tstz::timestamptz(5) AS p5, tstz::timestamptz(6) AS p6 FROM timestamp_precision_cast ORDER BY id;
SELECT id,
       tx::timestamp(2) AS text_to_timestamp,
       d::timestamp(2) AS date_to_timestamp,
       ts::timestamp(4)::timestamp(1) AS nested,
       '2024-11-03 01:30:00.678951'::timestamp(2) AS constant
FROM timestamp_precision_cast ORDER BY id;
SELECT id, tstz::timestamp(2) AS timestamptz_to_timestamp, ts::timestamptz(2) AS timestamp_to_timestamptz
FROM timestamp_precision_cast ORDER BY id;

SET duckdb.force_execution = true;
SELECT id, ts::timestamp(2) AS value FROM timestamp_precision_cast ORDER BY id;
SELECT id, ts::timestamp(0) AS p0, ts::timestamp(1) AS p1, ts::timestamp(3) AS p3 FROM timestamp_precision_cast ORDER BY id;
SELECT id, ts::timestamp(4) AS p4, ts::timestamp(5) AS p5, ts::timestamp(6) AS p6 FROM timestamp_precision_cast ORDER BY id;
SELECT id, tstz::timestamptz(0) AS p0, tstz::timestamptz(2) AS p2 FROM timestamp_precision_cast ORDER BY id;
SELECT id, tstz::timestamptz(5) AS p5, tstz::timestamptz(6) AS p6 FROM timestamp_precision_cast ORDER BY id;
SELECT id,
       tx::timestamp(2) AS text_to_timestamp,
       d::timestamp(2) AS date_to_timestamp,
       ts::timestamp(4)::timestamp(1) AS nested,
       '2024-11-03 01:30:00.678951'::timestamp(2) AS constant
FROM timestamp_precision_cast ORDER BY id;
SELECT id, tstz::timestamp(2) AS timestamptz_to_timestamp, ts::timestamptz(2) AS timestamp_to_timestamptz
FROM timestamp_precision_cast ORDER BY id;

-- The rounded value is the one that the rest of the query uses
SET duckdb.force_execution = false;
SELECT id FROM timestamp_precision_cast WHERE ts::timestamp(2) = '2024-11-03 01:30:00.12' ORDER BY id;
SELECT id FROM timestamp_precision_cast WHERE tstz::timestamptz(1) = '2024-11-03 01:30:00.1+00' ORDER BY id;
SELECT ts::timestamp(1) AS rounded, count(*) FROM timestamp_precision_cast GROUP BY ts::timestamp(1) ORDER BY 1;
SELECT id, ts::timestamp(2) - ts::timestamp(0) AS difference, ts::timestamp(1) = ts::timestamp(2) AS equal
FROM timestamp_precision_cast WHERE id < 13 ORDER BY id;
SELECT a.id, b.id FROM timestamp_precision_cast a JOIN timestamp_precision_cast b
    ON a.ts::timestamp(0) = b.ts::timestamp(1) AND a.id <> b.id
ORDER BY a.id, b.id;

SET duckdb.force_execution = true;
SELECT id FROM timestamp_precision_cast WHERE ts::timestamp(2) = '2024-11-03 01:30:00.12' ORDER BY id;
SELECT id FROM timestamp_precision_cast WHERE tstz::timestamptz(1) = '2024-11-03 01:30:00.1+00' ORDER BY id;
SELECT ts::timestamp(1) AS rounded, count(*) FROM timestamp_precision_cast GROUP BY ts::timestamp(1) ORDER BY 1;
SELECT id, ts::timestamp(2) - ts::timestamp(0) AS difference, ts::timestamp(1) = ts::timestamp(2) AS equal
FROM timestamp_precision_cast WHERE id < 13 ORDER BY id;
SELECT a.id, b.id FROM timestamp_precision_cast a JOIN timestamp_precision_cast b
    ON a.ts::timestamp(0) = b.ts::timestamp(1) AND a.id <> b.id
ORDER BY a.id, b.id;

-- The result columns have the type of the cast
CREATE TABLE timestamp_precision_cast_ctas AS
SELECT id, ts::timestamp(2) AS ts2, tstz::timestamptz(1) AS tstz1 FROM timestamp_precision_cast;
INSERT INTO timestamp_precision_cast_ctas SELECT id + 100, ts::timestamp(1), tstz::timestamptz(0) FROM timestamp_precision_cast;
SET duckdb.force_execution = false;
SELECT attname, format_type(atttypid, atttypmod) FROM pg_attribute
WHERE attrelid = 'timestamp_precision_cast_ctas'::regclass AND attnum > 0 ORDER BY attnum;
SELECT * FROM timestamp_precision_cast_ctas WHERE id IN (4, 5, 9, 13, 104, 105, 109, 113) ORDER BY id;
SET duckdb.force_execution = true;
DROP TABLE timestamp_precision_cast_ctas;

-- A DuckDB table stores the rounded value too
CREATE TEMP TABLE timestamp_precision_cast_duckdb USING duckdb AS
SELECT id, ts::timestamp(2) AS ts2, tstz::timestamptz(1) AS tstz1 FROM timestamp_precision_cast;
SELECT * FROM timestamp_precision_cast_duckdb WHERE id IN (4, 5, 9, 13) ORDER BY id;
SELECT id, ts2::timestamp(1) AS ts1 FROM timestamp_precision_cast_duckdb WHERE ts2::timestamp(1) = '2024-11-03 01:30:00.1' ORDER BY id;
DROP TABLE timestamp_precision_cast_duckdb;

-- A prepared statement
PREPARE timestamp_precision_cast_stmt AS
SELECT id, ts::timestamp(2) AS ts2, tstz::timestamptz(2) AS tstz2 FROM timestamp_precision_cast
WHERE ts::timestamp(0) > '2024-06-01' ORDER BY id;
EXECUTE timestamp_precision_cast_stmt;
DEALLOCATE timestamp_precision_cast_stmt;

DROP TABLE timestamp_precision_cast;
