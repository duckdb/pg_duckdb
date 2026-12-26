-- Postgres raises errors for floating point operations like a division by
-- zero, ln(0) or sqrt(-1). DuckDB returns Infinity or NaN for them by default,
-- pg_duckdb turns that off with the ieee_floating_point_ops setting of DuckDB,
-- unless duckdb.ieee_floating_point_ops is on.
CREATE TABLE floating_point_errors (id int, x float8, y float8, r float4, n numeric(10, 2), i int);
INSERT INTO floating_point_errors VALUES
    (1, 10, 0, 10, 10, 10),
    (2, 5, 0, 5, 5, 5),
    (3, 6, 4, 6, 6, 6),
    (4, NULL, 0, NULL, NULL, NULL);

SHOW duckdb.ieee_floating_point_ops;
SELECT * FROM duckdb.query($$ SELECT current_setting('ieee_floating_point_ops') AS ieee_floating_point_ops $$);

-- Compare the native error with the DuckDB error for the same query.
SET duckdb.force_execution = false;
SELECT sum(x) / sum(y) FROM floating_point_errors WHERE id < 3;
SELECT x / y FROM floating_point_errors WHERE id = 1;
SELECT x / 0 FROM floating_point_errors WHERE id = 1;
SELECT r / y::float4 FROM floating_point_errors WHERE id = 1;
SELECT i / y FROM floating_point_errors WHERE id = 1;
SELECT y / y FROM floating_point_errors WHERE id = 1;
SELECT n / (n - n) FROM floating_point_errors WHERE id = 1;
SELECT ln(0::float8) FROM floating_point_errors WHERE id = 1;
SELECT ln(y) FROM floating_point_errors WHERE id = 1;
SELECT ln(-x) FROM floating_point_errors WHERE id = 1;
SELECT log(y) FROM floating_point_errors WHERE id = 1;
SELECT log(-x) FROM floating_point_errors WHERE id = 1;
SELECT sqrt(-1::numeric) FROM floating_point_errors WHERE id = 1;
SELECT sqrt(-x) FROM floating_point_errors WHERE id = 1;
SELECT power(y, -1) FROM floating_point_errors WHERE id = 1;
SELECT asin(x) FROM floating_point_errors WHERE id = 1;
SELECT acos(x) FROM floating_point_errors WHERE id = 1;
SELECT sin('infinity'::float8 + y) FROM floating_point_errors WHERE id = 1;

SET duckdb.force_execution = true;
SELECT sum(x) / sum(y) FROM floating_point_errors WHERE id < 3;
SELECT x / y FROM floating_point_errors WHERE id = 1;
SELECT x / 0 FROM floating_point_errors WHERE id = 1;
SELECT r / y::float4 FROM floating_point_errors WHERE id = 1;
SELECT i / y FROM floating_point_errors WHERE id = 1;
SELECT y / y FROM floating_point_errors WHERE id = 1;
SELECT n / (n - n) FROM floating_point_errors WHERE id = 1;
SELECT ln(0::float8) FROM floating_point_errors WHERE id = 1;
SELECT ln(y) FROM floating_point_errors WHERE id = 1;
SELECT ln(-x) FROM floating_point_errors WHERE id = 1;
SELECT log(y) FROM floating_point_errors WHERE id = 1;
SELECT log(-x) FROM floating_point_errors WHERE id = 1;
SELECT sqrt(-1::numeric) FROM floating_point_errors WHERE id = 1;
SELECT sqrt(-x) FROM floating_point_errors WHERE id = 1;
SELECT power(y, -1) FROM floating_point_errors WHERE id = 1;
SELECT asin(x) FROM floating_point_errors WHERE id = 1;
SELECT acos(x) FROM floating_point_errors WHERE id = 1;
SELECT sin('infinity'::float8 + y) FROM floating_point_errors WHERE id = 1;

-- Operations without an error, including the ones on Infinity and NaN, have
-- the same result
SET duckdb.force_execution = false;
SELECT id, x / 4 AS division, x / i AS float_int, sqrt(x) AS sqrt, ln(x) AS ln, log(x) AS log, power(x, 2) AS power
FROM floating_point_errors ORDER BY id;
SELECT 'infinity'::float8 + x AS inf_plus, 'infinity'::float8 - 'infinity'::float8 + y AS inf_minus_inf,
       'nan'::float8 * x AS nan_times, 'infinity'::float8 / 'infinity'::float8 + y AS inf_by_inf,
       x / 'infinity'::float8 AS by_inf, sqrt('infinity'::float8 + y) AS sqrt_inf, ln('infinity'::float8 + y) AS ln_inf
FROM floating_point_errors WHERE id = 1;

SET duckdb.force_execution = true;
SELECT id, x / 4 AS division, x / i AS float_int, sqrt(x) AS sqrt, ln(x) AS ln, log(x) AS log, power(x, 2) AS power
FROM floating_point_errors ORDER BY id;
SELECT 'infinity'::float8 + x AS inf_plus, 'infinity'::float8 - 'infinity'::float8 + y AS inf_minus_inf,
       'nan'::float8 * x AS nan_times, 'infinity'::float8 / 'infinity'::float8 + y AS inf_by_inf,
       x / 'infinity'::float8 AS by_inf, sqrt('infinity'::float8 + y) AS sqrt_inf, ln('infinity'::float8 + y) AS ln_inf
FROM floating_point_errors WHERE id = 1;

-- Divisions that are guarded against a zero divisor
SET duckdb.force_execution = false;
SELECT id, x / y AS division FROM floating_point_errors WHERE y <> 0 ORDER BY id;
SELECT id FROM floating_point_errors WHERE y <> 0 AND x / y > 1 ORDER BY id;
SELECT id, x / nullif(y, 0) AS with_nullif, CASE WHEN y <> 0 THEN x / y ELSE -1 END AS with_case
FROM floating_point_errors ORDER BY id;
SELECT sum(x) / sum(y) AS division FROM floating_point_errors GROUP BY id HAVING sum(y) <> 0;

SET duckdb.force_execution = true;
SELECT id, x / y AS division FROM floating_point_errors WHERE y <> 0 ORDER BY id;
SELECT id FROM floating_point_errors WHERE y <> 0 AND x / y > 1 ORDER BY id;
SELECT id, x / nullif(y, 0) AS with_nullif, CASE WHEN y <> 0 THEN x / y ELSE -1 END AS with_case
FROM floating_point_errors ORDER BY id;
SELECT sum(x) / sum(y) AS division FROM floating_point_errors GROUP BY id HAVING sum(y) <> 0;

-- Known difference: DuckDB evaluates the argument of an aggregate before its
-- FILTER clause, and both sides of AND and OR in a result column, so these
-- guards do not prevent the error in DuckDB. The same applies to the integer
-- division.
SET duckdb.force_execution = false;
SELECT sum(x / y) FILTER (WHERE y <> 0) AS filtered FROM floating_point_errors;
SELECT id, y <> 0 AND x / y > 1 AS guarded FROM floating_point_errors ORDER BY id;

SET duckdb.force_execution = true;
SELECT sum(x / y) FILTER (WHERE y <> 0) AS filtered FROM floating_point_errors;
SELECT id, y <> 0 AND x / y > 1 AS guarded FROM floating_point_errors ORDER BY id;

-- Known difference: these are errors in Postgres only, the setting of DuckDB
-- does not cover them
SET duckdb.force_execution = false;
SELECT power(-x, 0.5) FROM floating_point_errors WHERE id = 1;
SELECT exp(x * 100) FROM floating_point_errors WHERE id = 1;

SET duckdb.force_execution = true;
SELECT power(-x, 0.5) FROM floating_point_errors WHERE id = 1;
SELECT exp(x * 100) FROM floating_point_errors WHERE id = 1;

-- DuckDB tables
CREATE TEMP TABLE floating_point_errors_duckdb (x float8, y float8) USING duckdb;
INSERT INTO floating_point_errors_duckdb VALUES (10, 0), (6, 4);
SELECT x / y FROM floating_point_errors_duckdb;
SELECT ln(y) FROM floating_point_errors_duckdb;
SELECT x / y AS division, sqrt(y) AS sqrt FROM floating_point_errors_duckdb WHERE y <> 0;
DROP TABLE floating_point_errors_duckdb;

-- With duckdb.ieee_floating_point_ops these operations return Infinity or NaN
-- like in DuckDB. It cannot be changed once DuckDB is initialized.
SET duckdb.ieee_floating_point_ops = true;
CALL duckdb.recycle_ddb();
SET duckdb.ieee_floating_point_ops = true;
SELECT * FROM duckdb.query($$ SELECT current_setting('ieee_floating_point_ops') AS ieee_floating_point_ops $$);
SELECT sum(x) / sum(y) AS division FROM floating_point_errors WHERE id < 3;
SELECT x / y AS division, n / (n - n) AS numeric_division, ln(y) AS ln, sqrt(-x) AS sqrt
FROM floating_point_errors WHERE id = 1;
SELECT sum(x / y) FILTER (WHERE y <> 0) AS filtered FROM floating_point_errors;
SELECT id, y <> 0 AND x / y > 1 AS guarded FROM floating_point_errors ORDER BY id;
-- The integer division still fails
SELECT i / (i - i) FROM floating_point_errors WHERE id = 1;

CALL duckdb.recycle_ddb();
RESET duckdb.ieee_floating_point_ops;
SELECT x / y FROM floating_point_errors WHERE id = 1;

DROP TABLE floating_point_errors;
