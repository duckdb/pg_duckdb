CREATE TABLE numeric_constant_input (multiplier double precision);
INSERT INTO numeric_constant_input VALUES (1);

\pset format unaligned

-- Compare the native result with the DuckDB result for the same query.
SET duckdb.force_execution = false;
SELECT -0.0125 * multiplier AS small_negative,
       -0.13857109526572012 * multiplier AS precise_negative,
        0.13857109526572012 * multiplier AS precise_positive,
        1e15::numeric * multiplier AS integral_numeric
FROM numeric_constant_input;

SET duckdb.force_execution = true;
SELECT -0.0125 * multiplier AS small_negative,
       -0.13857109526572012 * multiplier AS precise_negative,
        0.13857109526572012 * multiplier AS precise_positive,
        1e15::numeric * multiplier AS integral_numeric
FROM numeric_constant_input;

-- A leading zero must not count against DuckDB's 38-digit DECIMAL limit.
SELECT -0.00000000000000000000000000000000000001 AS max_scale,
       -12345678901234567890123456789012345678 AS max_width
FROM numeric_constant_input;

RESET duckdb.force_execution;
DROP TABLE numeric_constant_input;
