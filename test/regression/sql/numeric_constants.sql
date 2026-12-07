CREATE TABLE numeric_constant_input (multiplier double precision);
INSERT INTO numeric_constant_input VALUES (1);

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

-- Postgres quotes a NUMERIC constant that is negative or that looks like an
-- integer, and then it needs a type. It gets the type that DuckDB gives to a
-- bare decimal literal, so a negative and a positive constant only differ in
-- their sign: the width counts the leading zero, and a value of more than 38
-- digits is a DOUBLE.
CREATE TEMP TABLE numeric_constant_types USING duckdb AS
SELECT -0.0125 AS negative,
        0.0125 AS positive,
       '5'::numeric AS integral,
       1e15::numeric AS large_integral,
       -0.0000000000000000000000000000000000001 AS negative_scale_37,
        0.0000000000000000000000000000000000001 AS positive_scale_37,
       -0.00000000000000000000000000000000000001 AS negative_scale_38,
        0.00000000000000000000000000000000000001 AS positive_scale_38,
       -12345678901234567890123456789012345678 AS negative_width_38,
        12345678901234567890123456789012345678 AS positive_width_38,
       -123456789012345678901234567890123456789 AS negative_width_39,
        123456789012345678901234567890123456789 AS positive_width_39
FROM numeric_constant_input;
SELECT r['column_name'], r['column_type'] FROM duckdb.query($$ DESCRIBE pg_temp.numeric_constant_types $$) r;
DROP TABLE numeric_constant_types;

-- Values of up to 38 digits are exact.
SELECT -0.0000000000000000000000000000000000001 AS negative_scale_37,
        0.0000000000000000000000000000000000001 AS positive_scale_37
FROM numeric_constant_input;
SELECT -12345678901234567890123456789012345678 AS negative_width_38,
        12345678901234567890123456789012345678 AS positive_width_38
FROM numeric_constant_input;

-- Values of more than 38 digits, which includes the leading zero, lose
-- precision, but they are not rounded to three decimals and they do not fail.
SELECT -0.1234567890123456789012345678901234567890 AS negative_scale_40,
        0.1234567890123456789012345678901234567890 AS positive_scale_40,
       -0.00000000000000000000000000000000000001 AS negative_scale_38,
        0.00000000000000000000000000000000000001 AS positive_scale_38
FROM numeric_constant_input;
SELECT -123456789012345678901234567890123456789 AS negative_width_39,
        123456789012345678901234567890123456789 AS positive_width_39
FROM numeric_constant_input;

-- A constant with a declared precision keeps it.
SELECT '-0.0125'::numeric(10,3) AS declared FROM numeric_constant_input;

RESET duckdb.force_execution;
DROP TABLE numeric_constant_input;
