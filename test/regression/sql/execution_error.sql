CREATE TABLE int_as_varchar(a varchar);
INSERT INTO int_as_varchar SELECT * from (
	VALUES
		('abc')
) t(a);

SELECT a::INTEGER FROM int_as_varchar;
DROP TABLE int_as_varchar;

-- An error after DuckDB started streaming the result fails the query, instead of
-- silently ending the result early
BEGIN;
DECLARE c CURSOR FOR SELECT r['x'] FROM duckdb.query($$ SELECT CASE WHEN range > 300000 THEN error('boom') ELSE range END AS x FROM range(1000000) $$) r;
MOVE FORWARD ALL IN c;
ROLLBACK;

\set VERBOSITY verbose
select * from duckdb.raw_query('aaaaa');
