SET duckdb.log_pg_explain = true;
CREATE TABLE query_filter_int(a INT);
INSERT INTO query_filter_int SELECT g FROM generate_series(1,100) g;
SELECT COUNT(*) FROM query_filter_int WHERE a  <= 50;
DROP TABLE query_filter_int;

CREATE TABLE query_filter_float(a FLOAT8);
INSERT INTO query_filter_float VALUES (0.9), (1.0), (1.1);
SELECT COUNT(*) FROM query_filter_float WHERE a < 1.0;
SELECT COUNT(*) FROM query_filter_float WHERE a <= 1.0;
SELECT COUNT(*) FROM query_filter_float WHERE a < 1.1;
-- Special floating point values are pushed down in Postgres syntax
INSERT INTO query_filter_float VALUES ('-0'), ('NaN'), ('Infinity'), ('-Infinity');
SELECT COUNT(*) FROM query_filter_float WHERE a = 'NaN';
SELECT COUNT(*) FROM query_filter_float WHERE a < 'Infinity';
SELECT COUNT(*) FROM query_filter_float WHERE a > '-Infinity';
SELECT COUNT(*) FROM query_filter_float WHERE a = '-0';
DROP TABLE query_filter_float;

CREATE TABLE query_filter_float4(a FLOAT4);
INSERT INTO query_filter_float4 VALUES (0.9), (1.1), ('NaN'), ('Infinity');
-- A FLOAT4 constant has to be compared as FLOAT4, not as NUMERIC
SELECT COUNT(*) FROM query_filter_float4 WHERE a = 1.1::float4;
SELECT COUNT(*) FROM query_filter_float4 WHERE a = 'NaN';
SELECT COUNT(*) FROM query_filter_float4 WHERE a < 'Infinity';
DROP TABLE query_filter_float4;

CREATE TABLE query_filter_varchar(a VARCHAR, b VARCHAR);
INSERT INTO query_filter_varchar VALUES ('t1', 't%'), ('t2', '%%'), ('t1', '');
SELECT COUNT(*)FROM query_filter_varchar WHERE a = 't1';
SELECT COUNT(a) FROM query_filter_varchar WHERE a = 't1';
SELECT a, COUNT(*) FROM query_filter_varchar WHERE a = 't1' GROUP BY a;

INSERT INTO query_filter_varchar VALUES ('at1'), ('btt'), ('%t%t%t%'), ('_t_t_t_');
-- Pushed down to PG executor
SELECT a FROM query_filter_varchar WHERE a LIKE '%t%';
SELECT a FROM query_filter_varchar WHERE a NOT LIKE '%t%';
SELECT a FROM query_filter_varchar WHERE a LIKE 't%';
SELECT a FROM query_filter_varchar WHERE a NOT LIKE 't%';
SELECT a FROM query_filter_varchar WHERE a LIKE '%t';
SELECT a FROM query_filter_varchar WHERE a NOT LIKE '%t';
SELECT a FROM query_filter_varchar WHERE a LIKE '_t_';
SELECT a FROM query_filter_varchar WHERE a NOT LIKE '_t_';
SELECT a FROM query_filter_varchar WHERE a LIKE 't_';
SELECT a FROM query_filter_varchar WHERE a NOT LIKE 't_';
SELECT a FROM query_filter_varchar WHERE a LIKE '_t';
SELECT a FROM query_filter_varchar WHERE a NOT LIKE '_t';
SELECT a FROM query_filter_varchar WHERE a LIKE a;
SELECT a FROM query_filter_varchar WHERE a NOT LIKE a;
SELECT a FROM query_filter_varchar WHERE 'txxx' LIKE b;
SELECT a FROM query_filter_varchar WHERE 'txxx' NOT LIKE b;
SELECT a FROM query_filter_varchar WHERE upper(a) = 'BTT';
SELECT a FROM query_filter_varchar WHERE upper(a) != 'BTT';
SELECT a FROM query_filter_varchar WHERE upper(a) < 'B';
SELECT a FROM query_filter_varchar WHERE upper(a) > 'B';
SELECT a FROM query_filter_varchar WHERE upper(a) <= 'B';
SELECT a FROM query_filter_varchar WHERE upper(a) >= 'B';
SELECT a FROM query_filter_varchar WHERE upper(a) BETWEEN 'BAA' AND 'BXX';
-- Interestingly the three below get converted to a COMPARE_BETWEEN operation
-- by duckdb, eventhough ther's no valid way of representing exclusive ranges
-- in SQL.
SELECT a FROM query_filter_varchar WHERE upper(a) >= 'BAA' AND upper(a) <= 'BXX';
SELECT a FROM query_filter_varchar WHERE upper(a) >= 'BAA' AND upper(a) < 'BXX';
SELECT a FROM query_filter_varchar WHERE upper(a) > 'BAA' AND upper(a) < 'BXX';
SELECT a FROM query_filter_varchar WHERE upper(a) NOT BETWEEN 'BAA' AND 'BXX';
SELECT a FROM query_filter_varchar WHERE upper(a) NOT BETWEEN upper('baa') AND upper('bxx');
SELECT a FROM query_filter_varchar WHERE lower(a) > 'b';
SELECT a FROM query_filter_varchar WHERE upper(a) IS DISTINCT FROM 'BTT';
SELECT a FROM query_filter_varchar WHERE upper(a) IS NOT DISTINCT FROM 'BTT';
SELECT a FROM query_filter_varchar WHERE upper(a) = 'BTT' OR upper(a) = '_T_T_T_' OR (upper(a) >= 'T2' AND upper(a) < 'T8' AND upper(a) != 'T5');
SELECT a FROM query_filter_varchar WHERE upper(a) LIKE '%T%';
SELECT a FROM query_filter_varchar WHERE upper(a) LIKE '%T%';

-- test escaping

-- PG uses \ as default escape character, but DuckDB has
-- no default escape character, so this might fail in some cases.
SELECT a FROM query_filter_varchar WHERE a LIKE '%\%t\%%';
SELECT a FROM query_filter_varchar WHERE a NOT LIKE '%\%t\%%';
SELECT a FROM query_filter_varchar WHERE a LIKE 't\%%';
SELECT a FROM query_filter_varchar WHERE a NOT LIKE 't\%\%';
SELECT a FROM query_filter_varchar WHERE a LIKE '%\%t';
SELECT a FROM query_filter_varchar WHERE a NOT LIKE '%\%t';
SELECT a FROM query_filter_varchar WHERE a LIKE '%\_t\_%';
SELECT a FROM query_filter_varchar WHERE a NOT LIKE '%\_t\_%';
SELECT a FROM query_filter_varchar WHERE a LIKE 't\_%';
SELECT a FROM query_filter_varchar WHERE a NOT LIKE 't\_%';
SELECT a FROM query_filter_varchar WHERE a LIKE '%\_t';
SELECT a FROM query_filter_varchar WHERE a NOT LIKE '%\_t';
SELECT * FROM duckdb.query($$ SELECT a FROM pgduckdb.public.query_filter_varchar WHERE contains(a, '_') $$);
SELECT * FROM duckdb.query($$ SELECT a FROM pgduckdb.public.query_filter_varchar WHERE contains(a, '%') $$);
SELECT * FROM duckdb.query($$ SELECT a FROM pgduckdb.public.query_filter_varchar WHERE contains(a, '\') $$);

-- Not pushed down because they are constant filters. Should not crash.
SELECT a FROM query_filter_varchar WHERE a LIKE NULL;
SELECT a FROM query_filter_varchar WHERE NULL LIKE a;
SELECT a FROM query_filter_varchar WHERE a LIKE NULL;
SELECT a FROM query_filter_varchar WHERE NULL LIKE b;
-- Not pushed down because filter involves multiple columns. Should not crash.
SELECT a FROM query_filter_varchar WHERE a LIKE b;
-- Not pushed because DuckDB transforms this into a hash join.
SELECT a FROM query_filter_varchar WHERE upper(a) IN ('BTT', 'CTT');
SELECT a FROM query_filter_varchar WHERE upper(a) NOT IN ('BTT', 'CTT');

DROP TABLE query_filter_varchar;

CREATE TABLE query_filter_output_column(a INT, b VARCHAR, c FLOAT8);
INSERT INTO query_filter_output_column VALUES (1, 't1', 1.0), (2, 't1', 2.0), (2, 't2', 1.0);
-- Projection ids list will be used (column `a`is not needed after scan)
SELECT b FROM query_filter_output_column WHERE a = 2;
-- Column ids list used because both of fetched column are used after scan
SELECT a, b FROM query_filter_output_column WHERE b = 't1';
-- Column ids list used because both of fetched column are used after scan.
-- Swapped order of table columns.
SELECT b, a FROM query_filter_output_column WHERE b = 't1';
-- Projection ids list will be used (column `b`is not needed after scan)
SELECT a, c FROM query_filter_output_column WHERE b = 't1';
-- All columns in tuple unordered
SELECT c, a, b FROM query_filter_output_column WHERE a = 2;
DROP TABLE query_filter_output_column;

-- DuckDB combines the join filters of all uses of a CTE with OR. The scan queries are not logged here, because the
-- order of the values in such a filter is not fixed.
RESET duckdb.log_pg_explain;
CREATE TABLE query_filter_cte AS
SELECT g AS id, NULLIF(g % 9, 0) AS k, 'v' || g % 9 AS s FROM generate_series(1, 20000) g;
ANALYZE query_filter_cte;
WITH c AS (SELECT id, k FROM query_filter_cte)
SELECT COUNT(*) FROM c a JOIN c b USING (id) WHERE a.k IN (1, 6, 8) AND b.k IN (1, 8);
WITH c AS (SELECT id, s FROM query_filter_cte)
SELECT COUNT(*) FROM c a JOIN c b USING (id) WHERE a.s IN ('v1', 'v6', 'v8') AND b.s IN ('v1', 'v8');
WITH c AS (SELECT id, k FROM query_filter_cte)
SELECT COUNT(*) FROM c a JOIN c b USING (id) JOIN c d USING (id)
WHERE a.k IN (1, 6, 8) AND b.k IN (1, 8) AND d.k IN (1, 3, 8);
-- Together with a filter that Postgres has to apply
WITH c AS (SELECT id, k FROM query_filter_cte WHERE k > 1)
SELECT COUNT(*) FROM c a JOIN c b USING (id) WHERE a.k IN (1, 6, 8) AND b.k IN (1, 8);
-- The uses keep different rows, so the scan has to return the rows of both
WITH c AS (SELECT id, k FROM query_filter_cte)
SELECT a.k, b.k, COUNT(*) FROM c a JOIN c b ON a.id = b.id + 1 WHERE a.k IN (2, 5, 7) AND b.k IN (1, 4, 8)
GROUP BY a.k, b.k ORDER BY a.k, b.k;
-- For consecutive keys DuckDB only makes a filter that we cannot write as SQL. Then the scan has to return the rows of
-- that use too, and not only the ones that match the filter of the other use.
CREATE TABLE query_filter_keys AS SELECT g AS k FROM generate_series(2, 4) g;
ANALYZE query_filter_keys;
WITH c AS (SELECT id, k FROM query_filter_cte)
SELECT a.k, b.k, COUNT(*) FROM c a JOIN c b ON a.id = b.id + 1
WHERE a.k IN (SELECT k FROM query_filter_keys) AND b.k IN (1, 8)
GROUP BY a.k, b.k ORDER BY a.k, b.k;
DROP TABLE query_filter_keys;
DROP TABLE query_filter_cte;
