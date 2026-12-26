-- Issue #1066: the values were stored in the wrong columns, or the statement
-- failed, when the column list of an INSERT into a DuckDB table was not in the
-- order of the table columns.
CREATE TABLE issue_1066_source (id int, x text, y text);
INSERT INTO issue_1066_source VALUES (1, 'x1', 'y1'), (2, 'x2', 'y2'), (3, NULL, 'y3');
CREATE TEMP TABLE issue_1066 (a text, b text, n int DEFAULT 42, d text DEFAULT upper('def')) USING duckdb;

-- INSERT ... SELECT, a is always stored in a
INSERT INTO issue_1066 (b, a) SELECT y, x FROM issue_1066_source;
INSERT INTO issue_1066 (n, b, a) SELECT id, y, x FROM issue_1066_source WHERE id = 1;
INSERT INTO issue_1066 (d, n, b, a) SELECT 'd', id, y, x FROM issue_1066_source WHERE id = 1;
-- The table order still works, with all or some of the columns
INSERT INTO issue_1066 SELECT x, y, id, 'd' FROM issue_1066_source WHERE id = 2;
INSERT INTO issue_1066 (a, b) SELECT x, y FROM issue_1066_source WHERE id = 2;
INSERT INTO issue_1066 (b, d) SELECT y, x FROM issue_1066_source WHERE id = 2;
SELECT * FROM issue_1066 ORDER BY a, b, n, d;
TRUNCATE issue_1066;

-- Multi-row VALUES, also with DEFAULT for some of the rows
INSERT INTO issue_1066 (b, a) VALUES ('b1', 'a1'), ('b2', 'a2');
INSERT INTO issue_1066 (d, n, b, a) VALUES ('d3', 3, 'b3', 'a3'), (DEFAULT, DEFAULT, NULL, 'a4');
INSERT INTO issue_1066 (n, a) VALUES (5, 'a5'), (3 + 3, 'a' || '6');
INSERT INTO issue_1066 (a, b) VALUES ('a7', 'b7'), ('a8', 'b8');
-- Single-row VALUES
INSERT INTO issue_1066 (b, a) VALUES ('b9', 'a9');
SELECT * FROM issue_1066 ORDER BY a;
TRUNCATE issue_1066;

-- Constants without a type, which the parser moves out of the SELECT
INSERT INTO issue_1066 (b, a) SELECT 'b1', x FROM issue_1066_source WHERE id = 1;
INSERT INTO issue_1066 (b, a) SELECT y, 'a2' FROM issue_1066_source WHERE id = 2;
INSERT INTO issue_1066 (n, b, a) SELECT '3', 'b3', 'a3';
INSERT INTO issue_1066 (a, b) SELECT 'a4', 'b4';
SELECT * FROM issue_1066 ORDER BY a;
TRUNCATE issue_1066;

-- Parameters, with and without a type
PREPARE issue_1066_untyped AS INSERT INTO issue_1066 (d, n, a) SELECT $1, id, $2 FROM issue_1066_source WHERE id = 1;
EXECUTE issue_1066_untyped('d1', 'a1');
PREPARE issue_1066_typed(text, int) AS INSERT INTO issue_1066 (d, n, a) SELECT $1, $2, x FROM issue_1066_source WHERE id = 2;
EXECUTE issue_1066_typed('d2', 22);
PREPARE issue_1066_values AS INSERT INTO issue_1066 (d, n, a) VALUES ($1, $2, $3), ('d4', 4, 'a4');
EXECUTE issue_1066_values('d3', 3, 'a3');
SELECT * FROM issue_1066 ORDER BY n;
TRUNCATE issue_1066;
DO $$
DECLARE
    v_a text := 'a';
    v_n int := 7;
BEGIN
    INSERT INTO issue_1066 (d, n, a) SELECT y, v_n, v_a FROM issue_1066_source WHERE id = 1;
END
$$;
SELECT * FROM issue_1066;
TRUNCATE issue_1066;

-- Other kinds of source queries
INSERT INTO issue_1066 (n, b, a) SELECT id, y, x FROM issue_1066_source ORDER BY id DESC LIMIT 1;
INSERT INTO issue_1066 (n, b, a) SELECT 10, 'b10'::text, 'a10'::text UNION ALL SELECT 11, 'b11', 'a11';
INSERT INTO issue_1066 (n, b, a) WITH c AS (SELECT 20 AS n, 'b20'::text AS b, 'a20'::text AS a) SELECT * FROM c;
WITH c AS (SELECT 21 AS n, 'b21'::text AS b, 'a21'::text AS a) INSERT INTO issue_1066 (n, b, a) SELECT * FROM c;
INSERT INTO issue_1066 (n, b, a) SELECT 30 AS same, 'b30'::text AS same, 'a30'::text AS same;
INSERT INTO issue_1066 (n, b, a) SELECT count(*) + 40, max(y), min(x) FROM issue_1066_source;
INSERT INTO issue_1066 (n, b, a) SELECT unnest(ARRAY[50, 51]), 'b50'::text, 'a50'::text;
INSERT INTO issue_1066 (n, b, a) SELECT r['n']::int, r['b']::text, r['a']::text FROM duckdb.query($$ SELECT 'a60' AS a, 'b60' AS b, 60 AS n $$) r;
INSERT INTO issue_1066 (b, a) SELECT a, b FROM issue_1066 WHERE n = 60;
SELECT * FROM issue_1066 ORDER BY n, a;
DROP TABLE issue_1066;

-- Assignment casts, and names that need quotes
CREATE TEMP TABLE issue_1066 ("select" int, "Mixed ""Case" numeric(10, 2), "from" varchar(3)) USING duckdb;
INSERT INTO issue_1066 ("from", "Mixed ""Case", "select") SELECT id, id * 1.5, id::bigint AS "A b" FROM issue_1066_source;
INSERT INTO issue_1066 ("from", "Mixed ""Case", "select") VALUES (4, 4.125, 4::bigint), (5, 5, 5);
SELECT * FROM issue_1066 ORDER BY 1;

-- Columns that were dropped and added
ALTER TABLE issue_1066 DROP COLUMN "Mixed ""Case";
ALTER TABLE issue_1066 ADD COLUMN z int;
INSERT INTO issue_1066 (z, "from", "select") SELECT 1, 'f', 6;
INSERT INTO issue_1066 (z, "from", "select") VALUES (2, 'g', 7), (3, 'h', 8);
SELECT * FROM issue_1066 WHERE z IS NOT NULL ORDER BY 1;
DROP TABLE issue_1066;

DEALLOCATE issue_1066_untyped;
DEALLOCATE issue_1066_typed;
DEALLOCATE issue_1066_values;
DROP TABLE issue_1066_source;
