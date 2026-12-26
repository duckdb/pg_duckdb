-- pg_dump identifies a cast by the names of its source and target types,
-- without their schemas. It dumps two casts with the same names in an order
-- that depends on their OIDs, and since PostgreSQL 19 a pg_dump that is built
-- with assertions fails on them. So a type of pg_duckdb that has casts cannot
-- share its name with another type that has the same casts, like duckdb.json
-- did with the json type of Postgres.
SELECT s.typname AS source, t.typname AS target, count(*)
FROM pg_cast c
JOIN pg_type s ON s.oid = c.castsource
JOIN pg_type t ON t.oid = c.casttarget
GROUP BY s.typname, t.typname
HAVING count(*) > 1;
