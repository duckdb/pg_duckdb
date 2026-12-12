-- pg_dump identifies a cast by the names of its source and target types,
-- without their schemas. duckdb.json had the same name as the json type of
-- Postgres, so its casts from jsonb and from duckdb.unresolved_type could not
-- be told apart from the casts of those types to json. pg_dump then orders
-- them by OID, and since PostgreSQL 19 a pg_dump that is built with
-- assertions fails on any database that has pg_duckdb installed. The type gets
-- a name of its own to avoid that. Its array type is renamed with it.
ALTER TYPE duckdb.json RENAME TO any_json;
