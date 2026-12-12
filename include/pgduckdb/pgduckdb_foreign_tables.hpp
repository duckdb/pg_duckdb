#pragma once

#include "pgduckdb/pg/declarations.hpp"

namespace pgduckdb {

/*
 * DuckDB foreign tables belong to a server of the duckdb foreign data wrapper
 * that has this type. The extension creates one that is called "duckdb", and
 * users can create more of them, e.g. to grant their USAGE to different roles.
 */
#define FOREIGN_TABLE_SERVER_TYPE "foreign_table"

/* Returns true if DuckDB foreign tables can be created on the foreign server. */
bool IsForeignTableServer(Oid server_oid);

/* Returns true if the relation is a DuckDB foreign table. */
bool pgduckdb_is_foreign_relation(Oid relation_oid);

/*
 * Checks the "location", "format" and "reader" options of a foreign table and
 * returns the DuckDB table function that reads it. Only the location is
 * required, the others are nullptr when they are not set. Without them the
 * function follows from the file extension of the location. Raises an error
 * if the options are not valid.
 */
const char *ForeignTableReader(const char *location, const char *format, const char *reader);

/*
 * Raises an error if the "options" of a foreign table are not a JSON object
 * with the named parameters of a DuckDB table function.
 */
void ValidateForeignTableReaderOptions(const char *options);

/*
 * Builds the call of a DuckDB table function that reads the location, e.g.
 * read_csv('file.csv', "header" = true). The options are the JSON object
 * with the named parameters of the function, or nullptr.
 */
char *BuildForeignTableFunctionCall(const char *reader, const char *location, const char *options);

/* Builds the DuckDB table function call that reads the given foreign table. */
char *ForeignTableFunctionCall(Oid relation_oid);

/*
 * Builds the subquery that a DuckDB foreign table is replaced with in a query
 * for DuckDB, e.g. (SELECT "id", "name" FROM read_csv('file.csv')). It selects
 * the columns of the foreign table in the order that they have in Postgres.
 * The file can have them in another order and can have more columns, and
 * Postgres relies on that order where columns are assigned by position, like
 * for the column aliases in "FROM ft AS t(a, b)".
 */
char *ForeignTableSubquery(Oid relation_oid);

} // namespace pgduckdb
