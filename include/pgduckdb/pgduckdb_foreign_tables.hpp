#pragma once

#include "pgduckdb/pg/declarations.hpp"

namespace pgduckdb {

// The name of the foreign server that we use for DuckDB foreign tables.
#define DUCKDB_FOREIGN_SERVER_NAME "duckdb"

const char *ForeignTableServerName();

/* Returns true if the relation is a foreign table of the "duckdb" foreign server. */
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

} // namespace pgduckdb
