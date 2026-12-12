#pragma once

#include "pgduckdb/pg/declarations.hpp"

namespace pgduckdb {

// The name of the foreign server that we use for DuckDB foreign tables.
#define DUCKDB_FOREIGN_SERVER_NAME "duckdb"

const char *ForeignTableServerName();

/* Returns true if the relation is a foreign table of the "duckdb" foreign server. */
bool pgduckdb_is_foreign_relation(Oid relation_oid);

/* Returns true if the DuckDB table function can be used as the reader of a foreign table. */
bool IsSupportedForeignTableReader(const char *reader);

/*
 * Returns the DuckDB table function that reads files of the given format, or
 * nullptr if the format is not supported. Without a format it's read_parquet.
 */
const char *ForeignTableReaderForFormat(const char *format);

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
