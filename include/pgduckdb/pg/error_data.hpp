#pragma once

extern "C" {
struct ErrorData;
}

namespace duckdb {
class ErrorData;
}

namespace pgduckdb::pg {
/*
 * The fields of a Postgres error, besides its message, that are kept when the error passes through DuckDB as an
 * exception (see ThrowAsDuckdbException).
 */
struct ErrorFields {
	// The SQLSTATE of the error, or 0 if the error did not come from Postgres
	int sqlerrcode;
	// The DETAIL and HINT of the error: palloc'd, or nullptr if the error has none
	const char *detail;
	const char *hint;
};

/*
 * Throws a Postgres error as a DuckDB exception. The exception carries the SQLSTATE, detail and hint of the error,
 * so that they can be reported again when the exception is turned back into a Postgres error (see GetErrorFields).
 * The detail that only goes to the server log (errdetail_log) is not kept, so that it can't end up at the client.
 */
[[noreturn]] void ThrowAsDuckdbException(const char *source_name, ErrorData *error_data);

/*
 * Returns the fields of the Postgres error that a DuckDB error was created from by ThrowAsDuckdbException. The
 * strings are allocated in the current memory context, so they can be used after the DuckDB error is destroyed.
 */
ErrorFields GetErrorFields(const duckdb::ErrorData &error);

/*
 * Adds the fields to the Postgres error that is being reported, i.e. between errstart and errfinish. Does nothing
 * for an error that did not come from Postgres. Returns 0, so that it can be used in ereport.
 */
int AddErrorFields(const ErrorFields &fields);
} // namespace pgduckdb::pg
