#pragma once

#include "pgduckdb/pgduckdb_process_lock.hpp"

#include <cstdint>

#include "pgduckdb/utility/cpp_only_file.hpp" // Must be last include.

extern "C" {
bool errstart(int elevel, const char *domain);
void errfinish(const char *filename, int lineno, const char *funcname);
int errmsg_internal(const char *fmt, ...);
bool message_level_is_interesting(int elevel);
extern volatile uint32_t InterruptHoldoffCount;
}

namespace pgduckdb {

/*
 * Logs a message through Postgres. Use pd_log. Logging never fails and never blocks.
 *
 * On a DuckDB thread the message is formatted with vsnprintf, so no Postgres code runs there, and queued for the main
 * thread, which logs it when it can (see MainThreadDispatcher). Only the main thread can check whether the level is
 * interesting, so on a DuckDB thread every message is formatted and queued: don't log from DuckDB threads in code
 * that runs per row or per chunk.
 */
void LogMessage(int elevel, const char *filename, int lineno, const char *funcname, const char *fmt, ...)
    __attribute__((format(printf, 5, 6)));

/* PG Error level codes */
#define DEBUG5              10
#define DEBUG4              11
#define DEBUG3              12
#define DEBUG2              13
#define DEBUG1              14
#define LOG                 15
#define INFO                17
#define NOTICE              18
#define WARNING             19
#define PGWARNING           19
#define WARNING_CLIENT_ONLY 20

// From PG elog.h
#ifdef __GNUC__
#define pg_attribute_unused() __attribute__((unused))
#else
#define pg_attribute_unused()
#endif

#if defined(errno) && defined(__linux__)
#define pd_prevent_errno_in_scope() int __errno_location pg_attribute_unused()
#elif defined(errno) && (defined(__darwin__) || defined(__FreeBSD__))
#define pd_prevent_errno_in_scope() int __error pg_attribute_unused()
#else
#define pd_prevent_errno_in_scope()
#endif

#define pd_log(elevel, ...)                                                                                            \
	do {                                                                                                               \
		pd_prevent_errno_in_scope();                                                                                   \
		static_assert(elevel >= DEBUG5 && elevel <= WARNING_CLIENT_ONLY, "Invalid error level");                       \
		pgduckdb::LogMessage(elevel, __FILE__, __LINE__, __func__, __VA_ARGS__);                                       \
	} while (0)

} // namespace pgduckdb
