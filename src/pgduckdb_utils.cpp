#include "pgduckdb/pgduckdb_utils.hpp"
#include "pgduckdb/pg/interrupts.hpp"
#include "pgduckdb/utility/main_thread_dispatcher.hpp"

#include "duckdb/parser/parser.hpp"

#include <iomanip>

namespace pgduckdb {

void
ThrowQueryInterrupt(const char *name) {
	RunPostgresOnMainThread(name, []() { pg::ProcessInterrupts(); });
	// Postgres did not raise an error after all, but the query is stopped already
	throw duckdb::Exception(duckdb::ExceptionType::EXECUTOR, "Query cancelled");
}

/*
 * Stops a statement that DuckDB still executes or that failed, and destroys its result.
 */
static void
StopStatement(duckdb::ClientContext &context, MainThreadDispatcher::Scope &dispatch_scope,
              duckdb::unique_ptr<duckdb::QueryResult> &res) {
	// Destroying an unfinished result waits for the DuckDB tasks of the query, which must not wait for this thread then
	dispatch_scope.MarkQueryFailed();
	dispatch_scope.StopAccepting();
	bool interrupted = res && InterruptIfOpen(context, *res);
	res.reset();
	// The query is gone, so its interrupt must not interrupt anything that runs before the next query. Only clear an
	// interrupt that was raised here: the flag can be the abort signal of another query.
	if (interrupted) {
		context.ClearInterrupt();
	}
}

/*
 * Executes a statement and materializes its result. While DuckDB executes it, this thread runs the Postgres code of
 * DuckDB threads (see MainThreadDispatcher), e.g. for the Postgres tables read by COPY or CREATE TABLE AS.
 *
 * This thread does not run Postgres code that checks for interrupts while DuckDB executes a statement that reads no
 * Postgres table. So in between the DuckDB tasks it checks itself whether the statement was cancelled or the backend
 * terminated, instead of noticing that only once the statement is done.
 */
static duckdb::unique_ptr<duckdb::QueryResult>
ExecuteStatement(duckdb::ClientContext &context, duckdb::unique_ptr<duckdb::SQLStatement> statement) {
	MainThreadDispatcher::Scope dispatch_scope(context);
	duckdb::unique_ptr<duckdb::QueryResult> res;
	try {
		res = context.Submit(std::move(statement), duckdb::QueryParameters());
		if (!res->HasError()) {
			res->Materialize();
			while (true) {
				MainThreadDispatcher::ProcessPending();
				if (duckdb::IsTerminal(res->ExecuteTask())) {
					break;
				}
				if (pg::QueryInterruptPending()) {
					// Stop the statement and clean up its Postgres scans before raising the error: when the backend is
					// terminated, the process exits there
					StopStatement(context, dispatch_scope, res);
					dispatch_scope.Close();
					ThrowQueryInterrupt("ExecuteStatement");
				}
			}
		}
	} catch (...) {
		StopStatement(context, dispatch_scope, res);
		throw;
	}
	// DuckDB doesn't execute the statement anymore, so the Postgres scans it didn't finish can be cleaned up
	if (res->HasError()) {
		dispatch_scope.MarkQueryFailed();
	}
	dispatch_scope.Close();
	if (res->HasError()) {
		res->ThrowError();
	}
	return res;
}

duckdb::unique_ptr<duckdb::QueryResult>
DuckDBQueryOrThrow(duckdb::ClientContext &context, const std::string &query) {
	duckdb::Parser parser(context);
	try {
		parser.ParseQuery(query);
	} catch (std::exception &ex) {
		// Point to the location of the error in the query, like ClientContext::Query() does
		duckdb::ErrorData error(ex);
		error.AddErrorLocation(query);
		error.Throw();
	}
	auto statements = std::move(parser.statements);
	if (statements.empty()) {
		// Returns the empty result
		auto res = context.Query(query, duckdb::QueryParameters());
		if (res->HasError()) {
			res->ThrowError();
		}
		return res;
	}

	duckdb::unique_ptr<duckdb::QueryResult> res;
	for (auto &statement : statements) {
		res = ExecuteStatement(context, std::move(statement));
	}
	return res;
}

duckdb::unique_ptr<duckdb::QueryResult>
DuckDBQueryOrThrow(duckdb::Connection &connection, const std::string &query) {
	return DuckDBQueryOrThrow(*connection.context, query);
}

duckdb::unique_ptr<duckdb::QueryResult>
DuckDBQueryOrThrow(const std::string &query) {
	auto connection = pgduckdb::DuckDBManager::GetConnection();
	return DuckDBQueryOrThrow(*connection, query);
}

void
AppendEscapedUri(std::ostringstream &oss, const char *str) {
	if (str == nullptr) {
		return;
	}

	while (*str) {
		char c = *str++;
		if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' ||
		    c == '.' || c == '~') {
			oss << c;
		} else {
			oss << '%' << std::setfill('0') << std::setw(2) << std::hex << std::uppercase
			    << static_cast<int>(static_cast<unsigned char>(c));
		}
	}
}

} // namespace pgduckdb
