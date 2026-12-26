#pragma once

#include "duckdb/common/exception.hpp"
#include "duckdb/common/error_data.hpp"
#include "pgduckdb/pgduckdb_duckdb.hpp"
#include "pgduckdb/pg/error_data.hpp"
#include "pgduckdb/logger.hpp"
#include "pgduckdb/utility/main_thread_dispatcher.hpp"

#include <setjmp.h>

#include "pgduckdb/utility/cpp_only_file.hpp" // Must be last include.

extern "C" {
// Note: these forward-declarations could live in a header under the `pg/` folder.
// But since they are (hopefully) only used in this file, we keep them here.
struct ErrorContextCallback;
struct MemoryContextData;

typedef struct MemoryContextData *MemoryContext;

extern sigjmp_buf *PG_exception_stack;
extern volatile uint32_t QueryCancelHoldoffCount;
extern MemoryContext CurrentMemoryContext;
extern ErrorContextCallback *error_context_stack;
extern ErrorData *CopyErrorData();
extern void FlushErrorState();
extern void LockErrorCleanup();
}

namespace pgduckdb {

/*
 * errfinish resets the interrupt holdoff counts before it jumps to the error
 * handler, because Postgres expects the handler to abort the transaction. We
 * turn the error into an exception and continue instead, so the counts have to
 * be restored to their values from before the call. Otherwise e.g. the cancel
 * interrupts held during DuckDB execution would no longer be held.
 */
struct PgInterruptHoldoffState {
	PgInterruptHoldoffState()
	    : interrupt_holdoff_count(InterruptHoldoffCount), query_cancel_holdoff_count(QueryCancelHoldoffCount) {
	}

	void
	Restore() const {
		InterruptHoldoffCount = interrupt_holdoff_count;
		QueryCancelHoldoffCount = query_cancel_holdoff_count;
	}

	uint32_t interrupt_holdoff_count;
	uint32_t query_cancel_holdoff_count;
};

struct PgExceptionGuard {
	PgExceptionGuard() : _save_exception_stack(PG_exception_stack), _save_context_stack(error_context_stack) {
	}

	~PgExceptionGuard() noexcept {
		PG_exception_stack = _save_exception_stack;
		error_context_stack = _save_context_stack;
	}

	sigjmp_buf *_save_exception_stack;
	ErrorContextCallback *_save_context_stack;

private:
	PgExceptionGuard(const PgExceptionGuard &) = delete;
	PgExceptionGuard &operator=(const PgExceptionGuard &) = delete;
};

/*
 * Calls a Postgres function and turns a Postgres error that it raises into a C++ exception, which keeps the
 * SQLSTATE, detail and hint of the error (see pg::ThrowAsDuckdbException). On DuckDB threads the function is called
 * on the main thread (see MainThreadDispatcher).
 */
template <typename Func, Func func, typename... FuncArgs>
typename std::invoke_result<Func, FuncArgs...>::type
__PostgresFunctionGuard__(const char *func_name, FuncArgs... args) {
	if (!MainThreadDispatcher::IsMainThread()) {
		return MainThreadDispatcher::RunOnMainThread(
		    [&]() { return __PostgresFunctionGuard__<Func, func, FuncArgs...>(func_name, args...); });
	}

	std::lock_guard<std::recursive_mutex> lock(pgduckdb::GlobalProcessLock::GetLock());
	MemoryContext ctx = CurrentMemoryContext;
	PgInterruptHoldoffState holdoff_state;

	{ // PG_TRY
		PgExceptionGuard g;
		sigjmp_buf _local_sigjmp_buf;
		if (sigsetjmp(_local_sigjmp_buf, 0) == 0) {
			PG_exception_stack = &_local_sigjmp_buf;
			return func(std::forward<FuncArgs>(args)...);
		}
	}

	CurrentMemoryContext = ctx;
	holdoff_state.Restore();

	ErrorData *edata = nullptr;
	{ // PG_CATCH
		// Extract the error message (edata) within a PG_TRY block.
		PgExceptionGuard g;
		sigjmp_buf _local_sigjmp_buf;
		if (sigsetjmp(_local_sigjmp_buf, 0) == 0) {
			PG_exception_stack = &_local_sigjmp_buf;

			// An error raised while waiting for a lock, e.g. one of a parallel worker that is raised while processing
			// interrupts, leaves this backend in the wait queue of the lock. Postgres takes it out when it aborts the
			// transaction, but pg_duckdb catches the error and can still run Postgres code afterwards, e.g. for its
			// other Postgres scans. Waiting for a lock again would then queue this backend twice, which corrupts the
			// queue.
			LockErrorCleanup();
			edata = CopyErrorData();
			FlushErrorState();
		} else {
			// This is a pretty bad situation - we failed to extract the error message.
			throw duckdb::Exception(duckdb::ExceptionType::EXECUTOR, "Failed to extract Postgres error message");
		}
	} // PG_END_TRY

	pg::ThrowAsDuckdbException(func_name, edata);
}

#define PostgresFunctionGuard(FUNC, ...)                                                                               \
	pgduckdb::__PostgresFunctionGuard__<decltype(&FUNC), &FUNC>(#FUNC, ##__VA_ARGS__)

template <typename T, typename ReturnType, typename... FuncArgs>
ReturnType
__PostgresMemberGuard__(ReturnType (T::*func)(FuncArgs... args), T *instance, const char *func_name, FuncArgs... args) {
	if (!MainThreadDispatcher::IsMainThread()) {
		return MainThreadDispatcher::RunOnMainThread(
		    [&]() { return __PostgresMemberGuard__<T, ReturnType, FuncArgs...>(func, instance, func_name, args...); });
	}

	MemoryContext ctx = CurrentMemoryContext;
	PgInterruptHoldoffState holdoff_state;

	{ // Scope for PG_END_TRY
		PgExceptionGuard g;
		sigjmp_buf _local_sigjmp_buf;
		if (sigsetjmp(_local_sigjmp_buf, 0) == 0) {
			PG_exception_stack = &_local_sigjmp_buf;
			return (instance->*func)(std::forward<FuncArgs>(args)...);
		}
	} // PG_END_TRY();

	CurrentMemoryContext = ctx;
	holdoff_state.Restore();

	ErrorData *edata = nullptr;

	{ // PG_CATCH
		// Extract the error message (edata) within a PG_TRY block.
		PgExceptionGuard g;
		sigjmp_buf _local_sigjmp_buf;
		if (sigsetjmp(_local_sigjmp_buf, 0) == 0) {
			PG_exception_stack = &_local_sigjmp_buf;

			// See __PostgresFunctionGuard__
			LockErrorCleanup();
			edata = CopyErrorData();
			FlushErrorState();
		} else {
			// This is a pretty bad situation - we failed to extract the error message.
			throw duckdb::Exception(duckdb::ExceptionType::EXECUTOR, "Failed to extract Postgres error message");
		}
	} // PG_END_TRY

	pg::ThrowAsDuckdbException(func_name, edata);
}

#define PostgresMemberGuard(FUNC, ...) pgduckdb::__PostgresMemberGuard__(&FUNC, this, __func__, ##__VA_ARGS__)

/*
 * Like PostgresFunctionGuard, for code that calls several Postgres functions. Must be called on the main thread.
 */
template <typename Func>
auto
PostgresLambdaGuard(const char *name, Func &&func) -> decltype(func()) {
	D_ASSERT(MainThreadDispatcher::IsMainThread());
	std::lock_guard<std::recursive_mutex> lock(pgduckdb::GlobalProcessLock::GetLock());
	MemoryContext ctx = CurrentMemoryContext;
	PgInterruptHoldoffState holdoff_state;

	{ // PG_TRY
		PgExceptionGuard g;
		sigjmp_buf _local_sigjmp_buf;
		if (sigsetjmp(_local_sigjmp_buf, 0) == 0) {
			PG_exception_stack = &_local_sigjmp_buf;
			return func();
		}
	}

	CurrentMemoryContext = ctx;
	holdoff_state.Restore();

	ErrorData *edata = nullptr;
	{ // PG_CATCH
		PgExceptionGuard g;
		sigjmp_buf _local_sigjmp_buf;
		if (sigsetjmp(_local_sigjmp_buf, 0) == 0) {
			PG_exception_stack = &_local_sigjmp_buf;

			// See __PostgresFunctionGuard__
			LockErrorCleanup();
			edata = CopyErrorData();
			FlushErrorState();
		} else {
			throw duckdb::Exception(duckdb::ExceptionType::EXECUTOR, "Failed to extract Postgres error message");
		}
	} // PG_END_TRY

	pg::ThrowAsDuckdbException(name, edata);
}

/*
 * Allows query cancel interrupts while it exists, also when they are held off. See RunPostgresOnMainThread.
 */
struct CancelInterruptsAllowedGuard {
	CancelInterruptsAllowedGuard() : query_cancel_holdoff_count(QueryCancelHoldoffCount) {
		QueryCancelHoldoffCount = 0;
	}

	~CancelInterruptsAllowedGuard() {
		QueryCancelHoldoffCount = query_cancel_holdoff_count;
	}

	CancelInterruptsAllowedGuard(const CancelInterruptsAllowedGuard &) = delete;
	CancelInterruptsAllowedGuard &operator=(const CancelInterruptsAllowedGuard &) = delete;

	uint32_t query_cancel_holdoff_count;
};

/*
 * Runs func on the main thread (see MainThreadDispatcher) while holding the GlobalProcessLock, and turns Postgres
 * errors into exceptions. For the Postgres code that DuckDB runs to scan Postgres tables, which can also change
 * pg_duckdb state that DuckDB threads share.
 *
 * Query cancel interrupts are held off while DuckDB executes a query (see CancelInterruptsHoldoffGuard), and a
 * cancel request is handled in between DuckDB tasks instead. But the Postgres code of a scan can wait for a long
 * time, e.g. for a lock, a parallel worker, or a remote server. With cancel interrupts held off, nothing could end
 * such a wait: the main thread is the only thread that runs Postgres code. So cancel interrupts are allowed here.
 * A cancel request, statement_timeout or lock_timeout then raises an error, which fails the DuckDB query.
 */
template <typename Func>
auto
RunPostgresOnMainThread(const char *name, Func &&func) -> decltype(func()) {
	return MainThreadDispatcher::RunOnMainThread([&]() {
		CancelInterruptsAllowedGuard cancel_interrupts_allowed;
		return PostgresLambdaGuard(name, func);
	});
}

/*
 * Interrupts the query of a result that DuckDB still executes, and returns whether it did. Call this before
 * destroying such a result: DuckDB then waits for all tasks of the query, and the DuckDB threads that wait for the
 * main thread to run their Postgres code only give up when the query is interrupted (see MainThreadDispatcher). Clear
 * the interrupt (ClientContext::ClearInterrupt) once the result is destroyed: DuckDB only resets it when the next
 * query starts.
 */
template <typename Result>
bool
InterruptIfOpen(duckdb::ClientContext &context, Result &result) {
	if (!result.IsOpen()) {
		return false;
	}
	context.Interrupt();
	return true;
}

/*
 * Raises the error of the pending interrupt that ends the query (see pg::QueryInterruptPending) as an exception. Must
 * be called on the main thread, and only after DuckDB stopped executing the query: when the backend is terminated,
 * Postgres exits the process from here, and no DuckDB thread may run a task of the query or wait for the main thread
 * then.
 */
[[noreturn]] void ThrowQueryInterrupt(const char *name);

duckdb::unique_ptr<duckdb::QueryResult> DuckDBQueryOrThrow(duckdb::ClientContext &context, const std::string &query);

duckdb::unique_ptr<duckdb::QueryResult> DuckDBQueryOrThrow(duckdb::Connection &connection, const std::string &query);

duckdb::unique_ptr<duckdb::QueryResult> DuckDBQueryOrThrow(const std::string &query);

void AppendEscapedUri(std::ostringstream &oss, const char *str);

} // namespace pgduckdb
