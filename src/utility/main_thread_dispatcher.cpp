#include "pgduckdb/utility/main_thread_dispatcher.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/main/client_context.hpp"

#include "pgduckdb/pgduckdb_process_lock.hpp"
#include "pgduckdb/pgduckdb_utils.hpp"
#include "pgduckdb/logger.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdarg>
#include <cstdio>
#include <deque>
#include <exception>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include <pthread.h>

#include "pgduckdb/utility/cpp_only_file.hpp" // Must be last include.

namespace pgduckdb {

namespace {

struct PendingWork {
	PendingWork(void (*_function)(void *), void *_arg)
	    : function(_function), arg(_arg), error(), started(false), done(false) {
	}

	// Waiting threads and the main thread share it by pointer
	PendingWork(const PendingWork &) = delete;
	PendingWork &operator=(const PendingWork &) = delete;

	void (*function)(void *);
	void *arg;
	std::exception_ptr error;
	bool started;
	// Set last: once the waiting thread sees it, it destroys the work
	std::atomic<bool> done;
};

/*
 * How often a thread that waits for the main thread checks whether the query failed or was cancelled. DuckDB then
 * waits for all tasks to finish, without letting the main thread run queued work.
 */
constexpr std::chrono::milliseconds ABORT_CHECK_INTERVAL(10);

/*
 * How long a thread that queued work checks whether it is done before it goes to sleep. The main thread usually
 * runs queued work right away, and waking up a sleeping thread takes longer than that.
 */
constexpr std::chrono::microseconds SPIN_DURATION(100);

/*
 * How long the main thread holds back queued work after work failed, unless DuckDB aborts the query before that. See
 * HoldQueuedWork.
 */
constexpr std::chrono::milliseconds FAILED_WORK_GRACE(100);

/*
 * An open scope. The context is kept here, so that threads that wait for the main thread never use the Scope
 * object, which may be gone if a Postgres error longjmped past its destructor (see Scope::Scope).
 */
struct ScopeEntry {
	MainThreadDispatcher::Scope *scope;
	duckdb::ClientContext *context;
	// The transaction in which the scope was opened, see MainThreadDispatcher::AtTransactionEnd
	uint64_t transaction_generation;
};

/*
 * A message that a DuckDB thread logged while the main thread couldn't log it, see LogMessage.
 */
struct DeferredLog {
	int elevel;
	const char *filename;
	int lineno;
	const char *funcname;
	std::string message;
};

// At most this many deferred messages are kept, the others are only counted
constexpr size_t MAX_DEFERRED_LOGS = 1000;

struct DispatcherState {
	DispatcherState()
	    : mutex(), work_done(), queue(), has_pending(false), scopes(), sleeping_waiters(0), transaction_generation(0),
	      deferred_logs(), dropped_logs(0), has_deferred_logs(false), exiting(false), work_failed(false),
	      work_failed_at() {
	}

	std::mutex mutex;
	// Signaled when queued work is done
	std::condition_variable work_done;
	std::deque<PendingWork *> queue;
	// Whether the queue is non-empty, so the main thread can check that without taking the mutex
	std::atomic<bool> has_pending;
	// The open scopes, innermost last. Only changed by the main thread
	std::vector<ScopeEntry> scopes;
	// The number of threads that wait for work_done
	int sleeping_waiters;
	// Incremented at the end of every transaction. Only used by the main thread
	uint64_t transaction_generation;
	std::vector<DeferredLog> deferred_logs;
	size_t dropped_logs;
	std::atomic<bool> has_deferred_logs;
	// Set when the backend starts to exit. Unlike proc_exit_inprogress, DuckDB threads can read it safely
	std::atomic<bool> exiting;
	// Whether queued work failed, and since when, see HoldQueuedWork. Only used by the main thread
	bool work_failed;
	std::chrono::steady_clock::time_point work_failed_at;
};

DispatcherState &
GetState() {
	static DispatcherState state;
	return state;
}

/*
 * The thread that loaded the library, which is the main thread: Postgres loads libraries on its only thread, and
 * backends forked from the postmaster inherit it. Comparing against it is cheaper than a thread_local, which is a
 * function call on macOS, and IsMainThread() is called for every guarded Postgres call.
 */
const pthread_t main_thread = pthread_self();

/*
 * Whether the queries of the open scopes failed or were cancelled. DuckDB then waits for all its tasks to finish, so
 * work that the main thread did not start yet has to be given up.
 *
 * Only the interrupt flag of the context is checked: it is atomic, and the context lives as long as the connection.
 * DuckDB raises it for an error in any task of the query too (Executor::InterruptPipelines), and pg_duckdb raises it
 * for a cancel and before it destroys a result that is still executing (see InterruptIfOpen). The executor can't be
 * used here, because the main thread can end the query, which destroys it.
 */
bool
QueryIsAborting(DispatcherState &state, const std::vector<duckdb::ClientContext *> &contexts) {
	if (state.exiting.load()) {
		// The main thread exits the process, e.g. after a FATAL error raised in the middle of a DuckDB task
		return true;
	}
	for (auto context : contexts) {
		if (context->IsInterrupted()) {
			return true;
		}
	}
	return false;
}

void
FailQueuedWork(DispatcherState &state) {
	for (auto work : state.queue) {
		work->error = std::make_exception_ptr(duckdb::InterruptException());
		work->done = true;
	}
	state.queue.clear();
	state.has_pending = false;
	state.work_done.notify_all();
}

/*
 * Whether the main thread must not run queued work now, because work that it ran before failed. Must be called on the
 * main thread.
 *
 * The exception of failed work is rethrown in the thread that queued it. There it normally fails the DuckDB task, and
 * DuckDB aborts the query. But until then the main thread would run the work that other threads queued, for a query
 * that failed already. That work can take long, e.g. when the scan of another Postgres table waits for a lock, and the
 * query only reports its error once it is done.
 *
 * So queued work is held back after a failure, until DuckDB aborts the query. It is failed then: the threads that
 * wait for it would give up too, but only at their next check, and the main thread could start their work before
 * that. The work that is queued later for that query fails the same way.
 *
 * The exception of failed work can also be caught without failing the query, e.g. when a scan can't be cleaned up
 * (see PostgresTableReader::CleanupIfNeeded). The query is never aborted then, so the hold ends after
 * FAILED_WORK_GRACE. When aborting the query takes longer than that, the queued work runs like it did before.
 */
bool
HoldQueuedWork(DispatcherState &state) {
	if (!state.work_failed) {
		return false;
	}

	// Only the main thread changes the scopes
	std::vector<duckdb::ClientContext *> contexts;
	for (auto &entry : state.scopes) {
		contexts.push_back(entry.context);
	}
	if (QueryIsAborting(state, contexts)) {
		std::lock_guard<std::mutex> lock(state.mutex);
		FailQueuedWork(state);
		return true;
	}

	if (std::chrono::steady_clock::now() - state.work_failed_at < FAILED_WORK_GRACE) {
		return true;
	}
	state.work_failed = false;
	return false;
}

/*
 * Logs a message through Postgres. Must be called on the main thread.
 */
void
EmitLog(int elevel, const char *filename, int lineno, const char *funcname, const char *message) {
	if (!message_level_is_interesting(elevel)) {
		return;
	}
	std::lock_guard<std::recursive_mutex> lock(GlobalProcessLock::GetLock());
	// errfinish ends with CHECK_FOR_INTERRUPTS, which can raise a Postgres error (e.g. a cancel or an error from a
	// parallel worker). That would longjmp out of the C++ caller, which can be a destructor, so hold interrupts while
	// logging. They are processed at the next CHECK_FOR_INTERRUPTS.
	InterruptHoldoffCount++;
	if (errstart(elevel, nullptr)) {
		errmsg_internal("%s", message);
		errfinish(filename, lineno, funcname);
	}
	InterruptHoldoffCount--;
}

/*
 * Logs the messages that DuckDB threads logged while the main thread couldn't. Must be called on the main thread.
 */
void
EmitDeferredLogs(DispatcherState &state) {
	if (!state.has_deferred_logs.load(std::memory_order_acquire)) {
		return;
	}

	std::vector<DeferredLog> logs;
	size_t dropped;
	{
		std::lock_guard<std::mutex> lock(state.mutex);
		logs.swap(state.deferred_logs);
		dropped = state.dropped_logs;
		state.dropped_logs = 0;
		state.has_deferred_logs = false;
	}

	for (auto &log : logs) {
		EmitLog(log.elevel, log.filename, log.lineno, log.funcname, log.message.c_str());
	}
	if (dropped > 0) {
		auto message = "(PGDuckDB/MainThreadDispatcher) " + std::to_string(dropped) +
		               " messages that DuckDB threads logged were dropped";
		EmitLog(WARNING, __FILE__, __LINE__, __func__, message.c_str());
	}
}

std::string FormatMessage(const char *fmt, va_list args) __attribute__((format(printf, 1, 0)));

std::string
FormatMessage(const char *fmt, va_list args) {
	char buffer[512];
	va_list args_copy;
	va_copy(args_copy, args);
	int len = vsnprintf(buffer, sizeof(buffer), fmt, args_copy);
	va_end(args_copy);
	if (len < 0) {
		return fmt;
	}
	if (static_cast<size_t>(len) < sizeof(buffer)) {
		return std::string(buffer, len);
	}
	std::string message(len, '\0');
	vsnprintf(&message[0], len + 1, fmt, args);
	return message;
}

/*
 * Runs queued work on the main thread. Postgres errors that it raises (and that it didn't turn into exceptions
 * already) are turned into exceptions, which are rethrown in the waiting thread.
 */
void
RunWork(PendingWork &work) {
	try {
		PostgresLambdaGuard("RunOnMainThread", [&work]() { work.function(work.arg); });
	} catch (...) {
		work.error = std::current_exception();
	}
}

} // namespace

bool
MainThreadDispatcher::IsMainThread() {
	return pthread_equal(pthread_self(), main_thread);
}

void
MainThreadDispatcher::Dispatch(WorkFunction function, void *arg) {
	auto &state = GetState();
	PendingWork work(function, arg);
	std::unique_lock<std::mutex> lock(state.mutex);
	if (state.scopes.empty()) {
		throw duckdb::Exception(duckdb::ExceptionType::EXECUTOR,
		                        "Postgres code can only run on the main thread of the backend, which doesn't execute "
		                        "a DuckDB query right now");
	}

	state.queue.push_back(&work);
	state.has_pending = true;

	lock.unlock();
	auto spin_end = std::chrono::steady_clock::now() + SPIN_DURATION;
	while (!work.done.load(std::memory_order_acquire) && std::chrono::steady_clock::now() < spin_end) {
		std::this_thread::yield();
	}
	lock.lock();

	state.sleeping_waiters++;
	while (!state.work_done.wait_for(lock, ABORT_CHECK_INTERVAL, [&work]() { return work.done.load(); })) {
		if (work.started) {
			// The main thread runs it, so it will finish. The exception is a FATAL error raised in the work, after
			// which the main thread exits the process without returning here. Nothing waits for DuckDB threads to
			// finish when the process exits, so this thread just keeps waiting until it is gone.
			continue;
		}

		std::vector<duckdb::ClientContext *> contexts;
		for (auto &entry : state.scopes) {
			contexts.push_back(entry.context);
		}
		lock.unlock();
		bool aborting = QueryIsAborting(state, contexts);
		lock.lock();
		if (aborting && !work.started && !work.done) {
			state.queue.erase(std::find(state.queue.begin(), state.queue.end(), &work));
			state.has_pending = !state.queue.empty();
			state.sleeping_waiters--;
			throw duckdb::InterruptException();
		}
	}
	state.sleeping_waiters--;

	if (work.error) {
		std::rethrow_exception(work.error);
	}
}

void
LogMessage(int elevel, const char *filename, int lineno, const char *funcname, const char *fmt, ...) {
	bool is_main_thread = MainThreadDispatcher::IsMainThread();
	if (is_main_thread && !message_level_is_interesting(elevel)) {
		return;
	}

	va_list args;
	va_start(args, fmt);
	std::string message = FormatMessage(fmt, args);
	va_end(args);

	if (is_main_thread) {
		EmitLog(elevel, filename, lineno, funcname, message.c_str());
		return;
	}

	// Keep the message until the main thread logs it: at its next ProcessPending() while it executes a query, when a
	// scope is opened or closed, or at the end of the transaction. Unlike other work for the main thread, this doesn't
	// wait for the main thread, so logging never blocks a DuckDB thread.
	auto &state = GetState();
	std::lock_guard<std::mutex> lock(state.mutex);
	if (state.deferred_logs.size() < MAX_DEFERRED_LOGS) {
		state.deferred_logs.push_back(DeferredLog {elevel, filename, lineno, funcname, std::move(message)});
	} else {
		state.dropped_logs++;
	}
	state.has_deferred_logs = true;
}

void
MainThreadDispatcher::SetExiting() {
	GetState().exiting = true;
}

void
MainThreadDispatcher::AtTransactionEnd() {
	D_ASSERT(IsMainThread());
	auto &state = GetState();
	{
		std::lock_guard<std::mutex> lock(state.mutex);
		state.transaction_generation++;
	}
	EmitDeferredLogs(state);
}

void
MainThreadDispatcher::ProcessPending() {
	D_ASSERT(IsMainThread());
	auto &state = GetState();
	EmitDeferredLogs(state);
	if (!state.has_pending.load(std::memory_order_acquire)) {
		return;
	}
	if (HoldQueuedWork(state)) {
		return;
	}

	std::unique_lock<std::mutex> lock(state.mutex);
	while (!state.queue.empty()) {
		PendingWork *work = state.queue.front();
		state.queue.pop_front();
		state.has_pending = !state.queue.empty();
		work->started = true;
		lock.unlock();

		RunWork(*work);
		// The waiting thread destroys the work once it is done
		bool failed = work->error != nullptr;

		lock.lock();
		work->done.store(true, std::memory_order_release);
		if (state.sleeping_waiters > 0) {
			state.work_done.notify_all();
		}
		if (failed) {
			// The rest of the queue waits until it is known whether the query continues, see HoldQueuedWork
			state.work_failed = true;
			state.work_failed_at = std::chrono::steady_clock::now();
			break;
		}
	}
}

MainThreadDispatcher::Scope::Scope(duckdb::ClientContext &_context)
    : context(_context), accepting(true), query_failed(false), suspended(false), cleanups() {
	D_ASSERT(IsMainThread());
	auto &state = GetState();
	size_t stale_scopes = 0;
	{
		std::lock_guard<std::mutex> lock(state.mutex);
		// A scope never outlives the transaction it was opened in: its query is done or released when the transaction
		// ends. A scope of an earlier transaction is still registered only if a Postgres error longjmped past its
		// destructor, which C++ code must never let happen. Its Scope object may be gone, so it is dropped without
		// using it.
		auto stale = std::remove_if(state.scopes.begin(), state.scopes.end(), [&state](const ScopeEntry &entry) {
			return entry.transaction_generation != state.transaction_generation;
		});
		stale_scopes = state.scopes.end() - stale;
		state.scopes.erase(stale, state.scopes.end());
		if (stale_scopes > 0 && state.scopes.empty()) {
			FailQueuedWork(state);
		}
		if (state.scopes.empty()) {
			// Work that failed belonged to an earlier query
			state.work_failed = false;
		}
		state.scopes.push_back(ScopeEntry {this, &context, state.transaction_generation});
	}
	if (stale_scopes > 0) {
		pd_log(WARNING, "(PGDuckDB/MainThreadDispatcher) %zu scopes of an earlier transaction were not closed",
		       stale_scopes);
		D_ASSERT(stale_scopes == 0);
	}
	EmitDeferredLogs(state);
}

MainThreadDispatcher::Scope::~Scope() {
	Close();
}

void
MainThreadDispatcher::Scope::StopAccepting() {
	if (!accepting) {
		return;
	}
	accepting = false;

	auto &state = GetState();
	std::lock_guard<std::mutex> lock(state.mutex);
	auto entry = std::find_if(state.scopes.begin(), state.scopes.end(),
	                          [this](const ScopeEntry &scope_entry) { return scope_entry.scope == this; });
	if (entry == state.scopes.end()) {
		// It was dropped as stale (see Scope::Scope)
		return;
	}
	state.scopes.erase(entry);
	if (state.scopes.empty()) {
		// Work queued for an outer scope can still run, otherwise nobody would run it
		FailQueuedWork(state);
	}
}

void
MainThreadDispatcher::Scope::Close() {
	StopAccepting();

	auto to_run = std::move(cleanups);
	cleanups.clear();
	for (auto &cleanup : to_run) {
		try {
			cleanup(query_failed);
		} catch (std::exception &ex) {
			pd_log(LOG, "(PGDuckDB/MainThreadDispatcher) Failed to clean up after a DuckDB query: %s",
			       duckdb::ErrorData(ex).RawMessage().c_str());
		}
	}
	EmitDeferredLogs(GetState());
}

void
MainThreadDispatcher::Scope::AddCleanup(std::function<void(bool query_failed)> cleanup) {
	D_ASSERT(IsMainThread());
	cleanups.push_back(std::move(cleanup));
}

void
MainThreadDispatcher::Scope::MarkQueryFailed() {
	query_failed = true;
}

void
MainThreadDispatcher::Scope::SetSuspended(bool _suspended) {
	suspended = _suspended;
}

bool
MainThreadDispatcher::HasSuspendedCleanups() {
	D_ASSERT(IsMainThread());
	auto &state = GetState();
	std::lock_guard<std::mutex> lock(state.mutex);
	return std::any_of(state.scopes.begin(), state.scopes.end(), [&state](const ScopeEntry &entry) {
		// The Scope object of an earlier transaction may be gone (see Scope::Scope)
		return entry.transaction_generation == state.transaction_generation && entry.scope->suspended &&
		       !entry.scope->cleanups.empty();
	});
}

MainThreadDispatcher::Scope *
MainThreadDispatcher::Scope::Current() {
	D_ASSERT(IsMainThread());
	auto &state = GetState();
	std::lock_guard<std::mutex> lock(state.mutex);
	return state.scopes.empty() ? nullptr : state.scopes.back().scope;
}

} // namespace pgduckdb
