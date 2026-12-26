#pragma once

#include <functional>
#include <optional>
#include <type_traits>
#include <utility>
#include <vector>

namespace duckdb {
class ClientContext;
}

namespace pgduckdb {

/*
 * Runs Postgres code that DuckDB threads need on the backend main thread.
 *
 * Postgres is single threaded, and some of its code, as well as the code of other extensions, only works when it is
 * called from the main thread of the backend:
 *
 *   - On macOS sigprocmask() changes the signal mask of all threads of the process. Postgres uses it to save and
 *     restore the signal mask, e.g. in dsm_impl_posix_resize() when a parallel scan is set up. When that runs on a
 *     DuckDB thread, which has all signals blocked, the main thread ends up with all signals blocked as well, and
 *     e.g. waits forever for its parallel workers to finish.
 *   - Extensions built with pgrx (e.g. ParadeDB) panic when they are called from a thread other than the one that
 *     first called into them. Postgres scans for DuckDB run the planner and executor hooks of other extensions.
 *
 * So DuckDB threads never call Postgres themselves. They queue the work with RunOnMainThread() and wait until the
 * main thread has run it. The main thread runs queued work while it drives the execution of a DuckDB query, in
 * between the DuckDB tasks that it executes itself. This only works while a Scope is open, see below. The
 * PostgresFunctionGuard and PostgresMemberGuard wrappers dispatch the calls they wrap automatically.
 */
class MainThreadDispatcher {
public:
	/*
	 * Whether the calling thread is the main thread of the backend.
	 */
	static bool IsMainThread();

	/*
	 * Runs func on the main thread and returns its result. On the main thread func runs directly. On other threads
	 * the calling thread waits until the main thread has run func, and exceptions thrown by func are rethrown here.
	 *
	 * Throws if no Scope is open, or if the query fails or is cancelled before the main thread started running
	 * func: DuckDB then waits for all its tasks to finish, instead of letting the main thread run queued work. The
	 * calling thread must not hold the GlobalProcessLock, which the main thread needs for running Postgres code.
	 */
	template <typename Func>
	static auto
	RunOnMainThread(Func &&func) -> decltype(func()) {
		using ResultType = decltype(func());
		if (IsMainThread()) {
			return func();
		}

		if constexpr (std::is_void_v<ResultType>) {
			Dispatch(&CallFunction<std::remove_reference_t<Func>>, &func);
		} else {
			std::optional<ResultType> result;
			auto store_result = [&func, &result]() {
				result.emplace(func());
			};
			Dispatch(&CallFunction<decltype(store_result)>, &store_result);
			return std::move(*result);
		}
	}

	/*
	 * Runs all queued work. Must only be called on the main thread, while a Scope is open. This is cheap when nothing
	 * is queued, so it can be called often.
	 *
	 * When work fails, the rest of the queue is left for a later call, and is not run at all if the failure aborts the
	 * query.
	 */
	static void ProcessPending();

	/*
	 * Called on the main thread at the end of every transaction. Logs the messages of DuckDB threads that the main
	 * thread couldn't log yet, and lets Scope::Scope recognize scopes of earlier transactions.
	 */
	static void AtTransactionEnd();

	/*
	 * Called on the main thread when the backend starts to exit, which makes the DuckDB threads that wait for the
	 * main thread give up.
	 */
	static void SetExiting();

	/*
	 * Whether a suspended scope (see Scope::SetSuspended) has cleanup functions, i.e. whether DuckDB still uses
	 * Postgres resources of a query that isn't executing right now. Must be called on the main thread.
	 */
	static bool HasSuspendedCleanups();

	/*
	 * While a Scope is open, the main thread drives the execution of a DuckDB query and runs the work that DuckDB
	 * threads queue (it has to call ProcessPending() regularly). Scopes can be nested.
	 *
	 * A scope must stop accepting work before anything waits for the DuckDB tasks of the query to finish without
	 * running queued work, e.g. before destroying the query result or cancelling the query. Otherwise a task waiting
	 * for the main thread could never finish. StopAccepting() makes waiting threads give up.
	 *
	 * When the scope is destroyed, it runs the cleanup functions registered with AddCleanup().
	 *
	 * Queued work and cleanups are not tracked per scope, because only one scope can have a query that DuckDB
	 * threads execute: DuckDB allows only one open result per connection and refuses to start another query, so a
	 * scope that is opened while another query is open fails right away. A scope is closed as soon as its query is
	 * done, also for a streamed result (see FetchChunk), and InterruptIfOpen() makes the threads that still wait for
	 * the main thread give up before a query that is still executing is destroyed.
	 */
	class Scope {
	public:
		explicit Scope(duckdb::ClientContext &context);
		~Scope();

		Scope(const Scope &) = delete;
		Scope(Scope &&) = delete;
		Scope &operator=(const Scope &) = delete;
		Scope &operator=(Scope &&) = delete;

		/*
		 * Stops accepting work. When no other scope is open, the work that is still queued fails, and later calls to
		 * RunOnMainThread() on DuckDB threads throw. Idempotent.
		 */
		void StopAccepting();

		/*
		 * Stops accepting work and runs the cleanup functions. Only call this when DuckDB doesn't execute the query
		 * anymore. Idempotent.
		 */
		void Close();

		/*
		 * Registers a function that the main thread runs when the scope is closed, after DuckDB finished executing
		 * the query. Postgres resources that DuckDB objects use should be released here instead of in the
		 * destructors of these objects, which can run on DuckDB threads. The argument tells whether the query failed
		 * (see MarkQueryFailed). Must be called on the main thread.
		 */
		void AddCleanup(std::function<void(bool query_failed)> cleanup);

		/*
		 * Marks the query as failed: it failed, was cancelled, or its result is destroyed before it finished. The
		 * cleanup functions then don't need to wait for anything that only a successful query needs, e.g. the
		 * parallel workers of a Postgres scan to finish.
		 */
		void MarkQueryFailed();

		/*
		 * Sets whether the main thread stopped driving the query, although it isn't done: the result is streamed,
		 * and Postgres runs other code until it needs the next rows.
		 */
		void SetSuspended(bool suspended);

		/*
		 * The innermost open scope, or nullptr. Must be called on the main thread.
		 */
		static Scope *Current();

		duckdb::ClientContext &context;

	private:
		friend class MainThreadDispatcher;

		bool accepting;
		bool query_failed;
		bool suspended;
		std::vector<std::function<void(bool query_failed)>> cleanups;
	};

private:
	using WorkFunction = void (*)(void *);

	template <typename Func>
	static void
	CallFunction(void *func) {
		(*static_cast<Func *>(func))();
	}

	static void Dispatch(WorkFunction function, void *arg);
};

} // namespace pgduckdb
