
#include "duckdb.hpp"
#include "duckdb/common/exception/conversion_exception.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/main/query_result_stream.hpp"

#include "pgduckdb/logger.hpp"
#include "pgduckdb/pgduckdb_hooks.hpp"
#include "pgduckdb/pgduckdb_planner.hpp"
#include "pgduckdb/pgduckdb_types.hpp"
#include "pgduckdb/pgduckdb_utils.hpp"
#include "pgduckdb/pgduckdb_xact.hpp"
#include "pgduckdb/vendor/pg_explain.hpp"
#include "pgduckdb/pg/explain.hpp"
#include "pgduckdb/pg/interrupts.hpp"

extern "C" {
#include "postgres.h"
#include "miscadmin.h"
#include "storage/ipc.h"
#include "tcop/pquery.h"
#include "nodes/params.h"
#include "utils/ruleutils.h"
}

#include "pgduckdb/pgduckdb_node.hpp"
#include "pgduckdb/pgduckdb_duckdb.hpp"
#include "pgduckdb/utility/cpp_wrapper.hpp"
#include "pgduckdb/utility/main_thread_dispatcher.hpp"

bool duckdb_explain_analyze = false;
bool duckdb_explain_ctas = false;
duckdb::ProfilerPrintFormat duckdb_explain_format = duckdb::ProfilerPrintFormat::Default();

#define NEED_JSON_PLAN(explain_format) (explain_format == duckdb::ProfilerPrintFormat::JSON())

/* global variables */
CustomScanMethods duckdb_scan_scan_methods;

/* static variables */
static CustomExecMethods duckdb_scan_exec_methods;

typedef struct DuckdbScanState {
	CustomScanState css; /* must be first field */
	const CustomScan *custom_scan;
	const Query *query;
	ParamListInfo params;
	duckdb::Connection *duckdb_connection;
	duckdb::PreparedStatement *prepared_statement;
	// Whether the prepared statement is DuckDB's EXPLAIN of the query, rather than the query itself
	bool is_explain_query;
	bool is_executed;
	bool fetch_next;
	duckdb::unique_ptr<duckdb::QueryResult> query_results;
	duckdb::unique_ptr<duckdb::QueryResultStream<>> query_stream;
	// Open while DuckDB executes the query, see MainThreadDispatcher. Must stop accepting work before the result is
	// destroyed.
	duckdb::unique_ptr<pgduckdb::MainThreadDispatcher::Scope> dispatch_scope;
	duckdb::idx_t column_count;
	duckdb::unique_ptr<duckdb::DataChunk> current_data_chunk;
	duckdb::idx_t current_row;
	MemoryContextCallback release_callback;
} DuckdbScanState;

/*
 * Destroys the DuckDB objects of the scan. An open DuckDB result blocks the
 * connection for any later query, so this must always happen, also when the
 * scan doesn't finish.
 */
static void
ReleaseDuckdbResources(DuckdbScanState *state) {
	if (state->dispatch_scope) {
		// Destroying an unfinished result waits for the DuckDB tasks of the query, which must not wait for this
		// thread then
		state->dispatch_scope->StopAccepting();
	}
	bool interrupted = false;
	bool failed = false;
	if (state->query_stream) {
		interrupted |= pgduckdb::InterruptIfOpen(*state->duckdb_connection->context, *state->query_stream);
		failed |= state->query_stream->HasError();
	}
	if (state->query_results) {
		interrupted |= pgduckdb::InterruptIfOpen(*state->duckdb_connection->context, *state->query_results);
		failed |= state->query_results->HasError();
	}
	if (state->dispatch_scope && (interrupted || failed)) {
		state->dispatch_scope->MarkQueryFailed();
	}
	state->query_results.reset();
	state->query_stream.reset();
	if (interrupted) {
		state->duckdb_connection->context->ClearInterrupt();
	}
	state->current_data_chunk.reset();
	// Cleans up the Postgres scans that DuckDB didn't finish
	state->dispatch_scope.reset();

	if (state->prepared_statement) {
		delete state->prepared_statement;
		state->prepared_statement = nullptr;
	}
}

static void
CleanupDuckdbScanState(DuckdbScanState *state) {
	MemoryContextReset(state->css.ss.ps.ps_ExprContext->ecxt_per_tuple_memory);
	ExecClearTuple(state->css.ss.ss_ScanTupleSlot);
	ReleaseDuckdbResources(state);
}

/*
 * When a transaction (or the statement) aborts, Postgres does not shut down
 * the executor, so EndCustomScan is not called. It only deletes the
 * executor's memory, which is where we release our DuckDB objects instead.
 * Otherwise the open result of e.g. an unfinished cursor would make every
 * later DuckDB query in the session fail. Nothing remains to be done here
 * after a normal EndCustomScan.
 */
static void
ReleaseDuckdbResourcesCallback(void *arg) {
	if (proc_exit_inprogress) {
		/*
		 * The backend exits, e.g. because it was terminated. That can happen
		 * in the middle of a DuckDB task that runs Postgres code, which holds
		 * locks of DuckDB that destroying its objects needs. The process
		 * exits anyway, so leave them alone.
		 */
		return;
	}
	try {
		ReleaseDuckdbResources((DuckdbScanState *)arg);
	} catch (std::exception &ex) {
		pd_log(LOG, "(PGDuckDB/ReleaseDuckdbResourcesCallback) Failed to release DuckDB resources: %s",
		       duckdb::ErrorData(ex).RawMessage().c_str());
	}
}

/* static callbacks */
static Node *Duckdb_CreateCustomScanState(CustomScan *cscan);
static void Duckdb_BeginCustomScan(CustomScanState *node, EState *estate, int eflags);
static TupleTableSlot *Duckdb_ExecCustomScan(CustomScanState *node);
static void Duckdb_EndCustomScan(CustomScanState *node);
static void Duckdb_ReScanCustomScan(CustomScanState *node);
static void Duckdb_ExplainCustomScan(CustomScanState *node, List *ancestors, ExplainState *es);
static inline void formatDuckDbPlanForPG(const char *duckdb_plan, ExplainState *es);

static Node *
Duckdb_CreateCustomScanState(CustomScan *cscan) {
	DuckdbScanState *duckdb_scan_state = (DuckdbScanState *)newNode(sizeof(DuckdbScanState), T_CustomScanState);
	CustomScanState *custom_scan_state = &duckdb_scan_state->css;
	duckdb_scan_state->custom_scan = cscan;

	duckdb_scan_state->query = (const Query *)linitial(cscan->custom_private);
	custom_scan_state->methods = &duckdb_scan_exec_methods;
	return (Node *)custom_scan_state;
}

static void
Duckdb_BeginCustomScan_Cpp(CustomScanState *cscanstate, EState *estate, int /*eflags*/) {
	DuckdbScanState *duckdb_scan_state = (DuckdbScanState *)cscanstate;

	duckdb_scan_state->release_callback.func = ReleaseDuckdbResourcesCallback;
	duckdb_scan_state->release_callback.arg = duckdb_scan_state;
	MemoryContextRegisterResetCallback(estate->es_query_cxt, &duckdb_scan_state->release_callback);

	StringInfo explain_prefix = makeStringInfo();

	bool is_explain_query = ActivePortal && ActivePortal->commandTag == CMDTAG_EXPLAIN;

	if (is_explain_query) {
		appendStringInfoString(explain_prefix, "EXPLAIN ");

		if (NEED_JSON_PLAN(duckdb_explain_format))
			appendStringInfoChar(explain_prefix, '(');

		if (duckdb_explain_analyze) {
			if (duckdb_explain_ctas) {
				throw duckdb::NotImplementedException(
				    "Cannot use EXPLAIN ANALYZE with CREATE TABLE ... AS when using DuckDB execution");
			}
			if (NEED_JSON_PLAN(duckdb_explain_format))
				appendStringInfoString(explain_prefix, "ANALYZE, ");
			else
				appendStringInfoString(explain_prefix, "ANALYZE ");
		}

		if (NEED_JSON_PLAN(duckdb_explain_format)) {
			appendStringInfoString(explain_prefix, "FORMAT JSON )");
		}
	}

	duckdb::unique_ptr<duckdb::PreparedStatement> prepared_query =
	    DuckdbPrepare(duckdb_scan_state->query, explain_prefix->data);

	if (prepared_query->HasError()) {
		// Rethrow the error itself instead of its message, so that a Postgres error keeps its SQLSTATE, detail and hint
		prepared_query->GetErrorObject().Throw("DuckDB re-planning failed: ");
	}

	if (!is_explain_query) {
		auto &prepared_result_types = prepared_query->GetTypes();

		size_t target_list_length = static_cast<size_t>(list_length(duckdb_scan_state->custom_scan->custom_scan_tlist));

		if (prepared_result_types.size() != target_list_length) {
			elog(ERROR,
			     "(PGDuckDB/CreatePlan) Number of columns returned by DuckDB query changed between planning and "
			     "execution, expected %zu got %zu",
			     target_list_length, prepared_result_types.size());
		}

		for (size_t i = 0; i < prepared_result_types.size(); i++) {
			Oid postgres_column_oid = pgduckdb::GetPostgresDuckDBType(prepared_result_types[i], true);

			TargetEntry *target_entry =
			    list_nth_node(TargetEntry, duckdb_scan_state->custom_scan->custom_scan_tlist, i);
			Var *var = castNode(Var, target_entry->expr);
			if (var->vartype != postgres_column_oid) {
				elog(ERROR, "Types returned by duckdb query changed between planning and execution, expected %d got %d",
				     var->vartype, postgres_column_oid);
			}
		}
	}

	duckdb_scan_state->duckdb_connection = pgduckdb::DuckDBManager::GetConnection();
	duckdb_scan_state->prepared_statement = prepared_query.release();
	duckdb_scan_state->params = estate->es_param_list_info;
	duckdb_scan_state->is_explain_query = is_explain_query;
	duckdb_scan_state->is_executed = false;
	duckdb_scan_state->fetch_next = true;
}

void
Duckdb_BeginCustomScan(CustomScanState *cscanstate, EState *estate, int eflags) {
	InvokeCPPFunc(Duckdb_BeginCustomScan_Cpp, cscanstate, estate, eflags);
}

static duckdb::unique_ptr<duckdb::DataChunk>
FetchChunk(DuckdbScanState *state) {
	if (!state->query_stream) {
		return state->query_results->Fetch();
	}

	// DuckDB threads still execute the query, and can wait for this thread to run their Postgres code (see
	// MainThreadDispatcher). QueryResultStream::Fetch() would execute tasks until a chunk is available, without
	// running that work. So this executes the tasks itself.
	auto &stream = *state->query_stream;
	duckdb::unique_ptr<duckdb::DataChunk> chunk;
	if (state->dispatch_scope) {
		state->dispatch_scope->SetSuspended(false);
	}
	while (true) {
		pgduckdb::MainThreadDispatcher::ProcessPending();
		auto result_state = stream.TryFetch(chunk);
		if (chunk) {
			chunk->Flatten();
			if (state->dispatch_scope) {
				state->dispatch_scope->SetSuspended(true);
			}
			return chunk;
		}
		if (result_state == duckdb::QueryResultState::FINISHED) {
			if (state->dispatch_scope) {
				// DuckDB doesn't use the Postgres scans of the query anymore, so release them now instead of when
				// the result is destroyed, which can be much later, e.g. for a cursor
				state->dispatch_scope->Close();
				state->dispatch_scope.reset();
			}
			return nullptr;
		}
		if (result_state == duckdb::QueryResultState::EXECUTION_ERROR) {
			stream.GetErrorObject().Throw();
		}
		if (pgduckdb::pg::QueryInterruptPending(true)) {
			// The next chunk can take arbitrarily long, and Postgres only checks for interrupts once it gets a row.
			// Stop the query and clean up before raising the error: when the backend is terminated, the process exits
			// there.
			ReleaseDuckdbResources(state);
			pgduckdb::ThrowQueryInterrupt("FetchChunk");
		}
		stream.ExecuteTask();
	}
}

static void
ExecuteQuery(DuckdbScanState *state) {
	// Planning the query checked this too, but a cursor only executes its query at the first fetch
	pgduckdb::CheckNotInSubTransaction();

	auto &prepared = *state->prepared_statement;
	auto pg_params = state->params;
	const auto num_params = pg_params ? pg_params->numParams : 0;
	duckdb::identifier_map_t<duckdb::BoundParameterData> named_values;

	for (int i = 0; i < num_params; i++) {
		ParamExternData *pg_param;
		ParamExternData tmp_workspace;
		duckdb::Value duckdb_param;

		/* give hook a chance in case parameter is dynamic */
		if (pg_params->paramFetch != NULL) {
			pg_param = pg_params->paramFetch(pg_params, i + 1, false, &tmp_workspace);
		} else {
			pg_param = &pg_params->params[i];
		}

		if (prepared.GetNamedParameterMap().count(duckdb::Identifier(duckdb::to_string(i + 1))) == 0) {
			continue;
		}

		if (pg_param->isnull) {
			duckdb_param = duckdb::Value();
		} else if (OidIsValid(pg_param->ptype)) {
			duckdb_param = pgduckdb::ConvertPostgresParameterToDuckValue(pg_param->value, pg_param->ptype);
		} else {
			std::ostringstream oss;
			oss << "parameter '" << i << "' has an invalid type (" << pg_param->ptype << ") during query execution";
			throw duckdb::Exception(duckdb::ExceptionType::EXECUTOR, oss.str().c_str());
		}
		named_values[duckdb::Identifier(duckdb::to_string(i + 1))] = duckdb::BoundParameterData(duckdb_param);
	}

	// Set `allow_stream_result` to false if the query contains a Postgres table to force a fully materialized DuckDB
	// result. This is required for cases like CTAS from a Postgres table, where allowing streaming results could lead
	// to race conditions on Postgres resources.
	// Checkout discussion: https://github.com/duckdb/pg_duckdb/discussions/866
	bool allow_stream_result = !pgduckdb::ContainsPostgresTable((Node *)state->query, NULL);

	// While DuckDB executes the query, this thread runs the Postgres code of DuckDB threads (see
	// MainThreadDispatcher). DuckDB can start executing the query, and set up Postgres scans, during Submit.
	auto dispatch_scope = duckdb::make_uniq<pgduckdb::MainThreadDispatcher::Scope>(*state->duckdb_connection->context);
	duckdb::unique_ptr<duckdb::QueryResult> pending;
	// Whether this function interrupted the query, see below
	bool interrupted = false;
	try {
		pending = prepared.Submit(named_values);
		if (pending->HasError()) {
			return pending->ThrowError();
		}
		if (!allow_stream_result) {
			pending->Materialize();
		}

		auto execution_result = duckdb::QueryResultState::NOT_READY;
		while (true) {
			pgduckdb::MainThreadDispatcher::ProcessPending();
			execution_result = pending->ExecuteTask();
			if (allow_stream_result ? duckdb::IsObservable(execution_result) : duckdb::IsTerminal(execution_result)) {
				break;
			}

			// Postgres does not get to check for interrupts while DuckDB executes the query. So check here whether the
			// query was cancelled or the backend terminated, in between the DuckDB tasks that this thread runs.
			if (pgduckdb::pg::QueryInterruptPending(true)) {
				// CancelTasks() below waits for all tasks, so the ones that wait for this thread have to give up
				dispatch_scope->StopAccepting();
				auto &connection = state->duckdb_connection;
				// Send an interrupt
				connection->Interrupt();
				interrupted = true;
				auto &executor = duckdb::Executor::Get(*connection->context);
				// Wait for all tasks to terminate
				executor.CancelTasks();

				try {
					// When the "Query cancelled" exception below is thrown,
					// various destructors are called, among which `PostgresTableReader`'s
					// which cleanup the PG state. If an exception is thrown during
					// the stack unwinding and call to PG function, it results in an
					// undefined behavior which materialize as a process crash.
					// So to avoid that, we eagerly consume the pending tasks.
					do {
						execution_result = pending->ExecuteTask();
					} while (!duckdb::IsTerminal(execution_result) &&
					         execution_result != duckdb::QueryResultState::NO_TASKS_AVAILABLE);

					pending->Close();
				} catch (std::exception &ex) {
				}
				// Raise the Postgres error of the interrupt. It tells why the query was cancelled (user request,
				// statement or lock timeout), like a cancel that arrives while a Postgres scan runs Postgres code. When
				// the backend is terminated, the process exits there.
				pgduckdb::ThrowQueryInterrupt("ExecuteQuery");
			}
		}

		if (execution_result == duckdb::QueryResultState::EXECUTION_ERROR) {
			return pending->ThrowError();
		}

		state->column_count = pending->ColumnCount();
		if (allow_stream_result) {
			state->query_stream = duckdb::make_uniq<duckdb::QueryResultStream<>>(std::move(pending));
			// DuckDB threads keep executing the query while the result is streamed
			state->dispatch_scope = std::move(dispatch_scope);
			state->dispatch_scope->SetSuspended(true);
		} else {
			// The result is complete, DuckDB doesn't use the Postgres scans of the query anymore
			dispatch_scope->Close();
			state->query_results = std::move(pending);
		}
	} catch (...) {
		// Destroying an unfinished result waits for the DuckDB tasks of the query, which must not wait for this thread
		// then. The scope cleans up the Postgres scans after that.
		if (dispatch_scope) {
			dispatch_scope->MarkQueryFailed();
			dispatch_scope->StopAccepting();
		}
		if (pending) {
			interrupted |= pgduckdb::InterruptIfOpen(*state->duckdb_connection->context, *pending);
		}
		pending.reset();
		// The query is gone, so its interrupt must not interrupt anything that runs before the next query. Only clear
		// an interrupt that this function raised: when Submit was refused because another result is open, the flag
		// can be the abort signal of that other query.
		if (interrupted) {
			state->duckdb_connection->context->ClearInterrupt();
		}
		throw;
	}
	state->is_executed = true;
}

/*
 * Holds off query cancel interrupts while DuckDB is executing the query, or
 * while we're converting or cleaning up its results. A cancel request is
 * instead detected by polling for it in ExecuteQuery and FetchChunk (see
 * pg::QueryInterruptPending), which stop the DuckDB query and then raise the
 * error.
 *
 * This is deliberately scoped to our own CustomScan callbacks and not held
 * from BeginCustomScan to EndCustomScan. In between, Postgres runs the parent
 * nodes of our scan (e.g. the ModifyTable node of an INSERT ... SELECT into a
 * Postgres table). That code needs to be able to process interrupts, and some
 * of it (e.g. SP-GiST index insertion) asserts that it can.
 */
struct CancelInterruptsHoldoffGuard {
	CancelInterruptsHoldoffGuard() {
		HOLD_CANCEL_INTERRUPTS();
	}

	~CancelInterruptsHoldoffGuard() {
		/*
		 * A Postgres error that we catch and continue after used to leave
		 * QueryCancelHoldoffCount at 0, because errfinish resets it. The
		 * guards now restore it, but in case there's another such path, make
		 * sure that users without assert builds don't make it negative in
		 * production.
		 */
#ifdef USE_ASSERT_CHECKING
		RESUME_CANCEL_INTERRUPTS();
#else
		if (QueryCancelHoldoffCount > 0) {
			RESUME_CANCEL_INTERRUPTS();
		}
#endif
	}

	CancelInterruptsHoldoffGuard(const CancelInterruptsHoldoffGuard &) = delete;
	CancelInterruptsHoldoffGuard &operator=(const CancelInterruptsHoldoffGuard &) = delete;
};

static TupleTableSlot *
Duckdb_ExecCustomScan_Cpp(CustomScanState *node) {
	CancelInterruptsHoldoffGuard cancel_holdoff_guard;
	DuckdbScanState *duckdb_scan_state = (DuckdbScanState *)node;
	ProjectionInfo *projInfo = duckdb_scan_state->css.ss.ps.ps_ProjInfo;
	ExprContext *econtext = duckdb_scan_state->css.ss.ps.ps_ExprContext;

	try {
		TupleTableSlot *slot = duckdb_scan_state->css.ss.ss_ScanTupleSlot;
		MemoryContext old_context;

		if (ActivePortal && ActivePortal->commandTag == CMDTAG_EXPLAIN) {
			ExecClearTuple(slot);
			return slot;
		}

		bool already_executed = duckdb_scan_state->is_executed;
		if (!already_executed) {
			ExecuteQuery(duckdb_scan_state);
		}

		if (duckdb_scan_state->fetch_next) {
			duckdb_scan_state->current_data_chunk = FetchChunk(duckdb_scan_state);
			duckdb_scan_state->current_row = 0;
			duckdb_scan_state->fetch_next = false;
			if (!duckdb_scan_state->current_data_chunk || duckdb_scan_state->current_data_chunk->size() == 0) {
				MemoryContextReset(duckdb_scan_state->css.ss.ps.ps_ExprContext->ecxt_per_tuple_memory);
				ExecClearTuple(slot);
				return slot;
			}
		}

		MemoryContextReset(duckdb_scan_state->css.ss.ps.ps_ExprContext->ecxt_per_tuple_memory);
		ExecClearTuple(slot);

		/* MemoryContext used for allocation */
		old_context = MemoryContextSwitchTo(duckdb_scan_state->css.ss.ps.ps_ExprContext->ecxt_per_tuple_memory);

		for (idx_t col = 0; col < duckdb_scan_state->column_count; col++) {
			// FIXME: we should not use the Value API here, it's complicating the LIST conversion logic
			auto value = duckdb_scan_state->current_data_chunk->GetValue(col, duckdb_scan_state->current_row);
			if (value.IsNull()) {
				slot->tts_isnull[col] = true;
			} else {
				slot->tts_isnull[col] = false;
				if (!pgduckdb::ConvertDuckToPostgresValue(slot, value, col)) {
					throw duckdb::ConversionException("Value conversion failed");
				}
			}
		}

		MemoryContextSwitchTo(old_context);

		duckdb_scan_state->current_row++;
		if (duckdb_scan_state->current_row >= duckdb_scan_state->current_data_chunk->size()) {
			duckdb_scan_state->current_data_chunk.reset();
			duckdb_scan_state->fetch_next = true;
		}

		ExecStoreVirtualTuple(slot);
		if (projInfo) {
			econtext->ecxt_scantuple = slot;
			return ExecProject(projInfo);
		}
		return slot;
	} catch (std::exception &ex) {
		/*
		 * In case any error happens we need to still cleanup the scan state,
		 * otherwise we do not clean up the prepared statement and various
		 * other DuckDB objects.
		 *
		 * NOTE: We only clean this up on error, not on success. On success we
		 * still need these objects to be around for the next call to
		 * ExecCustomScan. If the full scan completes successfully, the cleanup
		 * will be done in EndCustomScan.
		 */
		CleanupDuckdbScanState(duckdb_scan_state);
		throw;
	}
}

static TupleTableSlot *
Duckdb_ExecCustomScan(CustomScanState *node) {
	return InvokeCPPFunc(Duckdb_ExecCustomScan_Cpp, node);
}

static void
Duckdb_EndCustomScan_Cpp(CustomScanState *node) {
	CancelInterruptsHoldoffGuard cancel_holdoff_guard;
	DuckdbScanState *duckdb_scan_state = (DuckdbScanState *)node;
	CleanupDuckdbScanState(duckdb_scan_state);
}

void
Duckdb_EndCustomScan(CustomScanState *node) {
	InvokeCPPFunc(Duckdb_EndCustomScan_Cpp, node);
}

void
Duckdb_ReScanCustomScan(CustomScanState * /*node*/) {
}

static void
Duckdb_ExplainCustomScan_Cpp(CustomScanState *node, ExplainState *es) {
	CancelInterruptsHoldoffGuard cancel_holdoff_guard;
	/*
	 * XXX: The code to set duckdb_explain_analyze and duckdb_explain_format,
	 * is copied from ExplainOneQueryHook. Sadly that hook is not run for
	 * EXPLAIN EXECUTE ..., and the code here runs too late to actually impact
	 * the query that we send to DuckDB. However, putting it here as well is a
	 * hacky bandaid to make the code below not crash. And it has the
	 * sideeffect that if you run EXPLAIN EXECUTE twice in a row, you will get
	 * the intended output. Since EXPLAIN EXECUTE is pretty rare for people to
	 * run, we consider this fine for now.
	 */
	duckdb_explain_analyze = pgduckdb::pg::IsExplainAnalyze(es);
	duckdb_explain_format = pgduckdb::pg::DuckdbExplainFormat(es);

	DuckdbScanState *duckdb_scan_state = (DuckdbScanState *)node;
	/*
	 * Outside of an EXPLAIN statement, e.g. when auto_explain logs the plan of
	 * a query once it's done, the prepared statement is the query itself.
	 * Executing it here would run the query a second time, and auto_explain
	 * does that after the snapshot of the query is gone. So there's no DuckDB
	 * plan to show then.
	 */
	if (!duckdb_scan_state->is_explain_query) {
		return;
	}
	ExecuteQuery(duckdb_scan_state);

	auto chunk = FetchChunk(duckdb_scan_state);
	if (!chunk || chunk->size() == 0) {
		return;
	}

	/* Is it safe to hardcode this as result of DuckDB explain? */
	auto value = chunk->GetValue(1, 0).GetValue<duckdb::string>();

	/* Fully consume the stream */
	do {
		chunk = FetchChunk(duckdb_scan_state);
	} while (chunk && chunk->size() > 0);

	std::ostringstream explain_output;
	explain_output << "\n\n" << value << "\n";
	if (NEED_JSON_PLAN(duckdb_explain_format)) {

		// Formatting, copied formatting in JSON mode
		if (linitial_int(es->grouping_stack) != 0)
			appendStringInfoChar(es->str, ',');
		else
			linitial_int(es->grouping_stack) = 1;
		appendStringInfoChar(es->str, '\n');
		appendStringInfoSpaces(es->str, es->indent * 2);
		appendStringInfoString(es->str, "\"DuckDB Execution Plan\": ");
		formatDuckDbPlanForPG(value.c_str(), es);
	} else
		pgduckdb::pg::ExplainPropertyText("DuckDB Execution Plan", explain_output.str().c_str(), es);
}

static inline void
formatDuckDbPlanForPG(const char *duckdb_plan, ExplainState *es) {
	const char *ptr = duckdb_plan;
	while (*ptr != '\0') {
		appendStringInfoChar(es->str, *ptr);
		if (*ptr == '\n') {
			// Add indentation after each newline
			appendStringInfoSpaces(es->str, es->indent * 2);
		}

		ptr++;
	}
}

void
Duckdb_ExplainCustomScan(CustomScanState *node, List * /*ancestors*/, ExplainState *es) {
	InvokeCPPFunc(Duckdb_ExplainCustomScan_Cpp, node, es);
}

void
DuckdbInitNode() {
	/* setup scan methods */
	memset(&duckdb_scan_scan_methods, 0, sizeof(duckdb_scan_scan_methods));
	duckdb_scan_scan_methods.CustomName = "DuckDBScan";
	duckdb_scan_scan_methods.CreateCustomScanState = Duckdb_CreateCustomScanState;
	RegisterCustomScanMethods(&duckdb_scan_scan_methods);

	/* setup exec methods */
	memset(&duckdb_scan_exec_methods, 0, sizeof(duckdb_scan_exec_methods));
	duckdb_scan_exec_methods.CustomName = "DuckDBScan";

	duckdb_scan_exec_methods.BeginCustomScan = Duckdb_BeginCustomScan;
	duckdb_scan_exec_methods.ExecCustomScan = Duckdb_ExecCustomScan;
	duckdb_scan_exec_methods.EndCustomScan = Duckdb_EndCustomScan;
	duckdb_scan_exec_methods.ReScanCustomScan = Duckdb_ReScanCustomScan;

	duckdb_scan_exec_methods.EstimateDSMCustomScan = NULL;
	duckdb_scan_exec_methods.InitializeDSMCustomScan = NULL;
	duckdb_scan_exec_methods.ReInitializeDSMCustomScan = NULL;
	duckdb_scan_exec_methods.InitializeWorkerCustomScan = NULL;
	duckdb_scan_exec_methods.ShutdownCustomScan = NULL;

	duckdb_scan_exec_methods.ExplainCustomScan = Duckdb_ExplainCustomScan;
}
