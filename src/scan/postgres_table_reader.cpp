#include "pgduckdb/scan/postgres_table_reader.hpp"
#include "pgduckdb/pgduckdb_process_lock.hpp"
#include "pgduckdb/pgduckdb_utils.hpp"
#include "pgduckdb/pgduckdb_guc.hpp"
#include "pgduckdb/pgduckdb_hooks.hpp"
#include "pgduckdb/pg/interrupts.hpp"
#include "pgduckdb/utility/main_thread_dispatcher.hpp"
#include "pgduckdb/scan/postgres_worker_batch.hpp"

extern "C" {
#include "postgres.h"
#include "access/htup_details.h"
#include "access/parallel.h"
#include "miscadmin.h"
#include "access/xact.h"
#include "commands/explain.h"
#if PG_VERSION_NUM >= 180000
#include "commands/explain_format.h"
#include "commands/explain_state.h"
#endif
#include "executor/executor.h"
#include "executor/execParallel.h"
#include "executor/tqueue.h"
#include "optimizer/planmain.h"
#include "optimizer/planner.h"
#include "tcop/tcopprot.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"
#include "utils/wait_event.h"
#include "storage/latch.h"
#if PG_VERSION_NUM >= 190000
#include "storage/waiteventset.h"
#endif
}

#include "pgduckdb/vendor/pg_list.hpp"

#include <cmath>

namespace pgduckdb {

PostgresTableReader::PostgresTableReader()
    : table_scan_query(), table_scan_query_desc(nullptr), table_scan_planstate(nullptr),
      parallel_executor_info(nullptr), parallel_worker_readers(nullptr), slot(nullptr), nworkers_launched(0),
      nreaders(0), next_parallel_reader(0), entered_parallel_mode(false), cleaned_up(false), batch_relid(InvalidOid),
      batch_attnums(nullptr), worker_batches(false) {
}

void
PostgresTableReader::Init(std::string _table_scan_query, bool count_tuples_only) {
	table_scan_query = std::move(_table_scan_query);
	PostgresMemberGuard(PostgresTableReader::InitUnsafe, count_tuples_only);
}

void
PostgresTableReader::InitUnsafe(bool count_tuples_only) {
	const char *query_text = table_scan_query.c_str();
	List *raw_parsetree_list = pg_parse_query(query_text);
	Assert(list_length(raw_parsetree_list) == 1);
	RawStmt *raw_parsetree = linitial_node(RawStmt, raw_parsetree_list);

#if PG_VERSION_NUM >= 150000
	List *query_list = pg_analyze_and_rewrite_fixedparams(raw_parsetree, query_text, nullptr, 0, nullptr);
#else
	List *query_list = pg_analyze_and_rewrite(raw_parsetree, query_text, nullptr, 0, nullptr);
#endif

	Assert(list_length(query_list) == 1);
	Query *query = linitial_node(Query, query_list);

	Assert(list_length(query->rtable) == 1);
	RangeTblEntry *rte = linitial_node(RangeTblEntry, query->rtable);

	char persistence = get_rel_persistence(rte->relid);

	// The parallel workers convert the columns of the table to the same DuckDB types as the DuckDB table that scans
	// it, see WrapPlanInWorkerBatch. The scan query selects plain columns of the table, otherwise the workers send
	// the rows as Postgres tuples.
	batch_relid = rte->relid;
	batch_attnums = NIL;
	ListCell *lc;
	foreach (lc, query->targetList) {
		TargetEntry *target_entry = lfirst_node(TargetEntry, lc);
		if (!IsA(target_entry->expr, Var)) {
			batch_attnums = NIL;
			break;
		}
		batch_attnums = lappend_int(batch_attnums, castNode(Var, target_entry->expr)->varattno);
	}

	PlannedStmt *planned_stmt = PlanPostgresQuery(query, query_text, 0, nullptr);

	table_scan_query_desc = CreateQueryDesc(planned_stmt, query_text, GetActiveSnapshot(), InvalidSnapshot,
	                                        None_Receiver, nullptr, nullptr, 0);

	ExecutorStart(table_scan_query_desc, 0);

	table_scan_planstate = ExecInitNode(planned_stmt->planTree, table_scan_query_desc->estate, 0);

	bool run_scan_with_parallel_workers = persistence != RELPERSISTENCE_TEMP;
	run_scan_with_parallel_workers &= CanTableScanRunInParallel(table_scan_query_desc->planstate->plan);

	/* Temp tables cannot be excuted with parallel workers, and whole plan should be parallel aware */
	if (run_scan_with_parallel_workers) {
		InitRunWithParallelScan(planned_stmt, count_tuples_only);
	}

	if (duckdb_log_pg_explain) {
		ExplainState *es = (ExplainState *)palloc0(sizeof(ExplainState));
		es->str = makeStringInfo();
		es->format = EXPLAIN_FORMAT_TEXT;
		ExplainPrintPlan(es, table_scan_query_desc);
		elog(NOTICE, "(PGDuckDB/PostgresTableReader)\n\nQUERY: %s\nRUNNING: %s.\nEXECUTING: \n%s", query_text,
		     !nreaders ? "IN PROCESS THREAD" : psprintf("ON %d PARALLEL WORKER(S)", nreaders), es->str->data);
	}

	slot = ExecInitExtraTupleSlot(table_scan_query_desc->estate, table_scan_planstate->ps_ResultTupleDesc,
	                              &TTSOpsMinimalTuple);
}

void
PostgresTableReader::InitRunWithParallelScan(PlannedStmt *planned_stmt, bool count_tuples_only) {
	int parallel_workers = ParallelWorkerNumber(count_tuples_only ? planned_stmt->planTree->lefttree->plan_rows
	                                                              : planned_stmt->planTree->plan_rows);
	if (parallel_workers == 0) {
		// Scan in this process. Parallel mode would also stay on for as long as the scan does, e.g. for an open
		// cursor over a streamed DuckDB result, and Postgres forbids many commands in parallel mode.
		return;
	}

	if (count_tuples_only) {
		/* For count_tuples_only we will try to execute aggregate node on table scan */
		planned_stmt->planTree->parallel_aware = true;
		MarkPlanParallelAware((Plan *)table_scan_query_desc->planstate->plan->lefttree);
	} else {
		MarkPlanParallelAware(table_scan_query_desc->planstate->plan);
	}

	bool interrupts_can_be_process = INTERRUPTS_CAN_BE_PROCESSED();
	if (!interrupts_can_be_process) {
		RESUME_CANCEL_INTERRUPTS();
	}

	EnterParallelMode();
	entered_parallel_mode = true;

	// The workers send the rows in batches, see WrapPlanInWorkerBatch. Not for count_tuples_only, which returns a
	// single row per worker.
	PlanState *parallel_planstate = table_scan_planstate;
	if (!count_tuples_only && batch_attnums != NIL) {
		Plan *batch_plan = WrapPlanInWorkerBatch(table_scan_planstate->plan, batch_relid, batch_attnums);
		parallel_planstate =
		    MakeLeaderWorkerBatchState(batch_plan, table_scan_planstate, table_scan_query_desc->estate);
	}

	ParallelContext *pcxt;
	parallel_executor_info =
	    ExecInitParallelPlan(parallel_planstate, table_scan_query_desc->estate, nullptr, parallel_workers, -1);
	pcxt = parallel_executor_info->pcxt;
	LaunchParallelWorkers(pcxt);
	nworkers_launched = pcxt->nworkers_launched;
	// Without workers this process runs the scan itself, without batches
	worker_batches = parallel_planstate != table_scan_planstate && nworkers_launched > 0;

	if (pcxt->nworkers_launched > 0) {
		ExecParallelCreateReaders(parallel_executor_info);
		nreaders = pcxt->nworkers_launched;
		parallel_worker_readers = (void **)palloc(nreaders * sizeof(TupleQueueReader *));
		memcpy(parallel_worker_readers, parallel_executor_info->reader, nreaders * sizeof(TupleQueueReader *));
	}

	if (!interrupts_can_be_process) {
		HOLD_CANCEL_INTERRUPTS();
	}
}

PostgresTableReader::~PostgresTableReader() {
	// Normally the scan is cleaned up already, either when it was finished, or by the MainThreadDispatcher::Scope of
	// the query that created it (see CleanupIfNeeded). This destructor can run on a DuckDB thread.
	CleanupIfNeeded();
}

/*
 * Cleans up the scan if that didn't happen yet, e.g. because DuckDB didn't need all its rows, or because the query
 * failed (see Cleanup). Never throws.
 */
void
PostgresTableReader::CleanupIfNeeded(bool query_failed) noexcept {
	if (cleaned_up) {
		return;
	}
	// An exception escaping a destructor terminates the process. Cleanup can raise a Postgres error, e.g. when the
	// scan is torn down after a cancelled query and a postgres_fdw connection is still busy with the aborted fetch.
	// Whatever is left behind is released by the transaction abort that follows the failed query. That query
	// reports its own error, and a failed query can fail the cleanup of each of its scans, so only log this.
	try {
		MainThreadDispatcher::RunOnMainThread([this, query_failed]() { Cleanup(query_failed); });
	} catch (std::exception &ex) {
		pd_log(LOG, "(PGDuckDB/PostgresTableReader) Failed to clean up Postgres scan: %s",
		       duckdb::ErrorData(ex).RawMessage().c_str());
	}
}

/*
 * Cleans up the scan. When query_failed is set, the DuckDB query that used the scan failed, was cancelled, or its
 * result was destroyed before it finished.
 */
void
PostgresTableReader::Cleanup(bool query_failed) {
	D_ASSERT(MainThreadDispatcher::IsMainThread());
	D_ASSERT(!cleaned_up);
	cleaned_up = true;
	if (!IsTransactionState()) {
		// The (sub)transaction aborts, e.g. while a cursor over a streamed DuckDB result is still open. The abort
		// releases what the scan uses itself: it already destroyed the parallel context, and the resource owners
		// release the buffer pins and relations. Tearing the scan down here would release those a second time.
		Abandon();
		return;
	}
	try {
		if (query_failed) {
			// Nobody needs the rest of the rows, the errors or the instrumentation of the parallel workers. Waiting
			// for them to finish could take long, e.g. for a worker that waits for a lock, and the query can't be
			// cancelled during that wait. So terminate them, like Postgres does when a parallel query fails. Each
			// worker that is still running logs "FATAL: terminating background worker ... due to administrator
			// command". That includes a streamed cursor over a Postgres table that is closed before its end.
			PostgresMemberGuard(PostgresTableReader::CleanupFailedUnsafe);
		} else {
			PostgresMemberGuard(PostgresTableReader::CleanupUnsafe);
		}
	} catch (...) {
		// Postgres would abort the transaction now, but the transaction can continue: the query can still succeed,
		// e.g. when the error comes from a parallel worker after DuckDB got all rows it needs for a LIMIT, and a
		// streamed cursor that is closed before its end is cleaned up as a failed query. So finish the cleanup like
		// an aborted transaction does, which also leaves parallel mode. This releases our parallel context too,
		// which Postgres otherwise keeps in its list of active contexts: processing its messages would raise "lost
		// connection to parallel worker" again and again and make the cleanup of every other scan fail too.
		try {
			PostgresMemberGuard(PostgresTableReader::CleanupAfterErrorUnsafe);
		} catch (std::exception &ex) {
			pd_log(LOG, "(PGDuckDB/Cleanup) Failed to finish the cleanup of a Postgres scan: %s",
			       duckdb::ErrorData(ex).RawMessage().c_str());
		}
		throw;
	}
}

/*
 * Every cleanup step clears its member before it starts, so that a step that
 * failed is not retried after the error. Whatever it left behind is released
 * by the transaction abort.
 */
void
PostgresTableReader::CleanupUnsafe() {
	if (table_scan_planstate) {
		PlanState *planstate = table_scan_planstate;
		table_scan_planstate = nullptr;
		ExecEndNode(planstate);
	}

	if (parallel_executor_info != NULL) {
		// ExecParallelFinish waits until our workers report that they are done, and only reads their messages when
		// ParallelMessagePending is set. That flag can be consumed without our messages being read: a Postgres error
		// raised while processing the messages of another scan's workers, or a cancel error raised before them,
		// stops processing early. Postgres would then abort the transaction, but we catch such errors and continue
		// with the other scans. Without the flag the wait would never end, so make sure our messages are read.
		ParallelMessagePending = true;
		InterruptPending = true;
		ExecParallelFinish(parallel_executor_info);
	}

	FinishCleanupUnsafe();
}

/*
 * Forgets the Postgres state of the scan without releasing it, see Cleanup.
 */
void
PostgresTableReader::Abandon() {
	table_scan_planstate = nullptr;
	parallel_executor_info = nullptr;
	parallel_worker_readers = nullptr;
	nreaders = 0;
	table_scan_query_desc = nullptr;
	entered_parallel_mode = false;
}

/*
 * Terminates the parallel workers if they are still running, and releases the parallel context.
 */
void
PostgresTableReader::TerminateWorkersUnsafe() {
	if (parallel_executor_info != NULL) {
		ParallelExecutorInfo *pei = parallel_executor_info;
		parallel_executor_info = nullptr;
		// If this fails, our parallel context can still be active, so we have to stay in parallel mode
		bool exit_parallel_mode = entered_parallel_mode;
		entered_parallel_mode = false;
		ExecParallelCleanup(pei);
		entered_parallel_mode = exit_parallel_mode;
	}
}

/*
 * The part of the cleanup that does not wait for the parallel workers to finish.
 */
void
PostgresTableReader::FinishCleanupUnsafe() {
	TerminateWorkersUnsafe();

	if (parallel_worker_readers) {
		pfree(parallel_worker_readers);
		parallel_worker_readers = nullptr;
	}

	if (table_scan_query_desc) {
		QueryDesc *query_desc = table_scan_query_desc;
		table_scan_query_desc = nullptr;
		ExecutorFinish(query_desc);
		ExecutorEnd(query_desc);
		FreeQueryDesc(query_desc);
	}

	if (entered_parallel_mode) {
		entered_parallel_mode = false;
		ExitParallelMode();
	}
}

void
PostgresTableReader::CleanupAfterErrorUnsafe() {
	// Do not process interrupts: pending parallel messages would raise the same errors again
	HOLD_INTERRUPTS();
	FinishCleanupUnsafe();
	RESUME_INTERRUPTS();
}

/*
 * The cleanup after the query failed, see Cleanup. Unlike CleanupUnsafe, it doesn't wait for the parallel workers to
 * finish, but terminates them first. Then it ends the plan, like Postgres ends a plan after it shut down its parallel
 * nodes.
 */
void
PostgresTableReader::CleanupFailedUnsafe() {
	// Do not process interrupts: the cancel that failed the query, or the messages of the workers, would raise errors
	HOLD_INTERRUPTS();
	TerminateWorkersUnsafe();
	if (table_scan_planstate) {
		PlanState *planstate = table_scan_planstate;
		table_scan_planstate = nullptr;
		ExecEndNode(planstate);
	}
	FinishCleanupUnsafe();
	RESUME_INTERRUPTS();
}

/*
 * Logic is straightforward, if `duckdb_max_workers_per_postgres_scan` is set to 0 we don't want any
 * parallelization. For cardinality less equal than 2^16 we only try to run one parallel process. When cardinality
 * is bigger than we should spawn numer of parallel processes set by `duckdb_max_workers_per_postgres_scan` but
 * not bigger than `max_parallel_workers`.
 */

int
PostgresTableReader::ParallelWorkerNumber(Cardinality cardinality) {
	static const int cardinality_threshold = 1 << 16;
	/* No parallel worker scan wanted */
	if (!duckdb_max_workers_per_postgres_scan) {
		return 0;
	}
	/* Use only one worker when scan is done on low cardinality */
	if (cardinality <= cardinality_threshold) {
		return 1;
	}
	return std::min(duckdb_max_workers_per_postgres_scan, max_parallel_workers);
}

bool
PostgresTableReader::CanTableScanRunInParallel(Plan *plan) {
	switch (nodeTag(plan)) {
	case T_SeqScan:
	case T_IndexScan:
	case T_IndexOnlyScan:
	case T_BitmapHeapScan:
		return true;
	case T_Append: {
		ListCell *l;
		foreach (l, ((Append *)plan)->appendplans) {
			if (!CanTableScanRunInParallel((Plan *)lfirst(l))) {
				return false;
			}
		}
		return true;
	}
	/*
	 * This is special case for COUNT(*). Other extensions can plan the scan
	 * below it differently, e.g. Citus uses its own node for distributed tables.
	 */
	case T_Agg:
		return CanTableScanRunInParallel(outerPlan(plan));
	default:
		return false;
	}
}

bool
PostgresTableReader::MarkPlanParallelAware(Plan *plan) {
	switch (nodeTag(plan)) {
	case T_SeqScan:
	case T_IndexScan:
	case T_IndexOnlyScan:
	case T_Append: {
		plan->parallel_aware = true;
		return true;
	}
	case T_BitmapHeapScan: {
		plan->parallel_aware = true;
		return MarkPlanParallelAware(plan->lefttree);
	}
	case T_BitmapIndexScan: {
		((BitmapIndexScan *)plan)->isshared = true;
		return true;
	}
	case T_BitmapAnd: {
		return MarkPlanParallelAware((Plan *)linitial(((BitmapAnd *)plan)->bitmapplans));
	}
	case T_BitmapOr: {
		((BitmapOr *)plan)->isshared = true;
		return MarkPlanParallelAware((Plan *)linitial(((BitmapOr *)plan)->bitmapplans));
	}
	default: {
		std::ostringstream oss;
		oss << "Unknown postgres scan query plan node: " << nodeTag(plan);
		throw duckdb::Exception(duckdb::ExceptionType::EXECUTOR, oss.str().c_str());
	}
	}
}

/*
 * Must be called on the main thread, while holding the GlobalProcessLock.
 */
TupleTableSlot *
PostgresTableReader::GetNextTuple() {
	/*
	 * Above the guard, not below it: the guard's sigsetjmp lives in its own frame, so a longjmp out
	 * of the scan skips every frame deeper than that one and restore_stack_base() would never run.
	 * Init() and Cleanup() place it the same way.
	 */
	PostgresScopedStackReset scoped_stack_reset;
	return PostgresMemberGuard(PostgresTableReader::GetNextTupleUnsafe);
}

TupleTableSlot *
PostgresTableReader::GetNextTupleUnsafe() {
	// The rows of a scan with worker batches are read with GetNextWorkerBatch
	D_ASSERT(!worker_batches);
	if (nreaders > 0) {
		MinimalTuple worker_minmal_tuple = GetNextWorkerTuple();
		if (HeapTupleIsValid(worker_minmal_tuple)) {
			ExecStoreMinimalTuple(worker_minmal_tuple, slot, false);
			return slot;
		}
	}

	table_scan_query_desc->estate->es_query_dsa = parallel_executor_info ? parallel_executor_info->area : NULL;
	TupleTableSlot *thread_scan_slot = ExecProcNode(table_scan_planstate);
	table_scan_query_desc->estate->es_query_dsa = NULL;
	return TupIsNull(thread_scan_slot) ? ExecClearTuple(slot) : thread_scan_slot;
}

/*
 * Reads the next batch from a Postgres parallel worker (see WrapPlanInWorkerBatch) and appends a copy of it to
 * batches, at a MAXALIGNed offset, which is appended to batch_offsets. Returns false if the workers have no more
 * batches. Only for scans whose workers send batches.
 *
 * Note: Must be called on the main thread, while holding the GlobalProcessLock.
 */
bool
PostgresTableReader::GetNextWorkerBatch(ByteBuffer &batches, std::vector<size_t> &batch_offsets) {
	D_ASSERT(worker_batches);
	MinimalTuple piece_tuple = GetNextWorkerTuple();
	if (!HeapTupleIsValid(piece_tuple)) {
		return false;
	}
	// GetNextWorkerTuple keeps reading from the worker that returned a tuple, until it has no more
	int reader_index = next_parallel_reader;

	size_t piece_size;
	const char *piece = GetWorkerBatchPiece(piece_tuple, &piece_size);
	WorkerBatchHeader header;
	memcpy(&header, piece, sizeof(header));
	size_t batch_size = MAXALIGN(sizeof(WorkerBatchHeader)) + header.size;
	size_t offset = MAXALIGN(batches.Size());
	uint8_t *batch = batches.Append(offset, batch_size);

	// The other pieces of a large batch follow the first in the queue of the same worker
	size_t received_size = 0;
	while (true) {
		if (piece_size > batch_size - received_size) {
			elog(ERROR, "(PGDuckDB/GetNextWorkerBatch) Postgres parallel worker sent more than the size of its batch");
		}
		memcpy(batch + received_size, piece, piece_size);
		received_size += piece_size;
		if (received_size >= batch_size) {
			break;
		}
		piece = GetNextBatchPieceFrom(reader_index, &piece_size);
	}
	batch_offsets.push_back(offset);
	return true;
}

/*
 * Waits until a parallel worker sent a message on its tuple queue (a piece of a batch, or a tuple for scans that
 * aren't batched), or an interrupt ends the query.
 *
 * It is safe to wait on the latch, because the tuple queues of the workers are read on the main thread, holding the
 * GlobalProcessLock.
 */
void
PostgresTableReader::WaitForWorkerMessages() {
	WaitLatch(MyLatch, WL_LATCH_SET | WL_EXIT_ON_PM_DEATH, 0, PG_WAIT_EXTENSION);
	/* No need to use PostgresFunctionGuard here, because ResetLatch is a trivial function */
	ResetLatch(MyLatch);
	/*
	 * Process an interrupt that ends the query (termination, a cancel request, a timeout), otherwise this could wait
	 * forever, e.g. for a worker that waits for a lock. ProcessInterrupts() raises its error before it gets to the
	 * messages of the parallel workers. Unlike Gather, we don't process those here: an error of a worker would then
	 * fail the query even when DuckDB doesn't need more rows (e.g. for a LIMIT), and processing them clears
	 * ParallelMessagePending, so that the cleanup could miss that a worker exited. Their errors are raised when the
	 * scan is cleaned up (see CleanupUnsafe).
	 */
	if (pg::QueryInterruptPending()) {
		CHECK_FOR_INTERRUPTS();
	}
}

/*
 * Reads the next piece of a batch from the given parallel worker, waiting for it if needed. For the pieces of a batch
 * after the first, which the worker sends right after it. Raises a Postgres error, not a C++ exception: this runs in a
 * PostgresLambdaGuard.
 */
const char *
PostgresTableReader::GetNextBatchPieceFrom(int reader_index, size_t *piece_size) {
	auto reader = static_cast<TupleQueueReader *>(parallel_worker_readers[reader_index]);
	while (true) {
		bool reader_done = false;
		MinimalTuple tuple = TupleQueueReaderNext(reader, true, &reader_done);
		if (tuple) {
			return GetWorkerBatchPiece(tuple, piece_size);
		}
		if (reader_done) {
			// The worker failed while it sent a batch. The rows of the scan are incomplete, so the query fails. The
			// cleanup of a failed query doesn't read the messages of the workers, so raise the error of the worker
			// itself, if it sent one, rather than this less helpful one.
#if PG_VERSION_NUM >= 180000
			ProcessParallelMessages();
#else
			HandleParallelMessages();
#endif
			elog(ERROR, "(PGDuckDB/GetNextWorkerBatch) Postgres parallel worker exited in the middle of a batch");
		}
		WaitForWorkerMessages();
	}
}

MinimalTuple
PostgresTableReader::GetNextWorkerTuple() {
	int nvisited = 0;
	TupleQueueReader *reader = NULL;
	MinimalTuple minimal_tuple = NULL;
	bool readerdone = false;
	// The loop's stop condition acts as a safeguard in multithreaded scans, ensuring that if one thread calls this
	// function after another thread has already completed the scan, we do not access invalid readers.
	for (; next_parallel_reader < nreaders;) {
		reader = (TupleQueueReader *)parallel_worker_readers[next_parallel_reader];

		minimal_tuple = TupleQueueReaderNext(reader, true, &readerdone);

		if (readerdone) {
			--nreaders;
			if (nreaders == 0) {
				return NULL;
			}

			memmove(&parallel_worker_readers[next_parallel_reader], &parallel_worker_readers[next_parallel_reader + 1],
			        sizeof(TupleQueueReader *) * (nreaders - next_parallel_reader));
			if (next_parallel_reader >= nreaders) {
				next_parallel_reader = 0;
			}
			continue;
		}

		if (minimal_tuple) {
			return minimal_tuple;
		}

		next_parallel_reader++;
		if (next_parallel_reader >= nreaders) {
			next_parallel_reader = 0;
		}

		nvisited++;
		if (nvisited >= nreaders) {
			WaitForWorkerMessages();
			nvisited = 0;
		}
	}

	return NULL;
}

} // namespace pgduckdb
