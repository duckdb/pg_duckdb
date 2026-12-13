#pragma once

#include "pgduckdb/pg/declarations.hpp"

#include <cstddef>
#include <cstdint>

struct EState;

namespace duckdb {
class DataChunk;
}

namespace pgduckdb {

/*
 * Postgres parallel workers normally send every row of a scan as a separate message through their tuple queue, and on
 * the leader a single thread has to receive all of them. Receiving a message costs much more than copying the bytes of
 * a row, so that thread limits how fast DuckDB can scan a Postgres table, no matter how many workers and DuckDB threads
 * the scan uses.
 *
 * So the workers run the scan below a custom scan node that converts the rows into a DuckDB DataChunk, and sends it
 * serialized, a "batch". The leader receives a single message per batch (or a few for a large one, see
 * WORKER_BATCH_PIECE_SIZE), copies it as a whole, and the DuckDB threads deserialize it. Converting the rows in the
 * workers also means that conversions that need Postgres code (e.g. for jsonb, arrays and values stored in a TOAST
 * table) run in parallel, in a Postgres process, instead of on the main thread of the leader.
 *
 * A batch is a WorkerBatchHeader, followed by the serialized DataChunk at a MAXALIGNed offset. It is sent in pieces,
 * each a bytea value in a separate message of the tuple queue of the worker.
 */
struct WorkerBatchHeader {
	uint32_t num_rows;
	uint32_t flags;
	// The size of the serialized DataChunk that follows the header
	uint64_t size;
};

/*
 * The batch is an error that the worker got while converting a row, instead of a DataChunk: the what() of the
 * exception, which for a DuckDB exception is JSON with its type, message and extra info (like the SQLSTATE, detail and
 * hint of a Postgres error). The leader throws it like the exception that the worker got, so the error is the same as
 * when the row is converted by the leader.
 */
constexpr uint32_t WORKER_BATCH_FLAG_ERROR = 1;

/*
 * Registers the custom scan node, must be called from _PG_init so that parallel workers know it too.
 */
void InitWorkerBatchScan();

/*
 * Returns a plan that runs the given plan in a parallel worker and returns its rows in batches, as DataChunks. The
 * given plan must return the columns of the table relid with the given numbers (an integer List), in that order.
 */
Plan *WrapPlanInWorkerBatch(Plan *plan, Oid relid, List *attnums);

/*
 * Returns the state of a plan returned by WrapPlanInWorkerBatch, for setting up a parallel scan with
 * ExecInitParallelPlan in the leader, which never executes the plan itself. child_planstate is the state of the
 * wrapped plan.
 */
PlanState *MakeLeaderWorkerBatchState(Plan *batch_plan, PlanState *child_planstate, EState *estate);

/*
 * The piece of a batch in a MinimalTuple that a worker sent, see WorkerBatchHeader. The returned pointer points into
 * the tuple and need not be aligned.
 */
const char *GetWorkerBatchPiece(MinimalTuple tuple, size_t *size);

/*
 * Deserializes the batch at the given MAXALIGNed address into output. Doesn't call Postgres, so DuckDB threads can use
 * it.
 */
void DeserializeWorkerBatch(const uint8_t *batch, duckdb::DataChunk &output);

} // namespace pgduckdb
