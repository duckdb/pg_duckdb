#include "pgduckdb/scan/postgres_worker_batch.hpp"

#include "duckdb/common/allocator.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/types/data_chunk.hpp"

#include "pgduckdb/pgduckdb_guc.hpp"
#include "pgduckdb/pgduckdb_types.hpp"
#include "pgduckdb/utility/cpp_wrapper.hpp"

extern "C" {
#include "postgres.h"
#include "access/detoast.h"
#include "access/htup_details.h"
#include "catalog/pg_type.h"
#include "executor/executor.h"
#include "executor/instrument.h"
#include "executor/tuptable.h"
#include "nodes/execnodes.h"
#include "nodes/extensible.h"
#include "nodes/makefuncs.h"
#include "nodes/plannodes.h"
#include "utils/memutils.h"
#include "utils/syscache.h"
}

#include <cstring>

/*
 * The executor callbacks of the custom scan run inside Postgres parallel workers, as regular Postgres executor code:
 * a Postgres error longjmps through them, so they must not create C++ objects that need destructors. The C++ code
 * they need is called through InvokeCPPFunc, which turns C++ exceptions into Postgres errors.
 */

namespace pgduckdb {

namespace {

struct WorkerBatchState {
	CustomScanState css;
	PlanState *child;
	// The rows of the next batch. C++ objects, so allocated with new: an error ends the worker anyway.
	duckdb::DataChunk *chunk;
	// The chunk serialized
	duckdb::MemoryStream *stream;
	// How many bytes of the serialized chunk in the stream were sent already, out of serialized_size, see
	// WORKER_BATCH_PIECE_SIZE
	Size sent_size;
	Size serialized_size;
	// The bytea that is sent for a piece of a batch
	char *buffer;
	Size capacity;
	// Whether converting a row failed, so the worker sends the error (see WORKER_BATCH_FLAG_ERROR) and then no more
	// rows
	bool failed;
	// Whether the child returned all its rows. A plan node needn't keep returning NULL after that.
	bool child_done;
};

/*
 * A batch is sent in pieces of at most this many bytes, each a separate message, one after the other: the first
 * starts with the WorkerBatchHeader, and the others continue it. A bytea, a Postgres allocation and a message of a
 * tuple queue can be at most 1GB, but a batch can be larger, e.g. for a row with several large values.
 *
 * The pieces are large, so that batches of the size that duckdb.max_worker_batch_size allows by default are sent as a
 * single message. The leader waits for the later pieces of a batch from the worker that sends it, instead of reading
 * from the other workers meanwhile, which made scans of 8MB batches in 1MB pieces several times slower. It does read
 * from other workers while a single large message is underway. The size also bounds the memory of the leader for
 * reassembling a message that wraps around the end of a tuple queue. That buffer is rounded up to a power of 2, so the
 * size leaves room for the headers of the MinimalTuple and the bytea within 64MB: otherwise a full piece would need a
 * 128MB buffer, which the leader keeps for each worker until the end of the scan.
 */
constexpr Size WORKER_BATCH_PIECE_SIZE = 64 * 1024 * 1024 - 1024;

/*
 * A worker ends a batch at STANDARD_VECTOR_SIZE rows, or earlier once the values of its rows are about
 * duckdb.max_worker_batch_size large. The values are detoasted in the worker, so the rows can be much larger than the
 * tuples of the table, and a batch exists a few times in both the worker and the leader. So without that limit, a
 * scan of rows with large values could use a lot of memory.
 */
Size
MaxWorkerBatchSize() {
	return static_cast<Size>(duckdb_max_worker_batch_size) * 1024;
}

CustomScanMethods worker_batch_scan_methods;
CustomExecMethods worker_batch_exec_methods;

/*
 * Roughly the size of the values of the row once converted, without reading values stored out of line
 */
Size
EstimateConvertedSize(TupleTableSlot *slot) {
	TupleDesc tuple_desc = slot->tts_tupleDescriptor;
	Size size = 0;
	for (int i = 0; i < tuple_desc->natts; i++) {
		if (slot->tts_isnull[i]) {
			continue;
		}
		auto attr = TupleDescAttr(tuple_desc, i);
		if (attr->attlen == -1) {
			size += toast_raw_datum_size(slot->tts_values[i]);
		} else if (attr->attlen > 0) {
			size += attr->attlen;
		} else {
			size += strlen(DatumGetCString(slot->tts_values[i]));
		}
	}
	return size;
}

Node *
CreateWorkerBatchState(CustomScan *) {
	auto state = reinterpret_cast<WorkerBatchState *>(newNode(sizeof(WorkerBatchState), T_CustomScanState));
	state->css.methods = &worker_batch_exec_methods;
	return reinterpret_cast<Node *>(state);
}

void
CreateWorkerChunk(WorkerBatchState *state, FormData_pg_attribute *attributes, int num_attributes) {
	duckdb::vector<duckdb::LogicalType> types;
	for (int i = 0; i < num_attributes; i++) {
		Form_pg_attribute attribute = &attributes[i];
		types.push_back(ConvertPostgresToDuckColumnType(attribute));
	}

	state->chunk = new duckdb::DataChunk();
	state->chunk->Initialize(duckdb::Allocator::DefaultAllocator(), types);
	state->stream = new duckdb::MemoryStream();
}

void
ResetWorkerChunk(WorkerBatchState *state) {
	state->chunk->Reset();
}

/*
 * Writes the error to the stream as a batch, see WORKER_BATCH_FLAG_ERROR. Returns its size.
 */
size_t
SerializeWorkerError(WorkerBatchState *state, const std::exception &ex) {
	state->stream->Rewind();
	const uint8_t header_space[MAXALIGN(sizeof(WorkerBatchHeader))] = {};
	state->stream->WriteData(header_space, sizeof(header_space));
	const char *message = ex.what();
	state->stream->WriteData(reinterpret_cast<const uint8_t *>(message), strlen(message));

	size_t batch_size = state->stream->GetPosition();
	WorkerBatchHeader header {0, WORKER_BATCH_FLAG_ERROR, batch_size - sizeof(header_space)};
	memcpy(state->stream->GetData(), &header, sizeof(header));
	return batch_size;
}

/*
 * Converts the row into the chunk. Returns false if that failed, after writing the error to the stream: the leader
 * throws it like the DuckDB thread that converted the row would have, instead of the more nested error that a failed
 * worker causes.
 */
bool
ConvertWorkerRow(WorkerBatchState *state, TupleTableSlot *slot, duckdb::idx_t row) {
	// See __CPPFunctionGuard__: a C++ exception can leave PG_exception_stack pointing to a PG_TRY that it unwound
	auto pg_es_start = PG_exception_stack;
	try {
		ConvertPostgresSlotToDuckRow(slot, *state->chunk, row);
		return true;
	} catch (std::exception &ex) {
		PG_exception_stack = pg_es_start;
		state->serialized_size = SerializeWorkerError(state, ex);
		state->sent_size = 0;
		state->failed = true;
		return false;
	}
}

/*
 * Writes the batch to the stream: the WorkerBatchHeader, followed by the serialized chunk. Returns its size.
 */
size_t
SerializeWorkerChunk(WorkerBatchState *state, duckdb::idx_t num_rows) {
	state->chunk->SetChildCardinality(num_rows);
	state->stream->Rewind();
	// The header is written once the size of the chunk is known
	const uint8_t header_space[MAXALIGN(sizeof(WorkerBatchHeader))] = {};
	state->stream->WriteData(header_space, sizeof(header_space));
	duckdb::BinarySerializer serializer(*state->stream);
	serializer.Begin();
	state->chunk->Serialize(serializer);
	serializer.End();

	size_t batch_size = state->stream->GetPosition();
	WorkerBatchHeader header {static_cast<uint32_t>(num_rows), 0, batch_size - sizeof(header_space)};
	memcpy(state->stream->GetData(), &header, sizeof(header));
	return batch_size;
}

void
DestroyWorkerChunk(WorkerBatchState *state) {
	delete state->chunk;
	state->chunk = nullptr;
	delete state->stream;
	state->stream = nullptr;
}

/*
 * Frees the C++ objects of the state when the memory of the query is freed. EndWorkerBatch frees them too, but it
 * doesn't run when the worker exits because of an error, e.g. when the leader terminates it because it needs no more
 * rows. The objects would then still be allocated when the process exits, which a debug build of DuckDB treats as a
 * failed assertion.
 */
void
DestroyWorkerChunkCallback(void *arg) {
	DestroyWorkerChunk(static_cast<WorkerBatchState *>(arg));
}

void
BeginWorkerBatch(CustomScanState *node, EState *estate, int eflags) {
	auto state = reinterpret_cast<WorkerBatchState *>(node);
	auto cscan = reinterpret_cast<CustomScan *>(node->ss.ps.plan);
	state->child = ExecInitNode(static_cast<Plan *>(linitial(cscan->custom_plans)), estate, eflags);
	node->custom_ps = list_make1(state->child);

	// The types of the columns are determined like those of the DuckDB table that scans the Postgres table (see
	// PostgresTable::SetTableInfo), from the catalog entries of the columns. Serializing the DuckDB types of the leader
	// instead would lose the information that pg_duckdb attaches to some of them, e.g. NumericAsDouble.
	// An OID list and an integer list, which aren't T_List nodes, so linitial_node(List, ...) would fail its assertion
	auto relids = static_cast<List *>(linitial(cscan->custom_private));
	auto attnums = static_cast<List *>(lsecond(cscan->custom_private));
	Assert(IsA(relids, OidList) && IsA(attnums, IntList));
	Oid relid = linitial_oid(relids);
	int num_attributes = list_length(attnums);
	auto attributes = static_cast<FormData_pg_attribute *>(palloc0(num_attributes * sizeof(FormData_pg_attribute)));
	for (int i = 0; i < num_attributes; i++) {
		AttrNumber attnum = list_nth_int(attnums, i);
		HeapTuple attribute_tuple = SearchSysCacheAttNum(relid, attnum);
		if (!HeapTupleIsValid(attribute_tuple)) {
			elog(ERROR, "cache lookup failed for attribute %d of relation %u", attnum, relid);
		}
		memcpy(&attributes[i], GETSTRUCT(attribute_tuple), ATTRIBUTE_FIXED_PART_SIZE);
		ReleaseSysCache(attribute_tuple);
	}
	auto callback =
	    static_cast<MemoryContextCallback *>(MemoryContextAlloc(estate->es_query_cxt, sizeof(MemoryContextCallback)));
	callback->func = DestroyWorkerChunkCallback;
	callback->arg = state;
	MemoryContextRegisterResetCallback(estate->es_query_cxt, callback);
	InvokeCPPFunc(CreateWorkerChunk, state, attributes, num_attributes);

	state->sent_size = 0;
	state->serialized_size = 0;
	state->buffer = nullptr;
	state->capacity = 0;
	state->failed = false;
}

/*
 * Returns the next piece of the batch in the stream, see WORKER_BATCH_PIECE_SIZE.
 */
TupleTableSlot *
SendWorkerBatchPiece(WorkerBatchState *state, TupleTableSlot *result) {
	Size piece_size = Min(state->serialized_size - state->sent_size, WORKER_BATCH_PIECE_SIZE);
	if (VARHDRSZ + piece_size > state->capacity) {
		if (state->buffer) {
			pfree(state->buffer);
		}
		state->capacity = Min(Max(VARHDRSZ + piece_size, 2 * state->capacity), VARHDRSZ + WORKER_BATCH_PIECE_SIZE);
		state->buffer = static_cast<char *>(MemoryContextAlloc(state->css.ss.ps.state->es_query_cxt, state->capacity));
	}
	memcpy(state->buffer + VARHDRSZ, state->stream->GetData() + state->sent_size, piece_size);
	state->sent_size += piece_size;
	SET_VARSIZE(state->buffer, VARHDRSZ + piece_size);
	result->tts_values[0] = PointerGetDatum(state->buffer);
	result->tts_isnull[0] = false;
	return ExecStoreVirtualTuple(result);
}

TupleTableSlot *
ExecWorkerBatch(CustomScanState *node) {
	auto state = reinterpret_cast<WorkerBatchState *>(node);
	TupleTableSlot *result = node->ss.ss_ScanTupleSlot;
	ExecClearTuple(result);

	if (state->sent_size < state->serialized_size) {
		return SendWorkerBatchPiece(state, result);
	}
	if (state->failed) {
		return result;
	}

	InvokeCPPFunc(ResetWorkerChunk, state);
	ExprContext *econtext = node->ss.ps.ps_ExprContext;
	duckdb::idx_t num_rows = 0;
	Size estimated_size = 0;
	Size max_batch_size = MaxWorkerBatchSize();
	while (!state->child_done && num_rows < STANDARD_VECTOR_SIZE && estimated_size < max_batch_size) {
		TupleTableSlot *child_slot = ExecProcNode(state->child);
		if (TupIsNull(child_slot)) {
			state->child_done = true;
			break;
		}
		slot_getallattrs(child_slot);
		estimated_size += EstimateConvertedSize(child_slot);
		// Converting a value can allocate, e.g. for jsonb, but the result is copied into the chunk. So the allocations
		// are freed after every row, instead of every batch: the memory of a whole batch of jsonb values was several
		// megabytes, which were returned to the OS and page faulted back in for every batch.
		ResetExprContext(econtext);
		MemoryContext old_context = MemoryContextSwitchTo(econtext->ecxt_per_tuple_memory);
		bool converted = InvokeCPPFunc(ConvertWorkerRow, state, child_slot, num_rows);
		MemoryContextSwitchTo(old_context);
		if (!converted) {
			return SendWorkerBatchPiece(state, result);
		}
		num_rows++;
	}

	if (num_rows == 0) {
		return result;
	}

	state->serialized_size = InvokeCPPFunc(SerializeWorkerChunk, state, num_rows);
	state->sent_size = 0;
	return SendWorkerBatchPiece(state, result);
}

void
EndWorkerBatch(CustomScanState *node) {
	auto state = reinterpret_cast<WorkerBatchState *>(node);
	ExecEndNode(state->child);
	InvokeCPPFunc(DestroyWorkerChunk, state);
}

void
ReScanWorkerBatch(CustomScanState *node) {
	auto state = reinterpret_cast<WorkerBatchState *>(node);
	ExecReScan(state->child);
	state->sent_size = 0;
	state->serialized_size = 0;
	state->failed = false;
	state->child_done = false;
}

TargetEntry *
MakeBatchTargetEntry(Expr *expr) {
	return makeTargetEntry(expr, 1, pstrdup("batch"), false);
}

} // namespace

void
InitWorkerBatchScan() {
	memset(&worker_batch_scan_methods, 0, sizeof(worker_batch_scan_methods));
	worker_batch_scan_methods.CustomName = "PGDuckDBWorkerBatch";
	worker_batch_scan_methods.CreateCustomScanState = CreateWorkerBatchState;
	RegisterCustomScanMethods(&worker_batch_scan_methods);

	memset(&worker_batch_exec_methods, 0, sizeof(worker_batch_exec_methods));
	worker_batch_exec_methods.CustomName = "PGDuckDBWorkerBatch";
	worker_batch_exec_methods.BeginCustomScan = BeginWorkerBatch;
	worker_batch_exec_methods.ExecCustomScan = ExecWorkerBatch;
	worker_batch_exec_methods.EndCustomScan = EndWorkerBatch;
	worker_batch_exec_methods.ReScanCustomScan = ReScanWorkerBatch;
}

Plan *
WrapPlanInWorkerBatch(Plan *plan, Oid relid, List *attnums) {
	CustomScan *cscan = makeNode(CustomScan);
	cscan->methods = &worker_batch_scan_methods;
	cscan->scan.scanrelid = 0;
	cscan->custom_plans = list_make1(plan);
	cscan->custom_private = list_make2(list_make1_oid(relid), list_copy(attnums));
	cscan->custom_scan_tlist =
	    list_make1(MakeBatchTargetEntry(reinterpret_cast<Expr *>(makeNullConst(BYTEAOID, -1, InvalidOid))));
	cscan->scan.plan.targetlist =
	    list_make1(MakeBatchTargetEntry(reinterpret_cast<Expr *>(makeVar(INDEX_VAR, 1, BYTEAOID, -1, InvalidOid, 0))));

	Plan *batch_plan = &cscan->scan.plan;
	batch_plan->startup_cost = plan->startup_cost;
	batch_plan->total_cost = plan->total_cost;
	batch_plan->plan_rows = plan->plan_rows;
	batch_plan->plan_width = plan->plan_width;
	batch_plan->parallel_aware = false;
	batch_plan->parallel_safe = true;
	batch_plan->extParam = bms_copy(plan->extParam);
	batch_plan->allParam = bms_copy(plan->allParam);
	// The ids of the nodes of the wrapped plan identify their shared state in the workers, so this one must not
	// collide with any of them. The planner numbers them from 0.
	batch_plan->plan_node_id = PG_INT32_MAX;
	return batch_plan;
}

PlanState *
MakeLeaderWorkerBatchState(Plan *batch_plan, PlanState *child_planstate, EState *estate) {
	CustomScanState *css = makeNode(CustomScanState);
	css->ss.ps.plan = batch_plan;
	css->ss.ps.state = estate;
	css->methods = &worker_batch_exec_methods;
	css->custom_ps = list_make1(child_planstate);
	// ExecInitNode would allocate this for a node that is executed. When the scan is instrumented (e.g. by
	// auto_explain.log_analyze), the instrumentation that the workers collected for this node is added to it at the end
	// of the scan.
	if (estate->es_instrument) {
#if PG_VERSION_NUM >= 190000
		css->ss.ps.instrument = InstrAllocNode(estate->es_instrument, false);
#else
		css->ss.ps.instrument = InstrAlloc(1, estate->es_instrument, false);
#endif
	}
	return &css->ss.ps;
}

const char *
GetWorkerBatchPiece(MinimalTuple tuple, size_t *size) {
	// A MinimalTuple is a HeapTuple without its first MINIMAL_TUPLE_OFFSET bytes, but t_hoff counts them
	auto value = reinterpret_cast<varlena *>(reinterpret_cast<char *>(tuple) + tuple->t_hoff - MINIMAL_TUPLE_OFFSET);
	*size = VARSIZE_ANY_EXHDR(value);
	return VARDATA_ANY(value);
}

void
DeserializeWorkerBatch(const uint8_t *batch, duckdb::DataChunk &output) {
	WorkerBatchHeader header;
	memcpy(&header, batch, sizeof(header));
	size_t data_offset = MAXALIGN(sizeof(WorkerBatchHeader));
	if (header.flags & WORKER_BATCH_FLAG_ERROR) {
		std::string message(reinterpret_cast<const char *>(batch + data_offset), header.size);
		duckdb::ErrorData(message).Throw();
	}
	duckdb::MemoryStream stream(const_cast<duckdb::data_ptr_t>(batch + data_offset), header.size);
	duckdb::BinaryDeserializer deserializer(stream);
	deserializer.Begin();
	duckdb::DataChunk chunk;
	chunk.Deserialize(deserializer);
	deserializer.End();

	if (chunk.ColumnCount() != output.ColumnCount() || chunk.size() != header.num_rows) {
		throw duckdb::InternalException(
		    "(PGDuckDB/DeserializeWorkerBatch) Batch with %llu columns and %llu rows doesn't match "
		    "the scan with %llu columns",
		    chunk.ColumnCount(), chunk.size(), output.ColumnCount());
	}
	for (duckdb::idx_t i = 0; i < chunk.ColumnCount(); i++) {
		if (chunk.data[i].GetType() != output.data[i].GetType()) {
			throw duckdb::InternalException(
			    "(PGDuckDB/DeserializeWorkerBatch) Batch column %llu has type %s, expected %s", i,
			    chunk.data[i].GetType().ToString(), output.data[i].GetType().ToString());
		}
	}
	output.Reference(chunk);
}

} // namespace pgduckdb
