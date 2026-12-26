#pragma once

#include "pgduckdb/pg/declarations.hpp"

#include "duckdb/common/helper.hpp"
#include "duckdb/common/unique_ptr.hpp"

#include <algorithm>
#include <cstring>
#include <string>
#include <vector>

#include "pgduckdb/utility/cpp_only_file.hpp" // Must be last include.

namespace pgduckdb {

/*
 * A growing buffer of bytes. Unlike std::vector<uint8_t>, it doesn't initialize the bytes it adds.
 *
 * The main thread appends every row of a parallel scan here for the DuckDB threads (see FetchWorkerTuples), so the
 * cost per row matters: std::vector<uint8_t> with resize() for the alignment padding and insert() for the row made
 * parallel scans up to 1.5x slower.
 */
class ByteBuffer {
public:
	ByteBuffer() : data(), size(0), capacity(0) {
	}

	// Adds len bytes at the given offset, which must be at least the current size, and returns them
	uint8_t *
	Append(size_t offset, size_t len) {
		size_t new_size = offset + len;
		if (new_size > capacity) {
			size_t new_capacity = std::max(new_size, capacity * 2);
			auto new_data = duckdb::make_unsafe_uniq_array_uninitialized<uint8_t>(new_capacity);
			if (size > 0) {
				memcpy(new_data.get(), data.get(), size);
			}
			data = std::move(new_data);
			capacity = new_capacity;
		}
		size = new_size;
		return data.get() + offset;
	}

	void
	Clear() {
		size = 0;
	}

	size_t
	Size() const {
		return size;
	}

	uint8_t *
	Data() {
		return data.get();
	}

private:
	duckdb::unsafe_unique_array<uint8_t> data;
	size_t size;
	size_t capacity;
};

class PostgresTableReader {
public:
	PostgresTableReader();
	~PostgresTableReader();
	TupleTableSlot *GetNextTuple();
	void Init(std::string table_scan_query, bool count_tuples_only);
	void Cleanup(bool query_failed = false);
	void CleanupIfNeeded(bool query_failed = false) noexcept;
	bool GetNextWorkerBatch(ByteBuffer &batches, std::vector<size_t> &batch_offsets);
	int
	NumWorkersLaunched() const {
		return nworkers_launched;
	}
	// Whether the parallel workers send their rows in batches, as DataChunks (see WrapPlanInWorkerBatch). Then
	// GetNextWorkerBatch returns the rows instead of GetNextTuple.
	bool
	UsesWorkerBatches() const {
		return worker_batches;
	}

private:
	PostgresTableReader(const PostgresTableReader &) = delete;
	PostgresTableReader &operator=(const PostgresTableReader &) = delete;

	void InitUnsafe(bool count_tuples_only);
	void InitRunWithParallelScan(PlannedStmt *, bool);
	void CleanupUnsafe();
	void FinishCleanupUnsafe();
	void CleanupAfterErrorUnsafe();
	void CleanupFailedUnsafe();
	void TerminateWorkersUnsafe();
	void Abandon();

	TupleTableSlot *GetNextTupleUnsafe();
	MinimalTuple GetNextWorkerTuple();
	const char *GetNextBatchPieceFrom(int reader_index, size_t *piece_size);
	void WaitForWorkerMessages();
	int ParallelWorkerNumber(Cardinality cardinality);
	bool CanTableScanRunInParallel(Plan *plan);
	bool MarkPlanParallelAware(Plan *plan);

	// The QueryDesc points to this text, and ExecutorEnd hooks like auto_explain read it, so it has to live as long
	// as the QueryDesc
	std::string table_scan_query;
	QueryDesc *table_scan_query_desc;
	PlanState *table_scan_planstate;
	ParallelExecutorInfo *parallel_executor_info;
	void **parallel_worker_readers;
	TupleTableSlot *slot;
	int nworkers_launched;
	int nreaders;
	int next_parallel_reader;
	bool entered_parallel_mode;
	bool cleaned_up;
	// The table that is scanned, and the numbers of the columns that the scan returns, for the parallel workers that
	// convert the rows (see WrapPlanInWorkerBatch). NIL if the scan returns anything else than plain columns.
	Oid batch_relid;
	List *batch_attnums;
	bool worker_batches;
};

} // namespace pgduckdb
