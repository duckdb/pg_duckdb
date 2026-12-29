#include <duckdb/common/types.hpp>
#include <duckdb/planner/filter/expression_filter.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/expression/bound_between_expression.hpp>
#include <duckdb/planner/table_filter_set.hpp>
#include <duckdb/planner/expression/bound_conjunction_expression.hpp>
#include <duckdb/planner/expression/bound_operator_expression.hpp>

#include "pgduckdb/catalog/pgduckdb_table.hpp"
#include "pgduckdb/scan/postgres_scan.hpp"
#include "pgduckdb/scan/postgres_table_reader.hpp"
#include "pgduckdb/scan/postgres_worker_batch.hpp"
#include "pgduckdb/pgduckdb_types.hpp"
#include "pgduckdb/pgduckdb_utils.hpp"
#include "pgduckdb/pgduckdb_xact.hpp"
#include "pgduckdb/pg/locale.hpp"
#include "pgduckdb/pg/memory.hpp"
#include "pgduckdb/pg/relations.hpp"
#include "pgduckdb/pgduckdb_guc.hpp"

#include "pgduckdb/pgduckdb_process_lock.hpp"
#include "pgduckdb/logger.hpp"
#include "pgduckdb/utility/main_thread_dispatcher.hpp"

#include <numeric> // std::accumulate
#include <optional>

namespace pgduckdb {

//
// PostgresScanGlobalState
//

namespace {

inline std::optional<duckdb::string>
UnsupportedExpression(const char *reason, const duckdb::Expression &expr) {
	pd_log(DEBUG1, "Unsupported %s: %s", reason, expr.ToString().c_str());
	return std::nullopt;
}

std::optional<duckdb::string> ExpressionToString(const duckdb::Expression &expr, const duckdb::string &column_name,
                                                 bool byte_order);

duckdb::string
FilterJoin(duckdb::vector<duckdb::string> &filters, duckdb::string &&delimiter) {
	return std::accumulate(filters.begin() + 1, filters.end(), filters[0],
	                       [&delimiter](duckdb::string l, duckdb::string r) { return l + delimiter + r; });
}

std::optional<duckdb::string>
FuncArgToLikeString(const duckdb::string &func_name, const duckdb::Expression &expr) {
	if (expr.GetExpressionType() != duckdb::ExpressionType::VALUE_CONSTANT) {
		// We only support literal VARCHARs for the needle argument, because we
		// need to append the '%' wildcard for postgres to understand it as a
		// LIKE pattern.
		return std::nullopt;
	}

	auto &value = expr.Cast<duckdb::BoundConstantExpression>().GetValue();
	if (value.IsNull()) {
		return "NULL";
	} else if (value.type().id() != duckdb::LogicalTypeId::VARCHAR) {
		return std::nullopt; // Unsupported type for needle
	}

	auto str_val = duckdb::StringUtil::Replace(value.ToString(), "'", "''");
	str_val = duckdb::StringUtil::Replace(str_val, "\\", "\\\\");
	str_val = duckdb::StringUtil::Replace(str_val, "%", "\\%");
	str_val = duckdb::StringUtil::Replace(str_val, "_", "\\_");
	if (func_name == "contains") {
		return "'%" + str_val + "%'";
	} else if (func_name == "suffix") {
		return "'%" + str_val + "'";
	} else if (func_name == "prefix") {
		return "'" + str_val + "%'";
	} else {
		throw duckdb::Exception(duckdb::ExceptionType::EXECUTOR, "Unsupported function: '" + func_name + "'");
	}
}

std::optional<duckdb::string>
FuncToLikeString(const duckdb::string &func_name, const duckdb::BoundFunctionExpression &func_expr,
                 const duckdb::string &column_name, bool byte_order) {
	auto &children = func_expr.GetChildren();
	if (children.size() < 2 || children.size() > 3) {
		return UnsupportedExpression("function arg count", func_expr);
	}

	auto &haystack = *children[0];
	auto &needle = *children[1];

	if (haystack.GetReturnType() != duckdb::LogicalTypeId::VARCHAR) {
		return UnsupportedExpression("type for haystack", haystack);
	}

	auto haystack_str = ExpressionToString(haystack, column_name, byte_order);
	if (!haystack_str) {
		return UnsupportedExpression("haystack expression", haystack);
	}

	auto needle_str = func_name == "like_escape" || func_name == "ilike_escape"
	                      ? ExpressionToString(needle, column_name, byte_order)
	                      : FuncArgToLikeString(func_name, needle);
	if (!needle_str) {
		return UnsupportedExpression("needle expression", needle);
	}

	std::ostringstream oss;
	oss << *haystack_str;
	if (func_name == "ilike_escape") {
		oss << " ILIKE ";
	} else {
		oss << " LIKE ";
	}

	oss << *needle_str;

	if (children.size() == 3) {
		// If there's a third argument, it should be the escape character
		auto &escape_char = *children[2];
		auto escape_str = ExpressionToString(escape_char, column_name, byte_order);
		if (!escape_str) {
			return UnsupportedExpression("escape character expression", escape_char);
		} else if (*escape_str != "'\\'") {
			oss << " ESCAPE " << *escape_str;
		}
	}
	return oss.str(); // Return the complete LIKE expression as a string
}

/*
 * DuckDB compares strings by their bytes, Postgres uses the collation of the column. That's fine for a filter that
 * DuckDB leaves to us: the query then gives the result that it has in Postgres. An optional filter is different.
 * DuckDB makes it itself, e.g. from the smallest and the largest key of a join, and still checks the rows that we
 * return. Such a filter has to keep every row that DuckDB keeps, so its strings have to be compared in byte order
 * too. Otherwise bounds like 'Z0' and 'a9', which are the other way around in most collations, remove all rows.
 *
 * Returns the operand to use in a comparison of an optional filter (byte_order). Checking for equality needs no
 * change: it gives the same result in every deterministic collation, a nondeterministic one only finds more rows,
 * and with the collation of the column Postgres can use an index.
 */
duckdb::string
ByteOrderedOperand(const duckdb::Expression &operand, const duckdb::string &operand_str, bool byte_order) {
	auto &type = operand.GetReturnType();
	if (!byte_order || type.id() != duckdb::LogicalTypeId::VARCHAR || type.IsJSONType()) {
		return operand_str;
	}
	return operand_str + " COLLATE \"C\"";
}

/*
 * Returns the filter as Postgres SQL, or nothing if we cannot write it as such. With byte_order the strings are
 * compared in byte order, see ByteOrderedOperand.
 */
std::optional<duckdb::string>
ExpressionToString(const duckdb::Expression &expr, const duckdb::string &column_name, bool byte_order) {
	switch (expr.GetExpressionType()) {
	case duckdb::ExpressionType::OPERATOR_NOT: {
		auto &not_expr = expr.Cast<duckdb::BoundOperatorExpression>();
		auto arg_str = ExpressionToString(*not_expr.GetChildren()[0], column_name, byte_order);
		if (!arg_str) {
			return UnsupportedExpression("child expression in", expr);
		}
		return "NOT (" + *arg_str + ")";
	}

	case duckdb::ExpressionType::OPERATOR_IS_NULL:
	case duckdb::ExpressionType::OPERATOR_IS_NOT_NULL: {
		auto &is_null_expr = expr.Cast<duckdb::BoundOperatorExpression>();
		auto arg_str = ExpressionToString(*is_null_expr.GetChildren()[0], column_name, byte_order);
		if (!arg_str) {
			return UnsupportedExpression("child expression in", expr);
		}
		auto operator_str =
		    (expr.GetExpressionType() == duckdb::ExpressionType::OPERATOR_IS_NULL ? "IS NULL" : "IS NOT NULL");
		return "(" + *arg_str + ") " + operator_str;
	}

	case duckdb::ExpressionType::COMPARE_IN:
	case duckdb::ExpressionType::COMPARE_NOT_IN: {
		auto &children = expr.Cast<duckdb::BoundOperatorExpression>().GetChildren();
		auto arg_str = ExpressionToString(*children[0], column_name, byte_order);
		if (!arg_str) {
			return UnsupportedExpression("child expression in", expr);
		}
		duckdb::vector<duckdb::string> values;
		for (idx_t i = 1; i < children.size(); i++) {
			auto value_str = ExpressionToString(*children[i], column_name, byte_order);
			if (!value_str) {
				return UnsupportedExpression("child expression in", expr);
			}
			values.emplace_back(*value_str);
		}
		auto operator_str = expr.GetExpressionType() == duckdb::ExpressionType::COMPARE_IN ? " IN (" : " NOT IN (";
		return *arg_str + operator_str + FilterJoin(values, ", ") + ")";
	}

	case duckdb::ExpressionType::COMPARE_EQUAL:
	case duckdb::ExpressionType::COMPARE_NOTEQUAL:
	case duckdb::ExpressionType::COMPARE_LESSTHAN:
	case duckdb::ExpressionType::COMPARE_GREATERTHAN:
	case duckdb::ExpressionType::COMPARE_LESSTHANOREQUALTO:
	case duckdb::ExpressionType::COMPARE_GREATERTHANOREQUALTO:
	case duckdb::ExpressionType::COMPARE_DISTINCT_FROM:
	case duckdb::ExpressionType::COMPARE_NOT_DISTINCT_FROM: {
		auto &comp_expr = expr.Cast<duckdb::BoundFunctionExpression>();
		auto &arg0 = duckdb::BoundComparisonExpression::Left(comp_expr);
		auto arg0_str = ExpressionToString(arg0, column_name, byte_order);
		auto arg1_str =
		    ExpressionToString(duckdb::BoundComparisonExpression::Right(comp_expr), column_name, byte_order);
		if (!arg0_str || !arg1_str) {
			return UnsupportedExpression("child expression in", expr);
		}
		bool is_equality = expr.GetExpressionType() == duckdb::ExpressionType::COMPARE_EQUAL ||
		                   expr.GetExpressionType() == duckdb::ExpressionType::COMPARE_NOT_DISTINCT_FROM;
		if (!is_equality) {
			arg0_str = ByteOrderedOperand(arg0, *arg0_str, byte_order);
		}
		return "(" + *arg0_str + " " + duckdb::ExpressionTypeToOperator(expr.GetExpressionType()) + " " + *arg1_str +
		       ")";
	}

	case duckdb::ExpressionType::COMPARE_BETWEEN: {
		auto &between_expr = expr.Cast<duckdb::BoundFunctionExpression>();
		auto &input = duckdb::BoundBetweenExpression::Input(between_expr);
		auto input_str = ExpressionToString(input, column_name, byte_order);
		auto lower_str =
		    ExpressionToString(duckdb::BoundBetweenExpression::LowerBound(between_expr), column_name, byte_order);
		auto upper_str =
		    ExpressionToString(duckdb::BoundBetweenExpression::UpperBound(between_expr), column_name, byte_order);
		if (!input_str || !lower_str || !upper_str) {
			return UnsupportedExpression("child expression in", expr);
		}
		input_str = ByteOrderedOperand(input, *input_str, byte_order);

		auto lower_comp = duckdb::BoundBetweenExpression::LowerComparisonType(between_expr);
		auto upper_comp = duckdb::BoundBetweenExpression::UpperComparisonType(between_expr);

		return "((" + *input_str + " " + duckdb::ExpressionTypeToOperator(lower_comp) + " " + *lower_str + ") AND (" +
		       *input_str + " " + duckdb::ExpressionTypeToOperator(upper_comp) + " " + *upper_str + "))";
	}

	case duckdb::ExpressionType::CONJUNCTION_AND:
	case duckdb::ExpressionType::CONJUNCTION_OR: {
		auto &comp_expr = expr.Cast<duckdb::BoundConjunctionExpression>();
		std::string query_filters;

		for (auto &child : comp_expr.GetChildren()) {
			auto child_str = ExpressionToString(*child, column_name, byte_order);
			if (!child_str) {
				return UnsupportedExpression("child expression in", expr);
			}
			if (!query_filters.empty()) {
				query_filters += " " + duckdb::ExpressionTypeToOperator(expr.GetExpressionType()) + " ";
			}
			query_filters += *child_str;
		}
		return "(" + query_filters + ")";
	}

	case duckdb::ExpressionType::BOUND_FUNCTION: {
		auto &func_expr = expr.Cast<duckdb::BoundFunctionExpression>();
		const auto &func_name = func_expr.Function().GetName().GetIdentifierName();
		auto &children = func_expr.GetChildren();
		if (func_name == "contains" || func_name == "suffix" || func_name == "prefix" || func_name == "like_escape" ||
		    func_name == "ilike_escape") {
			return FuncToLikeString(func_name, func_expr, column_name, byte_order);
		}

		if (func_name == "lower" || func_name == "upper") {
			// For lower and upper functions, we can just return the column name
			// with the function applied, as Postgres will handle it correctly.
			auto child_str = ExpressionToString(*children[0], column_name, byte_order);
			if (!child_str) {
				return UnsupportedExpression("child expression in", expr);
			}
			return func_name + "(" + *child_str + ")";
		}

		if ((func_name == "~~" || func_name == "!~~") && children.size() == 2 && func_expr.IsOperator()) {
			auto &haystack = *children[0];
			if (haystack.GetReturnType() != duckdb::LogicalTypeId::VARCHAR) {
				return UnsupportedExpression("type for haystack", expr);
			}
			auto child_str0 = ExpressionToString(*children[0], column_name, byte_order);
			auto child_str1 = ExpressionToString(*children[1], column_name, byte_order);
			if (!child_str0 || !child_str1) {
				return UnsupportedExpression("child expression in", expr);
			}
			return child_str0->append(" OPERATOR(pg_catalog." + func_name + ") ").append(*child_str1);
		}

		return UnsupportedExpression("function", expr);
	}

	case duckdb::ExpressionType::BOUND_REF:
	case duckdb::ExpressionType::BOUND_COLUMN_REF:
		return column_name;

	case duckdb::ExpressionType::VALUE_CONSTANT: {
		auto &value = expr.Cast<duckdb::BoundConstantExpression>().GetValue();
		if (value.IsNull()) {
			return "NULL";
		}
		// DuckDB writes lists as [1, 2], which is not valid in Postgres. So let DuckDB evaluate such a filter itself.
		if (value.type().IsNested()) {
			return UnsupportedExpression("constant type", expr);
		}
		// DuckDB writes special floating point values in its own syntax (e.g. 'nan'::DOUBLE or 1e1000), and finite
		// ones as numbers that Postgres reads as NUMERIC, which doesn't match a float4 exactly. ToString returns the
		// shortest representation that converts back to the same value, which the Postgres float types accept.
		if (value.type().id() == duckdb::LogicalTypeId::FLOAT) {
			return "'" + value.ToString() + "'::pg_catalog.float4";
		}
		if (value.type().id() == duckdb::LogicalTypeId::DOUBLE) {
			return "'" + value.ToString() + "'::pg_catalog.float8";
		}
		// DuckDB writes a blob as text with an escape sequence for some of its bytes, Postgres needs all bytes as one
		// hexadecimal number.
		if (value.type().id() == duckdb::LogicalTypeId::BLOB) {
			duckdb::string hex;
			for (unsigned char byte : duckdb::StringValue::Get(value)) {
				hex += duckdb::StringUtil::Format("%02x", static_cast<int>(byte));
			}
			return "'\\x" + hex + "'::pg_catalog.bytea";
		}
		return value.ToSQLString();
	}

	default:
		return UnsupportedExpression("expression type", expr);
	}
}

} // namespace

std::optional<duckdb::string>
PostgresScanGlobalState::ExtractQueryFilters(const duckdb::Expression &expr, const char *column_name,
                                             bool is_byte_ordered_column, bool is_inside_optional_filter) {
	is_inside_optional_filter |= duckdb::ExpressionFilter::IsOptionalExpression(expr);

	if (duckdb::ExpressionFilter::IsRootOptionalExpression(expr)) {
		auto child = duckdb::ExpressionFilter::GetOptionalFilterChild(expr);
		return child ? ExtractQueryFilters(*child, column_name, is_byte_ordered_column, true) : std::nullopt;
	}

	if (expr.GetExpressionType() == duckdb::ExpressionType::CONJUNCTION_AND) {
		duckdb::vector<duckdb::string> child_filters;
		for (auto &child : expr.Cast<duckdb::BoundConjunctionExpression>().GetChildren()) {
			if (auto child_filter =
			        ExtractQueryFilters(*child, column_name, is_byte_ordered_column, is_inside_optional_filter)) {
				child_filters.emplace_back(*child_filter);
			}
		}
		if (child_filters.empty()) {
			return std::nullopt;
		}
		return "(" + FilterJoin(child_filters, " AND ") + ")";
	}

	/*
	 * DuckDB combines the join filters of all uses of a CTE with OR, so the optional filters can be in its branches.
	 */
	if (expr.GetExpressionType() == duckdb::ExpressionType::CONJUNCTION_OR) {
		duckdb::vector<duckdb::string> child_filters;
		for (auto &child : expr.Cast<duckdb::BoundConjunctionExpression>().GetChildren()) {
			auto child_filter =
			    ExtractQueryFilters(*child, column_name, is_byte_ordered_column, is_inside_optional_filter);
			/* A branch that we cannot write as SQL can match any row, and so can the whole OR */
			if (!child_filter) {
				return std::nullopt;
			}
			child_filters.emplace_back(*child_filter);
		}
		return "(" + FilterJoin(child_filters, " OR ") + ")";
	}

	/* Postgres can only use an index of the column for a comparison with the collation of the column */
	bool byte_order = is_inside_optional_filter && !is_byte_ordered_column;
	auto filter = ExpressionToString(expr, column_name, byte_order);
	if (!filter && !is_inside_optional_filter) {
		throw duckdb::Exception(duckdb::ExceptionType::EXECUTOR, "Invalid Filter: " + expr.ToString());
	}
	return filter;
}

void
PostgresScanGlobalState::ConstructTableScanQuery(const duckdb::TableFunctionInitInput &input) {
	/* SELECT COUNT(*) FROM */
	if (input.column_ids.size() == 1 && input.column_ids[0] == UINT64_MAX) {
		scan_query << "SELECT COUNT(*) FROM " << pgduckdb::GenerateQualifiedRelationName(rel);
		count_tuples_only = true;
		return;
	}
	/*
	 * We need to read columns from the Postgres tuple in column order, but for
	 * outputting them we care about the DuckDB order. A map automatically
	 * orders them based on key, which in this case is the Postgres column
	 * order
	 */
	duckdb::map<AttrNumber, duckdb::idx_t> pg_column_order;
	duckdb::idx_t scan_index = 0;
	for (const auto &pg_column : input.column_ids) {
		/* Postgres AttrNumbers are 1-based */
		pg_column_order[pg_column + 1] = scan_index++;
	}

	auto table_filters = input.filters.get();

	std::vector<duckdb::pair<AttrNumber, duckdb::idx_t>> columns_to_scan;
	std::vector<const duckdb::TableFilter *> column_filters(input.column_ids.size(), nullptr);

	for (auto const &[att_num, duckdb_scanned_index] : pg_column_order) {
		columns_to_scan.emplace_back(att_num, duckdb_scanned_index);

		if (!table_filters) {
			continue;
		}

		auto column_filter = table_filters->TryGetFilterByColumnIndex(duckdb::ProjectionIndex(duckdb_scanned_index));
		if (column_filter) {
			column_filters[duckdb_scanned_index] = column_filter.get();
		}
	}

	/* We need to check do we consider projection_ids or column_ids list to be used
	 * for writing to output vector. Projection ids list will be used when
	 * columns that are used for query filtering are not used afterwards; otherwise
	 * column ids list will be used and all read tuple columns need to passed
	 * to upper layers of query execution.
	 */
	if (input.CanRemoveFilterColumns()) {
		for (const auto &projection_id : input.projection_ids) {
			output_columns.emplace_back(input.column_ids[projection_id] + 1);
		}
	} else {
		for (const auto &column_id : input.column_ids) {
			output_columns.emplace_back(column_id + 1);
		}
	}

	scan_query << "SELECT ";

	bool first = true;
	for (auto const &attr_num : output_columns) {
		if (!first) {
			scan_query << ", ";
		}
		first = false;
		auto attr = GetAttr(table_tuple_desc, attr_num - 1);
		scan_query << pgduckdb::QuoteIdentifier(GetAttName(attr));
	}

	scan_query << " FROM " << GenerateQualifiedRelationName(rel);

	duckdb::vector<duckdb::string> query_filters;
	for (auto const &[attr_num, duckdb_scanned_index] : columns_to_scan) {
		auto filter = column_filters[duckdb_scanned_index];
		if (!filter) {
			continue;
		}
		auto attr = GetAttr(table_tuple_desc, attr_num - 1);
		auto col = pgduckdb::QuoteIdentifier(GetAttName(attr));
		auto &expr = duckdb::ExpressionFilter::GetExpressionFilter(*filter, "PostgresScan").expr;
		if (auto column_query_filters = ExtractQueryFilters(*expr, col, pg::IsByteOrderedColumn(attr), false)) {
			query_filters.emplace_back(*column_query_filters);
		}
	}

	if (query_filters.size()) {
		scan_query << " WHERE ";
		scan_query << FilterJoin(query_filters, " AND ");
	}
}

PostgresScanGlobalState::PostgresScanGlobalState(Snapshot _snapshot, Relation _rel,
                                                 const duckdb::TableFunctionInitInput &input)
    : snapshot(_snapshot), rel(_rel), table_tuple_desc(RelationGetDescr(rel)), count_tuples_only(false),
      output_columns(), total_row_count(0), registered_local_states(0), scan_query(),
      table_reader_global_state(nullptr), duckdb_scan_memory_ctx(nullptr), max_threads(1) {
	// Setting up the scan runs Postgres code, e.g. the planner and executor hooks of other extensions, and can start
	// Postgres parallel workers. So it happens on the main thread (see MainThreadDispatcher).
	RunPostgresOnMainThread("PostgresScanGlobalState", [&]() {
		// Fetching from a streamed result in a subtransaction can start a scan that the query didn't need before. It
		// could outlive the subtransaction, see DuckdbSubXactCallback_Cpp.
		CheckNotInSubTransaction();
		ConstructTableScanQuery(input);
		table_reader_global_state = duckdb::make_shared_ptr<PostgresTableReader>();
		// DuckDB doesn't always finish the scan, e.g. for a LIMIT, and can destroy it on any of its threads. So the
		// scan is cleaned up on the main thread once DuckDB finished executing the query.
		if (auto scope = MainThreadDispatcher::Scope::Current()) {
			scope->AddCleanup(
			    [reader = table_reader_global_state](bool query_failed) { reader->CleanupIfNeeded(query_failed); });
		}
		table_reader_global_state->Init(scan_query.str(), count_tuples_only);
		// Dedicated Postgres memory context for temporary allocations during type conversion in scans.
		duckdb_scan_memory_ctx = pg::MemoryContextCreate(CurrentMemoryContext, "DuckdbScanContext");

		// Parallelism in scanning has two layers:
		//   1. The Postgres table_reader may launch parallel worker processes to scan the table.
		//   2. DuckDB can use multiple threads (controlled by max_threads) to consume results from the table_reader.
		//
		// We restrict DuckDB to a single thread (max_threads = 1) in the following cases:
		//   - The scan is a count-only query (count_tuples_only), as result processing typically isn't the
		//     performance bottleneck.
		//   - The table_reader does not launch any parallel Postgres workers, indicating a small scan that executes in
		//     the current process.
		if (table_reader_global_state->NumWorkersLaunched() > 0 && !count_tuples_only) {
			max_threads = duckdb_threads_for_postgres_scan;
		}

		pd_log(DEBUG1, "(DuckDB/PostgresSeqScanGlobalState) Running %" PRIu64 " threads: '%s'", (uint64_t)MaxThreads(),
		       scan_query.str().c_str());
	});
}

/*
 * Must be called on the main thread, while holding the GlobalProcessLock.
 */
bool
PostgresScanGlobalState::RegisterLocalState() {
	if (registered_local_states < 0) {
		return false;
	}
	registered_local_states++;
	return true;
}

void
PostgresScanGlobalState::UnregisterLocalState() {
	RunPostgresOnMainThread("UnregisterLocalState", [&]() {
		registered_local_states--;
		// Cleanup up the table reader global state when all registered local states are gone.
		// And set the flag to negative to indicate no more local states are allowed to be registered.
		if (registered_local_states == 0) {
			registered_local_states = -1;
			table_reader_global_state->Cleanup();
		}
	});
}

PostgresScanGlobalState::~PostgresScanGlobalState() {
}

//
// PostgresScanLocalState
//

PostgresScanLocalState::PostgresScanLocalState(PostgresScanGlobalState *_global_state)
    : global_state(_global_state), worker_batches(), worker_batch_offsets(), next_worker_batch(0),
      workers_exhausted(false), output_vector_size(0), exhausted_scan(false) {
	RunPostgresOnMainThread("PostgresScanLocalState", [&]() { global_state->RegisterLocalState(); });
}

PostgresScanLocalState::~PostgresScanLocalState() {
}

//
// PostgresSeqScanFunctionData
//

PostgresScanFunctionData::PostgresScanFunctionData(Relation _rel, uint64_t _cardinality, Snapshot _snapshot)
    : complex_filters(), rel(_rel), cardinality(_cardinality), snapshot(_snapshot) {
}

PostgresScanFunctionData::~PostgresScanFunctionData() {
}

//
// PostgresScanFunction
//

static bool
PostgresScanPushdownExpression(duckdb::ClientContext &, const duckdb::LogicalGet &, duckdb::Expression &expr) {
	return ExpressionToString(expr, "dummy", false) != std::nullopt;
}

PostgresScanTableFunction::PostgresScanTableFunction()
    : TableFunction("pgduckdb_postgres_scan", {}, PostgresScanFunction, nullptr, PostgresScanInitGlobal,
                    PostgresScanInitLocal) {
	projection_pushdown = true;
	filter_pushdown = true;
	filter_prune = true;
	cardinality = PostgresScanCardinality;
	pushdown_expression = PostgresScanPushdownExpression;
	to_string = ToString;
}

duckdb::InsertionOrderPreservingMap<duckdb::string>
PostgresScanTableFunction::ToString(duckdb::TableFunctionToStringInput &input) {
	auto &bind_data = input.bind_data->Cast<PostgresScanFunctionData>();
	duckdb::InsertionOrderPreservingMap<duckdb::string> result;
	result["Table"] = GetRelationName(bind_data.rel);
	return result;
}

duckdb::unique_ptr<duckdb::GlobalTableFunctionState>
PostgresScanTableFunction::PostgresScanInitGlobal(duckdb::ClientContext &, duckdb::TableFunctionInitInput &input) {
	auto &bind_data = input.bind_data->CastNoConst<PostgresScanFunctionData>();
	return duckdb::make_uniq<PostgresScanGlobalState>(bind_data.snapshot, bind_data.rel, input);
}

duckdb::unique_ptr<duckdb::LocalTableFunctionState>
PostgresScanTableFunction::PostgresScanInitLocal(duckdb::ExecutionContext &, duckdb::TableFunctionInitInput &,
                                                 duckdb::GlobalTableFunctionState *gstate) {
	auto global_state = reinterpret_cast<PostgresScanGlobalState *>(gstate);
	return duckdb::make_uniq<PostgresScanLocalState>(global_state);
}
static void
SetOutputCardinality(duckdb::DataChunk &output, PostgresScanLocalState &local_state) {
	idx_t output_cardinality =
	    local_state.output_vector_size <= STANDARD_VECTOR_SIZE ? local_state.output_vector_size : STANDARD_VECTOR_SIZE;
	output.SetChildCardinality(output_cardinality);
	local_state.output_vector_size -= output_cardinality;
}

/*
 * Fetches a single tuple from the underlying PostgreSQL table and appends it to the DuckDB output chunk.
 * This function is intended for use in single-threaded scans.
 *
 * @return True if a tuple was successfully fetched and inserted; false if there are no more tuples to scan.
 */
static bool
ScanSingleTuple(duckdb::DataChunk &output, PostgresScanLocalState &local_state) {
	TupleTableSlot *slot = local_state.global_state->table_reader_global_state->GetNextTuple();
	if (pgduckdb::TupleIsNull(slot)) {
		return false;
	}

	SlotGetAllAttrs(slot);
	// This memory context is used as a scratchpad space for any allocation required to add the tuple
	// into the chunk, such as decoding jsonb columns to their json string representation. We need to
	// only use this memory context here, and not for the full loop, because GetNextTuple() needs the
	// actual tuple to survive until the next call to GetNextTuple(), to be able to do index scans.
	// Cf. issue 796 and 802
	MemoryContext old_context = pg::MemoryContextSwitchTo(local_state.global_state->duckdb_scan_memory_ctx);
	InsertTupleIntoChunk(output, local_state, slot);
	pg::MemoryContextSwitchTo(old_context);
	return true;
}

/*
 * Fetches the next batch from the Postgres parallel workers. Must be called on the main thread, while holding the
 * GlobalProcessLock.
 *
 * The main thread only copies the batch: deserializing it is left to the DuckDB thread (see DeserializeWorkerBatch),
 * because the main thread fetches the batches of all DuckDB threads of the scan.
 */
static void
FetchWorkerBatch(PostgresScanLocalState &local_state) {
	auto &table_reader = *local_state.global_state->table_reader_global_state;
	local_state.worker_batches.Clear();
	local_state.worker_batch_offsets.clear();
	local_state.next_worker_batch = 0;
	if (!table_reader.GetNextWorkerBatch(local_state.worker_batches, local_state.worker_batch_offsets)) {
		local_state.workers_exhausted = true;
	}
}

void
PostgresScanTableFunction::PostgresScanFunction(duckdb::ClientContext &, duckdb::TableFunctionInput &data,
                                                duckdb::DataChunk &output) {
	auto &local_state = data.local_state->Cast<PostgresScanLocalState>();

	/* We have exhausted table scan */
	if (local_state.exhausted_scan) {
		SetOutputCardinality(output, local_state);
		return;
	}

	local_state.output_vector_size = 0;

	if (MainThreadDispatcher::IsMainThread()) {
		// DuckDB threads that scan Postgres tables wait for the main thread to fetch their rows
		MainThreadDispatcher::ProcessPending();
	}

	if (!local_state.global_state->table_reader_global_state->UsesWorkerBatches()) {
		// Fetching the rows runs the Postgres executor, so it happens on the main thread. Converting them can also need
		// Postgres code, so they are converted there too.
		RunPostgresOnMainThread("PostgresScanFunction", [&]() {
			for (size_t i = 0; i < STANDARD_VECTOR_SIZE; i++) {
				if (!ScanSingleTuple(output, local_state)) {
					local_state.exhausted_scan = true;
					break;
				}
			}
			pg::MemoryContextReset(local_state.global_state->duckdb_scan_memory_ctx);
		});
	} else {
		// The Postgres parallel workers converted the rows into DataChunks already, see WrapPlanInWorkerBatch. The
		// main thread copies them from the workers, and this thread deserializes them, one per call.
		while (true) {
			if (local_state.next_worker_batch < local_state.worker_batch_offsets.size()) {
				DeserializeWorkerBatch(local_state.worker_batches.Data() +
				                           local_state.worker_batch_offsets[local_state.next_worker_batch],
				                       output);
				local_state.next_worker_batch++;
				local_state.output_vector_size = output.size();
				local_state.global_state->total_row_count += output.size();
				break;
			}
			if (local_state.workers_exhausted) {
				local_state.exhausted_scan = true;
				break;
			}
			RunPostgresOnMainThread("PostgresScanFunction", [&]() { FetchWorkerBatch(local_state); });
		}
	}

	if (local_state.exhausted_scan) {
		local_state.global_state->UnregisterLocalState();
	}
	SetOutputCardinality(output, local_state);
}

duckdb::unique_ptr<duckdb::NodeStatistics>
PostgresScanTableFunction::PostgresScanCardinality(duckdb::ClientContext &, const duckdb::FunctionData *data) {
	auto &bind_data = data->Cast<PostgresScanFunctionData>();
	return duckdb::make_uniq<duckdb::NodeStatistics>(bind_data.cardinality, bind_data.cardinality);
}

} // namespace pgduckdb
