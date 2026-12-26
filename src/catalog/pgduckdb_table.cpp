#include "pgduckdb/catalog/pgduckdb_table.hpp"

#include "pgduckdb/scan/postgres_scan.hpp"
#include "pgduckdb/catalog/pgduckdb_schema.hpp"
#include "pgduckdb/logger.hpp"
#include "pgduckdb/pg/relations.hpp"
#include "pgduckdb/pg/transactions.hpp"
#include "pgduckdb/pgduckdb_types.hpp" // ConvertPostgresToDuckColumnType
#include "pgduckdb/pgduckdb_utils.hpp"

#include "duckdb/parser/parsed_data/create_table_info.hpp"

#include "pgduckdb/utility/cpp_only_file.hpp" // Must be last include.

namespace pgduckdb {

PostgresTable::PostgresTable(duckdb::Catalog &_catalog, duckdb::SchemaCatalogEntry &_schema,
                             duckdb::CreateTableInfo &_info, Relation _rel, Cardinality _cardinality,
                             Snapshot _snapshot)
    : duckdb::TableCatalogEntry(_catalog, _schema, _info), columns(_info.columns.Copy()), rel(_rel),
      cardinality(_cardinality), snapshot(_snapshot) {
}

const duckdb::ColumnList &
PostgresTable::GetColumns() const {
	return columns;
}

PostgresTable::~PostgresTable() {
	try {
		RunPostgresOnMainThread("~PostgresTable", [&]() {
			// When the (sub)transaction aborts, its resource owner releases the relation
			if (pg::IsTransactionState()) {
				CloseRelation(rel);
			}
		});
	} catch (std::exception &ex) {
		// The relation is closed by the transaction abort that follows the failed query
		pd_log(LOG, "(PGDuckDB/~PostgresTable) Failed to close relation: %s",
		       duckdb::ErrorData(ex).RawMessage().c_str());
	}
}

Relation
PostgresTable::OpenRelation(Oid relid) {
	return RunPostgresOnMainThread("PostgresTable::OpenRelation", [&]() { return pgduckdb::OpenRelation(relid); });
}

void
PostgresTable::SetTableInfo(duckdb::CreateTableInfo &info, Relation rel) {
	auto tupleDesc = RelationGetDescr(rel);

	const auto n = GetTupleDescNatts(tupleDesc);
	for (int i = 0; i < n; ++i) {
		Form_pg_attribute attr = GetAttr(tupleDesc, i);
		auto col_name = duckdb::string(GetAttName(attr));
		auto duck_type = ConvertPostgresToDuckColumnType(attr);
		info.columns.AddColumn(duckdb::ColumnDefinition(duckdb::Identifier(col_name), duck_type));
		/* Log column name and type */
		pd_log(DEBUG2, "(DuckDB/SetTableInfo) Column name: '%s', Type: %s", col_name.c_str(),
		       duck_type.ToString().c_str());
	}
}

duckdb::unique_ptr<duckdb::BaseStatistics>
PostgresTable::GetStatistics(duckdb::ClientContext &, duckdb::column_t) {
	throw duckdb::NotImplementedException("GetStatistics not supported yet");
}

duckdb::TableFunction
PostgresTable::GetScanFunction(duckdb::ClientContext &, duckdb::unique_ptr<duckdb::FunctionData> &bind_data) {
	bind_data = duckdb::make_uniq<PostgresScanFunctionData>(rel, cardinality, snapshot);
	return PostgresScanTableFunction();
}

duckdb::TableStorageInfo
PostgresTable::GetStorageInfo(duckdb::ClientContext &) {
	throw duckdb::NotImplementedException("GetStorageInfo not supported yet");
}

} // namespace pgduckdb
