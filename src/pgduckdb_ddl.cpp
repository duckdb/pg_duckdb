#include "pgduckdb/pgduckdb_planner.hpp"
#include "pgduckdb/pgduckdb_utils.hpp"
#include "pgduckdb/pgduckdb_xact.hpp"
#include "pgduckdb/pgduckdb_guc.hpp"
#include "pgduckdb/pgduckdb_ddl.hpp"
#include "pgduckdb/pgduckdb_hooks.hpp"
#include "pgduckdb/pgduckdb_types.hpp"
#include "pgduckdb/pgduckdb_planner.hpp"
#include "pgduckdb/pg/string_utils.hpp"

extern "C" {
#include "postgres.h"
#include "access/tableam.h"
#include "access/relation.h"
#include "catalog/pg_language.h"
#include "catalog/pg_proc.h"
#include "catalog/pg_type.h"
#include "commands/defrem.h"
#include "commands/event_trigger.h"
#include "commands/prepare.h"
#include "fmgr.h"
#include "catalog/pg_authid_d.h"
#include "catalog/namespace.h"
#include "catalog/pg_foreign_server.h"
#include "foreign/foreign.h"
#include "funcapi.h"
#include "nodes/print.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "nodes/value.h"
#include "optimizer/optimizer.h"
#include "parser/analyze.h"
#include "parser/parsetree.h"
#include "tcop/utility.h"
#include "utils/builtins.h"
#include "utils/syscache.h"
#include "utils/lsyscache.h"
#include "commands/event_trigger.h"
#include "commands/tablecmds.h"
#include "executor/spi.h"
#include "miscadmin.h"
#include "lib/stringinfo.h"
#include "rewrite/rewriteHandler.h"
#include "utils/acl.h"
#include "utils/ruleutils.h"
#include "utils/formatting.h"

#include "pgduckdb/vendor/pg_ruleutils.h"
#include "pgduckdb/pgduckdb_ruleutils.h"
}

#include "pgduckdb/pgduckdb_guc.hpp"
#include "pgduckdb/pgduckdb_foreign_tables.hpp"
#include "pgduckdb/utility/cpp_wrapper.hpp"
#include "pgduckdb/pgduckdb_duckdb.hpp"
#include "pgduckdb/pgduckdb_background_worker.hpp"
#include "pgduckdb/pgduckdb_fdw.hpp"
#include "pgduckdb/pgduckdb_metadata_cache.hpp"
#include "pgduckdb/pgduckdb_userdata_cache.hpp"
#include "pgduckdb/utility/copy.hpp"
#include "pgduckdb/vendor/pg_list.hpp"
#include <inttypes.h>

namespace pgduckdb {
DDLType top_level_duckdb_ddl_type = DDLType::NONE;
bool refreshing_materialized_view = false;

/*
 * Returns the columns that DuckDB finds in the source of a foreign table, as
 * a list of ColumnDefs. The source is given as the call of the DuckDB table
 * function that reads it. DuckDB objects are alive in here, so errors are
 * thrown as exceptions instead of raised with ereport.
 */
static List *
InferForeignTableColumns(const char *function_call) {
	std::string query = std::string("SELECT * FROM ") + function_call + " LIMIT 0";
	elog(DEBUG1, "(PGDuckDB/InferForeignTableColumns) %s", query.c_str());

	auto connection = pgduckdb::DuckDBManager::GetConnection();
	auto prepared = connection->context->Prepare(query);
	if (prepared->HasError()) {
		prepared->GetErrorObject().Throw("Could not infer the columns of the foreign table: ");
	}

	const auto &types = prepared->GetTypes();
	const auto &names = prepared->GetNames();
	if (types.empty()) {
		throw duckdb::InvalidInputException("Could not infer the columns of the foreign table");
	}

	List *columns = NIL;
	for (duckdb::idx_t i = 0; i < types.size(); i++) {
		const std::string &col_name = names[i].GetIdentifierName();
		if (col_name.length() >= NAMEDATALEN) {
			throw duckdb::InvalidInputException(
			    "Column name \"%s\" of the foreign table is too long, the maximum is %d bytes", col_name,
			    NAMEDATALEN - 1);
		}

		Oid postgres_type = pgduckdb::GetPostgresDuckDBType(types[i], true);
		int32 typmod = pgduckdb::GetPostgresDuckDBTypemod(types[i]);
		ColumnDef *column_def = makeNode(ColumnDef);
		column_def->colname = pstrdup(col_name.c_str());
		column_def->typeName = makeTypeNameFromOid(postgres_type, typmod);
		column_def->is_local = true;
		columns = lappend(columns, column_def);
	}
	return columns;
}

/*
 * Takes the option with the given name out of the options of a CREATE FOREIGN
 * TABLE statement and returns its value, or nullptr if it's not there.
 */
static char *
TakeForeignTableOption(List **options, const char *name) {
	char *value = nullptr;
	ListCell *cell;
	foreach (cell, *options) {
		DefElem *def = (DefElem *)lfirst(cell);
		if (pg_strcasecmp(def->defname, name) != 0) {
			continue;
		}

		if (value != nullptr) {
			ereport(ERROR, (errcode(ERRCODE_SYNTAX_ERROR), errmsg("option \"%s\" provided more than once", name)));
		}
		value = pstrdup(defGetString(def));
		*options = foreach_delete_current(*options, cell);
	}
	return value;
}

static List *
AppendForeignTableOption(List *options, const char *name, const char *value) {
	return lappend(options, makeDefElem(pstrdup(name), (Node *)makeString(pstrdup(value)), -1));
}

bool
IsMotherDuckView(Form_pg_class relation) {
	if (relation->relkind != RELKIND_VIEW) {
		return false;
	}

	SPI_connect();

	Oid saved_userid;
	int sec_context;
	auto save_nestlevel = NewGUCNestLevel();
	SetConfigOption("search_path", "pg_catalog, pg_temp", PGC_USERSET, PGC_S_SESSION);
	SetConfigOption("duckdb.force_execution", "false", PGC_USERSET, PGC_S_SESSION);
	GetUserIdAndSecContext(&saved_userid, &sec_context);
	SetUserIdAndSecContext(BOOTSTRAP_SUPERUSERID, sec_context | SECURITY_LOCAL_USERID_CHANGE);
	Oid arg_types[] = {OIDOID};
	Datum values[] = {ObjectIdGetDatum(relation->oid)};
	int ret = SPI_execute_with_args(R"(
			SELECT FROM duckdb.tables WHERE relid = $1 LIMIT 1;
								 )",
	                                lengthof(arg_types), arg_types, values, NULL, false, 0);

	if (ret != SPI_OK_SELECT) {
		elog(ERROR, "SPI_exec failed: error code %s", SPI_result_code_string(ret));
	}

	/* Revert back to original privileges */
	SetUserIdAndSecContext(saved_userid, sec_context);
	AtEOXact_GUC(false, save_nestlevel);

	bool found = SPI_processed > 0;
	SPI_finish();
	return found;
}

bool
IsMotherDuckView(Relation relation) {
	return IsMotherDuckView(relation->rd_rel);
}

static bool
ContainsMotherDuckRelation(Node *node, void *context) {
	if (node == NULL)
		return false;

	if (IsA(node, RangeVar)) {
		RangeVar *range_var = (RangeVar *)node;
		Oid relid = RangeVarGetRelid(range_var, AccessShareLock, true);
		if (OidIsValid(relid)) {
			Relation rel = relation_open(relid, AccessShareLock);
			if (rel->rd_rel->relkind == RELKIND_VIEW || rel->rd_rel->relkind == RELKIND_RELATION) {
				/* Check if the relation is a MotherDuck view or table */
				if (pgduckdb::IsMotherDuckView(rel) || pgduckdb::IsDuckdbTable(rel)) {
					relation_close(rel, NoLock);
					return true;
				}
			}
			relation_close(rel, NoLock);
		}
	}

	/* Continue walking the tree */
#if PG_VERSION_NUM >= 160000
	return raw_expression_tree_walker(node, ContainsMotherDuckRelation, context);
#else
	return raw_expression_tree_walker(node, (bool (*)())((void *)ContainsMotherDuckRelation), context);
#endif
}

static bool
NeedsToBeMotherDuckView(ViewStmt *stmt, char *schema_name) {
	if (!IsMotherDuckEnabled()) {
		return false;
	}

	if (pgduckdb::duckdb_force_motherduck_views) {
		return true;
	}

	if (pgduckdb::is_background_worker) {
		return true;
	}

	if (pgduckdb::top_level_duckdb_ddl_type == DDLType::RENAME_VIEW) {
		return true;
	}

	if (pgduckdb::IsDuckdbSchemaName(schema_name)) {
		return true;
	}

	return pgduckdb::ContainsMotherDuckRelation(stmt->query, NULL);
}

FuncExpr *
GetDuckdbViewExprFromQuery(Query *query) {
	if (query->commandType != CMD_SELECT) {
		return NULL;
	}

	RangeTblEntry *rte = NULL;
	foreach_ptr(Node, from_node, query->jointree->fromlist) {
		if (IsA(from_node, RangeTblRef)) {
			int varno = ((RangeTblRef *)from_node)->rtindex;
			RangeTblEntry *rte_temp = rt_fetch(varno, query->rtable);

			if (!rte_temp->inFromCl)
				continue;

			if (rte) {
				/*
				 * Found multiple RTEs in the FROM clause, which means it isn't
				 * a duckdb.view query.
				 */
				return NULL;
			}

			rte = rte_temp;
		} else {
			/*
			 * Found something else in the FROM clause, which means it isn't
			 * a duckdb.view query.
			 */
			return NULL;
		}
	}

	if (rte == NULL) {
		/*
		 * No RTE found in the FROM clause, which means it isn't a duckdb.view
		 * query.
		 */
		return NULL;
	}

	if (rte->rtekind != RTE_FUNCTION) {
		return NULL;
	}

	if (list_length(rte->functions) != 1) {
		return NULL;
	}

	RangeTblFunction *rt_func = (RangeTblFunction *)linitial(rte->functions);

	if (rt_func->funcexpr == NULL || !IsA(rt_func->funcexpr, FuncExpr)) {
		return NULL;
	}

	FuncExpr *func_expr = (FuncExpr *)rt_func->funcexpr;

	Oid function_oid = func_expr->funcid;

	if (!pgduckdb::IsDuckdbOnlyFunction(function_oid)) {
		return NULL;
	}

	auto func_name = get_func_name(function_oid);
	if (strcmp(func_name, "view") != 0) {
		return NULL;
	}

	return func_expr;
}

} // namespace pgduckdb

/*
 * ctas_skip_data stores the original value of the skipData field of the
 * CreateTableAsStmt of the query that's currently being executed. For duckdb
 * tables we force this value to false.
 */
static bool ctas_skip_data = false;

/*
 * The number of rows that CREATE TABLE AS inserted into a DuckDB table, or -1
 * if the statement that's currently being executed did not insert any. Postgres
 * does not run the query for a DuckDB table, so it also does not report the
 * rows. We need to do that ourselves in the utility hook.
 */
static int64 ctas_inserted_rows = -1;

static ProcessUtility_hook_type prev_process_utility_hook = NULL;

/*
 * EntrenchColumnsFromCall takes a function call that returns a duckdb.row type
 * and returns a SELECT query. This SELECT query explicitly references all the
 * columns and the types from the original Query its target list. So a query
 * like this.
 *
 * The Query object matching:
 *
 * SELECT * FROM read_csv('file.csv');
 *
 * Together with the function call "read_csv('file.csv')" would result in the
 * following query:
 *
 * SELECT r['id']::int AS id, r['name']::text AS name
 * FROM read_csv(''file.csv'')') r;
 *
 * query_string should originally contain the original query string, which is
 * only used for error reporting. When the function returns this query_string
 * will be set to the new one.
 */
static RawStmt *
EntrenchColumnsFromCall(Query *query, const char *function_call, const char **query_string) {
	/*
	 * We call into our DuckDB planning logic directly here, to ensure that
	 * this query is planned using DuckDB. This is needed for a CTAS into a
	 * DuckDB table, where the query itself does not require DuckDB
	 * execution. If we don't set force_execution to true, the query will
	 * be planned using Postgres, but then later executed using DuckDB when
	 * we actually write into the DuckDB table (possibly resulting in
	 * different column types).
	 */
	pgduckdb::IsAllowedStatement(query, true);
	PlannedStmt *plan = DuckdbPlanNode(query, CURSOR_OPT_PARALLEL_OK, true);

	/*
	 * This is where our custom code starts again. We use the target list of
	 * the scan and not the one of the plan, because the DuckDB table should
	 * get the types that DuckDB derived for the columns, while the plan casts
	 * those to the types that Postgres derived.
	 */
	List *target_list = castNode(CustomScan, plan->planTree)->custom_scan_tlist;

	StringInfo buf = makeStringInfo();
	appendStringInfo(buf, "SELECT ");
	bool first = true;
	foreach_node(TargetEntry, tle, target_list) {
		if (!first) {
			appendStringInfoString(buf, ", ");
		}

		Oid type = exprType((Node *)tle->expr);
		Oid typemod = exprTypmod((Node *)tle->expr);
		first = false;
		appendStringInfo(buf, "r[%s]::%s AS %s", quote_literal_cstr(tle->resname),
		                 format_type_with_typemod(type, typemod), quote_identifier(tle->resname));
	}

	appendStringInfo(buf, " FROM %s r", function_call);

	List *parsetree_list = pg_parse_query(buf->data);

	/*
	 * We only allow a single user statement in a prepared statement. This is
	 * mainly to keep the protocol simple --- otherwise we'd need to worry
	 * about multiple result tupdescs and things like that.
	 */
	if (list_length(parsetree_list) > 1)
		ereport(ERROR,
		        (errcode(ERRCODE_SYNTAX_ERROR), errmsg("BUG: pg_duckdb generated a command with multiple queries")));
	*query_string = buf->data;
	return (RawStmt *)linitial(parsetree_list);
}

/*
 * WrapQueryInQueryCall takes a query and wraps it an duckdb.query(...) call.
 * It then explicitly references all the columns and the types from the
 * original qeury its target list. So a query like this:
 *
 * SELECT r from read_csv('file.csv') r;
 *
 * Would expand to:
 *
 * SELECT r['id']::int AS id, r['name']::text AS name
 * FROM duckdb.query('SELECT * from system.main.read_csv(''file.csv'')') r;
 *
 */
static Query *
WrapQueryInDuckdbQueryCall(Query *query, const char *query_string) {
	char *duckdb_query_string = pgduckdb_get_querydef(query);

	char *function_call = psprintf("duckdb.query(%s)", quote_literal_cstr(duckdb_query_string));

	RawStmt *raw_stmt = EntrenchColumnsFromCall(query, function_call, &query_string);

#if PG_VERSION_NUM >= 150000
	return parse_analyze_fixedparams(raw_stmt, query_string, NULL, 0, NULL);
#else
	return parse_analyze(raw_stmt, query_string, NULL, 0, NULL);
#endif
}

/*
 * This is a DROP pre-check to check if a DROP TABLE command tries to drop both
 * DuckDB and Postgres tables. Doing so is not allowed within an explicit
 * transaction. It also claims the command ID
 */
static void
DropTablePreCheck(DropStmt *stmt) {
	Assert(stmt->removeType == OBJECT_TABLE);
	bool dropping_duckdb_tables = false;
	bool dropping_postgres_tables = false;
	foreach_node(List, obj, stmt->objects) {
		/* check if table is duckdb table */
		RangeVar *rel = makeRangeVarFromNameList(obj);
		Oid relid = RangeVarGetRelid(rel, AccessShareLock, true);
		if (!OidIsValid(relid)) {
			/* Let postgres deal with this. It's possible that this is fine in
			 * case of DROP ... IF EXISTS */
			continue;
		}

		Relation relation = relation_open(relid, AccessShareLock);
		if (pgduckdb::IsDuckdbTable(relation)) {
			if (!dropping_duckdb_tables) {
				pgduckdb::ClaimCurrentCommandId();
				dropping_duckdb_tables = true;
			}
		} else {
			dropping_postgres_tables = true;
		}
		relation_close(relation, NoLock);
	}

	if (!pgduckdb::MixedWritesAllowed() && dropping_duckdb_tables && dropping_postgres_tables) {
		elog(ERROR, "Dropping both DuckDB and non-DuckDB tables in the same transaction is not supported");
	}
}

/*
 * This is a DROP pre-check to check if a DROP VIEW command tries to drop both
 * DuckDB and Postgres views. Doing so is not allowed within an explicit
 * transaction. It also claims the command ID
 */
static void
DropViewPreCheck(DropStmt *stmt) {
	Assert(stmt->removeType == OBJECT_VIEW);
	bool dropping_duckdb_views = false;
	bool dropping_postgres_views = false;
	foreach_node(List, obj, stmt->objects) {
		/* check if view is duckdb view */
		RangeVar *rel = makeRangeVarFromNameList(obj);
		Oid relid = RangeVarGetRelid(rel, AccessShareLock, true);
		if (!OidIsValid(relid)) {
			/* Let postgres deal with this. It's possible that this is fine in
			 * case of DROP ... IF EXISTS */
			continue;
		}

		Relation relation = relation_open(relid, AccessShareLock);

		if (pgduckdb::IsMotherDuckView(relation)) {
			if (!dropping_duckdb_views) {
				pgduckdb::ClaimCurrentCommandId();
				dropping_duckdb_views = true;
			}
		} else {
			dropping_postgres_views = true;
		}
		relation_close(relation, NoLock);
	}

	if (!pgduckdb::MixedWritesAllowed() && dropping_duckdb_views && dropping_postgres_views) {
		elog(ERROR, "Dropping both DuckDB and non-DuckDB views in the same transaction is not supported");
	}
}

static void DuckdbHandleCreateForeignTableStmt(CreateForeignTableStmt *stmt);
static void CheckAlterForeignTableStmt(AlterTableStmt *stmt, Oid relation_oid);
static void CheckNoForeignTableParents(List *parents);
static void DuckdbHandleCreateForeignServerStmt(Node *parsetree);
static void DuckdbHandleAlterForeignServerStmt(Node *parsetree);
static void DuckdbHandleCreateUserMappingStmt(Node *parsetree);
static void DuckdbHandleAlterUserMappingStmt(Node *parsetree);
static bool DuckdbHandleRenameViewPre(RenameStmt *stmt);
static bool DuckdbHandleViewStmtPre(Node *parsetree, PlannedStmt *pstmt, const char *query_string);
static void DuckdbHandleViewStmtPost(Node *parsetree);

static void
DuckdbHandleDDLPost(PlannedStmt *pstmt) {
	Node *parsetree = pstmt->utilityStmt;

	if (IsA(parsetree, ViewStmt)) {
		/*
		 * Handle the ViewStmt here, so that we can wrap it in a
		 * duckdb.query(...) call.
		 */
		DuckdbHandleViewStmtPost(parsetree);
	} else {
		/* For other DDL statements, we just need to claim any CommandId that
		 * was used during the Postgres processing of the DDL statement.
		 */
		pgduckdb::ClaimCurrentCommandId(true);
	}
}

/*
 * Returns true if we need to run the post hook
 */
static bool
DuckdbHandleDDLPre(PlannedStmt *pstmt, const char *query_string) {
	Node *parsetree = pstmt->utilityStmt;

	/*
	 * Time to check for disallowed mixed writes here. The handling for some of
	 * the DuckDB DDL, marks some some specific mixed writes as allowed. If we
	 * don't check now, we might accidentally also mark disallowed mixed writes
	 * from before as allowed.
	 */

	if (IsA(parsetree, CreateStmt)) {
		auto stmt = castNode(CreateStmt, parsetree);
		CheckNoForeignTableParents(stmt->inhRelations);

		/* Default to duckdb AM for ddb$ schemas and disallow other AMs */
		Oid schema_oid = RangeVarGetCreationNamespace(stmt->relation);
		char *schema_name = get_namespace_name(schema_oid);
		if (pgduckdb::IsDuckdbSchemaName(schema_name)) {
			if (!stmt->accessMethod) {
				stmt->accessMethod = pstrdup("duckdb");
			} else if (strcmp(stmt->accessMethod, "duckdb") != 0) {
				ereport(ERROR, (errcode(ERRCODE_INVALID_TABLE_DEFINITION),
				                errmsg("Creating a non-DuckDB table in a ddb$ schema is not supported")));
			}
		}

		char *access_method = stmt->accessMethod ? stmt->accessMethod : default_table_access_method;
		bool is_duckdb_table = strcmp(access_method, "duckdb") == 0;
		if (is_duckdb_table) {
			if (pgduckdb::top_level_duckdb_ddl_type != pgduckdb::DDLType::NONE) {
				ereport(ERROR, (errcode(ERRCODE_INVALID_TABLE_DEFINITION),
				                errmsg("Only one DuckDB table can be created in a single statement")));
			}
			pgduckdb::top_level_duckdb_ddl_type = pgduckdb::DDLType::CREATE_TABLE;
			pgduckdb::ClaimCurrentCommandId();
		}

		return false;
	} else if (IsA(parsetree, CreateTableAsStmt)) {
		auto stmt = castNode(CreateTableAsStmt, parsetree);

		/* Default to duckdb AM for ddb$ schemas and disallow other AMs */
		Oid schema_oid = RangeVarGetCreationNamespace(stmt->into->rel);
		char *schema_name = get_namespace_name(schema_oid);
		if (pgduckdb::IsDuckdbSchemaName(schema_name)) {
			if (!stmt->into->accessMethod) {
				stmt->into->accessMethod = pstrdup("duckdb");
			} else if (strcmp(stmt->into->accessMethod, "duckdb") != 0) {
				ereport(ERROR, (errcode(ERRCODE_INVALID_TABLE_DEFINITION),
				                errmsg("Creating a non-DuckDB table in a ddb$ schema is not supported")));
			}
		}
		char *access_method = stmt->into->accessMethod ? stmt->into->accessMethod : default_table_access_method;
		bool is_duckdb_table = strcmp(access_method, "duckdb") == 0;
		bool is_create_materialized_view = stmt->into->viewQuery != NULL;
		if (is_duckdb_table) {
			/*
			 * The DuckDB table is created, and filled, by
			 * duckdb_create_table_trigger, which only runs for CREATE TABLE
			 * and CREATE TABLE AS. Other statements that create a relation
			 * from a query would leave a relation in Postgres that has no
			 * table in DuckDB, so they are not supported. SPI also asserts
			 * that such a statement reports its rows, when it is executed
			 * with data.
			 */
			if (is_create_materialized_view) {
				ereport(ERROR,
				        (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				         errmsg("Materialized views are not supported with the duckdb access method"),
				         stmt->into->accessMethod
				             ? 0
				             : errhint("default_table_access_method is set to duckdb, use CREATE MATERIALIZED VIEW ... "
				                       "USING heap to store the materialized view in Postgres.")));
			}
			if (stmt->is_select_into) {
				ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				                errmsg("SELECT ... INTO is not supported for DuckDB tables"),
				                errhint("Use CREATE TABLE ... AS SELECT instead.")));
			}

			/*
			 * CREATE TABLE ... AS EXECUTE wraps the ExecuteStmt in a utility
			 * Query. We need the actual SELECT query to create the table in
			 * DuckDB (and to fill it), so this is not supported.
			 */
			Query *ctas_query = castNode(Query, stmt->query);
			if (ctas_query->commandType == CMD_UTILITY && IsA(ctas_query->utilityStmt, ExecuteStmt)) {
				ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				                errmsg("CREATE TABLE ... AS EXECUTE is not supported for DuckDB tables"),
				                errhint("Use CREATE TABLE ... AS SELECT instead.")));
			}

			if (pgduckdb::top_level_duckdb_ddl_type != pgduckdb::DDLType::NONE) {
				ereport(ERROR, (errcode(ERRCODE_INVALID_TABLE_DEFINITION),
				                errmsg("Only one DuckDB table can be created in a single statement")));
			}
			pgduckdb::top_level_duckdb_ddl_type = pgduckdb::DDLType::CREATE_TABLE;
			pgduckdb::ClaimCurrentCommandId();
			/*
			 * Force skipData to false for duckdb tables, so that Postgres does
			 * not execute the query, and save the original value in ctas_skip_data
			 * so we can use it later in duckdb_create_table_trigger to choose
			 * whether to execute the query in DuckDB or not.
			 */
			ctas_skip_data = stmt->into->skipData;
			stmt->into->skipData = true;
		}

		bool skips_planning = stmt->into->skipData || is_create_materialized_view;
		if (!skips_planning) {
			// No need to plan here as well, because standard_ProcessUtility
			// will already plan the query and thus get the correct columns and
			// their types.
			return false;
		}

		Query *original_query = castNode(Query, stmt->query);

		// For cases where Postgres does not usually plan the query, sometimes
		// we still need to. Specifically for these cases:
		// 1. If we're creating a DuckDB table, we need to plan the query
		//    because the types that Postgres inferred might be different than
		//    the ones that DuckDB execution inferred, e.g. when reading a
		//    JSONB column from a Postgres table it will result in a JSONB
		//    column according to Postgres, but DuckDB execution will actually
		//    return a JSON column.
		// 2. Similarly, if the query will use DuckDB execution (either because
		//    it's required or because duckdb.force_execution is set to true),
		//    we need to plan the query so that we can get the correct types
		//    for the target list. This is because DuckDB execution will not be
		//    able to infer the types from the target list, and will instead
		//    use the types that Postgres inferred.
		//
		// One final important thing to consider is that for materialized views
		// it's really bad if a future REFRESH MATERIALIZED VIEW command
		// returns different column types than the types that were returned by
		// the query during creation. That can easily result in data
		// corruption. To make sure this doesn't happen we do a few things:
		// - Wrap the resulting duckdb query in a duckdb.query() call, this
		//   means that even if the query did not require motherduck, it will
		//   still use duckdb execution in any future refresh calls.
		// - For the reverse problem, we make sure that REFRESH MATARIALIZED
		//   VIEW ignores duckdb.force_execution (see the code comments in
		//   ShouldTryToUseDuckdbExecution for details)
		// - Explicity select all the arguments from the target list, from the
		//   duckdb.query() call and cast them to the expected type. This way,
		//   a "SELECT * FROM read_csv(...)" will always return the same
		//   columns and column types, even if the CSV is changed.
		bool needs_planning = is_duckdb_table || pgduckdb::NeedsDuckdbExecution(original_query) ||
		                      pgduckdb::ShouldTryToUseDuckdbExecution(original_query);

		if (!needs_planning) {
			// If we don't need planning let's not do anything though.
			return false;
		}

		MemoryContext oldcontext = CurrentMemoryContext;

		/* NOTE: The below code is mostly copied from ExecCreateTableAs */
		Query *query = (Query *)copyObjectImpl(original_query);
		/*
		 * Parse analysis was done already, but we still have to run the rule
		 * rewriter.  We do not do AcquireRewriteLocks: we assume the query
		 * either came straight from the parser, or suitable locks were
		 * acquired by plancache.c.
		 */
		List *rewritten = QueryRewrite(query);

		/* SELECT should never rewrite to more or less than one SELECT query */
		if (list_length(rewritten) != 1)
			elog(ERROR, "unexpected rewrite result for CREATE TABLE AS SELECT, contains %d queries",
			     list_length(rewritten));
		query = linitial_node(Query, rewritten);
		Assert(query->commandType == CMD_SELECT);

		Query *wrapped_query = WrapQueryInDuckdbQueryCall(query, query_string);

		/*
		 * We need to use the same context as the original query, because it
		 * might need to live for a long time if this is a prepared statement.
		 */
		MemoryContext query_context = GetMemoryChunkContext(stmt->query);
		MemoryContextSwitchTo(query_context);
		stmt->query = (Node *)copyObjectImpl(wrapped_query);
		MemoryContextSwitchTo(oldcontext);

		if (is_create_materialized_view) {
			/*
			 * If this is a materialized view we also need to update its view
			 * query. It's important not to set it for regular CTAS queries,
			 * otherwise Postgres code will assume it's a materialized view
			 * instead.
			 *
			 * Just like for the stmt->query, we need to use the same context
			 * as the original view query to avoid reads of freed memory.
			 */
			MemoryContext view_query_context = GetMemoryChunkContext(stmt->into->viewQuery);
			MemoryContextSwitchTo(view_query_context);
#if PG_VERSION_NUM >= 180000
			stmt->into->viewQuery = (Query *)copyObjectImpl(stmt->query);
#else
			stmt->into->viewQuery = (Node *)copyObjectImpl(stmt->query);
#endif
			MemoryContextSwitchTo(oldcontext);
		}
	} else if (IsA(parsetree, CreateForeignTableStmt)) {
		DuckdbHandleCreateForeignTableStmt(castNode(CreateForeignTableStmt, parsetree));
		return false;
	} else if (IsA(parsetree, RefreshMatViewStmt)) {
		/* We need to set the top level DDL type to REFRESH_MATERIALIZED_VIEW
		 * here, because want ignore the value of duckdb.force_execution for
		 * the duration of this REFRESH. See the code comment in
		 * ShouldTryToUseDuckdbExecution for details. */
		pgduckdb::top_level_duckdb_ddl_type = pgduckdb::DDLType::REFRESH_MATERIALIZED_VIEW;
	} else if (IsA(parsetree, CreateSchemaStmt) && !pgduckdb::doing_motherduck_sync) {
		auto stmt = castNode(CreateSchemaStmt, parsetree);
		if (stmt->schemaname) {
			if (pgduckdb::IsDuckdbSchemaName(stmt->schemaname)) {
				elog(ERROR, "Creating ddb$ schemas is currently not supported");
			}
		} else if (stmt->authrole && stmt->authrole->roletype == ROLESPEC_CSTRING) {
			if (pgduckdb::IsDuckdbSchemaName(stmt->authrole->rolename)) {
				elog(ERROR, "Creating ddb$ schemas is currently not supported");
			}
		}
		return false;
	} else if (IsA(parsetree, ViewStmt)) {
		return DuckdbHandleViewStmtPre(parsetree, pstmt, query_string);
	} else if (IsA(parsetree, RenameStmt)) {
		auto stmt = castNode(RenameStmt, parsetree);
		if (stmt->renameType == OBJECT_SCHEMA) {
			if (pgduckdb::IsDuckdbSchemaName(stmt->subname)) {
				elog(ERROR, "Changing the name of a ddb$ schema is currently not supported");
			}
			if (pgduckdb::IsDuckdbSchemaName(stmt->newname)) {
				elog(ERROR, "Changing a schema to a ddb$ schema is currently not supported");
			}
		} else if (stmt->renameType == OBJECT_TABLE ||
		           (stmt->renameType == OBJECT_COLUMN &&
		            (stmt->relationType == OBJECT_TABLE || stmt->relationType == OBJECT_FOREIGN_TABLE))) {
			Oid relation_oid = RangeVarGetRelid(stmt->relation, AccessExclusiveLock, true);
			if (relation_oid == InvalidOid) {
				/* Let postgres deal with this. It's possible that this is fine in
				 * case of RENAME ... IF EXISTS */
				return false;
			}

			if (stmt->renameType == OBJECT_COLUMN && pgduckdb::pgduckdb_is_foreign_relation(relation_oid)) {
				/* DuckDB finds a column in the file by the name that it has in the foreign table */
				ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				                errmsg("Renaming a column of a DuckDB foreign table is not supported")));
			}
			Relation rel = RelationIdGetRelation(relation_oid);

			if (rel->rd_rel->relkind == RELKIND_VIEW) {
				RelationClose(rel);
				return DuckdbHandleRenameViewPre(stmt);
			}

			if (pgduckdb::IsDuckdbTable(rel)) {
				if (pgduckdb::top_level_duckdb_ddl_type != pgduckdb::DDLType::NONE) {
					ereport(ERROR, (errcode(ERRCODE_INVALID_TABLE_DEFINITION),
					                errmsg("Only one DuckDB %s can be renamed in a single statement",
					                       stmt->renameType == OBJECT_TABLE ? "table" : "column")));
				}
				pgduckdb::top_level_duckdb_ddl_type = pgduckdb::DDLType::ALTER_TABLE;
				pgduckdb::ClaimCurrentCommandId();
			}
			RelationClose(rel);
		} else if (stmt->renameType == OBJECT_VIEW ||
		           (stmt->renameType == OBJECT_COLUMN && stmt->relationType == OBJECT_VIEW)) {

			return DuckdbHandleRenameViewPre(stmt);
		}

		return false;
	} else if (IsA(parsetree, DropStmt)) {
		auto stmt = castNode(DropStmt, parsetree);
		switch (stmt->removeType) {
		case OBJECT_TABLE:
			DropTablePreCheck(stmt);
			break;
		case OBJECT_VIEW:
			DropViewPreCheck(stmt);
			break;
		default:
			/* ignore anything else */
			break;
		}
		return false;
	} else if (IsA(parsetree, AlterTableStmt)) {
		auto stmt = castNode(AlterTableStmt, parsetree);
		Oid relation_oid = RangeVarGetRelid(stmt->relation, AccessShareLock, false);
		Relation relation = RelationIdGetRelation(relation_oid);
		/*
		 * Certain CREATE TABLE commands also trigger an ALTER TABLE command,
		 * specifically if you use REFERENCES it will alter the table
		 * afterwards. We currently only do this to get a better error message,
		 * because we don't support REFERENCES anyway.
		 */
		if (pgduckdb::IsDuckdbTable(relation) && pgduckdb::top_level_duckdb_ddl_type == pgduckdb::DDLType::NONE) {
			pgduckdb::top_level_duckdb_ddl_type = pgduckdb::DDLType::ALTER_TABLE;
			pgduckdb::ClaimCurrentCommandId();
		}

		if (pgduckdb::IsMotherDuckView(relation)) {
			ereport(ERROR,
			        (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("Altering a MotherDuck view is not supported")));
		}
		RelationClose(relation);
		CheckAlterForeignTableStmt(stmt, relation_oid);
	} else if (IsA(parsetree, AlterObjectSchemaStmt)) {
		auto stmt = castNode(AlterObjectSchemaStmt, parsetree);
		if (stmt->objectType == OBJECT_TABLE) {
			Oid relation_oid = RangeVarGetRelid(stmt->relation, AccessShareLock, false);
			Relation rel = RelationIdGetRelation(relation_oid);

			if (pgduckdb::IsDuckdbTable(rel)) {
				ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				                errmsg("Changing the schema of a duckdb table is currently not supported")));
			}
			RelationClose(rel);
		}
	} else if (IsA(parsetree, CreateForeignServerStmt)) {
		DuckdbHandleCreateForeignServerStmt(parsetree);
		return false;
	} else if (IsA(parsetree, AlterForeignServerStmt)) {
		DuckdbHandleAlterForeignServerStmt(parsetree);
		return false;
	} else if (IsA(parsetree, CreateUserMappingStmt)) {
		DuckdbHandleCreateUserMappingStmt(parsetree);
		return false;
	} else if (IsA(parsetree, AlterUserMappingStmt)) {
		DuckdbHandleAlterUserMappingStmt(parsetree);
		return false;
	}

	return false;
}

/*
 * A DuckDB foreign table is not read by Postgres, so it cannot be the parent
 * of other tables: their rows would be missing from queries on it.
 */
static void
CheckNoForeignTableParents(List *parents) {
	foreach_node(RangeVar, parent, parents) {
		Oid parent_oid = RangeVarGetRelid(parent, AccessShareLock, true);
		if (pgduckdb::pgduckdb_is_foreign_relation(parent_oid)) {
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			                errmsg("Inheriting from a DuckDB foreign table is not supported")));
		}
	}
}

/*
 * The definition of a DuckDB foreign table in Postgres is only what we use to
 * build the query that reads it: the names of its columns and its options.
 * Most of what ALTER TABLE can change has no meaning for such a table, or
 * would make the table differ from the file that it reads without anybody
 * noticing, e.g. the type of a column. So only the changes that we know to
 * work are let through. Renaming the table and moving it to another schema
 * work too, those are not ALTER TABLE statements for Postgres.
 *
 * A DuckDB foreign table also cannot be read through another table, as a
 * partition or as an inheritance child, because Postgres would do that.
 */
static void
CheckAlterForeignTableStmt(AlterTableStmt *stmt, Oid relation_oid) {
	bool is_foreign_table = pgduckdb::pgduckdb_is_foreign_relation(relation_oid);
	foreach_node(AlterTableCmd, cmd, stmt->cmds) {
		if (is_foreign_table) {
			switch (cmd->subtype) {
			case AT_GenericOptions:
			case AT_ChangeOwner:
			case AT_DropColumn:
				break;
			default:
				ereport(ERROR,
				        (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				         errmsg("This ALTER TABLE command is not supported for DuckDB foreign tables"),
				         errhint("The options, the owner, the name and the schema of the table can be changed, and "
				                 "columns can be dropped. For other changes the table has to be created again.")));
			}
		} else if (cmd->subtype == AT_AttachPartition) {
			Oid partition_oid = RangeVarGetRelid(castNode(PartitionCmd, cmd->def)->name, AccessShareLock, true);
			if (pgduckdb::pgduckdb_is_foreign_relation(partition_oid)) {
				ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				                errmsg("A DuckDB foreign table cannot be a partition")));
			}
		} else if (cmd->subtype == AT_AddInherit) {
			CheckNoForeignTableParents(list_make1(cmd->def));
		}
	}
}

/*
 * Completes the definition of a DuckDB foreign table: its columns are taken
 * from the source when the statement has none, and the options are stored in
 * a normalized form that includes the DuckDB table function that reads the
 * source.
 */
static void
DuckdbHandleCreateForeignTableStmt(CreateForeignTableStmt *stmt) {
	CheckNoForeignTableParents(stmt->base.inhRelations);

	/* Postgres reports a server that does not exist */
	ForeignServer *server = GetForeignServerByName(stmt->servername, true);
	if (server == nullptr || server->fdwid != get_foreign_data_wrapper_oid("duckdb", true)) {
		return;
	}

	if (!pgduckdb::IsForeignTableServer(server->serverid)) {
		ereport(ERROR, (errcode(ERRCODE_WRONG_OBJECT_TYPE),
		                errmsg("Server \"%s\" cannot be used for foreign tables", stmt->servername),
		                errhint("Use a server of the duckdb foreign data wrapper with type '%s', like \"duckdb\".",
		                        FOREIGN_TABLE_SERVER_TYPE)));
	}

	if (stmt->base.inhRelations != NIL || stmt->base.partspec != NULL || stmt->base.partbound != NULL ||
	    stmt->base.ofTypename != NULL || stmt->base.constraints != NIL) {
		ereport(ERROR,
		        (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
		         errmsg("DuckDB foreign tables do not support inheritance, partitions, constraints, or typed tables")));
	}

	/*
	 * A column is a name and a type, nothing else of it is used. That's the
	 * same as what ALTER TABLE accepts, see CheckAlterForeignTableStmt.
	 */
	ListCell *cell;
	foreach (cell, stmt->base.tableElts) {
		Node *element = (Node *)lfirst(cell);
		if (!IsA(element, ColumnDef)) {
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			                errmsg("DuckDB foreign tables do not support LIKE clauses")));
		}

		ColumnDef *column = castNode(ColumnDef, element);
		if (column->constraints != NIL) {
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			                errmsg("DuckDB foreign tables do not support column constraints and defaults")));
		}
		if (column->fdwoptions != NIL) {
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			                errmsg("The columns of a duckdb foreign table do not take options")));
		}
	}

	/*
	 * The reader is not meant to be set by users, but it's one of the options
	 * that we store, so pg_dump puts it in the statements that it writes.
	 */
	char *location = pgduckdb::TakeForeignTableOption(&stmt->options, "location");
	char *format = pgduckdb::TakeForeignTableOption(&stmt->options, "format");
	char *options = pgduckdb::TakeForeignTableOption(&stmt->options, "options");
	const char *reader = pgduckdb::TakeForeignTableOption(&stmt->options, "reader");

	if (format != nullptr) {
		format = asc_tolower(format, strlen(format));
	}
	reader = pgduckdb::ForeignTableReader(location, format, reader);

	if (stmt->base.tableElts == NIL) {
		/*
		 * Postgres checks the privileges for creating the table when it
		 * creates it, which is after we have read the location to find the
		 * columns. Don't read anything for a role that cannot create the
		 * table.
		 */
		RangeVarGetAndCheckCreationNamespace(stmt->base.relation, NoLock, NULL);
#if PG_VERSION_NUM >= 160000
		AclResult aclresult = object_aclcheck(ForeignServerRelationId, server->serverid, GetUserId(), ACL_USAGE);
#else
		AclResult aclresult = pg_foreign_server_aclcheck(server->serverid, GetUserId(), ACL_USAGE);
#endif
		if (aclresult != ACLCHECK_OK) {
			aclcheck_error(aclresult, OBJECT_FOREIGN_SERVER, server->servername);
		}

		char *function_call = pgduckdb::BuildForeignTableFunctionCall(reader, location, options);
		stmt->base.tableElts = pgduckdb::InferForeignTableColumns(function_call);
	}

	stmt->options = pgduckdb::AppendForeignTableOption(stmt->options, "location", location);
	stmt->options = pgduckdb::AppendForeignTableOption(stmt->options, "reader", reader);
	if (format != nullptr) {
		stmt->options = pgduckdb::AppendForeignTableOption(stmt->options, "format", format);
	}
	if (options != nullptr) {
		stmt->options = pgduckdb::AppendForeignTableOption(stmt->options, "options", options);
	}
}

static void
DuckdbHandleAlterForeignServerStmt(Node *parsetree) {
	pgduckdb::CurrentServerType = nullptr;
	// Propagate the "TYPE" to the server options, don't validate it here though
	auto stmt = castNode(AlterForeignServerStmt, parsetree);
	auto server = GetForeignServerByName(stmt->servername, false);

	auto duckdb_fdw_oid = get_foreign_data_wrapper_oid("duckdb", false);
	if (server->fdwid != duckdb_fdw_oid) {
		return; // Not our FDW, don't do anything
	}

	if (server->servertype == NULL) {
		return; // Don't do anything quite yet, let the validator raise an error
	}

	pgduckdb::CurrentServerType = pstrdup(server->servertype);
}

static void
DuckdbHandleCreateForeignServerStmt(Node *parsetree) {
	pgduckdb::CurrentServerType = nullptr;
	// Propagate the "TYPE" to the server options, don't validate it here though
	auto stmt = castNode(CreateForeignServerStmt, parsetree);
	if (strcmp(stmt->fdwname, "duckdb") != 0) {
		return; // Not our FDW, don't do anything
	}

	if (stmt->servertype == NULL) {
		return; // Don't do anything quite yet, let the validator raise an error
	}

	pgduckdb::CurrentServerType = pstrdup(stmt->servertype);
}

static void
DuckdbHandleAlterUserMappingStmt(Node *parsetree) {
	pgduckdb::CurrentServerOid = InvalidOid;
	// Propagate the "servername" to the user mapping options
	auto stmt = castNode(AlterUserMappingStmt, parsetree);

	auto server = GetForeignServerByName(stmt->servername, false);
	auto duckdb_fdw_oid = get_foreign_data_wrapper_oid("duckdb", false);
	if (server->fdwid != duckdb_fdw_oid) {
		return; // Not our FDW, don't do anything
	}

	pgduckdb::CurrentServerOid = server->serverid;
}

static void
DuckdbHandleCreateUserMappingStmt(Node *parsetree) {
	pgduckdb::CurrentServerOid = InvalidOid;
	// Propagate the "servername" to the user mapping options
	auto stmt = castNode(CreateUserMappingStmt, parsetree);

	auto server = GetForeignServerByName(stmt->servername, false);
	auto fdw = GetForeignDataWrapper(server->fdwid);
	if (strcmp(fdw->fdwname, "duckdb") != 0) {
		return; // Not our FDW, don't do anything
	}

	pgduckdb::CurrentServerOid = server->serverid;
}

#if PG_VERSION_NUM >= 150000
static void
UpdateDuckdbViewDefinition(Oid view_oid, const char *new_view_name) {
	// Get the original view definition
	Datum view_definition = DirectFunctionCall1(pg_get_viewdef, ObjectIdGetDatum(view_oid));
	char *view_def_str = TextDatumGetCString(view_definition);

	// Parse the view definition into an abstract syntax tree (AST)
	List *parsetree_list = pg_parse_query(view_def_str);
	if (list_length(parsetree_list) != 1) {
		elog(ERROR, "Expected a single query, but got %d queries", list_length(parsetree_list));
	}

	RawStmt *raw_stmt = (RawStmt *)linitial(parsetree_list);

	Query *query = parse_analyze_fixedparams(raw_stmt, view_def_str, NULL, 0, NULL);

	FuncExpr *func_expr = pgduckdb::GetDuckdbViewExprFromQuery(query);
	if (!func_expr) {
		elog(ERROR, "Expected a duckdb.view function call in the view definition");
	}

	// Modify the third argument of the function call
	if (list_length(func_expr->args) < 4) {
		elog(ERROR, "duckdb.view function call does not have enough arguments");
	}

	Node *third_arg = (Node *)list_nth(func_expr->args, 2);
	if (third_arg == NULL || !IsA(third_arg, Const)) {
		elog(ERROR, "Expected the third argument of duckdb.view to be a constant");
	}

	Const *third_arg_const = (Const *)third_arg;
	if (third_arg_const->consttype != TEXTOID) {
		elog(ERROR, "Expected the third argument of duckdb.view to be a text constant");
	}

	third_arg_const->constvalue = CStringGetTextDatum(new_view_name);

	// Reconstruct the modified view definition
	char *new_view_def_str = pg_get_querydef(query, false);

	char *current_view_name = get_rel_name(view_oid);
	char *schema_name = get_namespace_name(get_rel_namespace(view_oid));
	// Construct CREATE OR REPLACE VIEW statement
	StringInfo create_view_sql = makeStringInfo();
	appendStringInfo(create_view_sql, "CREATE OR REPLACE VIEW %s AS %s",
	                 quote_qualified_identifier(schema_name, current_view_name), new_view_def_str);

	// Execute the SQL statement to update the view
	SPI_connect();
	int ret = SPI_exec(create_view_sql->data, 0);
	SPI_finish();

	if (ret != SPI_OK_UTILITY) {
		elog(ERROR, "Failed to execute CREATE OR REPLACE VIEW: %s", SPI_result_code_string(ret));
	}
#else
static void
UpdateDuckdbViewDefinition(Oid, const char *) {
	ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
	                errmsg("Renaming DuckDB views is not supported in PostgreSQL versions older than 15.0")));
#endif
}

static bool
DuckdbHandleRenameViewPre(RenameStmt *stmt) {
	Oid relation_oid = RangeVarGetRelid(stmt->relation, AccessExclusiveLock, true);
	if (relation_oid == InvalidOid) {
		/* Let postgres deal with this. It's possible that this is fine in
		 * case of RENAME ... IF EXISTS */
		return false;
	}
	Relation rel = RelationIdGetRelation(relation_oid);
	if (!pgduckdb::IsMotherDuckView(rel)) {
		RelationClose(rel);
		return false; // Not a MotherDuck view, let Postgres handle it
	}

	if (pgduckdb::top_level_duckdb_ddl_type != pgduckdb::DDLType::NONE) {
		ereport(ERROR, (errcode(ERRCODE_INVALID_TABLE_DEFINITION),
		                errmsg("Only one DuckDB view can be renamed in a single statement")));
	}

	pgduckdb::top_level_duckdb_ddl_type = pgduckdb::DDLType::RENAME_VIEW;

	if (stmt->renameType == OBJECT_COLUMN) {
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
		                errmsg("Renaming columns in MotherDuck views is not supported")));
	}

	pgduckdb::ClaimCurrentCommandId();

	auto connection = pgduckdb::DuckDBManager::GetConnection(true);
	pgduckdb::DuckDBQueryOrThrow(*connection, pgduckdb_get_rename_relationdef(relation_oid, stmt));
	RelationClose(rel);

	/* Now we need to replace the Postgres view to reference the new name in the duckdb.view(...) call */
	UpdateDuckdbViewDefinition(relation_oid, stmt->newname);

	pgduckdb::top_level_duckdb_ddl_type = pgduckdb::DDLType::NONE;

	return true;
}

static bool
DuckdbHandleViewStmtPre(Node *parsetree, PlannedStmt *pstmt, const char *query_string) {
	auto stmt = castNode(ViewStmt, parsetree);
	Oid schema_oid = RangeVarGetCreationNamespace(stmt->view);
	char *schema_name = get_namespace_name(schema_oid);

	if (pgduckdb::is_background_worker || pgduckdb::top_level_duckdb_ddl_type == pgduckdb::DDLType::RENAME_VIEW) {
		/*
		 * Both in the background worker and during a RENAME VIEW, we've
		 * already prepared the view query correctly (i.e. it's wrapped in a
		 * duckdb.view(...)) call. So we don't need to wrap it here again. We
		 * also don't need to create the view in DuckDB in these cases, because
		 * it's already there. So this is just a no-op.
		 *
		 * We do want to claim the current command ID though, as well as making
		 * sure our Post hook is fired.
		 */
		pgduckdb::ClaimCurrentCommandId();
		return true;
	}

	if (!pgduckdb::NeedsToBeMotherDuckView(stmt, schema_name)) {
		// Let Postgres handle this view
		return false;
	}

	pgduckdb::ClaimCurrentCommandId();

	if (stmt->withCheckOption != NO_CHECK_OPTION) {
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
		                errmsg("views with WITH CHECK OPTION are not supported in DuckDB")));
	}

	if (stmt->options != NIL) {
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("views with in DuckDB do not support WITH")));
	}

	if (stmt->view->relpersistence != RELPERSISTENCE_PERMANENT) {
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("TEMPORARY views are not supported in DuckDB")));
	}

	/* This logic is copied from DefineView in the Postgres source code */
	RawStmt *rawstmt = makeNode(RawStmt);
	rawstmt->stmt = stmt->query;
	rawstmt->stmt_location = pstmt->stmt_location;
	rawstmt->stmt_len = pstmt->stmt_len;
#if PG_VERSION_NUM >= 150000
	Query *viewParse = parse_analyze_fixedparams(rawstmt, query_string, NULL, 0, NULL);
#else
	Query *viewParse = parse_analyze(rawstmt, query_string, NULL, 0, NULL);
#endif

	/*
	 * The grammar should ensure that the result is a single SELECT Query.
	 * However, it doesn't forbid SELECT INTO, so we have to check for that.
	 */
	if (!IsA(viewParse, Query))
		elog(ERROR, "unexpected parse analysis result");
	if (viewParse->utilityStmt != NULL && IsA(viewParse->utilityStmt, CreateTableAsStmt))
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("views must not contain SELECT INTO")));
	if (viewParse->commandType != CMD_SELECT)
		elog(ERROR, "unexpected parse analysis result");

	/*
	 * Check for unsupported cases.  These tests are redundant with ones in
	 * DefineQueryRewrite(), but that function will complain about a bogus ON
	 * SELECT rule, and we'd rather the message complain about a view.
	 */
	if (viewParse->hasModifyingCTE)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
		                errmsg("views must not contain data-modifying statements in WITH")));
	/* END OF COPIED LOGIC */

	char *duckdb_query_string = pgduckdb_get_querydef((Query *)copyObjectImpl(viewParse));
	List *db_and_schema = pgduckdb_db_and_schema(schema_name, "duckdb");

	char *duckdb_db = (char *)linitial(db_and_schema);
	char *duckdb_schema = (char *)lsecond(db_and_schema);

	char *function_call =
	    psprintf("duckdb.view(%s, %s, %s, %s)", quote_literal_cstr(duckdb_db), quote_literal_cstr(duckdb_schema),
	             quote_literal_cstr(stmt->view->relname), quote_literal_cstr(duckdb_query_string));

	RawStmt *wrapped_query = EntrenchColumnsFromCall(viewParse, function_call, &query_string);

	MemoryContext query_context = GetMemoryChunkContext(stmt->query);
	MemoryContext oldcontext = MemoryContextSwitchTo(query_context);
	stmt->query = (Node *)copyObjectImpl(wrapped_query->stmt);
	MemoryContextSwitchTo(oldcontext);

	char *create_view_string = pgduckdb_get_viewdef(stmt, schema_name, stmt->view->relname, duckdb_query_string);

	/* We're doing a cross-database writes, so want to use a transaction to
	 * limit the duration of inconsistency. */
	auto connection = pgduckdb::DuckDBManager::GetConnection(true);
	pgduckdb::DuckDBQueryOrThrow(*connection, create_view_string);
	return true;
}

static void
DuckdbHandleViewStmtPost(Node *parsetree) {
	auto stmt = castNode(ViewStmt, parsetree);

	Relation rel = relation_openrv(stmt->view, AccessShareLock);
	Oid relid = rel->rd_id;
	auto default_db = pgduckdb::DuckDBManager::Get().GetDefaultDBName();
	char *postgres_schema_name = get_namespace_name(rel->rd_rel->relnamespace);

	const char *duckdb_db = (const char *)linitial(pgduckdb_db_and_schema(postgres_schema_name, "duckdb"));
	relation_close(rel, NoLock);

	Oid arg_types[] = {OIDOID, TEXTOID, TEXTOID, TEXTOID};
	Datum values[] = {ObjectIdGetDatum(relid), CStringGetTextDatum(duckdb_db), 0,
	                  CStringGetTextDatum(default_db.c_str())};
	char nulls[] = {' ', ' ', 'n', ' '};

	if (pgduckdb::doing_motherduck_sync) {
		values[2] = CStringGetTextDatum(pgduckdb::current_motherduck_catalog_version);
		nulls[2] = ' ';
	}

	SPI_connect();

	Oid saved_userid;
	int sec_context;
	auto save_nestlevel = NewGUCNestLevel();
	SetConfigOption("search_path", "pg_catalog, pg_temp", PGC_USERSET, PGC_S_SESSION);
	GetUserIdAndSecContext(&saved_userid, &sec_context);
	SetUserIdAndSecContext(BOOTSTRAP_SUPERUSERID, sec_context | SECURITY_LOCAL_USERID_CHANGE);

	pgduckdb::pg::SetForceAllowWrites(true);
	int ret = SPI_execute_with_args(R"(
			INSERT INTO duckdb.tables (relid, duckdb_db, motherduck_catalog_version, default_database)
			VALUES ($1, $2, $3, $4)
			ON CONFLICT (relid) DO UPDATE SET
				duckdb_db = EXCLUDED.duckdb_db,
				motherduck_catalog_version = EXCLUDED.motherduck_catalog_version,
				default_database = EXCLUDED.default_database
			)",
	                                lengthof(arg_types), arg_types, values, nulls, false, 0);
	pgduckdb::pg::SetForceAllowWrites(false);

	/* Revert back to original privileges */
	SetUserIdAndSecContext(saved_userid, sec_context);
	AtEOXact_GUC(false, save_nestlevel);

	if (ret != SPI_OK_INSERT) {
		elog(ERROR, "SPI_exec failed: error code %s", SPI_result_code_string(ret));
	}

	SPI_finish();

	ObjectAddress view_address = {
	    .classId = RelationRelationId,
	    .objectId = relid,
	    .objectSubId = 0,
	};
	pgduckdb::RecordDependencyOnMDServer(&view_address);
	ATExecChangeOwner(relid, pgduckdb::MotherDuckPostgresUserOid(), false, AccessExclusiveLock);

	pgduckdb::ClaimCurrentCommandId(true);
}

/*
 * The result columns of a query that reads DuckDB rows have placeholder types
 * (duckdb.unresolved_type or duckdb.row) until DuckDB plans the query, which
 * returns the actual types, possibly even a different number of columns. A
 * prepared statement describes its result with the placeholder types though,
 * so EXECUTE can never work: Postgres errors out because the result does not
 * match, and older Postgres versions crash because they don't check this
 * (#1018). So we reject such prepared statements right away with a hint.
 */
static void
CheckPreparedStatementResultTypes(const char *name) {
	PreparedStatement *prepared = FetchPreparedStatement(name, true);
	TupleDesc result_desc = prepared->plansource->resultDesc;
	if (!result_desc) {
		return;
	}

	for (int i = 0; i < result_desc->natts; i++) {
		Form_pg_attribute attr = TupleDescAttr(result_desc, i);
		if (!pgduckdb_is_unresolved_type(attr->atttypid) && !pgduckdb_is_duckdb_row(attr->atttypid)) {
			continue;
		}

		char *column_name = pstrdup(NameStr(attr->attname));
		char *type_name = format_type_be(attr->atttypid);
		/* Prepared statements are not transactional, so it would stay around */
		DropPreparedStatement(name, false);
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
		                errmsg("(PGDuckDB/PREPARE) Prepared statements cannot return column \"%s\" of type %s",
		                       column_name, type_name),
		                errdetail("The actual type of such a column is only known when DuckDB executes the query."),
		                errhint("Cast the column to its actual type, e.g. r['column']::int, and list the columns of a "
		                        "DuckDB row instead of using *.")));
	}
}

/*
 * Whether the statement runs code that can execute multiple other statements in
 * a single transaction, i.e. a DO block or a CALL of a procedure. Procedures
 * written in C are an exception, because some of ours, like
 * duckdb.recycle_ddb(), need to know whether the CALL is at the top level.
 */
static bool
RunsProceduralCode(Node *parsetree) {
	if (IsA(parsetree, DoStmt)) {
		return true;
	}
	if (!IsA(parsetree, CallStmt)) {
		return false;
	}

	HeapTuple tuple = SearchSysCache1(PROCOID, ObjectIdGetDatum(castNode(CallStmt, parsetree)->funcexpr->funcid));
	if (!HeapTupleIsValid(tuple)) {
		/* Postgres raises the error for this */
		return false;
	}
	Oid language = ((Form_pg_proc)GETSTRUCT(tuple))->prolang;
	ReleaseSysCache(tuple);
	return language != ClanguageId && language != INTERNALlanguageId;
}

/*
 * Executes a statement for which RunsProceduralCode is true.
 *
 * This is a separate function because of PG_TRY: in a function that also
 * changes its arguments or variables, GCC warns that longjmp might clobber
 * those.
 */
static void
ProcessProceduralCode(PlannedStmt *pstmt, const char *query_string, bool read_only_tree, ProcessUtilityContext context,
                      ParamListInfo params, struct QueryEnvironment *query_env, DestReceiver *dest,
                      QueryCompletion *qc) {
	bool prev_running = pgduckdb::SetRunningProceduralCode(true);
	PG_TRY();
	{
		prev_process_utility_hook(pstmt, query_string, read_only_tree, context, params, query_env, dest, qc);
	}
	PG_FINALLY();
	{
		pgduckdb::SetRunningProceduralCode(prev_running);
	}
	PG_END_TRY();
}

static void
DuckdbUtilityHook_Cpp(PlannedStmt *pstmt, const char *query_string, bool read_only_tree, ProcessUtilityContext context,
                      ParamListInfo params, struct QueryEnvironment *query_env, DestReceiver *dest,
                      QueryCompletion *qc) {
	/*
	 * The statement of a cached plan is executed again later, e.g. when it's
	 * part of a PL/pgSQL function or a prepared statement, so it has to stay
	 * as it is. We change the statement in several places though, like when
	 * COPY of a DuckDB table is turned into COPY of a query. So we work on a
	 * copy, in the same way as standard_ProcessUtility does. It does not make
	 * another copy, because we tell it that the tree is not read-only anymore.
	 */
	if (read_only_tree) {
		pstmt = (PlannedStmt *)copyObjectImpl(pstmt);
		read_only_tree = false;
	}

	Node *parsetree = pstmt->utilityStmt;
	if (IsA(parsetree, CopyStmt)) {
		/*
		 * No PostgresFunctionGuard: it would hold the GlobalProcessLock while
		 * MakeDuckdbCopyQuery plans the query, which also prepares it in
		 * DuckDB. And there's no need for it, MakeDuckdbCopyQuery is plain C
		 * and its errors can be raised from here.
		 */
		const char *copy_query = MakeDuckdbCopyQuery(pstmt, query_string, query_env);
		if (copy_query) {
			auto res = pgduckdb::DuckDBQueryOrThrow(copy_query);
			auto chunk = res->Fetch();
			auto processed = chunk->GetValue(0, 0).GetValue<uint64_t>();
			if (qc) {
				SetQueryCompletion(qc, CMDTAG_COPY, processed);
			}
			return;
		}
	}

	/*
	 * We need this prev_top_level_ddl variable because its possible that the
	 * first DDL command then triggers a second DDL command. The first of which
	 * is at the top level, but the second of which is not. So this way we make
	 * sure that the our top level state is the correct one for the current
	 * command.
	 *
	 * NOTE: We don't care about resetting the global variable in case of an
	 * error, because we'll set it correctly for the next command anyway.
	 */
	bool prev_top_level_ddl = pgduckdb::IsStatementTopLevel();
	pgduckdb::SetStatementTopLevel(context == PROCESS_UTILITY_TOPLEVEL);

	bool needs_to_run_post = DuckdbHandleDDLPre(pstmt, query_string);
	/*
	 * Saved for the same reason as prev_top_level_ddl: this statement might be
	 * executed by a CREATE TABLE AS that has inserted its rows already.
	 */
	int64 prev_ctas_inserted_rows = ctas_inserted_rows;
	ctas_inserted_rows = -1;
	if (RunsProceduralCode(parsetree)) {
		/*
		 * Even if this statement is at the top level, the ones that it executes
		 * are not. DuckDB would commit each of them right away otherwise.
		 */
		pgduckdb::SetStatementTopLevel(false);
		ProcessProceduralCode(pstmt, query_string, read_only_tree, context, params, query_env, dest, qc);
	} else {
		prev_process_utility_hook(pstmt, query_string, read_only_tree, context, params, query_env, dest, qc);
	}
	if (ctas_inserted_rows >= 0 && qc) {
		/*
		 * We told Postgres to create the DuckDB table without data and
		 * inserted the rows ourselves. Postgres reports the rows of a CREATE
		 * TABLE AS with data as SELECT, and SPI expects that too.
		 */
		SetQueryCompletion(qc, CMDTAG_SELECT, ctas_inserted_rows);
	}
	ctas_inserted_rows = prev_ctas_inserted_rows;
	if (needs_to_run_post) {
		DuckdbHandleDDLPost(pstmt);
	}

	if (IsA(parsetree, PrepareStmt)) {
		CheckPreparedStatementResultTypes(castNode(PrepareStmt, parsetree)->name);
	}

	pgduckdb::SetStatementTopLevel(prev_top_level_ddl);
}

static bool
DuckdbShouldCallDDLHooks(PlannedStmt *pstmt) {
	Node *parsetree = pstmt->utilityStmt;

	/*
	 * Normally we want to call IsExtensionRegistered for any activity. That
	 * way we initialize our cache, and more importantly trigger start of the
	 * background worker to sync MotherDuck tables.
	 *
	 * However, there are certain commands related to transaction isolation
	 * that Postgres does not allow to run after any other query. So the
	 * queries we do to initialize our cache interfere, then cause errors for
	 * the command the user tried to execute.
	 *
	 * The first of such commands are BEGIN commands similar to this:
	 *
	 * BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;
	 */
	if (IsA(parsetree, TransactionStmt)) {
		/*
		 * We could explicitly only check for BEGIN, but any others won't be
		 * the first query in a session anyway (so initializing caching doesn't
		 * matter).
		 *
		 * Secondly, we also don't want to do anything for transaction
		 * statements in this hook anyway. Anything related to transaction
		 * management is our the XactCallback in pgduckdb_xact.cpp instead.
		 */
		return false;
	}

	/*
	 * ... The second of such commands are SET TRANSACTION commands:
	 */
	if (IsA(parsetree, VariableSetStmt)) {
		VariableSetStmt *stmt = castNode(VariableSetStmt, parsetree);
		if (stmt->kind == VAR_SET_MULTI && StringHasPrefix(stmt->name, "TRANSACTION")) {
			return false;
		}
	}

	return pgduckdb::IsExtensionRegistered();
}

static void
DuckdbUtilityHook(PlannedStmt *pstmt, const char *query_string, bool read_only_tree, ProcessUtilityContext context,
                  ParamListInfo params, struct QueryEnvironment *query_env, DestReceiver *dest, QueryCompletion *qc) {

	if (!DuckdbShouldCallDDLHooks(pstmt)) {
		return prev_process_utility_hook(pstmt, query_string, read_only_tree, context, params, query_env, dest, qc);
	}

	InvokeCPPFunc(DuckdbUtilityHook_Cpp, pstmt, query_string, read_only_tree, context, params, query_env, dest, qc);
}

void
DuckdbInitUtilityHook() {
	prev_process_utility_hook = ProcessUtility_hook ? ProcessUtility_hook : standard_ProcessUtility;
	ProcessUtility_hook = DuckdbUtilityHook;
}

namespace pgduckdb {
/*
 * Truncates the given table in DuckDB, throwing a C++ exception on failure.
 */
void
TruncateDuckdbTable(Oid relation_oid) {
	auto name = PostgresFunctionGuard(pgduckdb_relation_name, relation_oid);
	DuckDBQueryOrThrow(std::string("TRUNCATE ") + name);
}
} // namespace pgduckdb

/*
 * Truncates the given table in DuckDB. This is called from Table AM callbacks
 * (e.g. during ON COMMIT DELETE ROWS processing), so any C++ exception needs
 * to be converted to a Postgres error.
 */
void
DuckdbTruncateTable(Oid relation_oid) {
	InvokeCPPFunc(pgduckdb::TruncateDuckdbTable, relation_oid);
}

/*
 * Throws an error when an unsupported ON COMMIT clause is used. DuckDB does
 * not support ON COMMIT DROP, and it's difficult to emulate because Postgres
 * does not call any hooks or event triggers when dropping a table due to an ON
 * COMMIT DROP clause. We could simplify the below check to only check for
 * ONCOMMIT_DROP, but this will also handle any new ON COMMIT clauses that
 * might be added to Postgres in future releases.
 */
static void
CheckOnCommitSupport(OnCommitAction on_commit) {
	switch (on_commit) {
	case ONCOMMIT_NOOP:
	case ONCOMMIT_PRESERVE_ROWS:
	case ONCOMMIT_DELETE_ROWS:
		break;
	case ONCOMMIT_DROP:
		elog(ERROR, "DuckDB does not support ON COMMIT DROP");
		break;
	default:
		elog(ERROR, "Unsupported ON COMMIT clause: %d", on_commit);
		break;
	}
}

extern "C" {

DECLARE_PG_FUNCTION(duckdb_create_table_trigger) {
	if (!CALLED_AS_EVENT_TRIGGER(fcinfo)) /* internal error */
		elog(ERROR, "not fired by event trigger manager");

	if (!pgduckdb::IsExtensionRegistered()) {
		/*
		 * We're not installed, so don't mess with the query. Normally this
		 * shouldn't happen, but better safe than sorry.
		 */
		PG_RETURN_NULL();
	}

	/*
	 * Save the top level DDL type so we can check it later, but reset the
	 * global variable for the rest of the execution.
	 */
	pgduckdb::DDLType original_ddl_type = pgduckdb::top_level_duckdb_ddl_type;
	pgduckdb::top_level_duckdb_ddl_type = pgduckdb::DDLType::NONE;

	EventTriggerData *trigger_data = (EventTriggerData *)fcinfo->context;
	Node *parsetree = trigger_data->parsetree;

	SPI_connect();

	/*
	 * We temporarily escalate privileges to superuser for some of our queries
	 * so we can insert into duckdb.tables. We temporarily clear the
	 * search_path to protect against search_path confusion attacks. See
	 * guidance on SECURITY DEFINER functions in postgres for details:
	 * https://www.postgresql.org/docs/current/sql-createfunction.html#SQL-CREATEFUNCTION-SECURITY
	 *
	 * We also temporarily force duckdb.force_execution to false, because
	 * pg_catalog.pg_event_trigger_ddl_commands does not exist in DuckDB.
	 */
	auto save_nestlevel = NewGUCNestLevel();
	SetConfigOption("search_path", "pg_catalog, pg_temp", PGC_USERSET, PGC_S_SESSION);
	SetConfigOption("duckdb.force_execution", "false", PGC_USERSET, PGC_S_SESSION);

	int ret = SPI_exec(R"(
		SELECT DISTINCT objid AS relid, pg_class.relpersistence = 't' AS is_temporary
		FROM pg_catalog.pg_event_trigger_ddl_commands() cmds
		JOIN pg_catalog.pg_class
		ON cmds.objid = pg_class.oid
		WHERE cmds.object_type = 'table'
		AND pg_class.relam = (SELECT oid FROM pg_am WHERE amname = 'duckdb')
		)",
	                   0);

	if (ret != SPI_OK_SELECT)
		elog(ERROR, "SPI_exec failed: error code %s", SPI_result_code_string(ret));

	/* if we selected a row it was a duckdb table */
	auto is_duckdb_table = SPI_processed > 0;
	if (!is_duckdb_table) {
		/* No DuckDB tables were created so we don't need to do anything */
		AtEOXact_GUC(false, save_nestlevel);
		SPI_finish();
		PG_RETURN_NULL();
	}

	if (SPI_processed != 1) {
		elog(ERROR, "Expected single table to be created, but found %" PRIu64, static_cast<uint64_t>(SPI_processed));
	}

	if (original_ddl_type != pgduckdb::DDLType::CREATE_TABLE) {
		ereport(ERROR, (errcode(ERRCODE_INVALID_TABLE_DEFINITION),
		                errmsg("Cannot create a DuckDB table this way, use CREATE TABLE or CREATE TABLE ... AS")));
	}
	/* Reset it back to NONE, for the remainder of the event trigger */

	HeapTuple tuple = SPI_tuptable->vals[0];
	bool isnull;
	Datum relid_datum = SPI_getbinval(tuple, SPI_tuptable->tupdesc, 1, &isnull);
	if (isnull) {
		elog(ERROR, "Expected relid to be returned, but found NULL");
	}

	Datum is_temporary_datum = SPI_getbinval(tuple, SPI_tuptable->tupdesc, 2, &isnull);
	if (isnull) {
		elog(ERROR, "Expected temporary boolean to be returned, but found NULL");
	}

	Oid relid = DatumGetObjectId(relid_datum);
	bool is_temporary = DatumGetBool(is_temporary_datum);

	OnCommitAction on_commit;
	if (IsA(parsetree, CreateStmt)) {
		on_commit = castNode(CreateStmt, parsetree)->oncommit;
	} else if (IsA(parsetree, CreateTableAsStmt)) {
		on_commit = castNode(CreateTableAsStmt, parsetree)->into->onCommit;
	} else {
		elog(ERROR, "Unexpected parsetree type: %d", nodeTag(parsetree));
	}
	CheckOnCommitSupport(on_commit);

	/*
	 * We track the table oid in duckdb.tables so we can later check in our
	 * duckdb_drop_trigger if the table was created using the duckdb access
	 * method. See the code comment in that function and the one on
	 * temporary_duckdb_tables for more details.
	 */
	if (is_temporary) {
		pgduckdb::RegisterDuckdbTempTable(relid, on_commit == ONCOMMIT_DELETE_ROWS);
	} else {
		if (!pgduckdb::IsMotherDuckEnabled()) {
			elog(ERROR, "Only TEMP tables are supported in DuckDB if MotherDuck support is not enabled");
		}

		Oid saved_userid;
		int sec_context;
		const char *postgres_schema_name = get_namespace_name_or_temp(get_rel_namespace(relid));
		const char *duckdb_db = (const char *)linitial(pgduckdb_db_and_schema(postgres_schema_name, "duckdb"));
		auto default_db = pgduckdb::DuckDBManager::Get().GetDefaultDBName();

		Oid arg_types[] = {OIDOID, TEXTOID, TEXTOID, TEXTOID};
		Datum values[] = {relid_datum, CStringGetTextDatum(duckdb_db), 0, CStringGetTextDatum(default_db.c_str())};
		char nulls[] = {' ', ' ', 'n', ' '};

		if (pgduckdb::doing_motherduck_sync) {
			values[2] = CStringGetTextDatum(pgduckdb::current_motherduck_catalog_version);
			nulls[2] = ' ';
		}

		GetUserIdAndSecContext(&saved_userid, &sec_context);
		SetUserIdAndSecContext(BOOTSTRAP_SUPERUSERID, sec_context | SECURITY_LOCAL_USERID_CHANGE);
		pgduckdb::pg::SetForceAllowWrites(true);
		ret = SPI_execute_with_args(R"(
			INSERT INTO duckdb.tables (relid, duckdb_db, motherduck_catalog_version, default_database)
			VALUES ($1, $2, $3, $4)
			)",
		                            lengthof(arg_types), arg_types, values, nulls, false, 0);
		pgduckdb::pg::SetForceAllowWrites(false);

		/* Revert back to original privileges */
		SetUserIdAndSecContext(saved_userid, sec_context);

		if (ret != SPI_OK_INSERT) {
			elog(ERROR, "SPI_exec failed: error code %s", SPI_result_code_string(ret));
		}

		ObjectAddress table_address = {
		    .classId = RelationRelationId,
		    .objectId = relid,
		    .objectSubId = 0,
		};
		pgduckdb::RecordDependencyOnMDServer(&table_address);
		ATExecChangeOwner(relid, pgduckdb::MotherDuckPostgresUserOid(), false, AccessExclusiveLock);
	}

	AtEOXact_GUC(false, save_nestlevel);
	SPI_finish();

	if (pgduckdb::doing_motherduck_sync) {
		/*
		 * We don't want to forward DDL to DuckDB because we're syncing the
		 * tables that are already there.
		 */
		PG_RETURN_NULL();
	}

	pgduckdb::ClaimCurrentCommandId(true);

	/*
	 * pgduckdb_get_tabledef does a bunch of checks to see if creating the
	 * table is supported. So, we do call that function first, before creating
	 * the DuckDB connection and possibly transactions.
	 */
	std::string create_table_string(pgduckdb_get_tabledef(relid));

	/* We're going to run multiple queries in DuckDB, so we need to start a
	 * transaction to ensure ACID guarantees hold. */
	auto connection = pgduckdb::DuckDBManager::GetConnection(true);
	Query *ctas_query = nullptr;

	if (IsA(parsetree, CreateTableAsStmt) && !ctas_skip_data) {
		auto stmt = castNode(CreateTableAsStmt, parsetree);
		ctas_query = (Query *)stmt->query;
	}

	pgduckdb::DuckDBQueryOrThrow(*connection, create_table_string);
	if (ctas_query) {
		const char *ctas_query_string = pgduckdb_get_querydef(ctas_query);

		std::string insert_string =
		    std::string("INSERT INTO ") + pgduckdb_relation_name(relid) + " " + ctas_query_string;
		auto result = pgduckdb::DuckDBQueryOrThrow(*connection, insert_string);
		auto chunk = result->Fetch();
		ctas_inserted_rows = chunk && chunk->size() > 0 ? chunk->GetValue(0, 0).GetValue<int64_t>() : 0;
	}

	PG_RETURN_NULL();
}

/*
 * We use the sql_drop event trigger to handle drops of DuckDB tables and
 * schemas because drops might cascade to other objects, so just checking the
 * DROP SCHEMA and DROP TABLE commands is not enough. We could ofcourse
 * manually resolve the dependencies for every drop command, but by using the
 * sql_drop trigger that is already done for us.
 *
 * The main downside of using the sql_drop trigger is that when this trigger is
 * executed, the objects are already dropped. That means that it's not possible
 * to query the Postgres catalogs for information about them, which means that
 * we need to do some extra bookkeeping ourselves to be able to figure out if a
 * dropped table was a DuckDB table or not (because we cannot check its access
 * method anymore).
 */
DECLARE_PG_FUNCTION(duckdb_drop_trigger) {
	if (!CALLED_AS_EVENT_TRIGGER(fcinfo)) /* internal error */
		elog(ERROR, "not fired by event trigger manager");

	if (!pgduckdb::IsExtensionRegistered()) {
		/*
		 * We're not installed, so don't mess with the query. Normally this
		 * shouldn't happen, but better safe than sorry.
		 */
		PG_RETURN_NULL();
	}

	/*
	 * Save the current top level state, because our next SPI commands will
	 * cause it to always become true.
	 */
	bool is_top_level = pgduckdb::IsStatementTopLevel();

	SPI_connect();

	/*
	 * Temporarily escalate privileges to superuser so we can insert into
	 * duckdb.tables. We temporarily clear the search_path to protect against
	 * search_path confusion attacks. See guidance on SECURITY DEFINER
	 * functions in postgres for details:
	 * https://www.postgresql.org/docs/current/sql-createfunction.html#SQL-CREATEFUNCTION-SECURITY
	 *
	 * We also temporarily force duckdb.force_execution to false, because
	 * pg_catalog.pg_event_trigger_dropped_objects does not exist in DuckDB.
	 */
	auto save_nestlevel = NewGUCNestLevel();
	SetConfigOption("search_path", "pg_catalog, pg_temp", PGC_USERSET, PGC_S_SESSION);
	SetConfigOption("duckdb.force_execution", "false", PGC_USERSET, PGC_S_SESSION);

	if (!pgduckdb::doing_motherduck_sync) {
		int ret = SPI_exec(R"(
			SELECT object_identity
			FROM pg_catalog.pg_event_trigger_dropped_objects()
			WHERE object_type = 'schema'
				AND object_identity LIKE 'ddb$%'
			)",
		                   0);
		if (ret != SPI_OK_SELECT)
			elog(ERROR, "SPI_exec failed: error code %s", SPI_result_code_string(ret));

		if (SPI_processed > 0) {
			elog(ERROR, "Currently it's not possible to drop ddb$ schemas");
		}
	}

	/*
	 * We don't want to allow DROPs that involve PG objects and DuckDB tables
	 * in the same transaction. This is not easy to disallow though, because
	 * when dropping a DuckDB table there are also many other objects that get dropped:
	 * 1. Each table owns two types:
	 *	 a. the composite type matching its columns
	 *	 b. the array of that composite type
	 * 2. There can also be many implicitly connected things to a table, like sequences/constraints/etc
	 *
	 * So here we try to count all the objects that are not connected to a
	 * table. Sadly at this stage the objects are already deleted, so there's
	 * no way to know for sure if they were. So we use the fairly crude
	 * approach simply not counting all the object types that are often
	 * connected to tables. We might have missed a few, so we can start to
	 * ignore more if we get bug reports. We also might want to change how wo
	 * do this completely, but for now this seems to work well enough.
	 *
	 * One thing that we at least want to disallow (for now) is removing a
	 * non-"ddb$" schema and all its DuckDB tables. That way if there are also
	 * other objects in this schema, we automatically fail the drop. This is
	 * also up for debate in the future, but it's much easier to decide that we
	 * want to start allowing this than it is to start disallowing it.
	 */
	int ret = SPI_exec(R"(
		SELECT count(*)::bigint, (count(*) FILTER (WHERE object_type IN ('table', 'view')))::bigint
		FROM pg_catalog.pg_event_trigger_dropped_objects()
		WHERE object_type NOT IN ('type', 'sequence', 'table constraint', 'index', 'default value', 'trigger', 'toast table', 'rule')
	)",
	                   0);
	if (ret != SPI_OK_SELECT) {
		elog(ERROR, "SPI_exec failed: error code %s", SPI_result_code_string(ret));
	}

	if (SPI_processed != 1) {
		elog(ERROR, "expected a single row to be returned, but found %" PRIu64, static_cast<uint64_t>(SPI_processed));
	}

	int64 total_deleted;
	int64 deleted_relations;

	{
		HeapTuple tuple = SPI_tuptable->vals[0];
		bool isnull;
		Datum total_deleted_datum = SPI_getbinval(tuple, SPI_tuptable->tupdesc, 1, &isnull);
		if (isnull) {
			elog(ERROR, "Expected number of deleted objects but found NULL");
		}
		total_deleted = DatumGetInt64(total_deleted_datum);

		Datum deleted_relations_datum = SPI_getbinval(tuple, SPI_tuptable->tupdesc, 2, &isnull);
		if (isnull) {
			elog(ERROR, "Expected number of deleted tables but found NULL");
		}
		deleted_relations = DatumGetInt64(deleted_relations_datum);
	}

	if (deleted_relations == 0) {
		/*
		 * No tables were deleted at all, thus also no duckdb tables. So no
		 * need to do anything.
		 */
		AtEOXact_GUC(false, save_nestlevel);
		SPI_finish();
		PG_RETURN_NULL();
	}

	Oid saved_userid;
	int sec_context;
	GetUserIdAndSecContext(&saved_userid, &sec_context);
	SetUserIdAndSecContext(BOOTSTRAP_SUPERUSERID, sec_context | SECURITY_LOCAL_USERID_CHANGE);
	/*
	 * Because the table metadata is deleted from the postgres catalogs we
	 * cannot find out if the table was using the duckdb access method. So
	 * instead we keep our own metadata table that also tracks which tables are
	 * duckdb tables. We do the same for temporary tables, except we use an
	 * in-memory set for that. See the comment on the temporary_duckdb_tables
	 * global for details on why.
	 *
	 * Here we first handle the non-temporary tables.
	 */

	pgduckdb::pg::SetForceAllowWrites(true);
	ret = SPI_exec(R"(
		DELETE FROM duckdb.tables
		USING (
			SELECT objid, schema_name, object_name, object_type
			FROM pg_catalog.pg_event_trigger_dropped_objects()
			WHERE object_type in ('table', 'view')
		) objs
		WHERE relid = objid
		RETURNING objs.schema_name, objs.object_name, objs.object_type
		)",
	               0);
	pgduckdb::pg::SetForceAllowWrites(false);

	/* Revert back to original privileges */
	SetUserIdAndSecContext(saved_userid, sec_context);

	if (ret != SPI_OK_DELETE_RETURNING)
		elog(ERROR, "SPI_exec failed: error code %s", SPI_result_code_string(ret));

	/*
	 * We lazily create a connection to DuckDB when we need it. That's
	 * important because we don't want to impose our "prevent in transaction
	 * block" restriction unnecessarily. Otherwise users won't be able to drop
	 * regular heap tables in transactions anymore.
	 */
	duckdb::Connection *connection = nullptr;

	int64 deleted_duckdb_relations = 0;

	/*
	 * Now forward the DROP to DuckDB... but only if MotherDuck is actually
	 * enabled. It's possible for MotherDuck tables to exist in Postgres exist
	 * even if MotherDuck is disabled. This can happen when people reconfigure
	 * their Postgres settings to disable MotherDuck after first having it
	 * enabled. In that case we don't automatically drop the orphan tables in
	 * Postgres. By not forwarding the DROP to DuckDB we allow people to
	 * manually clean them up.
	 *
	 * It's also extremely important that we don't forward the DROP to DuckDB
	 * if we're currently syncing the MotherDuck catalog. Otherwise we would
	 * actually cause the tables to be dropped in MotherDuck as well, even if
	 * the DROP is only meant to replace the existing Postgres shell table with
	 * a new version.
	 */
	if (pgduckdb::IsMotherDuckEnabled() && !pgduckdb::doing_motherduck_sync) {
		for (uint64_t proc = 0; proc < SPI_processed; ++proc) {
			if (!connection) {
				/* We're going to run multiple queries in DuckDB, so we need to
				 * start a transaction to ensure ACID guarantees hold. */
				connection = pgduckdb::DuckDBManager::GetConnection(true);
			}
			HeapTuple tuple = SPI_tuptable->vals[proc];

			char *postgres_schema_name = SPI_getvalue(tuple, SPI_tuptable->tupdesc, 1);
			char *table_name = SPI_getvalue(tuple, SPI_tuptable->tupdesc, 2);
			char *object_type = SPI_getvalue(tuple, SPI_tuptable->tupdesc, 3);
			char *drop_query =
			    psprintf("DROP %s IF EXISTS %s.%s", object_type,
			             pgduckdb_db_and_schema_string(postgres_schema_name, "duckdb"), quote_identifier(table_name));
			pgduckdb::DuckDBQueryOrThrow(*connection, drop_query);

			deleted_duckdb_relations++;
		}
	}

	/*
	 * And now we basically do the same thing as above, but for TEMP tables.
	 * For those we need to check our in-memory temporary_duckdb_tables set.
	 */
	ret = SPI_exec(R"(
		SELECT objid, object_name
		FROM pg_catalog.pg_event_trigger_dropped_objects()
		WHERE object_type = 'table'
			AND schema_name = 'pg_temp'
		)",
	               0);

	if (ret != SPI_OK_SELECT)
		elog(ERROR, "SPI_exec failed: error code %s", SPI_result_code_string(ret));

	for (uint64_t proc = 0; proc < SPI_processed; ++proc) {
		HeapTuple tuple = SPI_tuptable->vals[proc];

		bool isnull;
		Datum relid_datum = SPI_getbinval(tuple, SPI_tuptable->tupdesc, 1, &isnull);
		if (isnull) {
			elog(ERROR, "Expected relid to be returned, but found NULL");
		}
		Oid relid = DatumGetObjectId(relid_datum);
		if (!pgduckdb::IsDuckdbTempTable(relid)) {
			/* It was a regular temporary table, so this DROP is allowed */
			continue;
		}

		if (!connection) {
			/* We're going to run multiple queries in DuckDB, so we need to
			 * start a transaction to ensure ACID guarantees hold. */
			connection = pgduckdb::DuckDBManager::GetConnection(true);
		}
		char *table_name = SPI_getvalue(tuple, SPI_tuptable->tupdesc, 2);
		pgduckdb::DuckDBQueryOrThrow(*connection,
		                             std::string("DROP TABLE IF EXISTS pg_temp.main.") + quote_identifier(table_name));
		pgduckdb::UnregisterDuckdbTempTable(relid);
		deleted_duckdb_relations++;
	}

	/*
	 * Restore "top level" state, because by running SPI commands it's now
	 * always set to false.
	 */
	pgduckdb::SetStatementTopLevel(is_top_level);

	if (!pgduckdb::MixedWritesAllowed() && deleted_duckdb_relations > 0) {
		if (deleted_duckdb_relations < deleted_relations) {
			elog(ERROR, "Dropping both DuckDB and non-DuckDB relations in the same transaction is not supported");
		}

		if (deleted_duckdb_relations < total_deleted) {
			elog(ERROR,
			     "Dropping both DuckDB relations and non-DuckDB objects in the same transaction is not supported");
		}
	}

	if (deleted_duckdb_relations > 0) {
		pgduckdb::ClaimCurrentCommandId(true);
	}

	AtEOXact_GUC(false, save_nestlevel);
	SPI_finish();

	PG_RETURN_NULL();
}

DECLARE_PG_FUNCTION(duckdb_alter_table_trigger) {
	if (!CALLED_AS_EVENT_TRIGGER(fcinfo)) /* internal error */
		elog(ERROR, "not fired by event trigger manager");

	if (!pgduckdb::IsExtensionRegistered()) {
		/*
		 * We're not installed, so don't mess with the query. Normally this
		 * shouldn't happen, but better safe than sorry.
		 */
		PG_RETURN_NULL();
	}

	/*
	 * Save the top level DDL type so we can check it later, but reset the
	 * global variable for the rest of the execution.
	 */
	pgduckdb::DDLType original_ddl_type = pgduckdb::top_level_duckdb_ddl_type;
	pgduckdb::top_level_duckdb_ddl_type = pgduckdb::DDLType::NONE;

	SPI_connect();

	/*
	 * Temporarily escalate privileges to superuser so we can insert into
	 * duckdb.tables. We temporarily clear the search_path to protect against
	 * search_path confusion attacks. See guidance on SECURITY DEFINER
	 * functions in postgres for details:
	 * https://www.postgresql.org/docs/current/sql-createfunction.html#SQL-CREATEFUNCTION-SECURITY
	 *
	 * We also temporarily force duckdb.force_execution to false, because
	 * pg_catalog.pg_event_trigger_dropped_objects does not exist in DuckDB.
	 */
	auto save_nestlevel = NewGUCNestLevel();
	SetConfigOption("search_path", "pg_catalog, pg_temp", PGC_USERSET, PGC_S_SESSION);
	SetConfigOption("duckdb.force_execution", "false", PGC_USERSET, PGC_S_SESSION);
	Oid saved_userid;
	int sec_context;
	GetUserIdAndSecContext(&saved_userid, &sec_context);
	SetUserIdAndSecContext(BOOTSTRAP_SUPERUSERID, sec_context | SECURITY_LOCAL_USERID_CHANGE);
	/*
	 * Check if a table was altered that was created using the duckdb access.
	 * This needs to check both pg_class, duckdb.tables, and the
	 * temporary_duckdb_tables set, because the access method might have been
	 * changed from/to duckdb by the ALTER TABLE SET ACCESS METHOD command.
	 */
	int ret = SPI_exec(R"(
		SELECT objid as relid, false AS needs_to_check_temporary_set
		FROM pg_catalog.pg_event_trigger_ddl_commands() cmds
		JOIN pg_catalog.pg_class
		ON cmds.objid = pg_class.oid
		WHERE cmds.object_type in ('table', 'table column')
		AND pg_class.relam = (SELECT oid FROM pg_am WHERE amname = 'duckdb')
		UNION ALL
		SELECT objid as relid, false AS needs_to_check_temporary_set
		FROM pg_catalog.pg_event_trigger_ddl_commands() cmds
		JOIN duckdb.tables AS ddbtables
		ON cmds.objid = ddbtables.relid
		WHERE cmds.object_type in ('table', 'table column')
		UNION ALL
		SELECT objid as relid, true AS needs_to_check_temporary_set
		FROM pg_catalog.pg_event_trigger_ddl_commands() cmds
		JOIN pg_catalog.pg_class
		ON cmds.objid = pg_class.oid
		WHERE cmds.object_type in ('table', 'table column')
		AND pg_class.relam != (SELECT oid FROM pg_am WHERE amname = 'duckdb')
		AND pg_class.relpersistence = 't'
		)",
	                   0);

	/* Revert back to original privileges */
	SetUserIdAndSecContext(saved_userid, sec_context);
	AtEOXact_GUC(false, save_nestlevel);

	if (ret != SPI_OK_SELECT)
		elog(ERROR, "SPI_exec failed: error code %s", SPI_result_code_string(ret));

	/* if we inserted a row it was a duckdb table */
	auto is_possibly_duckdb_table = SPI_processed > 0;
	if (!is_possibly_duckdb_table || pgduckdb::doing_motherduck_sync) {
		/* No DuckDB tables were altered, or we don't want to forward DDL to
		 * DuckDB because we're syncing with MotherDuck */
		SPI_finish();
		PG_RETURN_NULL();
	}

	HeapTuple tuple = SPI_tuptable->vals[0];
	bool isnull;
	Datum relid_datum = SPI_getbinval(tuple, SPI_tuptable->tupdesc, 1, &isnull);
	if (isnull) {
		elog(ERROR, "Expected relid to be returned, but found NULL");
	}
	Datum needs_to_check_temporary_set_datum = SPI_getbinval(tuple, SPI_tuptable->tupdesc, 2, &isnull);
	if (isnull) {
		elog(ERROR, "Expected temporary boolean to be returned, but found NULL");
	}

	Oid relid = DatumGetObjectId(relid_datum);
	bool needs_to_check_temporary_set = DatumGetBool(needs_to_check_temporary_set_datum);
	SPI_finish();

	if (needs_to_check_temporary_set) {
		if (!pgduckdb::IsDuckdbTempTable(relid)) {
			/* It was a regular temporary table, so this ALTER is allowed */
			PG_RETURN_NULL();
		}
	}

	if (original_ddl_type != pgduckdb::DDLType::ALTER_TABLE) {
		ereport(ERROR, (errcode(ERRCODE_INVALID_TABLE_DEFINITION),
		                errmsg("Cannot ALTER a DuckDB table this way, please use ALTER TABLE")));
	}

	/* Forcibly allow whatever writes Postgres did for this command */
	pgduckdb::ClaimCurrentCommandId(true);

	/* We're going to run multiple queries in DuckDB, so we need to start a
	 * transaction to ensure ACID guarantees hold. */
	auto connection = pgduckdb::DuckDBManager::GetConnection(true);

	EventTriggerData *trigdata = (EventTriggerData *)fcinfo->context;
	char *alter_table_stmt_string;
	if (IsA(trigdata->parsetree, AlterTableStmt)) {
		AlterTableStmt *alter_table_stmt = (AlterTableStmt *)trigdata->parsetree;
		alter_table_stmt_string = pgduckdb_get_alter_tabledef(relid, alter_table_stmt);
	} else if (IsA(trigdata->parsetree, RenameStmt)) {
		RenameStmt *rename_stmt = (RenameStmt *)trigdata->parsetree;
		alter_table_stmt_string = pgduckdb_get_rename_relationdef(relid, rename_stmt);
	} else {
		elog(ERROR, "Unexpected parsetree type: %d", nodeTag(trigdata->parsetree));
	}

	elog(DEBUG1, "Executing: %s", alter_table_stmt_string);
	auto res = pgduckdb::DuckDBQueryOrThrow(*connection, alter_table_stmt_string);

	PG_RETURN_NULL();
}

/*
 * This event trigger is called when a GRANT statement is executed. We use it to
 * block GRANTs on DuckDB tables. We allow grants on schemas though.
 */
DECLARE_PG_FUNCTION(duckdb_grant_trigger) {
	if (!CALLED_AS_EVENT_TRIGGER(fcinfo)) /* internal error */
		elog(ERROR, "not fired by event trigger manager");

	if (!pgduckdb::IsExtensionRegistered()) {
		/*
		 * We're not installed, so don't mess with the query. Normally this
		 * shouldn't happen, but better safe than sorry.
		 */
		PG_RETURN_NULL();
	}

	EventTriggerData *trigdata = (EventTriggerData *)fcinfo->context;
	Node *parsetree = trigdata->parsetree;
	if (!IsA(parsetree, GrantStmt)) {
		/*
		 * Not a GRANT statement, so don't mess with the query. This is not
		 * expected though.
		 */
		PG_RETURN_NULL();
	}

	GrantStmt *stmt = castNode(GrantStmt, parsetree);
	if (stmt->objtype != OBJECT_TABLE) {
		/* We only care about blocking table grants */
		PG_RETURN_NULL();
	}

	if (stmt->targtype != ACL_TARGET_OBJECT) {
		/*
		 * We only care about blocking exact object grants. We don't want to
		 * block ALL IN SCHEMA or ALTER DEFAULT PRIVELEGES.
		 */
		PG_RETURN_NULL();
	}

	foreach_node(RangeVar, object, stmt->objects) {
		Oid relation_oid = RangeVarGetRelid(object, AccessShareLock, false);
		Relation relation = RelationIdGetRelation(relation_oid);
		if (pgduckdb::IsMotherDuckTable(relation)) {
			elog(ERROR, "MotherDuck tables do not support GRANT");
		}
		RelationClose(relation);
	}

	PG_RETURN_NULL();
}
}
