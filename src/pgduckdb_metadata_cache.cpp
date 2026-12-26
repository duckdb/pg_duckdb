#include "pgduckdb/pgduckdb_duckdb.hpp"

extern "C" {
#include "postgres.h"

#include "access/htup_details.h"
#include "access/xact.h"
#include "catalog/dependency.h"
#include "catalog/namespace.h"
#include "catalog/pg_authid.h"
#include "catalog/pg_am.h"
#include "catalog/pg_type.h"
#include "catalog/pg_proc.h"
#include "commands/extension.h"
#include "commands/dbcommands.h"
#include "miscadmin.h"
#include "nodes/bitmapset.h"
#include "tcop/pquery.h"
#include "utils/acl.h"
#include "utils/builtins.h"
#include "utils/catcache.h"
#include "utils/inval.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/syscache.h"
#include "utils/snapmgr.h"
#include "utils/lsyscache.h"
}

#include "pgduckdb/pgduckdb.h"
#include "pgduckdb/vendor/pg_list.hpp"
#include "pgduckdb/pgduckdb_metadata_cache.hpp"
#include "pgduckdb/pgduckdb_userdata_cache.hpp"
#include "pgduckdb/pgduckdb_background_worker.hpp"
#include "pgduckdb/pgduckdb_guc.hpp"

namespace pgduckdb {
struct {
	/*
	 * Does the cache contain valid data, i.e. is it initialized? Or is it
	 * stale and does it need to be refreshed? If this is false none of the
	 * other fields should be read.
	 */
	bool valid;
	/*
	 * An ever increasing counter that is incremented every time the cache is
	 * revalidated.
	 */
	uint64 version;
	/*
	 * Is the pg_duckdb extension installed? If this is false all the other
	 * fields (except valid) should be ignored. It is totally fine to have
	 * valid=true and installed=false, this happens when the extension is not
	 * installed and we cached that information.
	 */
	bool installed;

	/*
	 * Because during metadata cache initialization we also trigger a user data
	 * cache initialization, the latter will trigger a query, which will in turn
	 * call `IsExtensionRegistered` recursively. So while the metadata cache is
	 * being initialized we set this flag to true to prevent infinite recursion.
	 */
	bool initializing;

	/* The Postgres OID of the pg_duckdb extension. */
	Oid extension_oid;
	/* The OID of the duckdb schema */
	Oid schema_oid;
	/* The OID of the duckdb.row type */
	Oid row_oid;
	/* The OID of the duckdb.struct type  */
	Oid struct_oid;
	/* The OID of the duckdb.unresolved_type */
	Oid unresolved_type_oid;
	/* The OID of the duckdb.union type */
	Oid union_oid;
	/* The OID of the duckdb.map type */
	Oid map_oid;
	/* The OID of the duckdb.variant type */
	Oid variant_oid;
	/* The OID of the duckdb._struct type  */
	Oid struct_array_oid;
	/* The OID of the duckdb._union type */
	Oid union_array_oid;
	/* The OID of the duckdb._map type */
	Oid map_array_oid;
	/* The OID of the duckdb._variant type */
	Oid variant_array_oid;
	/* The OID of the duckdb.any_json type */
	Oid json_oid;
	/* The OID of the duckdb Table Access Method */
	Oid table_am_oid;
	/* The OID of the duckdb.postgres_role */
	Oid postgres_role_oid;
	/*
	 * A list of Postgres OIDs of functions that can only be executed by DuckDB.
	 * XXX: We're iterating over this list in IsDuckdbOnlyFunction. If this list
	 * ever becomes large we should consider using a different datastructure
	 * instead (e.g. a hash table). For now using a list is fine though.
	 */
	List *duckdb_only_functions;
} cache = {};

bool callback_is_configured = false;
/* The hash value of the "duckdb" schema name */
uint32 schema_hash_value;

/*
 * This function is called for every pg_namespace tuple that is invalidated. We
 * only invalidate our cache if the "duckdb" schema is invalidated, because
 * that means that the extension was created or dropped (see comment in
 * IsExtensionRegistered for details).
 */
static void
#if PG_VERSION_NUM >= 190000
InvalidateCaches(Datum /*arg*/, SysCacheIdentifier /*cache_id*/, uint32 hash_value) {
#else
InvalidateCaches(Datum /*arg*/, int /*cache_id*/, uint32 hash_value) {
#endif
	if (hash_value != schema_hash_value) {
		return;
	}

	if (!cache.valid) {
		return;
	}

	cache.initializing = false;
	cache.valid = false;
	if (cache.installed) {
		list_free(cache.duckdb_only_functions);
		cache.duckdb_only_functions = NIL;
		cache.extension_oid = InvalidOid;
		cache.table_am_oid = InvalidOid;
		cache.postgres_role_oid = InvalidOid;
	}
}

/*
 * Builds the list of Postgres OIDs of functions that can only be executed by
 * DuckDB. The resulting list is stored in cache.duckdb_only_functions.
 */
static void
BuildDuckdbOnlyFunctions() {
	/* This function should only be called during cache initialization */
	Assert(!cache.valid);
	Assert(!cache.duckdb_only_functions);
	Assert(cache.extension_oid != InvalidOid);

	/*
	 * We search the system cache for functions with these specific names. It's
	 * possible that other functions with the same also exist, so we check if
	 * each of the found functions is actually part of our extension before
	 * caching its OID as a DuckDB-only function.
	 */
	const char *function_names[] = {"read_parquet",
	                                "read_csv",
	                                "read_vortex",
	                                "read_text",
	                                "read_blob",
	                                "iceberg_scan",
	                                "iceberg_metadata",
	                                "iceberg_snapshots",
	                                "delta_scan",
	                                "read_json",
	                                "approx_count_distinct",
	                                "query",
	                                "view",
	                                "json_exists",
	                                "json_extract",
	                                "json_extract_string",
	                                "json_array_length",
	                                "json_contains",
	                                "json_keys",
	                                "json_structure",
	                                "json_type",
	                                "json_valid",
	                                "json",
	                                "json_group_array",
	                                "json_group_object",
	                                "json_group_structure",
	                                "json_transform",
	                                "from_json",
	                                "json_transform_strict",
	                                "from_json_strict",
	                                "json_value",
	                                "strftime",
	                                "strptime",
	                                "epoch",
	                                "epoch_ms",
	                                "epoch_us",
	                                "epoch_ns",
	                                "make_timestamp",
	                                "make_timestamptz",
	                                "time_bucket",
	                                "union_extract",
	                                "union_tag",
	                                "cardinality",
	                                "element_at",
	                                "map_concat",
	                                "map_contains",
	                                "map_contains_entry",
	                                "map_contains_value",
	                                "map_entries",
	                                "map_extract",
	                                "map_extract_value",
	                                "map_from_entries",
	                                "map_keys",
	                                "map_values"};

	for (uint32_t i = 0; i < lengthof(function_names); i++) {
		CatCList *catlist = SearchSysCacheList1(PROCNAMEARGSNSP, CStringGetDatum(function_names[i]));

		for (int j = 0; j < catlist->n_members; j++) {
			HeapTuple tuple = &catlist->members[j]->tuple;
			Form_pg_proc function = (Form_pg_proc)GETSTRUCT(tuple);
			if (getExtensionOfObject(ProcedureRelationId, function->oid) != cache.extension_oid) {
				continue;
			}

			/* The cache needs to outlive the current transaction so store the list in TopMemoryContext */
			MemoryContext oldcontext = MemoryContextSwitchTo(TopMemoryContext);
			cache.duckdb_only_functions = lappend_oid(cache.duckdb_only_functions, function->oid);
			MemoryContextSwitchTo(oldcontext);
		}

		ReleaseSysCacheList(catlist);
	}
}

/*
 * Returns true if the pg_duckdb extension is installed (using CREATE
 * EXTENSION). This also initializes our metadata cache if it is not already
 * initialized.
 */
bool
IsExtensionRegistered() {
	/*
	 * pg_upgrade restores the schema of the old cluster into a server in binary
	 * upgrade mode. That creates an empty pg_duckdb extension and then every
	 * object of it with a separate command, not with the extension script. So
	 * for a large part of the restore the extension exists, but objects like the
	 * "duckdb" access method and the duckdb.tables table don't. All we should do
	 * then is let Postgres recreate the catalog entries: everything that is
	 * restored was already checked in the old cluster, and nothing should be
	 * created in DuckDB or MotherDuck again. So act like the extension is not
	 * installed until the upgrade is done.
	 */
	if (IsBinaryUpgrade) {
		return false;
	}

	if (cache.valid) {
		return cache.installed;
	} else if (cache.initializing) {
		return false; // cf. comment above
	}

	if (IsAbortedTransactionBlockState()) {
		elog(WARNING, "pgduckdb: IsExtensionRegistered called in an aborted transaction");
		/* We need to run `get_extension_oid` in a valid transaction */
		return false;
	} else if (!IsTransactionState()) {
		return false;
	} else if (!ActiveSnapshotSet() && ActivePortal == nullptr) {
		/* We're not in a transaction block, so we can't populate the cache */
		return get_extension_oid("pg_duckdb", true) != InvalidOid;
	}

	/*
	 * If we're in the middle of running our own CREATE/ALTER EXTENSION script,
	 * the extension is only partially constructed: the pg_extension row already
	 * exists (so get_extension_oid succeeds) but objects created later in the
	 * script, such as the "duckdb" access method, don't exist yet. Populating
	 * the cache here would store e.g. table_am_oid = InvalidOid, and since our
	 * invalidation callback only fires on pg_namespace changes to the "duckdb"
	 * schema, creating the AM afterwards wouldn't invalidate it. We'd be left
	 * with a valid cache claiming table_am_oid = 0, which aliases every relation
	 * with relam = 0 (e.g. sequences) into looking like a DuckDB table. So bail
	 * out without caching; the first call after the script finishes will build
	 * the cache correctly.
	 *
	 * If we already established that this command is building pg_duckdb, use the
	 * memoized OID to avoid another get_extension_oid() scan for every statement
	 * in the script.
	 */
	static Oid creating_pgduckdb_extension_oid = InvalidOid;
	if (creating_extension && CurrentExtensionObject == creating_pgduckdb_extension_oid) {
		return false;
	}

	Oid extension_oid = get_extension_oid("pg_duckdb", true);

	/*
	 * We compare OIDs rather than calling get_extension_name(), so that during
	 * an unrelated CREATE EXTENSION this doesn't do an extra catalog lookup on
	 * top of the get_extension_oid() we already need.
	 */
	if (creating_extension && CurrentExtensionObject == extension_oid) {

		/*
		 * While we're running our own CREATE/ALTER EXTENSION script this holds the OID
		 * of the pg_duckdb extension being (re)built. It lets us cheaply recognize the
		 * many hook invocations that happen during a single command without repeating
		 * the get_extension_oid() lookup, which is a sequential scan over pg_extension
		 * on PG17 and older. It's only ever consulted while creating_extension is true,
		 * so it doesn't need to be reset when the command finishes.
		 */
		creating_pgduckdb_extension_oid = CurrentExtensionObject;
		return false;
	}

	cache.initializing = true;

	if (!callback_is_configured) {
		/*
		 * The first time this is run for the backend we need to register a
		 * callback which invalidates the cache. It would be best if we could
		 * invalidate this on DDL that changes the extension, i.e.
		 * CREATE/ALTER/DROP EXTENSION. Sadly, this is currently not possible
		 * because there is no syscache for the pg_extension table. Instead we
		 * subscribe to the syscache of the pg_namespace table for the duckdb
		 * schema. This is not perfect, as it doesn't cover extension updates,
		 * but for now this is acceptable.
		 */
		callback_is_configured = true;
		schema_hash_value = GetSysCacheHashValue1(NAMESPACENAME, CStringGetDatum("duckdb"));

		CacheRegisterSyscacheCallback(NAMESPACENAME, InvalidateCaches, (Datum)0);
	}

	cache.extension_oid = extension_oid;
	cache.installed = cache.extension_oid != InvalidOid;
	cache.version++;

	if (cache.installed) {
		InitUserDataCache();

		/* If the extension is installed we can build the rest of the cache */
		BuildDuckdbOnlyFunctions();

		cache.table_am_oid = GetSysCacheOid1(AMNAME, Anum_pg_am_oid, CStringGetDatum("duckdb"));

		cache.schema_oid = get_namespace_oid("duckdb", false);
		cache.row_oid = GetSysCacheOid2(TYPENAMENSP, Anum_pg_type_oid, CStringGetDatum("row"), cache.schema_oid);
		cache.struct_oid = GetSysCacheOid2(TYPENAMENSP, Anum_pg_type_oid, CStringGetDatum("struct"), cache.schema_oid);
		cache.unresolved_type_oid =
		    GetSysCacheOid2(TYPENAMENSP, Anum_pg_type_oid, CStringGetDatum("unresolved_type"), cache.schema_oid);
		cache.union_oid = GetSysCacheOid2(TYPENAMENSP, Anum_pg_type_oid, CStringGetDatum("union"), cache.schema_oid);
		cache.map_oid = GetSysCacheOid2(TYPENAMENSP, Anum_pg_type_oid, CStringGetDatum("map"), cache.schema_oid);
		cache.variant_oid =
		    GetSysCacheOid2(TYPENAMENSP, Anum_pg_type_oid, CStringGetDatum("variant"), cache.schema_oid);

		cache.struct_array_oid =
		    GetSysCacheOid2(TYPENAMENSP, Anum_pg_type_oid, CStringGetDatum("_struct"), cache.schema_oid);
		cache.union_array_oid =
		    GetSysCacheOid2(TYPENAMENSP, Anum_pg_type_oid, CStringGetDatum("_union"), cache.schema_oid);
		cache.map_array_oid = GetSysCacheOid2(TYPENAMENSP, Anum_pg_type_oid, CStringGetDatum("_map"), cache.schema_oid);
		cache.variant_array_oid =
		    GetSysCacheOid2(TYPENAMENSP, Anum_pg_type_oid, CStringGetDatum("_variant"), cache.schema_oid);

		cache.json_oid = GetSysCacheOid2(TYPENAMENSP, Anum_pg_type_oid, CStringGetDatum("any_json"), cache.schema_oid);
		if (cache.json_oid == InvalidOid) {
			/*
			 * The type was called duckdb.json before version 1.2.3 of the
			 * extension. That is still its name when the new library is
			 * loaded but ALTER EXTENSION pg_duckdb UPDATE did not run yet.
			 */
			cache.json_oid = GetSysCacheOid2(TYPENAMENSP, Anum_pg_type_oid, CStringGetDatum("json"), cache.schema_oid);
		}

		if (duckdb_postgres_role[0] != '\0') {
			cache.postgres_role_oid =
			    GetSysCacheOid1(AUTHNAME, Anum_pg_authid_oid, CStringGetDatum(duckdb_postgres_role));
			if (cache.postgres_role_oid == InvalidOid) {
				elog(WARNING, "The configured duckdb.postgres_role does not exist, falling back to superuser");
				cache.postgres_role_oid = BOOTSTRAP_SUPERUSERID;
			}
		} else {
			cache.postgres_role_oid = BOOTSTRAP_SUPERUSERID;
		}
	} else {
		/*
		 * It's possible that a duckdb instance is still running, after we have
		 * dropped the extension (possibly in a different session). This seems
		 * like a good moment to clean that up if that's the case.
		 */
		if (pgduckdb::DuckDBManager::IsInitialized()) {
			pgduckdb::DuckDBManager::Reset();
		}
		elog(DEBUG1, "pgduckdb: extension is not registered in database '%s'", get_database_name(MyDatabaseId));
	}

	cache.valid = true;
	cache.initializing = false;

	return cache.installed;
}

/*
 * Returns true if the function with the given OID is a function that can only
 * be executed by DuckDB.
 */
bool
IsDuckdbOnlyFunction(Oid function_oid) {
	Assert(cache.valid);

	foreach_oid(duckdb_only_oid, cache.duckdb_only_functions) {
		if (duckdb_only_oid == function_oid) {
			return true;
		}
	}
	return false;
}

uint64_t
CacheVersion() {
	Assert(cache.valid);
	return cache.version;
}

Oid
ExtensionOid() {
	Assert(cache.valid);
	return cache.extension_oid;
}

Oid
SchemaOid() {
	Assert(cache.valid);
	return cache.schema_oid;
}

Oid
DuckdbRowOid() {
	Assert(cache.valid);
	return cache.row_oid;
}

Oid
DuckdbStructOid() {
	Assert(cache.valid);
	return cache.struct_oid;
}

Oid
DuckdbUnresolvedTypeOid() {
	Assert(cache.valid);
	return cache.unresolved_type_oid;
}

Oid
DuckdbUnionOid() {
	Assert(cache.valid);
	return cache.union_oid;
}

Oid
DuckdbMapOid() {
	Assert(cache.valid);
	return cache.map_oid;
}

Oid
DuckdbStructArrayOid() {
	Assert(cache.valid);
	return cache.struct_array_oid;
}

Oid
DuckdbUnionArrayOid() {
	Assert(cache.valid);
	return cache.union_array_oid;
}

Oid
DuckdbMapArrayOid() {
	Assert(cache.valid);
	return cache.map_array_oid;
}

Oid
DuckdbVariantOid() {
	Assert(cache.valid);
	return cache.variant_oid;
}

Oid
DuckdbVariantArrayOid() {
	Assert(cache.valid);
	return cache.variant_array_oid;
}

Oid
DuckdbJsonOid() {
	Assert(cache.valid);
	return cache.json_oid;
}

Oid
DuckdbTableAmOid() {
	Assert(cache.valid);
	return cache.table_am_oid;
}

bool
IsDuckdbTable(Form_pg_class relation) {
	Assert(cache.valid);
	return relation->relam == pgduckdb::DuckdbTableAmOid();
}

bool
IsDuckdbTable(Relation relation) {
	Assert(cache.valid);
	return IsDuckdbTable(relation->rd_rel);
}

bool
IsMotherDuckTable(Form_pg_class relation) {
	Assert(cache.valid);
	return IsDuckdbTable(relation) && relation->relpersistence == RELPERSISTENCE_PERMANENT;
}

bool
IsMotherDuckTable(Relation relation) {
	Assert(cache.valid);
	return IsMotherDuckTable(relation->rd_rel);
}

bool
IsDuckdbExecutionAllowed() {
	Assert(cache.valid);
	if (!cache.installed) {
		/* The role is only looked up when the extension is installed */
		return false;
	}
	Assert(cache.postgres_role_oid != InvalidOid);
	return has_privs_of_role(GetUserId(), cache.postgres_role_oid);
}

void
RequireDuckdbExecution() {
	/*
	 * The C functions of the library can be called in a database that does
	 * not have the extension, when a function is created for them by hand:
	 *
	 * CREATE PROCEDURE recycle_ddb() LANGUAGE c AS 'pg_duckdb', 'pgduckdb_recycle_ddb';
	 *
	 * The hooks do nothing then, and DuckDB can't be used either, as it needs
	 * the catalog objects of the extension. This also refreshes the cache when
	 * it was invalidated since the hooks of the current statement checked it.
	 */
	if (!pgduckdb::IsExtensionRegistered()) {
		ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
		                errmsg("DuckDB execution is not available because the pg_duckdb extension is not installed "
		                       "in this database"),
		                errhint("Run \"CREATE EXTENSION pg_duckdb\" first.")));
	}

	if (!pgduckdb::IsDuckdbExecutionAllowed()) {
		elog(ERROR, "DuckDB execution is not allowed because you have not been granted the duckdb.postgres_role");
	}
}

} // namespace pgduckdb
