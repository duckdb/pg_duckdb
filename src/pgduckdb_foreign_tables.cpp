#include "pgduckdb/pgduckdb_foreign_tables.hpp"

extern "C" {
#include "postgres.h"

#include "catalog/pg_class.h"
#include "commands/defrem.h"
#include "foreign/foreign.h"
#include "lib/stringinfo.h"
#include "utils/builtins.h"
#include "utils/jsonb.h"
#include "utils/lsyscache.h"
}

#include "pgduckdb/vendor/pg_list.hpp"

/*
 * A DuckDB foreign table is a Postgres catalog entry only, nothing is created
 * for it in DuckDB. When a query that uses the table is deparsed for DuckDB,
 * the table is replaced by a call of the DuckDB table function that reads its
 * location, see pgduckdb_relation_name. That way there is no state in DuckDB
 * that needs to be kept in sync with the Postgres catalog: a query always uses
 * the current definition of the table, in every backend and regardless of how
 * earlier transactions ended.
 */

namespace {

/* Appends the JSON object as named parameters of a DuckDB table function. */
void
AppendDuckdbOptions(StringInfo buf, Jsonb *options) {
	if (options == nullptr) {
		return;
	}

	if (!JB_ROOT_IS_OBJECT(options)) {
		ereport(ERROR,
		        (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("duckdb foreign options must be a JSON object")));
	}

	JsonbIterator *it = JsonbIteratorInit(&options->root);
	JsonbValue v;
	JsonbValue key = {};
	bool expecting_value = false;
	bool skip_nested = false;
	while (true) {
		int r = JsonbIteratorNext(&it, &v, skip_nested);
		if (r == WJB_DONE) {
			break;
		}

		if (r == WJB_BEGIN_OBJECT || r == WJB_END_OBJECT) {
			expecting_value = false;
			skip_nested = false;
			continue;
		}

		if (!expecting_value && r == WJB_KEY) {
			key = v;
			expecting_value = true;
			skip_nested = true;
			continue;
		}

		if (!expecting_value || r != WJB_VALUE) {
			ereport(ERROR,
			        (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("invalid duckdb foreign options structure")));
		}

		expecting_value = false;
		skip_nested = false;
		char *key_str = pnstrdup(key.val.string.val, key.val.string.len);
		appendStringInfo(buf, ", %s = ", key_str);

		switch (v.type) {
		case jbvNull:
			appendStringInfoString(buf, "NULL");
			break;
		case jbvBool:
			appendStringInfoString(buf, v.val.boolean ? "true" : "false");
			break;
		case jbvString: {
			char *value = pnstrdup(v.val.string.val, v.val.string.len);
			appendStringInfoString(buf, quote_literal_cstr(value));
			break;
		}
		case jbvNumeric: {
			Datum numeric_text = DirectFunctionCall1(numeric_out, NumericGetDatum(v.val.numeric));
			appendStringInfoString(buf, DatumGetCString(numeric_text));
			break;
		}
		case jbvBinary:
		case jbvArray:
		case jbvObject: {
			JsonbValue container_value = v;
			Jsonb *container_json = JsonbValueToJsonb(&container_value);
			StringInfoData json_text;
			initStringInfo(&json_text);
			JsonbToCString(&json_text, &container_json->root, VARSIZE(container_json));
			appendStringInfoString(buf, quote_literal_cstr(json_text.data));
			break;
		}
		default:
			ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
			                errmsg("unsupported value type in duckdb foreign options for key \"%s\"", key_str),
			                errhint("Only string, numeric, boolean, null, array and object values are supported.")));
		}
	}
}

} // namespace

namespace pgduckdb {

const char *
ForeignTableServerName() {
	return DUCKDB_FOREIGN_SERVER_NAME;
}

bool
pgduckdb_is_foreign_relation(Oid relation_oid) {
	if (!OidIsValid(relation_oid) || get_rel_relkind(relation_oid) != RELKIND_FOREIGN_TABLE) {
		return false;
	}

	ForeignTable *foreign_table = GetForeignTable(relation_oid);
	ForeignServer *server = GetForeignServer(foreign_table->serverid);
	return strcmp(server->servername, DUCKDB_FOREIGN_SERVER_NAME) == 0;
}

bool
IsSupportedForeignTableReader(const char *reader) {
	return strcmp(reader, "read_parquet") == 0 || strcmp(reader, "read_csv") == 0 || strcmp(reader, "read_json") == 0;
}

const char *
ForeignTableReaderForFormat(const char *format) {
	if (format == nullptr || pg_strcasecmp(format, "parquet") == 0) {
		return "read_parquet";
	} else if (pg_strcasecmp(format, "csv") == 0) {
		return "read_csv";
	} else if (pg_strcasecmp(format, "json") == 0) {
		return "read_json";
	}
	return nullptr;
}

char *
BuildForeignTableFunctionCall(const char *reader, const char *location, void *options) {
	StringInfoData buf;
	initStringInfo(&buf);
	appendStringInfo(&buf, "%s(%s", reader, quote_literal_cstr(location));
	AppendDuckdbOptions(&buf, (Jsonb *)options);
	appendStringInfoChar(&buf, ')');
	return buf.data;
}

char *
ForeignTableFunctionCall(Oid relation_oid) {
	ForeignTable *foreign_table = GetForeignTable(relation_oid);
	const char *reader = nullptr;
	const char *location = nullptr;
	const char *format = nullptr;
	Jsonb *options = nullptr;

	foreach_node(DefElem, def, foreign_table->options) {
		const char *value = defGetString(def);
		if (strcmp(def->defname, "location") == 0) {
			location = value;
		} else if (strcmp(def->defname, "reader") == 0) {
			reader = value;
		} else if (strcmp(def->defname, "format") == 0) {
			format = value;
		} else if (strcmp(def->defname, "options") == 0) {
			const char *json_value = (*value == '\0') ? "{}" : value;
			options = DatumGetJsonbP(DirectFunctionCall1(jsonb_in, CStringGetDatum(json_value)));
		}
	}

	if (reader == nullptr) {
		reader = ForeignTableReaderForFormat(format);
	}

	/*
	 * The reader ends up in the query as is, so only use the ones we know. The
	 * FDW validator checks this already when the options are set.
	 */
	if (location == nullptr || reader == nullptr || !IsSupportedForeignTableReader(reader)) {
		ereport(ERROR, (errcode(ERRCODE_FDW_INVALID_OPTION_NAME),
		                errmsg("DuckDB foreign table \"%s\" does not have a valid location and reader",
		                       get_rel_name(relation_oid))));
	}

	return BuildForeignTableFunctionCall(reader, location, options);
}

} // namespace pgduckdb
