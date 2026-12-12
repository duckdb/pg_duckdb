#include "pgduckdb/pgduckdb_foreign_tables.hpp"

extern "C" {
#include "postgres.h"

#include "catalog/pg_class.h"
#include "commands/defrem.h"
#include "foreign/foreign.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "utils/builtins.h"
#include "utils/fmgrprotos.h"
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

/*
 * Appends a string as a DuckDB string constant. Other than the constants that
 * quote_literal_cstr creates, these never need the E'' syntax, because a
 * backslash has no special meaning in them.
 */
void
AppendStringConstant(StringInfo buf, const char *value) {
	appendStringInfoChar(buf, '\'');
	for (const char *c = value; *c != '\0'; c++) {
		if (*c == '\'') {
			appendStringInfoChar(buf, '\'');
		}
		appendStringInfoChar(buf, *c);
	}
	appendStringInfoChar(buf, '\'');
}

/*
 * The "options" of a foreign table are a JSON object with the named
 * parameters of the DuckDB table function that reads it. The functions below
 * turn that JSON text into DuckDB syntax, for example
 *
 *   {"header": true, "names": ["a", "b"], "types": {"a": "INTEGER"}}
 *
 * becomes
 *
 *   , "header" = true, "names" = ['a', 'b'], "types" = {'a': 'INTEGER'}
 *
 * They walk over the text instead of using jsonb, because jsonb does not keep
 * the order of the keys of an object. That order matters for a DuckDB struct,
 * e.g. for the "columns" parameter of read_csv. The text is checked with
 * json_in before, so the errors for malformed JSON below are not expected to
 * be reached. What ends up in the query does not depend on that: it's only
 * string constants, numbers, the keywords true, false and NULL, and names
 * that are checked to be plain identifiers.
 */
void
SkipJsonWhitespace(const char *&pos) {
	while (*pos == ' ' || *pos == '\t' || *pos == '\n' || *pos == '\r') {
		pos++;
	}
}

void
ExpectJsonChar(const char *&pos, char expected) {
	SkipJsonWhitespace(pos);
	if (*pos != expected) {
		elog(ERROR, "malformed JSON in the options of a DuckDB foreign table");
	}
	pos++;
}

/* Returns the value of the JSON string that starts at pos, and moves pos past it. */
char *
TakeJsonString(const char *&pos) {
	SkipJsonWhitespace(pos);
	const char *start = pos;
	ExpectJsonChar(pos, '"');
	while (*pos != '"') {
		if (*pos == '\\') {
			pos++;
		}
		if (*pos == '\0') {
			elog(ERROR, "malformed JSON in the options of a DuckDB foreign table");
		}
		pos++;
	}
	pos++;

	/* Leave resolving the escape sequences of the string to Postgres */
	char *array = psprintf("[%.*s]", (int)(pos - start), start);
	Datum json = DirectFunctionCall1(json_in, CStringGetDatum(array));
	return TextDatumGetCString(DirectFunctionCall2(json_array_element_text, json, Int32GetDatum(0)));
}

/* Appends the JSON value that starts at pos as a DuckDB value, and moves pos past it. */
void
AppendJsonValue(StringInfo buf, const char *&pos) {
	check_stack_depth();
	SkipJsonWhitespace(pos);

	if (*pos == '"') {
		AppendStringConstant(buf, TakeJsonString(pos));
	} else if (*pos == '[' || *pos == '{') {
		/* An array becomes a list, an object becomes a struct */
		bool is_object = *pos == '{';
		char end = is_object ? '}' : ']';
		appendStringInfoChar(buf, *pos++);
		SkipJsonWhitespace(pos);
		for (bool first = true; *pos != end; first = false) {
			if (!first) {
				ExpectJsonChar(pos, ',');
				appendStringInfoString(buf, ", ");
			}
			if (is_object) {
				AppendStringConstant(buf, TakeJsonString(pos));
				ExpectJsonChar(pos, ':');
				appendStringInfoString(buf, ": ");
			}
			AppendJsonValue(buf, pos);
			SkipJsonWhitespace(pos);
		}
		appendStringInfoChar(buf, *pos++);
	} else if (strncmp(pos, "true", 4) == 0) {
		appendStringInfoString(buf, "true");
		pos += 4;
	} else if (strncmp(pos, "false", 5) == 0) {
		appendStringInfoString(buf, "false");
		pos += 5;
	} else if (strncmp(pos, "null", 4) == 0) {
		appendStringInfoString(buf, "NULL");
		pos += 4;
	} else {
		/* A number, which has the same syntax in JSON and in DuckDB */
		const char *start = pos;
		while ((*pos >= '0' && *pos <= '9') || *pos == '-' || *pos == '+' || *pos == '.' || *pos == 'e' ||
		       *pos == 'E') {
			pos++;
		}
		if (pos == start) {
			elog(ERROR, "malformed JSON in the options of a DuckDB foreign table");
		}
		appendBinaryStringInfo(buf, start, pos - start);
	}
}

/*
 * The name of a parameter is not a value, so it cannot be passed as a
 * constant. Only plain identifiers are accepted, which covers the parameters
 * of all DuckDB table functions, and they are quoted on top of that.
 */
bool
IsValidReaderOptionName(const char *name) {
	if (*name == '\0') {
		return false;
	}

	for (const char *c = name; *c != '\0'; c++) {
		bool is_letter = (*c >= 'a' && *c <= 'z') || (*c >= 'A' && *c <= 'Z') || *c == '_';
		bool is_digit = *c >= '0' && *c <= '9';
		if (!is_letter && !(is_digit && c != name)) {
			return false;
		}
	}
	return true;
}

/* Appends the "options" of a foreign table as named parameters of a DuckDB table function. */
void
AppendReaderOptions(StringInfo buf, const char *options) {
	if (options == nullptr) {
		return;
	}

	const char *pos = options;
	SkipJsonWhitespace(pos);
	if (*pos == '\0') {
		/* An empty string is the same as no options */
		return;
	}

	/* Postgres reports the syntax errors */
	DirectFunctionCall1(json_in, CStringGetDatum(options));

	if (*pos != '{') {
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
		                errmsg("Option 'options' of a duckdb foreign table must be a JSON object")));
	}
	pos++;

	SkipJsonWhitespace(pos);
	for (bool first = true; *pos != '}'; first = false) {
		if (!first) {
			ExpectJsonChar(pos, ',');
		}

		char *name = TakeJsonString(pos);
		if (!IsValidReaderOptionName(name)) {
			ereport(ERROR,
			        (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
			         errmsg("Invalid name \"%s\" in option 'options' of a duckdb foreign table", name),
			         errhint("The names are parameters of the DuckDB function that reads the table, they can only "
			                 "contain letters, digits and underscores.")));
		}
		ExpectJsonChar(pos, ':');

		appendStringInfo(buf, ", \"%s\" = ", name);
		AppendJsonValue(buf, pos);
		SkipJsonWhitespace(pos);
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

void
ValidateForeignTableReaderOptions(const char *options) {
	StringInfoData buf;
	initStringInfo(&buf);
	AppendReaderOptions(&buf, options);
	pfree(buf.data);
}

char *
BuildForeignTableFunctionCall(const char *reader, const char *location, const char *options) {
	StringInfoData buf;
	initStringInfo(&buf);
	appendStringInfo(&buf, "%s(", reader);
	AppendStringConstant(&buf, location);
	AppendReaderOptions(&buf, options);
	appendStringInfoChar(&buf, ')');
	return buf.data;
}

char *
ForeignTableFunctionCall(Oid relation_oid) {
	ForeignTable *foreign_table = GetForeignTable(relation_oid);
	const char *reader = nullptr;
	const char *location = nullptr;
	const char *format = nullptr;
	const char *options = nullptr;

	foreach_node(DefElem, def, foreign_table->options) {
		const char *value = defGetString(def);
		if (strcmp(def->defname, "location") == 0) {
			location = value;
		} else if (strcmp(def->defname, "reader") == 0) {
			reader = value;
		} else if (strcmp(def->defname, "format") == 0) {
			format = value;
		} else if (strcmp(def->defname, "options") == 0) {
			options = value;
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
