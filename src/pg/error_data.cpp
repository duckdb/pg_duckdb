#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"

#include "pgduckdb/pg/error_data.hpp"

extern "C" {
#include "postgres.h"
}

namespace pgduckdb::pg {

/*
 * The keys of the DuckDB exception info that hold the fields of a Postgres error. DuckDB keeps this info when it
 * passes the error on, e.g. from a DuckDB thread to the result of the query.
 */
static const char *const SQLSTATE_INFO_KEY = "pg_sqlstate";
static const char *const DETAIL_INFO_KEY = "pg_detail";
static const char *const HINT_INFO_KEY = "pg_hint";

void
ThrowAsDuckdbException(const char *source_name, ErrorData *error_data) {
	duckdb::unordered_map<duckdb::string, duckdb::string> extra_info;
	extra_info[SQLSTATE_INFO_KEY] = unpack_sql_state(error_data->sqlerrcode);
	if (error_data->detail) {
		extra_info[DETAIL_INFO_KEY] = error_data->detail;
	}
	if (error_data->hint) {
		extra_info[HINT_INFO_KEY] = error_data->hint;
	}
	auto message = duckdb::StringUtil::Format("(PGDuckDB/%s) %s", source_name, error_data->message);
	throw duckdb::Exception(extra_info, duckdb::ExceptionType::EXECUTOR, message);
}

static const char *
CopyInfo(const duckdb::unordered_map<duckdb::string, duckdb::string> &extra_info, const char *key) {
	auto entry = extra_info.find(key);
	if (entry == extra_info.end()) {
		return nullptr;
	}
	return pstrdup(entry->second.c_str());
}

ErrorFields
GetErrorFields(const duckdb::ErrorData &error) {
	ErrorFields fields = {0, nullptr, nullptr};
	auto &extra_info = error.ExtraInfo();
	auto entry = extra_info.find(SQLSTATE_INFO_KEY);
	if (entry == extra_info.end() || entry->second.size() != 5) {
		return fields;
	}
	auto &sqlstate = entry->second;
	fields.sqlerrcode = MAKE_SQLSTATE(sqlstate[0], sqlstate[1], sqlstate[2], sqlstate[3], sqlstate[4]);
	fields.detail = CopyInfo(extra_info, DETAIL_INFO_KEY);
	fields.hint = CopyInfo(extra_info, HINT_INFO_KEY);
	return fields;
}

int
AddErrorFields(const ErrorFields &fields) {
	if (fields.sqlerrcode == 0) {
		return 0;
	}
	errcode(fields.sqlerrcode);
	if (fields.detail) {
		errdetail_internal("%s", fields.detail);
	}
	if (fields.hint) {
		// errhint_internal only exists since Postgres 18. The texts are already translated
		errhint("%s", fields.hint);
	}
	return 0;
}

} // namespace pgduckdb::pg
