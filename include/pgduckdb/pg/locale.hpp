#include "pgduckdb/pg/declarations.hpp"

namespace pgduckdb::pg {
bool IsCLocale(Oid collation_id);
bool IsByteOrderedColumn(Form_pg_attribute att);
}
