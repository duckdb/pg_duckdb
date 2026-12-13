#pragma once

extern "C" {
#include "postgres.h"
}

namespace pgduckdb {

Datum DetoastPostgresDatum(struct varlena *value, bool *should_free);

/*
 * Reads a value that is stored out of line in a TOAST table (VARATT_IS_EXTERNAL_ONDISK). This runs Postgres code.
 * The result is allocated with duckdb_malloc and can still be compressed, see DetoastFetchedDatum.
 */
struct varlena *ToastFetchDatum(struct varlena *attr);

/*
 * Like DetoastPostgresDatum, for a value that ToastFetchDatum returned, which it takes ownership of. This doesn't
 * run Postgres code.
 */
Datum DetoastFetchedDatum(struct varlena *fetched, bool *should_free);

} // namespace pgduckdb
