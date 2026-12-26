# Settings shared by all benchmark scripts. Override any of them through the environment.
BENCH_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
PG_BIN=${PG_BIN:-$(pg_config --bindir)}
PG_LIBDIR=${PG_LIBDIR:-$("$PG_BIN/pg_config" --pkglibdir)}
# The pg_duckdb builds to compare, as builds/pg_duckdb_<name>.so. Build each one yourself and copy its pg_duckdb.so
# there, e.g. builds/pg_duckdb_main.so and builds/pg_duckdb_head.so. The first build is the baseline in summarize.py.
BUILDS=${BUILDS:-main head}

# Swaps in the pg_duckdb build named $1. All servers using PG_LIBDIR must be stopped: running backends have the
# library mmapped, and overwriting it in place crashes them, so it is replaced with a new file instead.
install_build() {
	local so=$BENCH_DIR/builds/pg_duckdb_$1.so
	cp "$so" "$PG_LIBDIR/pg_duckdb.so.tmp" && mv "$PG_LIBDIR/pg_duckdb.so.tmp" "$PG_LIBDIR/pg_duckdb.so"
}
