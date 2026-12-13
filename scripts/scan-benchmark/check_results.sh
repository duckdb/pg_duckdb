#!/bin/bash
# Usage: check_results.sh <build> <outfile>
# Runs queries whose results must be identical for every build, and writes their results to outfile.
set -eu
source "$(dirname "$0")/env.sh"
BUILD=$1 OUT=$2
DATA=${MICRO_DATA:?set MICRO_DATA to the data directory of the micro benchmark cluster}
PSQL="$PG_BIN/psql -X -q -A -t -h /tmp -p ${MICRO_PORT:-5499} -d bench"
"$PG_BIN/pg_ctl" -D "$DATA" -l "$DATA/../micro-pg.log" stop -m fast > /dev/null 2>&1 || true
install_build "$BUILD"
"$PG_BIN/pg_ctl" -D "$DATA" -l "$DATA/../micro-pg.log" -w start > /dev/null

QUERIES=(
	"SELECT count(*), sum(a), sum(b), max(c), min(c), max(d), min(d), sum(id) FROM safe_t"
	"SELECT count(*), sum(a), sum(b), max(c), max(d), count(j), max(j->>'k') FROM jsonb_t"
	"SELECT count(*), sum(a), max(c), count(arr), sum(arr[2]) FROM arr_t"
	"SELECT count(*), sum(a), sum(length(big)), max(md5(big)) FROM toast_t"
	"SELECT count(*) FROM safe_t"
	"SELECT count(*), sum(a) FROM safe_t WHERE a < 10"
	"SELECT count(*) FROM (SELECT id FROM safe_t LIMIT 12345) s"
	"SELECT id, a, c, d FROM safe_t WHERE id % 1000003 = 0 ORDER BY id"
)
: > "$OUT"
for cfg in "8 8" "8 1" "0 1" "2 2"; do
	set -- $cfg
	for q in "${QUERIES[@]}"; do
		echo "== w$1 t$2: $q" >> "$OUT"
		$PSQL -c "SET duckdb.force_execution = true; SET duckdb.max_workers_per_postgres_scan = $1; SET duckdb.threads_for_postgres_scan = $2;" -c "$q" >> "$OUT" 2>&1
	done
done
"$PG_BIN/pg_ctl" -D "$DATA" -l "$DATA/../micro-pg.log" stop -m fast > /dev/null
