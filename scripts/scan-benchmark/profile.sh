#!/bin/bash
# Usage: profile.sh <build> <config like w8t8> <query name from micro/run.sh> [repeats]
# Records a perf profile of the micro benchmark cluster (backend with its DuckDB threads, and the Postgres parallel
# workers) while running a query, and writes profiles/<build>-<config>-<query>.data. Needs
# kernel.perf_event_paranoid <= 1.
set -eu
source "$(dirname "$0")/env.sh"
BUILD=$1 CFG=$2 QUERY=$3 REPEATS=${4:-5}
DATA=${MICRO_DATA:?set MICRO_DATA to the data directory of the micro benchmark cluster}
PORT=${MICRO_PORT:-5499}
OUT=$BENCH_DIR/profiles/$BUILD-$CFG-$QUERY.data
mkdir -p "$BENCH_DIR/profiles"

"$PG_BIN/pg_ctl" -D "$DATA" -l "$DATA/../micro-pg.log" stop -m fast > /dev/null 2>&1 || true
install_build "$BUILD"
"$PG_BIN/pg_ctl" -D "$DATA" -l "$DATA/../micro-pg.log" -w start > /dev/null

Q=$(grep "^Q\[$QUERY\]=" "$BENCH_DIR/micro/run.sh" | sed 's/^[^"]*"//; s/"$//')
w=${CFG#w}; w=${w%t*}; t=${CFG#*t}
SETTINGS="SET duckdb.force_execution = true; SET duckdb.max_workers_per_postgres_scan = $w; SET duckdb.threads_for_postgres_scan = $t;"
PSQL="$PG_BIN/psql -X -q -h /tmp -p $PORT -d bench"
# Warm up, so DuckDB is initialized and the table is in shared_buffers
$PSQL -c "$SETTINGS" -c "$Q" > /dev/null

POSTMASTER=$(head -1 "$DATA/postmaster.pid")
perf record -F 2000 -g --call-graph dwarf,16384 -p "$POSTMASTER" -o "$OUT" 2> /dev/null &
PERF=$!
sleep 1
for i in $(seq "$REPEATS"); do
	$PSQL -c "$SETTINGS" -c '\timing on' -c "$Q" | grep '^Time:'
done
kill -INT $PERF
wait $PERF || true
"$PG_BIN/pg_ctl" -D "$DATA" -l "$DATA/../micro-pg.log" stop -m fast > /dev/null
echo "$OUT"
