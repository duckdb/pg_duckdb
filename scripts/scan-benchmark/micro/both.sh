#!/bin/bash
# Usage: both.sh [outfile]
# Runs run.sh for the builds listed in BUILDS (see env.sh), alternating between them per round so that drift on
# the machine affects all equally. Expects the cluster in MICRO_DATA to be set up with setup.sql. Extra env vars
# (RUNS, CONFIGS, ORDER) are passed on to run.sh.
set -u
source "$(dirname "$0")/../env.sh"
DATA=${MICRO_DATA:?set MICRO_DATA to the data directory of the micro benchmark cluster}
OUT=${1:-$BENCH_DIR/micro/results.tsv}
: > "$OUT"
for round in 1 2; do
	for v in $BUILDS; do
		"$PG_BIN/pg_ctl" -D "$DATA" -l "$DATA/../micro-pg.log" stop -m fast > /dev/null 2>&1 || true
		install_build "$v"
		# PG_TASKSET (e.g. "taskset -c 0-7") pins the server and all its processes and threads to some CPUs
		${PG_TASKSET:-} "$PG_BIN/pg_ctl" -D "$DATA" -l "$DATA/../micro-pg.log" -w start > /dev/null || exit 1
		RUNS=${RUNS:-3} bash "$BENCH_DIR/micro/run.sh" "$v" "$OUT"
	done
done
"$PG_BIN/pg_ctl" -D "$DATA" -l "$DATA/../micro-pg.log" stop -m fast > /dev/null 2>&1
echo BENCH_DONE
