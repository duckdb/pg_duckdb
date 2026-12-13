#!/bin/bash
# Usage: run.sh <label> <outfile>
# Runs every query/config combination against the currently installed pg_duckdb and appends
# "label<TAB>config<TAB>query<TAB>ms" lines (one per measured run) to outfile.
set -euo pipefail
source "$(dirname "$0")/../env.sh"
PSQL="$PG_BIN/psql -X -q -h /tmp -p ${MICRO_PORT:-5499} -d bench"
LABEL=$1
OUT=$2
RUNS=${RUNS:-5}

declare -A Q
Q[safe]="SELECT count(*), sum(a), sum(b), max(c), max(d) FROM safe_t"
Q[jsonb_safecols]="SELECT count(*), sum(a), sum(b), max(c), max(d) FROM jsonb_t"
Q[jsonb]="SELECT count(*), sum(a), sum(b), max(c), max(d), count(j) FROM jsonb_t"
Q[arr_safecols]="SELECT count(*), sum(a), sum(b), max(c), max(d) FROM arr_t"
Q[arr]="SELECT count(*), sum(a), sum(b), max(c), max(d), count(arr) FROM arr_t"
Q[toast]="SELECT count(*), sum(a), sum(length(big)) FROM toast_t"
Q[busy_duckdb_only]="SELECT sum(length(md5(i::text))) FROM generate_series(1, 10000000) t(i)"
Q[busy_combined]="SELECT (SELECT sum(a) FROM safe_t) + (SELECT sum(length(md5(i::text))) FROM generate_series(1, 10000000) t(i))"
ORDER=${ORDER:-"safe jsonb_safecols jsonb arr_safecols arr toast busy_duckdb_only busy_combined"}

run_config() {
	local cfg=$1 settings=$2
	for q in $ORDER; do
		for i in $(seq 0 "$RUNS"); do
			local t
			t=$($PSQL -c "SET duckdb.force_execution = true; $settings" -c '\timing on' -c "${Q[$q]}" \
				| grep '^Time:' | tail -1 | awk '{print $2}')
			# The first run only warms up caches
			if [ "$i" -gt 0 ]; then
				printf '%s\t%s\t%s\t%s\n' "$LABEL" "$cfg" "$q" "$t" >> "$OUT"
			fi
		done
		echo "$LABEL $cfg $q done" >&2
	done
}

if [ -n "${CONFIGS:-}" ]; then
	# e.g. CONFIGS="w4t4 w16t16": runs just these worker/thread combinations
	for cfg in $CONFIGS; do
		w=${cfg#w}; w=${w%t*}; t=${cfg#*t}
		run_config "$cfg" "SET duckdb.max_workers_per_postgres_scan = $w; SET duckdb.threads_for_postgres_scan = $t;"
	done
	exit 0
fi

run_config "w2t2" "SET duckdb.max_workers_per_postgres_scan = 2; SET duckdb.threads_for_postgres_scan = 2;"
run_config "w8t8" "SET duckdb.max_workers_per_postgres_scan = 8; SET duckdb.threads_for_postgres_scan = 8;"
ORDER="safe jsonb arr toast" run_config "w0t1" "SET duckdb.max_workers_per_postgres_scan = 0;"
