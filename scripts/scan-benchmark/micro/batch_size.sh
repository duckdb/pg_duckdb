#!/bin/bash
# Usage: batch_size.sh <outfile>
# Runs wide-row queries with different values of duckdb.max_worker_batch_size against the running micro benchmark
# cluster, and records the time and the peak memory use of the machine during each query (the drop of MemAvailable,
# sampled every 10ms, so it includes the workers and the leader).
# Output: size<TAB>config<TAB>query<TAB>ms<TAB>peak_mb
set -u
source "$(dirname "$0")/../env.sh"
OUT=$1
PSQL="$PG_BIN/psql -X -q -h /tmp -p ${MICRO_PORT:-5499} -d bench"
RUNS=${RUNS:-3}

declare -A Q
Q[json80k]="SELECT count(*), sum(length(j::varchar)) FROM widejson_t"
Q[text4k]="SELECT count(*), sum(a), sum(length(big)) FROM toast_t"
Q[text1m]="SELECT count(*), sum(length(big)) FROM big_t"

mem_available_kb() {
	awk '/MemAvailable/ {print $2}' /proc/meminfo
}

: > "$OUT"
for cfg in "8 8" "2 2"; do
	set -- $cfg
	for size in ${SIZES:-8MB 32MB 64MB 128MB 256MB}; do
		for q in ${ORDER:-json80k text4k text1m}; do
			for i in $(seq 0 "$RUNS"); do
				base=$(mem_available_kb)
				min_file=$(mktemp)
				(
					min=$base
					while true; do
						cur=$(mem_available_kb)
						[ "$cur" -lt "$min" ] && min=$cur && echo "$min" > "$min_file"
						sleep 0.01
					done
				) &
				sampler=$!
				t=$($PSQL -c "SET duckdb.force_execution = true; SET duckdb.max_workers_per_postgres_scan = $1; SET duckdb.threads_for_postgres_scan = $2; SET duckdb.max_worker_batch_size = '$size';" \
					-c '\timing on' -c "${Q[$q]}" 2>&1 | grep -E '^Time:|ERROR' | tail -1)
				kill $sampler 2>/dev/null
				wait $sampler 2>/dev/null
				min=$(cat "$min_file" 2>/dev/null || echo "$base")
				rm -f "$min_file"
				ms=$(echo "$t" | awk '/^Time:/ {print $2}')
				# The first run only warms up caches
				if [ "$i" -gt 0 ]; then
					printf '%s\tw%st%s\t%s\t%s\t%s\n' "$size" "$1" "$2" "$q" "${ms:-ERR}" $(((base - min) / 1024)) >> "$OUT"
				fi
			done
			echo "w$1t$2 $size $q done" >&2
		done
	done
done
