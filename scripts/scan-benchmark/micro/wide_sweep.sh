#!/bin/bash
# Usage: wide_sweep.sh <outfile>
# Runs queries on the tables of setup_wide.sql, which do cheap work on narrow columns of wide rows, with different
# values of duckdb.max_worker_batch_size against the running micro benchmark cluster.
# Output: size<TAB>config<TAB>query<TAB>ms
set -u
source "$(dirname "$0")/../env.sh"
OUT=$1
PSQL="$PG_BIN/psql -X -q -h /tmp -p ${MICRO_PORT:-5499} -d bench"
RUNS=${RUNS:-3}
COPY_DIR=${COPY_DIR:-$(mktemp -d)}

declare -A Q
# count(payload) makes DuckDB read the wide column, but does as little as possible with it. (octet_length(payload)
# would make pg_duckdb fall back to Postgres execution, because DuckDB has no octet_length for VARCHAR.)
Q[agg]="SELECT k, count(*), count(payload) FROM wide_t GROUP BY k ORDER BY k LIMIT 1"
Q[join]="SELECT count(*), count(w.payload), max(s.name) FROM wide_t w JOIN keys_t s ON w.k = s.k"
Q[copy]="COPY (SELECT * FROM wide_t) TO '$COPY_DIR/wide_t.parquet' (FORMAT parquet)"
Q[cols_copy]="COPY (SELECT * FROM widecols_t) TO '$COPY_DIR/widecols_t.parquet' (FORMAT parquet)"
# Queries whose work on the narrow columns is large compared to reading the wide column
Q[window]="SELECT k, max(rn), count(payload) FROM (SELECT k, payload, row_number() OVER (PARTITION BY k ORDER BY id) AS rn FROM wide_t) s GROUP BY k ORDER BY k LIMIT 1"
Q[multi]="SELECT s.name, count(*), sum(CASE WHEN w.id % 7 = 0 THEN 1 ELSE 0 END), avg(w.id * 1.5 + w.k), count(DISTINCT w.k % 37), count(w.payload) FROM wide_t w JOIN keys_t s ON w.k = s.k JOIN keys_t s2 ON (w.k + 1) % 1000 = s2.k WHERE w.id % 3 <> 0 AND s.name LIKE 'key %' GROUP BY s.name ORDER BY 2 DESC, 1 LIMIT 1"
Q[topn]="SELECT id, left(payload, 8) FROM wide_t ORDER BY k, id DESC LIMIT 3"
Q[heavy]="SELECT count(*), sum((w.id * g.x) % 97), sum(w.k * g.x % 13), count(w.payload) FROM wide_t w CROSS JOIN generate_series(1, 200) g(x)"
Q[cols_agg]="SELECT k, count(*), max(c1), max(c20), max(c40) FROM widecols_t GROUP BY k ORDER BY k LIMIT 1"

: > "$OUT"
for cfg in "8 8" "2 2"; do
	set -- $cfg
	for size in ${SIZES:-8MB 32MB 64MB 256MB}; do
		for q in ${ORDER:-agg join copy cols_copy cols_agg}; do
			for i in $(seq 0 "$RUNS"); do
				t=$($PSQL -c "SET duckdb.force_execution = true; SET duckdb.max_workers_per_postgres_scan = $1; SET duckdb.threads_for_postgres_scan = $2; SET duckdb.max_worker_batch_size = '$size';" \
					-c '\timing on' -c "${Q[$q]}" 2>&1 | grep -E '^Time:|ERROR' | tail -1)
				ms=$(echo "$t" | awk '/^Time:/ {print $2}')
				# The first run only warms up caches
				if [ "$i" -gt 0 ]; then
					printf '%s\tw%st%s\t%s\t%s\n' "$size" "$1" "$2" "$q" "${ms:-ERR}" >> "$OUT"
				fi
				[ -z "$ms" ] && echo "$t" >&2
			done
			echo "w$1t$2 $size $q done" >&2
		done
	done
done
rm -f "$COPY_DIR/wide_t.parquet" "$COPY_DIR/widecols_t.parquet"
