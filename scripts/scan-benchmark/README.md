# Postgres scan benchmark

Scripts to measure how fast pg_duckdb scans Postgres tables, mostly with Postgres parallel workers, and to compare two
pg_duckdb builds. They were written for the change that sends DataChunks from the parallel workers in batches. The
results in this directory compare that change (`head`) with the `main` it is based on.

## Setup of the results

- PostgreSQL 19 (`REL_19_STABLE`), meson `--buildtype=release -Dcassert=false`.
- pg_duckdb built with the default `make` (DuckDB release build, `clang++-23 -O3`). Both builds use the same
  `libduckdb.so`.
- AMD EPYC 9R14, 32 vCPUs, 61 GB RAM. Cluster on NVMe with `shared_buffers = 12GB`, so all tables are in memory.
- Every query runs with `duckdb.force_execution = true`.
- Configs: `wNtM` = `duckdb.max_workers_per_postgres_scan = N`, `duckdb.threads_for_postgres_scan = M`. `w2t2` is the
  default, `w0t1` scans without parallel workers.

## main vs. head

Tables from `micro/setup.sql`:

| table | rows | columns | size |
|---|---:|---|---:|
| `safe_t` | 10M | bigint, int, float8, text (md5), timestamptz | 965 MB |
| `jsonb_t` | 5M | same + one `jsonb` | 953 MB |
| `arr_t` | 5M | same + one `int[]` | 674 MB |
| `toast_t` | 300k | bigint, int, 4 KB `text` with `STORAGE EXTERNAL` | 1600 MB |

The queries (`micro/run.sh`) aggregate over all columns, so the cost is the scan, not the result. `micro/both.sh`
alternates between the builds for 2 rounds of 3 runs, after a warm-up run, so that drift of the machine affects both
equally. Medians in ms, from `micro/results.tsv` (`python3 summarize.py` prints them with their ranges):

| config | query | main | head | speedup |
|---|---|---:|---:|---:|
| w0t1 | safe | 1517 | 1534 | 0.99x |
| w0t1 | jsonb | 2707 | 2656 | 1.0x |
| w0t1 | arr | 1447 | 1432 | 1.0x |
| w0t1 | toast | 1176 | 1188 | 0.99x |
| w2t2 | safe | 1392 | 962 | 1.4x |
| w2t2 | jsonb | 2923 | 1505 | 1.9x |
| w2t2 | arr | 1493 | 997 | 1.5x |
| w2t2 | toast | 1457 | 1248 | 1.2x |
| w8t1 | safe | 1243 | 293 | 4.2x |
| w8t1 | jsonb | 2498 | 417 | 6.0x |
| w8t1 | arr | 1218 | 397 | 3.1x |
| w8t1 | toast | 1163 | 528 | 2.2x |
| w8t8 | safe | 1263 | 306 | 4.1x |
| w8t8 | jsonb | 3172 | 438 | 7.2x |
| w8t8 | arr | 1788 | 292 | 6.1x |
| w8t8 | toast | 1693 | 499 | 3.4x |
| w16t16 | safe | 1374 | 355 | 3.9x |
| w16t16 | jsonb | 4367 | 333 | 13x |
| w16t16 | arr | 2775 | 248 | 11x |
| w16t16 | toast | 1726 | 447 | 3.9x |

## Batch size

`micro/wide_sweep.sh` and `micro/batch_size.sh` run queries on tables with wide rows (`micro/setup_wide.sql`,
`micro/setup_batch_size.sql` and `toast_t`) with different values of `duckdb.max_worker_batch_size`, on `head`.
`batch_size.sh` also records the peak memory use of the machine. Results: `micro/wide_sweep.tsv` and
`micro/batch_size.tsv`.

Median ms per cap, on tables of 32KB rows (`wide_t`, the queries do little with the wide column) and ~10KB rows
(`widecols_t`):

| query | config | 1MB | 2MB | 4MB | 8MB | 16MB | 64MB |
|---|---|---:|---:|---:|---:|---:|---:|
| agg | w8t8 | 2108 | 2751 | 2820 | 3001 | 3161 | 5444 |
| join | w8t8 | 2737 | 2741 | 2814 | 2987 | 3193 | 5487 |
| window | w8t8 | 2454 | 3134 | 3165 | 3435 | 3604 | 5798 |
| copy | w8t8 | 7356 | 7431 | 7451 | 7643 | 7931 | 10309 |
| cols_copy | w8t8 | 2109 | 2103 | 2151 | 2227 | 2369 | 2420 |
| agg | w2t2 | 2702 | 2740 | 2734 | 3012 | 3208 | 5521 |
| multi | w2t2 | 2648 | 2451 | 2532 | 2995 | 3164 | 5502 |
| window | w2t2 | 3059 | 3118 | 3055 | 3417 | 3610 | 5692 |

4MB was 4-15% faster than 8MB on all but one of these queries, and above 16MB scans got much slower. `cols_agg` only
reads narrow columns of `widecols_t`, so it doesn't depend on the cap at all.

Median ms and peak memory of the machine in MB per cap, for rows of ~80KB of `jsonb` (`json80k`), 1MB of text
(`text1m`) and 4KB of text (`text4k`):

| query | config | 1MB | 2MB | 4MB | 8MB | 16MB | 64MB |
|---|---|---:|---:|---:|---:|---:|---:|
| json80k | w8t8 | 2785 (26) | 2783 (59) | 2888 (93) | 2807 (207) | 3148 (298) | 4724 (277) |
| json80k | w2t2 | 2646 (16) | 2867 (30) | 2777 (60) | 2861 (84) | 2893 (147) | 4364 (670) |
| text1m | w8t8 | 1840 (40) | 2041 (58) | 1598 (147) | 1749 (253) | 2381 (325) | 3803 (246) |
| text1m | w2t2 | 1639 (18) | 1436 (24) | 2104 (41) | 1931 (91) | 2304 (202) | 4491 (495) |
| text4k | w8t8 | 658 (69) | 585 (96) | 553 (205) | 605 (249) | 589 (42) | 582 (437) |
| text4k | w2t2 | 1164 (27) | 1204 (44) | 1365 (72) | 1462 (136) | 1433 (134) | 1429 (80) |

These are noisier: the memory is sampled every 10ms, and the 3 runs of a cap differed by up to 33%. Caps of
up to 8MB are about equally fast for these rows, and smaller caps use less memory.

## Other scripts

- `check_results.sh` runs queries whose results must be the same for every build, to compare builds.
- `profile.sh` records a `perf` profile of a query of `micro/run.sh`.

## Reproducing

```sh
# Build both versions of pg_duckdb and copy their pg_duckdb.so to builds/pg_duckdb_main.so and builds/pg_duckdb_head.so.
# PG_BIN must be the bin directory of the Postgres they were built for.
export PG_BIN=/path/to/postgres/bin MICRO_DATA=/path/to/datadir

# A cluster with pg_duckdb in shared_preload_libraries, listening on /tmp, port 5499
psql -h /tmp -p 5499 -c 'CREATE DATABASE bench'
psql -h /tmp -p 5499 -d bench -f micro/setup.sql -f micro/setup_wide.sql -f micro/setup_batch_size.sql

ORDER="safe jsonb arr toast" CONFIGS="w0t1 w2t2 w8t1 w8t8 w16t16" micro/both.sh micro/results.tsv
python3 summarize.py

# Batch size sweeps, against the running cluster with the build to test installed
SIZES="1MB 2MB 4MB 8MB 16MB 64MB" ORDER="agg join copy cols_copy cols_agg window multi topn heavy" \
	micro/wide_sweep.sh micro/wide_sweep.tsv
SIZES="1MB 2MB 4MB 8MB 16MB 64MB" micro/batch_size.sh micro/batch_size.tsv
```
