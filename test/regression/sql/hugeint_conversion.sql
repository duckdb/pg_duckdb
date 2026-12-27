create table hugeint_sum(a int);
insert into hugeint_sum select g from generate_series(1,100) g;
select pg_typeof(sum(a)) from hugeint_sum;
select sum(a) result from hugeint_sum;

drop table hugeint_sum;

-- the minimum hugeint cannot be negated as a signed value, the conversion must not overflow
select * from duckdb.query($$ select '-170141183460469231731687303715884105728'::hugeint as result $$);
select * from duckdb.query($$ select '-170141183460469231731687303715884105727'::hugeint as result $$);
select * from duckdb.query($$ select '170141183460469231731687303715884105727'::hugeint as result $$);
select * from duckdb.query($$ select '-170141183460469231731687303715884105.28'::decimal(38,2) as result $$);
select * from duckdb.query($$ select '-3276.8'::decimal(5,1) as result $$);
select * from duckdb.query($$ select '-9223372036854775808'::bigint as result $$);

-- the same value in an array, and stored in a Postgres table
select * from duckdb.query($$ select ['-170141183460469231731687303715884105728'::hugeint, NULL, -1, 170141183460469231731687303715884105727] as result $$);
create temp table hugeint_min as
select * from duckdb.query($$ select '-170141183460469231731687303715884105728'::hugeint as a $$);
set duckdb.force_execution = false;
select a from hugeint_min;
reset duckdb.force_execution;
drop table hugeint_min;

-- the maximum values of the unsigned types that are converted to numeric
select * from duckdb.query($$ select '340282366920938463463374607431768211455'::uhugeint as uhugeint, 18446744073709551615::ubigint as ubigint $$);
