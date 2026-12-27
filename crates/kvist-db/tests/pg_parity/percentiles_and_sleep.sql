-- exact
-- Ordered-set aggregates, aggregates of bits, and `pg_sleep`.
select percentile_cont(0.5) within group (order by x) from (values (1),(2),(4),(8)) t(x)
select percentile_cont(0.5) within group (order by x desc), percentile_disc(0.5) within group (order by x), percentile_disc(0.5) within group (order by x desc) from (values (1),(2),(4),(8),(null)) t(x)
select percentile_cont(array[0,0.25,1,null]) within group (order by x), percentile_disc(array[0,0.25,1,null]) within group (order by x) from (values (1),(2),(4),(8)) t(x)
select pg_typeof(percentile_cont(0.5) within group (order by x))::text, pg_typeof(percentile_disc(0.5) within group (order by x))::text, pg_typeof(percentile_cont(array[0.5]) within group (order by x))::text, pg_typeof(percentile_disc(array[0.5]) within group (order by x))::text from (values (1)) t(x)
select percentile_cont(0.5) within group (order by x), pg_typeof(percentile_cont(0.5) within group (order by x))::text from (values (interval '1 day'),(interval '4 days')) t(x)
select percentile_disc(0.5) within group (order by x) from (values ('a'),('b'),('c')) t(x)
select percentile_cont(0.5) within group (order by x) from (values ('a'),('b'),('c')) t(x)
select percentile_cont(0.5) within group (order by x) from (values (1.5),(2.5::numeric)) t(x)
select percentile_cont(1.5) within group (order by x) from (values (1),(2)) t(x)
select percentile_cont(-0.5) within group (order by x) from (values (1),(2)) t(x) where false
select percentile_cont(null) within group (order by x) from (values (1),(2)) t(x)
select percentile_cont(0.5) within group (order by x) from (values (1),(2)) t(x) where false
select percentile_cont(0.5) within group (order by x) filter (where x > 1) from (values (1),(2),(4)) t(x)
select percentile_cont(0.5) from (values (1),(2)) t(x)
select percentile_cont(0.5, x) from (values (1),(2)) t(x)
select percentile_cont(0.5, x) within group (order by x) from (values (1),(2)) t(x)
select percentile_cont(0.5) within group (order by x, x) from (values (1),(2)) t(x)
select percentile_cont(distinct 0.5) within group (order by x) from (values (1),(2)) t(x)
select percentile_cont(0.5 order by x) within group (order by x) from (values (1),(2)) t(x)
select percentile_cont(0.5) within group (order by x) over () from (values (1),(2)) t(x)
select percentile_cont(x) within group (order by x) from (values (1),(2)) t(x)
select percentile_cont(g) within group (order by x) from (values (0.5,1),(0.5,2),(1,4)) t(g,x) group by g order by g
select g, percentile_cont(0.5) within group (order by x), count(*) from (values (1,1),(1,2),(2,4)) t(g,x) group by g having percentile_cont(0.5) within group (order by x) > 1 order by percentile_cont(0.5) within group (order by x)
select percentile_cont(0.5) within group (order by x + 1), percentile_cont('0.5') within group (order by x) from (values (1),(2)) t(x)
select percentile_cont(0.5) within group (order by x) from (values (1),(2)) t(x) where percentile_cont(0.5) within group (order by x) > 1
select percentile_cont(1) within group (order by x) from (values (1),(2)) t(x)
select percentile_cont(0.3) within group (order by x) from (values (1::float8),(2),('infinity')) t(x)
select percentile_cont(0.5) within group (order by '3')
select percentile_disc(0.5) within group (order by '3')
select percentile_disc(0.5) within group (order by x) from (values (timestamp '2020-01-01')) t(x)
select percentile_cont(0.5) within group (order by x) from (values (timestamp '2020-01-01')) t(x)
select percentile_disc(0) within group (order by x), percentile_disc(1) within group (order by x), percentile_disc(0.51) within group (order by x), percentile_disc(0.2) within group (order by x) from (values (1),(2)) t(x)
select percentile_disc(array[[0.1,0.9],[0.5,0.2]]) within group (order by x) from (values (1),(2)) t(x)
select within from (values (1)) t(within)
select * from pg_sleep(0.01)
select pg_sleep(0), pg_sleep(null)
select pg_sleep(-1), pg_sleep('0'), pg_sleep(0.01::numeric), pg_sleep(0::float4)
select pg_sleep('x'::text)
select 1 from (select pg_sleep(0.01)) t
select x, pg_sleep(0) is null from generate_series(1,2) x
select 'a'::name ~~ 'a', bit_or(x) from generate_series(1,5) x
select bit_and(x::int2), pg_typeof(bit_xor(x::int8))::text, bit_or(distinct x), bit_or(x) filter (where x < 3) from generate_series(1,5) x
select x % 2, bit_or(x), bit_xor(x) from generate_series(1,5) x group by 1 order by 1
select bit_or(x order by x) from generate_series(1,5) x
select bit_or(1.5)
select bit_or('a'::text)
set statement_timeout = '50ms'
select pg_sleep(5)
set statement_timeout = 0
create view pv as select percentile_cont(0.5) within group (order by x desc nulls last) filter (where x > 1) as p from generate_series(1,5) x
select * from pv
select percentile_cont(0.5) within group (order by x) from (select 1 x) t having percentile_disc(0.1) within group (order by x) = 1
select y, percentile_cont(y) within group (order by x) from (values (1,1),(2,0)) t(x,y) group by y order by 1
select percentile_cont(0.00000012345678) within group (order by 1), percentile_disc(1.123456789) within group (order by 1)
select percentile_disc('{0.5,0.1}') within group (order by x) from generate_series(1,5) x
select percentile_cont('{0.5,0.1}'::float8[]) within group (order by x) from generate_series(1,5) x
select percentile_disc(0.5) within group (order by x) from (values (true),(false)) t(x)
select percentile_cont(0.5) within group (order by x - y) from (values (timestamp '2020-01-01', timestamp '2019-01-01'),('2021-01-01','2020-12-01')) t(x,y)
