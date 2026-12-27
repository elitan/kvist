-- inet and cidr
create table nets(id int primary key, a inet, n cidr); create index nets_a on nets (a); create unique index nets_n on nets (n);
insert into nets values (1,'10.0.0.1','10.0.0.0/8'),(2,'10.0.0.1/8','10.0.0.0/16'),(3,'9.255.0.0','9.0.0.0/8'),(4,'::1','::/0'),(5,'fe80::1/64','fe80::/10'),(6,'10.0.0.0/24','10.0.0.0/24'),(7,null,null),(8,'::ffff:1.2.3.4','::ffff:1.2.3.0/120'),(9,'192.168.1.5/24','192.168.1.0/24')
select id, a, n from nets order by a, id
select id, n from nets order by n desc nulls last
select id from nets where a = '10.0.0.1'
select id from nets where a >= '10.0.0.0/8' and a < '11.0.0.0' order by id
select id, a::text, host(a), abbrev(n), masklen(a), family(a), netmask(a), hostmask(a), network(a), set_masklen(a, 8) from nets where id <> 7 order by id
insert into nets values (20, '1.2.3.4', '10.0.0.0/16')
select '10.0.0.1/8'::cidr
select '10.0.0.256'::inet
select '10.0.0.1/33'::inet
select '10.1'::cidr, '10'::cidr, '192.168.1'::cidr, '10.0.0.1/8'::inet::cidr, '10.0.0.0/8'::cidr::inet, '1.2.3.4/32'::inet, '1.2.3.4'::cidr, '2001:DB8:0:0::1'::inet
select max(a), min(a), count(distinct a) from nets
select array_agg(a order by a) from nets where id < 4
select a, count(*) from (values ('1.1.1.1'::inet), ('1.1.1.1/32'), ('1.1.1.1/24')) v(a) group by a order by a

-- time and timetz
set time zone 'UTC'
create table times(id int primary key, t time, z timetz); create index times_t on times (t);
insert into times values (1,'04:05','04:05+02'),(2,'23:59:59.999999','23:59-08'),(3,'24:00:00','00:00+00'),(4,'4:05 PM','16:05:06.789 +05:30'),(5,'040506','04:05:06Z'),(6,null,null)
select * from times order by t, id
select * from times order by z, id
select t + interval '2 hours' as a, t - interval '5 hours' as b, t - time '01:00' as c, t::text as d, t::interval as e from times order by id
select z + interval '2 hours' as a, z at time zone 'UTC' as b, z at time zone interval '-03:00' as c, z::time as d from times order by id
select extract(hour from t) as h, extract(second from t) as s, extract(epoch from t) as e, date_part('minute', z) as m, extract(timezone from z) as z from times order by id
select time '25:00'
select time '12:61'
select '12:00+20'::timetz
select date '2024-02-29' + time '10:30' as a, timestamp '2024-02-29 10:30:15.5'::time as b, timestamptz '2024-02-29 10:30:15+00'::timetz as c, time '10:00' < time '09:00' as d, timetz '10:00+00' = timetz '12:00+02' as e
select min(t), max(t), sum(t::interval), avg(t::interval) from times
select date_trunc('hour', time '10:59:01'), time '10:00' between '09:00' and '11:00'
select timestamp '2024-03-31 02:30' at time zone 'Europe/Stockholm' as a, timestamptz '2024-10-27 00:30+00' at time zone 'Europe/Stockholm' as b, timestamp '2024-07-01 12:00' at time zone 'America/New_York' at time zone 'Asia/Kolkata' as c, timestamp '2024-01-01' at time zone 'EST' as d, timestamp '2024-01-01' at time zone '+03' as e

-- overlay, shifts and counting nulls
select overlay('Txxxxas' placing 'hom' from 2 for 4) as a, overlay('abc' placing 'XYZW' from 2) as b, overlay('abc' placing '' from 2 for 1) as c, overlay('abc' placing 'Z' from 10) as d, overlay('abcdef' placing 'Z' from 3 for 0) as e, overlay('åäö' placing 'o' from 2 for 1) as f, overlay('abc', 'x', 1, 2) as g, overlay('abc' placing null from 1) as h
select overlay('abc' placing 'x' from 0)
select overlay('\x0102030405'::bytea placing '\xffff' from 2 for 3) as a, overlay('abcdef' placing 'XX' from 5 for -2) as b
select 1 << 4 as a, 1 << 31 as b, 1 << 32 as c, 1 << 33 as d, -8 >> 1 as e, 1::bigint << 40 as f, 1::bigint << 64 as g, 5::smallint << 2 as h, 1::smallint << 15 as i, 1 + 1 << 2 as j, 7 & 3 << 1 as k, -1 >> 31 as l, 1 << -1 as m
select num_nulls(1, null, 'a', null) as a, num_nonnulls(1, null, 'a', null) as b, num_nulls(variadic array[1, null, 3]) as c, num_nonnulls(variadic null::int[]) as d, num_nonnulls(row(null, null)) as e
create table one_of(a int, b text, c date, check (num_nonnulls(a, b, c) = 1)); insert into one_of values (1, null, null), (null, 'x', null);
insert into one_of values (1, 'x', null)
insert into one_of default values

-- Regular expressions
select regexp_match('foobarbequebaz', '(bar)(beque)') as a, regexp_match('foobarbequebaz', 'bar.*que') as b, regexp_match('abc', 'x') as c, regexp_match('abc', '(x)?b(c)') as d, regexp_match('ABC', 'b', 'i') as e, (regexp_match('k=v', '(\w)=(\w)'))[2] as f, regexp_match(null, 'a') as g
select regexp_match('abc', 'b', 'g')
select regexp_split_to_array('hello  world foo', '\s+') as a, regexp_split_to_array('hello', '') as b, regexp_split_to_array('', 'x') as c, regexp_split_to_array('aXbxc', 'x', 'i') as d, regexp_split_to_array(',a,,b,', ',') as e, regexp_split_to_array('abc', 'x*') as f, regexp_split_to_array('a1b22c', '(\d)+') as g
select regexp_split_to_array('a', 'a', 'g')
select * from regexp_split_to_table('the quick  fox', '\s+') with ordinality as t(w, n)
select id, w from (values (1, 'a b'), (2, ''), (3, null), (4, 'c')) v(id, s), regexp_split_to_table(s, ' ') w order by id, w
select id, w from (values (1, 'a b'), (2, null)) v(id, s) left join lateral regexp_split_to_table(s, ' ') w on true order by id, w
select regexp_replace('abc123def', '(\d+)', '<\1>') as a, regexp_replace('aaa', 'a', 'b', 'g') as b, regexp_replace('aaa', 'a', 'b', 2) as c, regexp_replace('aaa', 'a', 'b', 1, 2) as d, regexp_replace('Hello', '(l)(l)', '\2-\1-\&') as e
select m, m[1] from regexp_matches('a1b2c3', '([a-z])(\d)', 'g') m
select substring('foobar' from 'o(.)b') as a, substring('foobar', 2, 3) as c, substring('foobar' from 'x') as d, 'abc' ~ '^a.c$' as e, 'abc' !~* 'B' as f, split_part('a,b,c', ',', -1) as h
select 'foo.bar' ~ '\mbar\M' as a, 'a' ~ '[[:alpha:]]' as b, E'a\nb' ~ 'a.b' as c, E'a\nb' ~ '^b' as d, 'aaa' ~ '^a{2,3}$' as f, regexp_match('xaaay', 'a+?') as g

-- Bytes and logarithms
select get_byte('\x01ff'::bytea, 1) as a, set_byte('\x01ff'::bytea, 0, 255) as b, set_byte('\x01'::bytea, 0, 256) as c, length('\x0102'::bytea) as f, substring('\x010203'::bytea from 2 for 1) as g, '\x01'::bytea || '\x02' as h, encode('\xdeadbeef', 'base64') as i
select get_byte('\x01'::bytea, 1)
select set_byte('\x01'::bytea, -1, 0)
select get_byte(''::bytea, 0)
select log(100) as a, log(2, 64) as b, log(2.0, 10) as c, log(100::float8) as e, log(0.001) as h, log(2::numeric, 0.5) as i
select log(0)
select log(-1.5)
select log(1, 5)

select abbrev('::ffff:1.2.3.0/120'::cidr), abbrev('::ffff:1.2.0.0/112'::cidr), abbrev('::ffff:1.2.3.4/128'::cidr), abbrev('::ffff:0.0.0.0/96'::cidr), abbrev('::1.2.3.0/120'::cidr), abbrev('::ffff:1.0.0.0/104'::cidr), abbrev('2001:db8::/32'::cidr), abbrev('::/0'::cidr), abbrev('2001:db8:1:2::/64'::cidr), abbrev('::ffff:128.0.0.0/97'::cidr)
select log(1e400::numeric), log(1e400::numeric, 1e800::numeric)
select log(x) from (values (1.0), (0.9), (1.1), (0.89999), (1.10001), (1.00001), (0.99999), (3.14159265358979), (1e20), (123456.789), (0.000123), (9999.9999), (10000)) v(x)
select log(b, x) from (values (2.0,3), (1.5, 1e10), (0.5, 2), (1.001, 7.77), (10, 0.5), (3, 1e-30), (1e30, 1.0001), (7, 49), (0.9999, 1.0001), (99999, 12345678901234567890.123456789)) v(b,x)
select '\x01'::bytea || '\x02', '\x01' || '\x02'::bytea, '\x01'::bytea || 'a'::text, 'a' || '\x01'::bytea || '\x03'
select pg_typeof('\x01'::bytea || 'a'::text), pg_typeof('\x01'::bytea || 'a')
select '\x01'::bytea || '\xzz'
select abbrev(a::cidr) from (values ('0:0:0:0:0:0:0:0/65'),('102:0:0:0:0:0:0:0/63'),('ffff:0:0:0:0:0:0:0/26'),('0:0:0:0:0:0:e000:0/99'),('0:0:0:0:0:0:0:0/1'),('0:0:0:0:0:0:0:0/52'),('0:0:0:ab00:e000:0:0:0/67'),('0:0:0:0:0:fc00:0:0/86'),('0:0:0:0:0:0:0:0/45'),('0:0:0:0:0:0:0:0/107'),('0:0:0:0:0:0:0:0/30'),('ffff:100:0:0:0:0:0:0/27'),('0:0:0:0:0:0:0:0/23'),('0:0:0:0:0:0:0:0/23'),('0:0:0:0:0:ffff:1:0/123'),('1:102:1:0:0:0:0:0/64'),('0:0:0:0:0:0:0:0/53'),('0:0:0:0:0:0:0:0/38'),('102:102:0:1:0:0:1:0/124'),('0:0:0:0:0:0:0:0/28'),('ffff:ab00:ffff:ab00:f800:0:0:0/69'),('102:ffff:102:0:ab00:0:0:0/91'),('ab00:1:0:ab00:0:0:0:0/71'),('0:0:0:0:0:0:0:0/2'),('0:0:0:0:0:ff80:0:0/89'),('0:ffff:0:ffff:0:0:0:0/93'),('0:102:0:102:102:102:1:0/122'),('0:ffff:ffff:ab00:ab00:102:0:0/107'),('0:ffff:1:c000:0:0:0:0/50'),('0:0:0:0:0:0:0:0/10'),('0:0:0:0:0:0:0:0/9'),('0:0:0:0:0:0:0:0/0'),('0:ffff:ffff:0:0:0:0:0/95'),('0:ab00:0:1:0:0:0:0/75'),('0:0:ffff:1:ffff:1:0:0/119'),('ab00:102:0:1:0:0:0:0/89'),('102:ffff:1:1:1:0:0:0/83'),('1:ab00:0:ffff:ffff:0:0:0/97'),('0:0:0:0:0:ffff:0:0/106'),('0:0:ab00:0:0:0:0:0/62')) v(a)
select abbrev(a::cidr) from (values ('0:0:0:0:0:0:0:0/70'),('1:ffff:1:ffff:100:0:0:0/75'),('0:0:0:0:0:0:0:0/4'),('0:0:0:0:0:ffff:0:0/118'),('102:ffe0:0:0:0:0:0:0/27'),('0:0:0:0:0:ffff:ab00:100/123'),('ab00:ab00:0:0:ab00:0:102:aa00/119'),('102:ab00:1:0:0:0:0:0/73'),('0:0:0:0:0:0:ab00:0/127'),('ab00:0:ab00:0:0:0:0:0/68'),('1:0:0:0:0:0:0:0/17'),('0:0:0:0:0:0:0:0/28'),('0:0:0:0:0:0:0:0/17'),('102:0:0:0:0:0:0:0/30'),('0:0:0:0:0:ffff:102:0/125'),('0:0:ffff:0:0:0:0:0/56'),('0:0:0:0:0:0:0:0/34'),('0:ffff:102:0:0:aa00:0:0/87'),('1:1:1:0:0:0:0:0/61'),('0:0:0:0:0:ffff:0:0/98'),('0:102:ffff:0:0:0:0:0/54'),('0:0:0:0:0:ff80:0:0/89'),('0:0:0:0:0:0:0:0/92'),('0:0:0:0:0:0:0:0/8'),('0:0:0:0:0:0:0:0/109'),('0:0:0:0:0:0:0:0/18'),('102:0:0:1:0:0:0:0/73'),('102:0:0:0:0:0:0:0/15'),('0:1:102:0:102:0:0:0/83'),('0:0:0:0:0:0:0:0/59'),('0:102:102:1:0:0:0:0/72'),('100:0:0:0:0:0:0:0/11'),('0:0:0:ffff:ab00:ab00:ff80:0/105'),('102:0:0:0:0:0:0:0/24'),('0:0:0:0:0:0:0:0/12'),('0:0:0:0:0:0:0:0/13'),('0:a800:0:0:0:0:0:0/21'),('ffff:0:1:fc00:0:0:0:0/54'),('102:0:8000:0:0:0:0:0/33'),('0:1:0:0:0:0:0:0/35')) v(a)

-- Views with functions in FROM
create table bags(id int primary key, tags text, doc jsonb, nums int[]); insert into bags values (1,'a,b','{"x": 1, "y": [1,2]}','{3,1}'),(2,'','{}','{}'),(3,null,null,null),(4,'c','{"x": "s"}','{7}');
create view v_tags as select b.id, t.tag, t.n from bags b, lateral regexp_split_to_table(b.tags, ',') with ordinality as t(tag, n);
create view v_left as select b.id, n, k, v from bags b left join lateral unnest(b.nums) n on true left join lateral jsonb_each_text(b.doc) as e(k, v) on true;
create view v_cte as with t as materialized (select id, unnest(nums) as n from bags), s as not materialized (select id, sum(n) as total from t group by id) select b.id, s.total, (select max(n) from t where t.id = b.id) as top from bags b left join s using (id);
create view v_gen as select b.id, g from bags b cross join lateral generate_series(1, coalesce(cardinality(b.nums), 0)) g;
select * from v_tags order by id, n
select * from v_left order by id, n, k
select * from v_cte order by id
select * from v_gen order by 1, 2
select t.id, count(g.g) from v_tags t left join v_gen g on g.id = t.id group by t.id having count(*) > 0 order by t.id
update bags set tags = 'z,' || tags where id in (2, 4); select id, string_agg(tag, '|' order by n) from v_tags group by id order by id;
select id, (select count(*) from v_left l where l.id = b.id and l.v is not null) from bags b order by id
create table times_log(a timetz default '10:00+01', b inet default '127.0.0.1', c time[] default '{10:00,11:30}', d cidr[]); insert into times_log(d) values (array['10.0.0.0/8', '::/0']::cidr[]) returning *;
select c[2], d[1], '10:00' = any(c), '10.0.0.0/8' = any(d) from times_log

-- The same types in indexes, joins, windows and JSON
create table n(id int primary key, a inet, c cidr, t time, tz timetz, b bytea, i interval); insert into n values (1, '10.0.0.1', '10.0.0.0/8', '10:00', '10:00+02', '\x01', '1 day'), (2, '10.0.0.2/8', '10.0.0.0/16', '09:00', '09:30+00', '\x0102', '26 hours'), (3, null, null, null, null, null, null);
create index na on n(a); create index nt on n(t); create index ntz on n(tz); create index nb on n(b); create unique index nac on n(a, t);
select id from n where a = '10.0.0.2/8'::inet
select id from n where a > '10.0.0.0/8' order by a
select id from n where a between '10.0.0.0' and '10.0.0.255' order by id
select id from n where a in ('10.0.0.1', '10.0.0.2') order by id
select id from n where host(a) = '10.0.0.2'
select id from n where c = '10.0.0.0/8'
select id from n where a = c
select id from n where t = '09:00' or t > '09:59:59' order by t
select id from n where tz = '08:00+00'
select id from n where tz < '09:30+00' order by id
select id from n where b >= '\x01' order by b desc
select x.id, y.id from n x join n y on x.a = y.a and x.t = y.t order by 1
select x.id, y.id from n x join n y on x.tz < y.tz order by 1
select id from n order by i, id
select max(t), min(tz), max(b), max(i) from n
select t, count(*) from n group by t order by t desc nulls first
select t + i, t - i, tz + i, date '2024-01-01' + t from n order by id
select t::text || a::text || c from n order by id
select a::text, a::varchar, c::inet, c::text::cidr from n order by id
select coalesce(a, '1.1.1.1') from n order by id
select case when a is null then '0.0.0.0'::inet else a end from n order by id
select greatest(a, '10.0.0.1'), least(t, '08:00'), nullif(a, '10.0.0.1') from n order by id
select row_number() over (order by a desc nulls last), lag(t) over (order by t), rank() over (order by tz) from n order by 1
select json_build_object('a', a, 't', t, 'tz', tz, 'c', c, 'b', b, 'i', i)::jsonb from n order by id
select to_jsonb(n) from n order by id
select (to_jsonb(n) ->> 'a')::inet from n order by id
update n set a = '192.168.0.1', t = t + interval '1 hour', tz = tz at time zone '+01' where id = 1 returning a, t, tz
update n set a = '10.0.0.2/8', t = '09:00' where id = 1
select id from n where a = '10.0.0.1'
select '1.2.3.4'::inet = '1.2.3.4/32'::inet, '1.2.3.4/24'::inet = '1.2.3.0/24'::inet, '::1'::inet < '1.1.1.1'::inet, '1.2.3.0/24'::cidr = '1.2.3.0/24'::inet
select array['1.1.1.1'::inet, '::1'] , '{1.1.1.1,::1/64}'::inet[], '1.1.1.1' = any('{1.1.1.1}'::inet[])
select time '23:00' + interval '2 hours', time '01:00' - interval '2 hours', time '10:00' - time '11:30', timetz '10:00+02' + interval '30 min', interval '25 hours'::time, time '10:00' + interval '1 day'
select '10:00:00.1234567'::time, '10:00 PM'::time, '10:00:60'::time, 'allballs'::time, time with time zone '10:00-3:30', '2024-01-01 10:00'::time
select extract(hour from timetz '10:30+02'), extract(epoch from timetz '10:30+02'), extract(microseconds from time '00:00:01.5'), extract(millisecond from time '00:00:01.5')
select overlay('abcdef' placing '123' from 4 for 10), overlay('abc' placing 'x' from 1 for 0), overlay('' placing 'x' from 1)
select 5 << 2 >> 1, 1 << 62, 1::bigint << 63, (-1)::bigint >> 63, 2::smallint << 14, 6 & 3 | 8
select 1 | 2 << 1, 2 + 3 << 1, 1 << 2 = 4, -2 << 1, 10 - 4 << 2 * 1
select log(10, 1000), log(8::float8), log(10), log(1), log(0.5), log(2, 0.125), log(10.0), log(12345678901234567890)
select num_nulls(null::int), num_nonnulls('a'), num_nulls(variadic '{}'::int[])
select regexp_match('2024-01-02', '(\d+)-(\d+)-(\d+)'), regexp_match('aaa', '(a)(b)?'), regexp_match('', ''), regexp_match('', '^$'), regexp_match('a.b', 'a\.b'), regexp_match(E'x\ny', 'x.y'), regexp_match('ABC', '(?i)abc'), regexp_match('foo', '(?:f)(o)')
select regexp_split_to_array('a,b;c', '[,;]'), regexp_split_to_array('  a b ', '\s*'), regexp_split_to_array('1,2', ',')::int[], regexp_split_to_array(null, 'a')
select regexp_replace('foo bar', '\s', ''), regexp_replace('foo', '^', 'x'), regexp_replace('foo', 'o*$', 'x', 'g'), regexp_replace('foo', '', '-', 'g'), regexp_replace('a.b.c', '.', 'x'), regexp_replace('abc', '(a)(b)(c)', '\3\2\1'), regexp_replace('AbA', 'a', 'x', 'gi')
select get_byte('\xff00'::bytea, 0), set_byte('\x0000'::bytea, 1, 65), set_byte('\x00'::bytea, 0, -1), get_byte(b, 0) from n where b is not null order by id
create view v1 as with w as materialized (select id, regexp_split_to_table('a,b', ',') as p from n where id < 3) select w.*, x.n from w cross join lateral (select count(*) as n from n where n.id <= w.id) x
select * from v1 order by id, p
create view v2 as select id as k, (regexp_match(host(a), '(\d+)\.(\d+)'))[2]::int as arr from n; select * from v2 order by k;
create view v3 as select n.id, u.* from n, unnest(array[n.id, 5], array['x']) with ordinality as u(num, s, ord); select * from v3 order by id, ord;
create view v4 as select id, jsonb_array_elements_text('["p","q"]'::jsonb) e, generate_series(1, 3) g from n where id = 1; select * from v4 order by g;
select - 'a'::text
select log(1.00000000000000000001, 2.0)
select log(1.0000000000000000000000000000001, 2.0), log(1.0001, 5), log(2.0, 1.0000001), log(0.999999, 0.5), log(10, 1000), log(1.000001, 1.000002)
