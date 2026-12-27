-- exact
-- Columns with a type of their own that is stored as text.
create type oid_mood as enum ('sad','ok','happy')
create table oid_t (id int primary key, v varchar(5), t text, m oid_mood, va varchar(5)[], ma oid_mood[], n numeric(5,2))
create view oid_v as select v, m, coalesce(v, t) as cv, t from oid_t
create table oid_u (v varchar(5), m oid_mood, x int)
insert into oid_t values (1,'a','t','ok','{a,b}','{sad,ok}',1)
insert into oid_u values ('a','ok',5)
create function oid_f(int) returns oid_mood language sql as $$ select 'ok'::oid_mood $$
create function oid_g(text) returns text language sql as $$ select $1 $$
select *  from oid_t
select v, m, t, va, ma from oid_t
select v from oid_t group by v
select m from oid_t group by m
select distinct v, m from oid_t
select coalesce(v,'x'), coalesce(v,t), coalesce(t,v), coalesce(m,'sad'), coalesce(null,v) from oid_t
select case when true then v end, case when true then v else t end, case when true then t else v end, case when true then m else 'ok' end, case when true then 'x' else v end from oid_t
select nullif(v,'a'), nullif(v,t), nullif(m,'ok'), nullif(t,v), nullif('a',v) from oid_t
select greatest(v,'b'), least(v,t), greatest(t,v) from oid_t
select v||'x', 'x'||v, v||v, v||t from oid_t
select min(v), max(v), min(m), max(m), min(va), max(ma) from oid_t
select array_agg(v), array_agg(m), array_agg(t) from oid_t
select va[1], ma[1], va[1:2], ma[1:1] from oid_t
select unnest(va), unnest(ma) from oid_t
select v::text, t::varchar(5), t::varchar(5)[], m::text, 'ok'::oid_mood, '{ok}'::oid_mood[], cast(t as varchar(3)), 'abc'::char(2) from oid_t
select (select v from oid_u limit 1), (select m from oid_u limit 1), (select max(v) from oid_u) from oid_t
select array(select v from oid_u), array(select m from oid_u) from oid_t
select array[v], array[m], array[v,t], array[t,v], array[v,'x'] from oid_t
select array_append(va,'x'), array_append(va,v), array_append(va,t), array_prepend('x',va), array_cat(va,va), va||va, va||v, array_remove(va,'a'), array_replace(va,'a','b'), array_append(ma,'ok'), array_remove(ma,'ok') from oid_t
select lag(v) over (), lead(m) over (), first_value(v) over (), last_value(m) over (), nth_value(v,1) over (), lag(v,1,'x') over (), lag(v,1,t) over (), max(v) over (), max(m) over () from oid_t
select lower(v), upper(v), trim(v), left(v,1), substring(v from 1), replace(v,'a','b'), concat(v,v), string_agg(v, ',') over (), initcap(v), reverse(v), split_part(v,'a',1), regexp_replace(v,'a','b'), length(v) from oid_t
select percentile_disc(0.5) within group (order by v), percentile_disc(0.5) within group (order by m), percentile_disc(array[0.5]) within group (order by v) from oid_t
select oid_f(1), oid_g(v), oid_g('x') from oid_t
select (oid_t).v, (oid_t).m from oid_t
select to_jsonb(v), row(v,m) from oid_t
select pg_sleep(0), pg_advisory_unlock_all() from oid_t
select $1, coalesce(v,$1), $1::varchar(4) from oid_t
select * from oid_v
select x.*, y.m from oid_v x join oid_u y using (v)
select * from oid_t join oid_u using (v, m)
select v, m from oid_t union select v, m from oid_u
select v from oid_t union select t from oid_t
select t from oid_t union select v from oid_t order by 1
select v from oid_t union select 'x'
select 'a' union select v from oid_t
select m from oid_t union select 'sad' order by 1
select 'ok' union select m from oid_t
select null union all select m from oid_t
select v from oid_t except select v from oid_u
with a as (select v, m from oid_t) select * from a
with a(p,q) as (select v, m from oid_t) select q, p from a
with recursive a(p) as (select v from oid_u union all select v from oid_t where false) select * from a
with a as (update oid_t set t = 'x' returning v, m) select * from a
select * from (select v, m from oid_t) s(a,b)
select s.a from (select v, m from oid_t) s(a,b) order by 1 limit 1
select o.v, l.m from oid_t o cross join lateral (select u.m, o.v from oid_u u) l
insert into oid_u values ('b','sad') returning v, m, *
update oid_u set x = 1 returning v, m, coalesce(m,'ok')
update oid_u set x = 1 from oid_t returning oid_t.v, oid_u.m
delete from oid_u where false returning *
select * from unnest('{a}'::varchar(5)[], '{ok}'::oid_mood[]) with ordinality
select x from oid_t, unnest(va) x
select x, y from oid_t, unnest(va, ma) as t(x, y)
values ('ok'::oid_mood), ('sad')
values ('a'::varchar(3)), ('b')
values ('b'), ('a'::varchar(3))
select * from (values ('a'::varchar(3), 'ok'::oid_mood)) t(x, y)
select v as "V", max(m) from oid_t group by v having max(m) > 'sad' order by v
select * from oid_f(1)
select * from oid_f(1) x
select string_to_array('a,b',',')
select v from oid_t for update
select * from oid_t t left join lateral (select t.v as w, t.m) x on true
drop table oid_t, oid_u cascade
drop function oid_f(int)
drop function oid_g(text)
drop type oid_mood
