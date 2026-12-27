-- exact
-- `int2vector` and `oidvector` look like `1 2`, and count from 0. Everything made from them is an array.
create table vec_t (a int, b text, c int, primary key (c, a))
create index vec_i on vec_t (b, a)
create index vec_e on vec_t (lower(b), c) include (a)
create function vec_f(int, text) returns int language sql as $$ select 1 $$
create function vec_n() returns int language sql as $$ select 1 $$
create table vec_own (id int, ns int[], ss smallint[])
insert into vec_own values (1, '{1,2}', '{3,4}')
select indexrelid::regclass::text, indkey, indclass, indoption from pg_index where indrelid = 'vec_t'::regclass order by 1
select i.indkey::text, i.indclass::text, i.indoption::text, 'k ' || i.indkey::text as k from pg_index i where i.indexrelid = 'vec_i'::regclass
select proname::text, proargtypes, proargtypes::text from pg_proc where proname in ('vec_f', 'vec_n') order by 1
select string_to_array(indkey::text, ' ') as a, array_to_string(indkey, ',') as b from pg_index where indexrelid = 'vec_i'::regclass
select indkey[0], indkey[1], indkey[2], array_lower(indkey, 1), array_upper(indkey, 1), array_length(indkey, 1) from pg_index where indexrelid = 'vec_i'::regclass
select unnest(indkey) as n, generate_subscripts(indkey, 1) as i from pg_index where indexrelid = 'vec_i'::regclass
select array[indkey[0], indkey[1]] as a, array(select unnest(indkey)) as b from pg_index where indexrelid = 'vec_i'::regclass
select attname::text from pg_attribute a join pg_index i on a.attrelid = i.indrelid and a.attnum = any(i.indkey) where i.indexrelid = 'vec_i'::regclass order by 1
select x.keys, x.indkey, x.n from (select indkey as keys, indkey, indnatts as n from pg_index where indexrelid = 'vec_i'::regclass) x
with k as (select indkey as keys from pg_index where indexrelid = 'vec_i'::regclass) select keys from k
select coalesce(indkey, indoption) as c, case when indisunique then indoption else indkey end as d from pg_index where indexrelid = 'vec_i'::regclass
select conkey, conkey::text from pg_constraint where conname = 'vec_t_pkey'
select ns, ss, ns[1], ss[1] from vec_own
drop table vec_t, vec_own
drop function vec_f(int, text)
drop function vec_n()
