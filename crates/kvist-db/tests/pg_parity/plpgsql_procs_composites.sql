-- Procedures: INOUT, OUT, defaults, named arguments, and calls of each other
create table jobs(id serial primary key, name text unique, runs int not null default 0);
create procedure add_job(p_name text, p_runs int default 1, inout p_id int default null) language plpgsql as $$
  begin
    insert into jobs(name, runs) values (p_name, p_runs) on conflict (name) do update set runs = jobs.runs + excluded.runs returning id into p_id;
  end $$;
call add_job('a')
call add_job('a', 5)
call add_job(p_runs => 3, p_name => 'b')
call add_job('c', p_id => 77)
select * from jobs order by id
create procedure swap(inout a int, inout b int) language plpgsql as $$ declare t int := a; begin a := b; b := t; end $$;
call swap(1, 2)
call swap(null, 2)
call swap(1)
select swap(1, 2)
create procedure many(n int, out total int, inout label text) language plpgsql as $$
  declare i int; new_id int; x int := 1; y int := 2;
  begin
    total := 0;
    for i in 1..n loop
      call add_job(label || i, i, new_id);
      total := total + new_id;
    end loop;
    call swap(x, y);
    label := label || x || y;
  end $$;
call many(3, null, 'job')
select name, runs from jobs order by name
create procedure sql_proc(a int, b text) language sql as $$ insert into jobs(id, name) values (a, b); update jobs set runs = runs + 1 where id = a; $$;
call sql_proc(100, 'sql')
call sql_proc(100, 'again')
select * from jobs where id = 100
create procedure fails() language plpgsql as $$ begin insert into jobs(name) values ('gone'); raise exception 'no' using errcode = '22000'; end $$;
call fails()
select count(*) from jobs where name = 'gone'
drop function swap(int, int)
drop procedure swap(int, int)
drop procedure if exists swap(int, int)
call swap(1, 2)
call log_nothing()

-- A search_path of its own
create schema one; create schema two;
create table one.t(id int, v text); create table two.t(id int, v text); create table public.t(id int, v text);
create function one.who() returns text language sql as $$ select 'one' $$; create function two.who() returns text language sql as $$ select 'two' $$;
create procedure public.put(p text) language plpgsql set search_path = one, public as $$ begin insert into t(id, v) values (1, p || ':' || who() || ':' || current_setting('search_path')); end $$;
create procedure public.put_outer(p text) language plpgsql set search_path to two as $$ begin call public.put(p || '/inner'); insert into t values (2, p || ':' || who() || ':' || current_setting('search_path')); end $$;
create procedure public.put_any(p text) language plpgsql as $$ begin insert into t values (3, p || ':' || who()); end $$;
call put('a')
call put_outer('b')
call put_any('c')
set search_path = two, public; call put_any('d'); set search_path = one, public; call put_any('e'); show search_path;
set search_path to default
select 'one' as s, * from one.t union all select 'two', * from two.t union all select 'public', * from public.t order by 1, 2, 3
create procedure public.put_set(p text) language plpgsql as $$ begin set local search_path = two; insert into t values (4, p); end $$;
begin; call put_set('f'); select count(*) from two.t where id = 4; rollback;
call put_set('g')
select v from two.t where id = 4
create function one.fire() returns trigger language plpgsql set search_path = one as $$ begin insert into t values (new.id, 'trigger ' || tg_table_schema || ' ' || new.v); return new; end $$;
create trigger fire after insert on two.t for each row execute function one.fire();
insert into two.t values (9, 'x')
select * from one.t where id = 9
create function fail_in_path() returns int language plpgsql set search_path = two as $$ begin raise exception 'path %', current_setting('search_path'); end $$;
select fail_in_path()
select count(*) from t

-- Composite types
create type addr as (street text, zip int);
create type person as (name text, home addr, tags text[], born date);
create table folk(id int primary key, p person, a addr);
insert into folk values (1, row('ann', row('main', 11), array['x','y z'], '2000-01-02'), row('side', 5)), (2, row('bob', null, null, null), null), (3, null, row(null, null)), (4, row(null, null, null, null), '(,7)'), (5, '("c ""q"" d","(""a, b"",1)","{1,2}",)', '("",)');
select * from folk order by id
select id, (p).name, ((p).home).street, (p).home, (p).tags[2], (a).zip + 1 as z from folk order by id
select id, a is null as n, a is not null as nn, p is null as pn, p is not null as pnn, a is distinct from null as d, num_nulls(a, p) as c from folk order by id
select id, (a).* from folk order by id
select id, (p).* from folk where (p).name like 'a%'
select id from folk where a = row('side', 5)::addr
select id from folk where a > row('a', 1)::addr order by a
select a, count(*) from folk group by a order by a nulls first
select distinct (a).zip from folk order by 1
select row(1, 'a', null), row(1, 'a "b"', '')::text, row(row(1, 2), array[1, 2])
select row(1, 2) = row(1, 2) as a, row(1, null) = row(1, null) as b, row(1, 2) < row(1, 3) as c, row(1, null) < row(2, null) as d, row(1, null) is distinct from row(1, null) as e
select row(null, null) is null as a, row(1, null) is null as b, row(1, null) is not null as c, not (row(1, null) is null) as d, row() is null as e, row(row(null)) is null as f
select null::addr is null as a, row(null, null)::addr is null as b, row(null, null)::addr is not distinct from null::addr as c, coalesce(row(null, null)::addr, row('x', 1)::addr) as d, (null::addr).zip as e
update folk set a = row((a).street, 0), p = row('dan', null, null, null) where id = 5 returning id, (p).name, a
select id, a, (p).name from folk where id in (1, 2, 5, 6) order by id
select to_jsonb(a), to_jsonb(p) from folk order by id
select row('a', 'b')::addr
select row('a')::addr
select '(a,1,2)'::addr
select 'a'::addr
select (a).nope from folk
select a.zip from folk
create function move(a addr, by int) returns addr language plpgsql as $$ declare r addr := a; begin r.zip := r.zip + by; if by = 0 then return null; end if; return r; end $$;
create function mk(s text, z int) returns addr language sql immutable as $$ select row(s, z)::addr $$;
create function all_of(out x int, out y addr) language plpgsql as $$ begin x := 1; y := row('out', x + 1); end $$;
create function set_of(n int) returns setof addr language plpgsql as $$ declare r addr; begin for i in 1..n loop r := ('s' || i, i); return next r; end loop; return next null; return query select 'q', 0; end $$;
create function is_empty(a addr) returns text language sql as $$ select case when a is null then 'null' when a is not null then 'full' else 'some' end $$;
select move(a, 1), (move(a, 1)).zip, move(a, 0) is null as n from folk where a is not null order by id
select * from all_of()
select all_of(), (all_of()).y, ((all_of()).y).street
select * from set_of(2)
select is_empty(null), is_empty(row(null, null)), is_empty(row('1', null)), is_empty(row('1', 2)), is_empty(a) from folk where id = 2
create procedure edit(inout a addr, z int) language plpgsql as $$ begin a.zip := z; if a.street is null then a := null; end if; end $$;
call edit(row('s', 1), 5)
call edit(null, 5)
create function rec_test() returns text language plpgsql as $$
  declare p person; f folk; f2 folk%rowtype; r record; t text := '';
  begin
    t := t || (p is null) || (p.home is null) || coalesce((p.home).street, '-');
    p.home := row('x', 1); t := t || (p is null) || (p is not null) || p;
    select * into f from folk where id = 1; t := t || (f.a).zip || f.id;
    select * into f2 from folk where id = -1; t := t || (f2 is null) || found;
    f2.a := f.a; t := t || f2;
    select folk.*, 5 as five into r from folk where id = 2; t := t || r.five || r.id || r;
    for r in select (x.a).street as s from folk x where (x.a).street <> '' order by x.id loop t := t || r.s; end loop;
    return t;
  end $$;
select rec_test()
select folk from folk where id = 2
select (f).id, ((f).a).zip from (select f from folk f where id = 1) s
select mk('m', 1)
create table uses(a addr, check ((a).street <> 'no'))
insert into uses values (row('no', 1))
create index uses_i on uses (((a).street)); create unique index uses_u on uses (a);
insert into uses values (row('yes', 1)), (null), (null);
insert into uses values (row('yes', 1))
insert into uses values (row('yes', null)), ('(yes,)')
select (a).street, count(*) from uses where (a).street = 'yes' group by 1

-- The name of a table stands for its whole row, which is NULL if an outer join found none
drop table if exists p, c
create table p(id int primary key, v text); create table c(id int primary key, pid int, n int); insert into p values (1,'a'),(2,null),(3,'z'); insert into c values (1,1,25),(2,1,3),(3,2,null);
select p.id, c is null as n, c is not null as nn, to_jsonb(c) as j, row_to_json(c) is null as r, c.* is null as s from p left join c on c.pid = p.id order by p.id, c.id
select p.id, count(c), count(*), json_agg(c order by c.id)::jsonb, jsonb_agg(to_jsonb(c)) filter (where c is not null) from p left join c on c.pid = p.id group by p.id order by p.id
select p.id, coalesce(c.id, -1) from p left join c on c.pid = p.id where c is null order by 1
select p.id from p where not exists (select 1 from c where c.pid = p.id and c is not null) order by 1
select (select x from (select id, v from p where id = 1) x) is null as a, (select to_jsonb(x) from (select id, v from p where id = 1) x) as b
create function f1(p) returns text language sql as $$ select $1.v || $1.id $$; create function f2(r p) returns text language plpgsql as $$ begin return coalesce(r.v, 'none') || r.id || (r is null) || (r is not null); end $$;
select f1(p), f2(p), f2(p.*) from p order by id
select f2(null), f2(row(5, 'x'))
create function f3() returns p language sql as $$ select * from p where id = 1 $$; create function f4() returns setof p language sql as $$ select * from p order by id $$; create function f5(i int) returns p language plpgsql as $$ declare r p; begin select * into r from p where id = i; return r; end $$;
select f3(), (f3()).v, f3() is null, f5(99) is null, f5(1)::text
select x, x.v from f4() x where x.v is not null
select * from f5(1), f5(99) y
select p.id, x from p, lateral f5(p.id) x order by 1
create table log(n serial, a text, b jsonb, c text)
create function lg() returns trigger language plpgsql as $$ declare r record; begin insert into log(a, b, c) values (old::text, to_jsonb(new) - 'id', format('%s|%s|%s', old, new, new is distinct from old)); r := new; if r = old then insert into log(a) values ('same'); end if; if old.* = new.* then insert into log(a) values ('same2'); end if; insert into log(a) values (row(new.*)::text || row(old.*, 1)::text || (new = old)); insert into log(a) select n.v || o.v from (select new.*) n, (select old.*) o; return new; end $$;
create trigger lg after insert or update or delete on p for each row execute function lg()
update p set v = v || '!' where id < 3
update p set v = 'a, "b"' where id = 3
select * from log order by n
update p set v = 'k' where id = 1
select p from p order by p desc
select distinct v is null, (p).id from p order by 2
select array_agg(p order by id), (array_agg(p order by id))[1], ((array_agg(p order by id))[1]).v from p
select max(id), min(p.v), string_agg(p::text, ';' order by id) from p
select p, count(*) from p group by p order by p
select jsonb_build_object('p', p, 'l', array[p.id]) from p order by id
select c.*, p from c join p on p.id = c.pid where p.id = 1 order by c.id
select unnest(array[row(1,2), row(3,4)])
select x.a, x.b from (values (row(1, 2), 'x')) v(r, t), lateral (select t as a, r as b) x

-- The optional side of outer joins, and all columns of a row
create table it(id int primary key)
select c is null, c, coalesce(c.id, 0) from (values (1)) v(x) left join it c on c.id = v.x order by c
select x.n as c from (values (2), (1)) x(n) left join it c on c.id = x.n order by c
select c, count(*) from (values (1), (2)) v(x) left join it c on c.id = v.x group by c order by c
select distinct c from (values (1), (2)) v(x) left join it c on c.id = v.x
select v.x, (select to_jsonb(c)) as a, (select count(c) from it c) as b, exists (select 1 where c is null) as e from (values (1)) v(x) left join it c on c.id = v.x
select a, b from it a full join (select 5 as z) b on a.id = b.z
select a, b from (select 5 as z) b right join (select 6 as y) a on a.y = b.z
select count(c) over (), lag(c) over (order by v.x) from (values (1)) v(x) left join it c on c.id = v.x
create view lv as select v.x, to_jsonb(c) as j, c is null as n from (values (1)) v(x) left join it c on c.id = v.x; select * from lv;
select id from (values (1)) id(id) left join it c on true where id = 1 order by id
select to_jsonb(c.*), count(c.*) from (values (1)) v(x) left join it c on c.id = v.x group by c.*
select to_jsonb(c.*) from (values (1)) v(x) left join lateral (select v.x + 1 as y) c on c.y = v.x
select u.x, coalesce(json_agg(p) filter (where p.id is not null), '[]')::jsonb, jsonb_agg(p) from (values (1)) u(x) left join (select 1 as id where false) p on p.id = u.x group by u.x
select jsonb_agg(c order by c.id) from (values (1), (2)) v(x) left join it c on c.id = v.x
select (c).id, c.id, (c.*) is null from (values (1)) v(x) left join it c on c.id = v.x
create table wide(id int primary key, a text, b int); insert into wide values (1, 'x', null), (2, 'y', 5);
select row(w.*), row(w.*, 9)::text, row(0, w.*, w.id) from wide w order by id
select row(w.*) is null, row(w.*) is not null, to_jsonb(row(w.*)) from wide w order by id
select row(w.*), w from (values (1), (7)) v(x) left join wide w on w.id = v.x order by v.x
select w.* is not null, num_nulls(w.*), to_jsonb(w.*) from wide w order by id

-- Variables, loops, handlers, overloads and sets
drop table if exists t
create table t(id int primary key, a int, b text); insert into t select g, g * 10, 'b' || g from generate_series(1, 5) g;
create function x1() returns text language plpgsql as $$ declare r record; s text := ''; n int; begin for r in select * from t order by id desc loop continue when r.id = 4; exit when r.id = 2; s := s || r.b; end loop; get diagnostics n = row_count; s := s || found || n; for i in reverse 5..1 by 2 loop s := s || i; end loop; <<l>> loop loop exit l; end loop; end loop; while length(s) < 20 loop s := s || '.'; end loop; return s; end $$;
select x1()
create function x2(a int, b numeric, c text default 'q', variadic d int[] default '{}') returns table(k int, v text) language plpgsql as $$ begin return query select g, c || b from generate_series(1, a) g; k := 99; v := array_to_string(d, '-'); return next; if a > 2 then return; end if; k := null; return next; end $$;
select * from x2(1, 1.50)
select * from x2(3, 2, 'z', 1, 2, 3) where k > 1
create function x3(n int) returns numeric language plpgsql as $$ declare x numeric(5,2) := 1.005; y int := 7.5; z varchar(3) := 'abc'; w int := n / 2; c constant int := 3; nn int not null := 1; begin x := x + n / 3; return x || y; end $$;
select x3(10)
create function x4() returns text language plpgsql as $$ declare s text; m text; d text; begin begin insert into t values (1, 1, 'x'); exception when others then get stacked diagnostics s = returned_sqlstate, m = constraint_name, d = pg_exception_detail; end; begin perform 1 / 0; exception when division_by_zero then s := s || sqlstate || sqlerrm; end; begin perform 'a'::int; exception when data_exception then s := s || sqlstate; end; begin raise exception 'x % y %', 1, null using errcode = '12345', hint = 'h'; exception when sqlstate '12345' then s := s || sqlerrm; end; return s || m || d; end $$;
select x4()
create function x5(i int) returns int language plpgsql as $$ declare r t%rowtype; v t.a%type; begin select * into strict r from t where id = i; select a into v from t where id > i order by id; update t set a = a + 1 where id = i returning a into v; return v; exception when no_data_found then return -1; when too_many_rows then return -2; end $$;
select x5(1), x5(77), x5(5)
select a from t where id in (1, 5) order by id
create function x6(tab text, i int) returns text language plpgsql as $$ declare o text; n int; begin execute format('select b from %I where id = $1', tab) into o using i; execute 'update t set b = b || $1 where id < $2' using '+', i; get diagnostics n = row_count; return o || n || found; end $$;
select x6('t', 3)
create function x7(a int[]) returns int[] language plpgsql as $$ declare s int := 0; e int; o int[] := '{}'; begin foreach e in array a loop s := s + e; o := o || s; end loop; o[2] := null; o := array_append(o, array_length(a, 1)); return o; end $$;
select x7('{1,2,3}'), x7('{5}')
create function x8(v text) returns text language plpgsql as $$ begin case v when 'a', 'b' then return 'ab'; when 'c' then return 'c'; end case; end $$;
select x8('b')
select x8('z')
create function x9(n int) returns int language sql as $$ insert into t values (n, n, 'sql') on conflict (id) do update set a = 0; select a from t where id = n $$;
select x9(1), x9(9)
create function x10(n int) returns int language plpgsql as $$ begin if n <= 1 then return 1; end if; return n * x10(n - 1); end $$;
select x10(10)
create function x11() returns setof t language plpgsql as $$ declare r t; begin for r in update t set a = -id where id < 3 returning * loop return next r; end loop; return query select * from t where id = 9; end $$;
select * from x11() order by id
select b, (select count(*) from x11()) from t where id = 1
create function x12(inout a int, out b text, out c int[]) language plpgsql as $$ begin b := a::text; a := a * 2; c := array[a, null]; end $$;
select * from x12(4)
select x12(4), (x12(4)).c[1]
create function x13(a int) returns text language sql as $$ select 'int' $$; create function x13(a text) returns text language sql as $$ select 'text' $$; create function x13(a numeric) returns text language sql as $$ select 'numeric' $$; create function x13(a int, b int default 1) returns text language sql as $$ select 'two' $$;
select x13('a'), x13(1.5), x13('a'::text), x13(1::bigint)
create function x14(a int) returns int language sql strict as $$ select coalesce(a, 5) $$; select x14(null) is null;
create function x15() returns void language plpgsql as $$ begin perform set_config('my.var', 'v1', true); update t set b = current_setting('my.var') where id = 1; end $$; select x15(); select b, current_setting('my.var', true) from t where id = 1;
create function x16() returns int language plpgsql as $$ declare a int := 1; begin declare a int := 2; begin a := a + 10; end; return a; end $$; select x16();
create function x17() returns int language plpgsql as $$ declare id int := 3; begin return (select a from t where id = id); end $$; select x17();
create function x18(id int) returns text language plpgsql as $$ #variable_conflict use_column
 begin return (select b from t where t.id = x18.id); end $$; select x18(3);
select sum(x) filter (where x > 1), x10(3) from generate_series(1, 3) x
create function x20() returns date language plpgsql as $$ begin return '2024-01-31'::date + interval '1 month'; end $$; select x20();
create function x21(t text) returns int language plpgsql as $$ begin return t; end $$; select x21('42'); select x21('x');
create function x22() returns bool language plpgsql as $$ begin return null; end $$; select x22() is null, not x22(), coalesce(x22(), true);
create function x23(p t) returns int language sql as $$ select $1.a + p.id $$; select id, x23(t) from t order by id;
create function x24() returns t[] language plpgsql as $$ declare a t[]; begin select array_agg(t order by id) into a from t where id < 3; return a; end $$; select x24(), (x24())[1], array_length(x24(), 1);
create table wr_p(id int primary key, name text, cid int)
create table wr_c(id int primary key, label text, name text)
insert into wr_p values (1,'pn',7),(2,'pm',null)
insert into wr_c values (7,'l','cn')
select x from (select p.*, c.* from wr_p p join wr_c c on c.id = p.cid) x
select to_jsonb(x) from (select p.*, c.* from wr_p p join wr_c c on c.id = p.cid) x
select x from (select p.name, c.id, c.name, c.label from wr_p p join wr_c c on c.id = p.cid) x
select (select t from (select 1 as a, 2 as a) t) from (select 3 as b) t
select (select to_jsonb(t) from (select 1 as a) t) from (select 2 as b) t
select l.r from (select 2 as b) t, lateral (select t as r from (select 1 as a) t) l
select public.wr_p.* from public.wr_p order by id
insert into public.wr_p values (3, 'n', null) returning public.wr_p.*
update wr_p set name = 'pp' where id = 3 returning public.wr_p.*, public.wr_p.id
create table wr_category(id int primary key, name text)
create table wr_product(id int primary key, category int, price int)
insert into wr_category values (1,'a'),(2,'b')
insert into wr_product values (1,1,10),(2,1,20),(3,2,30),(4,9,40),(5,null,50)
select category, count(*) from wr_product left join wr_category category on category.id = category group by category order by category
select p.id, category from wr_product p left join wr_category category on category.id = p.category where category in (1, 9) order by category, p.id
select p.id, category.* from wr_product p left join wr_category category on category.id = p.category where category is null
create type wr_pair as (a int, b int)
create table wr_h(id int primary key, c wr_pair)
insert into wr_h values (1, row(null, null)), (2, row(1, 2)), (3, null)
select h.id, c, count(c) from wr_h h left join wr_c c on c.id = h.id group by h.id, c order by h.id
update wr_p a set cid = num_nonnulls(c) from wr_p b left join wr_c c on c.id = b.cid where a.id = b.id returning a.id, a.cid, c, to_jsonb(c)
update wr_p a set cid = 5 from wr_p b left join wr_c c on c.id = b.cid where a.id = b.id and c is null and num_nonnulls(c) = 0 returning a.id
delete from wr_p a using wr_p b left join wr_c c on c.id = b.cid where a.id = b.id and a.id > 1 returning a.id, c, coalesce(to_jsonb(c), '"none"')
select p, count(*) from wr_product p group by id order by id
select p, count(*) from wr_product p group by category
select to_jsonb(p.*), max(id) from wr_product p
select price from wr_product p group by price having count(p) > 0 order by p
select category from wr_product p group by category having num_nonnulls(p) > 0
select to_jsonb(p), count(*) from wr_product p group by p order by p.id
select p, count(*) from wr_product p group by p.* order by 1
select row(a.*) = row(b.*), row(a.*) <> row(b.*), row(a.*) < row(b.*), row(a.*) >= row(b.*), row(a.*) is distinct from row(b.*) from wr_product a join wr_product b on b.id = a.id order by a.id
select row(a.*) = row(b.*), row(a.*) <> row(b.*), row(a.*) < row(b.*), a.* = b.*, a < b from wr_product a join wr_product b on b.id = a.id + 1 order by a.id
select row(a.price, a.*) = row(b.price, b.*), row(1, a.*) <= row(1, b.*) from wr_product a join wr_product b on b.id = a.id order by a.id
create table wr_t1(id int, a text)
create table wr_t3(a text, id int)
insert into wr_t1 values (1,'x')
insert into wr_t3 values ('3',4)
create function wr_lab(r wr_t1) returns text language sql as $$ select 't1 '||r.a $$
create function wr_lab(r wr_t3) returns text language sql as $$ select 't3 '||r.a $$
select wr_lab(t1), wr_lab(t3) from wr_t1 t1, wr_t3 t3
create view wr_v as select p.id, count(c) as n, to_jsonb(c) as j from wr_product p left join wr_category c on c.id = p.category group by p.id, c
select * from wr_v order by id
