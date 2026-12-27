-- UNIQUE NULLS NOT DISTINCT, as a constraint, an index, and for part of a table
create table nnd(id int primary key, a int, b text, gone bool default false, constraint nnd_ab unique nulls not distinct (a, b));
insert into nnd values (1,1,null),(2,null,null),(3,null,'x')
insert into nnd values (4,1,null)
insert into nnd values (4,null,null)
insert into nnd values (4,null,'x')
insert into nnd values (4,null,null) on conflict do nothing
insert into nnd values (5,null,null),(6,2,null) on conflict (a, b) do update set id = nnd.id + 100 returning *
insert into nnd values (7,null,null),(8,null,null) on conflict on constraint nnd_ab do update set gone = not nnd.gone
insert into nnd values (7,3,null),(8,3,null) on conflict on constraint nnd_ab do update set gone = true
update nnd set a = null where id = 1
update nnd set a = null, b = 'y' where id = 1 returning *
select * from nnd order by id
alter table nnd drop constraint nnd_ab
insert into nnd values (7,null,null,false),(8,null,null,true),(9,null,null,true)
create unique index nnd_part on nnd (a, b) nulls not distinct where not gone
delete from nnd where id = 7
create unique index nnd_part on nnd (a, b) nulls not distinct where not gone
insert into nnd values (10,null,null,true)
insert into nnd values (11,null,null,false)
insert into nnd values (11,null,null,false) on conflict (a, b) where not gone do update set b = 'moved', id = excluded.id returning *
insert into nnd values (11,null,null,false) on conflict (a, b) do nothing
update nnd set gone = false where id = 8 returning *
update nnd set gone = false where id = 9
update nnd set gone = false where id in (9, 10)
select * from nnd order by id
select indexdef from pg_indexes where tablename = 'nnd' order by indexname
create table nnd2(id int, a int); create unique index nnd2_plain on nnd2 (a); insert into nnd2 values (1,null),(2,null),(3,4);
alter table nnd2 add constraint nnd2_u unique nulls not distinct (a)
delete from nnd2 where id = 1; alter table nnd2 add constraint nnd2_u unique nulls not distinct (a)
insert into nnd2 values (5,null) on conflict (a) do nothing
select conname, pg_get_constraintdef(oid) from pg_constraint where conrelid = 'nnd2'::regclass order by conname

-- Constraints that can wait
create table list(id int primary key, pos int, name text, constraint list_pos unique (pos) deferrable initially immediate);
insert into list values (1,1,'a'),(2,2,'b'),(3,3,'c')
update list set pos = 4 - pos
select * from list order by pos
update list set pos = 1 where id = 2
insert into list values (4,1,'d') on conflict (pos) do nothing
insert into list values (4,1,'d') on conflict do nothing
insert into list values (1,9,'d') on conflict (id) do update set pos = 9 returning *
begin
update list set pos = 1 where id = 2
rollback
begin
set constraints list_pos deferred
update list set pos = 1 where id = 2
insert into list values (5,1,'e')
select id, pos from list where pos = 1 order by id
savepoint s
set constraints list_pos immediate
rollback to savepoint s
update list set pos = 2 where id = 2; delete from list where id = 5;
set constraints list_pos immediate
update list set pos = 9 where id = 2
rollback
begin; set constraints all deferred; update list set pos = 9 where id = 2; commit;
select * from list order by id
begin; set constraints all deferred; update list set pos = 9 where id = 2; update list set pos = 1 where id = 1; commit;
select * from list order by id
set constraints nope deferred
begin; set constraints list_pkey deferred;
rollback
create table seats(room int, seat int, who text, primary key (room, seat) deferrable initially deferred);
insert into seats values (1,1,'a'),(1,2,'b'),(2,1,'c')
update seats set seat = 3 - seat where room = 1 returning *
begin; insert into seats values (1,1,'x'); savepoint a; insert into seats values (2,1,'y'); rollback to a; delete from seats where who = 'a' or who = 'b'; commit;
select * from seats order by room, seat
begin; insert into seats values (2,1,'z'); select count(*) from seats; commit;
begin; insert into seats values (2,1,'z'); set constraints seats_pkey immediate;
rollback
insert into seats values (5,null,'n')
insert into seats values (2,1,'z') on conflict (room, seat) do nothing
insert into seats values (7,7,'p'),(7,7,'q')
create function seat_guard() returns trigger language plpgsql as $$ begin update seats set who = who || '+' where room = new.room and seat = new.seat and who <> new.who; return null; end $$;
create trigger seat_guard after insert or update of seat on seats for each row execute function seat_guard();
update seats set seat = 3 where who = 'x' returning *
begin; insert into seats values (1,3,'dup'); select * from seats order by who; delete from seats where who = 'dup'; commit;
select * from seats order by room, seat, who

-- Foreign keys: which columns to change, and other schemas
create schema core; create schema app;
create table core.users(org int, id int, name text, primary key (org, id)); create table core.plans(id int primary key);
insert into core.users values (1,1,'a'),(1,2,'b'),(2,1,'c'); insert into core.plans values (0),(1),(2);
create table app.docs(id int primary key, org int not null, author int, editor int default 2, plan int default 0 references core.plans on delete set default,
  constraint docs_author foreign key (org, author) references core.users on delete set null (author),
  constraint docs_editor foreign key (org, editor) references core.users (org, id) on delete set default (editor) on update cascade);
insert into app.docs values (1,1,1,1,1),(2,1,2,1,2),(3,2,1,1,1),(4,1,null,null,null)
delete from core.users where org = 1 and id = 1
select * from app.docs order by id
delete from core.users where org = 1 and id = 2
delete from core.users where org = 2
select * from app.docs order by id
delete from core.plans where id = 1
select id, plan from app.docs order by id
delete from core.plans where id = 0
update core.users set id = 5 where org = 1 and id = 2
update app.docs set author = null where org = 1; update core.users set id = 5 where org = 1 and id = 2;
select * from app.docs order by id
insert into app.docs values (9,1,77)
insert into app.docs(id, org, plan) values (9,1,1)
select conname, pg_get_constraintdef(oid) from pg_constraint where conrelid = 'app.docs'::regclass and contype <> 'n' order by conname
create table bad(a int, b int, foreign key (a, b) references core.users on delete set null (c))
create table bad(a int, b int, foreign key (a, b) references core.users on update set null (a))
drop table core.plans cascade
insert into app.docs(id, org, plan) values (9,1,1) returning *
set search_path = app, core
create table notes(id int primary key, org int, u int, foreign key (org, u) references users on delete cascade)
insert into notes values (1,1,5),(2,1,6)
insert into notes values (1,1,5)
set search_path to default
update app.docs set editor = null
delete from core.users where id = 5 returning *
select * from app.notes

-- Functions in CHECK, generated columns and indexes
create function slug(t text) returns text language sql immutable as $$ select trim(both '-' from lower(regexp_replace(t, '[^a-zA-Z0-9]+', '-', 'g'))) $$;
create function major(v text) returns int language plpgsql immutable strict as $$ declare m text[]; begin m := regexp_match(v, '^v?(\d+)\.'); if m is null then return -1; end if; return m[1]::int; end $$;
create function ok_name(t text) returns bool language plpgsql immutable as $$ begin return t !~ '^\s*$' and length(t) < 20; end $$;
create function not_immutable(t text) returns text language plpgsql as $$ begin return t; end $$;
create table posts(id int primary key, title text not null check (ok_name(title)), ver text, slug text generated always as (slug(title)) stored unique, major int generated always as (major(ver)) stored,
  pre text generated always as ((regexp_match(ver, '-([a-z]+)\.?(\d+)?$'))[1]) stored, parts int generated always as (array_length(regexp_split_to_array(ver, '[.-]'), 1)) stored, constraint slug_ok check (slug(title) <> 'admin'));
insert into posts(id, title, ver) values (1,'Hello,  World!','v1.2.3'),(2,'Second','10.0-beta.2'),(3,'Third',null),(4,'4th','x') returning *
insert into posts(id, title) values (5, 'hello world')
insert into posts(id, title) values (5, '  ')
insert into posts(id, title) values (5, ' Admin ')
insert into posts(id, title, slug) values (5, 'a', 'b')
insert into posts(id, title) values (5, 'HELLO world') on conflict (slug) do update set title = excluded.title || '?', ver = 'v2.' returning *
update posts set ver = '3.1-rc' where id = 3 returning major, pre, parts
update posts set title = 'second' where id = 1
update posts set slug = 'x' where id = 1
create table bad(a text, b text generated always as (not_immutable(a)) stored)
create index bad on posts (not_immutable(title))
create unique index posts_major on posts (major(ver)) where id > 1
insert into posts(id, title, ver) values (6, 'six', '3.9')
insert into posts(id, title, ver) values (0, 'zero', '3.9')
create index posts_slug2 on posts (slug(title), id desc); create index posts_low on posts (lower(title) text_pattern_ops, (id % 2));
select id from posts where slug(title) = 'second'
select id, major(ver) from posts where major(ver) = 3 order by id
select id from posts where slug(title) >= 's' order by slug(title) desc, id
delete from posts where slug(title) = 'second' returning id
select id from posts where slug(title) = 'second'
drop function ok_name
create or replace function major(v text) returns int language sql immutable as $$ select 42 $$;
select id, major from posts order by id
update posts set title = title || '.' returning id, major
drop function major(text) cascade
select * from posts order by id
alter table posts add column len int generated always as (length(slug(title)) * 2) stored; select id, len from posts order by id;
alter table posts alter column slug drop expression; update posts set title = 'new' where id = 0; select id, title, slug, len from posts where id = 0;
alter table posts drop constraint slug_ok; insert into posts(id, title, slug) values (7, 'admin', 'x') returning *;
alter table posts add constraint slug_ok check (slug(title) <> 'admin')

-- Triggers and constraints together
create table stock(id int primary key, qty int not null check (qty >= 0), rank int unique deferrable initially deferred, label text generated always as ('q' || qty) stored);
create function stock_b() returns trigger language plpgsql as $$ begin if new.qty is null then new.qty := 0; end if; new.rank := coalesce(new.rank, new.id); return new; end $$;
create function stock_a() returns trigger language plpgsql as $$ begin if new.qty = 13 then update stock set rank = 1 where id = new.id; end if; if new.label <> 'q' || new.qty then raise exception 'label'; end if; return null; end $$;
create trigger stock_b before insert or update on stock for each row execute function stock_b();
create trigger stock_a after insert or update of qty on stock for each row execute function stock_a();
insert into stock(id, qty) values (1,null),(2,5) returning *
insert into stock(id, qty) values (3,-1)
insert into stock(id, qty) values (3,13)
begin; insert into stock(id, qty) values (3,13); update stock set rank = 3 where id = 1; commit;
select * from stock order by id
with u as (update stock set rank = 4 - rank returning id, rank) select * from u order by id
select * from stock order by id

-- Changes to many rows at once, in any order
drop table if exists a, d, p, q, u, n
create table a(id int primary key, x int unique, y int, constraint xy unique (x, y)); insert into a values (1,1,1),(2,2,2),(3,3,3);
update a set x = x + 1
update a set id = id + 1
select * from a order by id
create table d(id int primary key deferrable, x int unique deferrable initially deferred); insert into d values (1,1),(2,2),(3,3);
update d set id = id + 1, x = 4 - x
select * from d order by id
begin; update d set x = 9; select id from d where x = 9 order by id; update d set x = id; commit; select * from d order by id;
begin; insert into d values (10, 9); delete from d where id = 10; insert into d values (11, 9), (12, 9); delete from d where id = 11; commit; select * from d where x = 9;
begin; insert into d values (20, 9); savepoint s; delete from d where id = 20; rollback to s; commit;
select count(*) from d
begin; set constraints all immediate; insert into d values (21, 9);
rollback
begin; insert into d values (22, 9); set constraints all immediate;
rollback
begin; insert into d values (22, 90); set constraints all immediate; set constraints all deferred; insert into d values (23, 90); delete from d where id = 22; commit; select id from d where x = 90;
create table p(a int, b int, c text, primary key (a, b)); create table q(id int primary key, a int, b int, n text default 'def', foreign key (a, b) references p on update cascade on delete set null); create table q2(id int primary key, a int not null default 1, b int default 1, foreign key (a, b) references p on delete set default);
insert into p values (1,1,'d'),(1,2,'x'),(2,1,'y'),(2,2,'z'); insert into q values (1,1,2),(2,1,null),(3,null,9),(4,2,1); insert into q2 values (1,1,2),(2,2,2),(3,2,1);
update p set b = b + 10 where a = 2 and b = 1
delete from p where a = 1 and b = 2
select * from q order by id
select * from q2 order by id
delete from p where a = 2 and b = 2; select * from q2 order by id;
delete from p where a = 1
insert into q values (9, 5, 5)
insert into q values (9, 5, null) returning *
create table self(id int primary key, up int references self on delete cascade, alt int references self on delete set null); insert into self values (1,null,null),(2,1,1),(3,2,1),(4,null,2),(5,4,5);
delete from self where id = 1 returning id; select * from self order by id;
update self set up = 77 where id = 4
insert into self values (10, 11, null), (11, 10, null); select id from self where id > 9 order by id;
create table df(id int primary key, r int references df deferrable initially deferred)
create table rs(id int primary key, r int references a on delete restrict); insert into rs values (1, 2); delete from a where id = 2;
delete from a where id = 2 or id = 3
truncate a
truncate a cascade; select count(*) from rs;
create table g(id int primary key, a int, b text generated always as (case when a > 0 then 'p' || a else null end) stored, c int[] generated always as (array[a, a * 2]) stored, check (b <> 'p13')); create index gb on g (b); create unique index gc on g ((c[2])) where a > 5;
insert into g values (1, 1), (2, -1), (3, 6); insert into g values (4, 13);
insert into g(id, a) values (4, 6)
update g set a = 7 where id = 3 returning *
select id from g where b = 'p7'
select id from g where b is null
insert into g(id, a) values (1, 5) on conflict (id) do update set a = excluded.a + 1 returning *
insert into g(id, a) values (9, 8) returning b, c
create table u(id int primary key, e text, t text, d bool); create unique index ue on u (lower(e)) where not d; insert into u values (1, 'A@x', 't', false), (2, 'a@X', 't', true);
insert into u values (3, 'a@x', 't', false)
insert into u values (3, 'a@x', 't', false) on conflict do nothing
update u set d = false where id = 2
update u set d = true where id = 1; update u set d = false where id = 2; select * from u where lower(e) = 'a@x' order by id;
create table nn(id int, k text, unique nulls not distinct (k), unique (id)); insert into nn values (null, null), (null, 'a'); insert into nn values (1, null);
select * from nn where k is null
insert into nn values (3, null) on conflict (k) do update set id = coalesce(nn.id, 0) + excluded.id returning *
begin; insert into nn values (8, 'z'); savepoint a; delete from nn where k is null; insert into nn values (9, null); rollback to a; insert into nn values (10, null);
rollback
create table chk(a int, b int, check (a < b or b is null), constraint pos check (a > 0) ); insert into chk values (1, null), (null, 1), (1, 2); insert into chk values (3, 2);
insert into chk values (-3, -2)
alter table chk add constraint n check (b is not null)
alter table chk add constraint n check (a is distinct from 5); insert into chk values (5, 6);
alter table chk alter column b set not null
update chk set b = 100 where b is null; alter table chk alter column b set not null; insert into chk values (1, null);
create table dp(id int, constraint dpk primary key (id) deferrable)
begin; set constraints pos deferred;
rollback
insert into dp values (1) on conflict on constraint dpk do nothing
insert into dp values (1) on conflict (id) do nothing
insert into dp values (1) on conflict do nothing
