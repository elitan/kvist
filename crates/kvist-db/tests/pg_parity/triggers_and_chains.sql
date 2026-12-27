-- A chain over four tables: BEFORE changes or skips rows, AFTER writes to the next table
create table accounts(id int primary key, owner text not null, balance numeric(12,2) not null default 0, version int not null default 1, status text not null default 'open');
create table entries(id serial primary key, account_id int not null references accounts(id) on delete cascade, amount numeric(12,2) not null, note text);
create table audit(seq serial primary key, tbl text, op text, lvl text, old_data jsonb, new_data jsonb);
create table totals(owner text primary key, balance numeric(14,2) not null, changes int not null default 0);
create function entries_before() returns trigger language plpgsql as $$
  begin
    if new.amount = 0 then return null; end if;
    new.note := coalesce(nullif(trim(new.note), ''), 'auto:' || new.amount);
    if tg_op = 'UPDATE' and new.account_id <> old.account_id then
      raise exception 'entry % cannot move', old.id using errcode = 'check_violation', hint = 'Delete it.';
    end if;
    return new;
  end $$;
create function entries_after() returns trigger language plpgsql as $$
  begin
    if tg_op = 'INSERT' then
      update accounts set balance = balance + new.amount where id = new.account_id;
    elsif tg_op = 'UPDATE' then
      update accounts set balance = balance - old.amount + new.amount where id = new.account_id;
    else
      update accounts set balance = balance - old.amount where id = old.account_id;
    end if;
    return null;
  end $$;
create function accounts_before() returns trigger language plpgsql as $$
  begin
    new.version := old.version + 1;
    new.status := case when new.balance < 0 then 'overdrawn' else 'open' end;
    return new;
  end $$;
create function accounts_after() returns trigger language plpgsql as $$
  begin
    insert into totals as t (owner, balance, changes) values (new.owner, new.balance - old.balance, 1)
      on conflict (owner) do update set balance = t.balance + excluded.balance, changes = t.changes + 1;
    return null;
  end $$;
create function log_row() returns trigger language plpgsql as $$
  begin
    insert into audit(tbl, op, lvl, old_data, new_data) values (tg_table_name, tg_op, tg_level, to_jsonb(old), to_jsonb(new));
    return coalesce(new, old);
  end $$;
create trigger b_entries before insert or update on entries for each row execute function entries_before();
create trigger a_entries after insert or update or delete on entries for each row execute function entries_after();
create trigger b_accounts before update of balance on accounts for each row when (old.balance is distinct from new.balance) execute function accounts_before();
create trigger a_accounts after update on accounts for each row when (old.balance is distinct from new.balance) execute function accounts_after();
create trigger z_log after insert or update or delete on accounts for each row execute function log_row();
insert into accounts(id, owner) values (1,'ann'),(2,'ann'),(3,'bob')
insert into entries(account_id, amount, note) values (1,100,null),(1,-30,'  '),(2,0,'skipped'),(3,-5,'fee'),(2,12.5,'gift') returning id, account_id, amount, note
select * from accounts order by id
select * from totals order by owner
select seq, tbl, op, lvl, (old_data->>'balance')::numeric(12,2) as o, (new_data->>'balance')::numeric(12,2) as n, new_data->>'version' as v from audit order by seq
update entries set amount = amount * 2 where account_id = 1 returning id, amount, note
update entries set amount = 0 where id = 1 returning *
update entries set account_id = 2 where id = 1
update accounts set status = 'closed' where id = 1 returning version, status
update accounts set balance = balance, status = 'kept' where id = 1 returning version, status
update accounts set owner = 'cat', balance = 1 where id = 3 returning *
delete from entries where note = 'fee' returning *
select * from accounts order by id
select * from totals order by owner
-- A foreign key deletes the entries, whose triggers find no account anymore
delete from accounts where id = 1 returning *
select * from entries order by id
select count(*), max(seq) from audit
select seq, op, old_data - 'balance' as o, new_data from audit where op = 'DELETE' order by seq

-- Savepoints undo all that triggers did
begin
savepoint a
insert into entries(account_id, amount) values (2, 7),(3, 8)
select id, balance, version from accounts order by id
savepoint b
delete from entries where account_id = 2
select id, balance, version from accounts order by id
rollback to savepoint b
select id, balance, version from accounts order by id
select owner, balance, changes from totals order by owner
insert into entries(account_id, amount) values (99, 1)
rollback to savepoint a
select id, balance, version from accounts order by id
select owner, balance, changes from totals order by owner
select count(*) from audit
release savepoint a
commit
select id, balance, version from accounts order by id

-- Transition tables hold the final rows, and see each statement by itself
create table items(id int primary key, grp text, qty int, price numeric(10,2), total numeric(12,2) generated always as (qty * price) stored);
create table summary(n serial, op text, olds text, news text, diff numeric);
create function sum_ins() returns trigger language plpgsql as $$
  begin
    insert into summary(op, olds, news, diff) select tg_op, null, string_agg(id || ':' || qty || ':' || total, ',' order by id), sum(total) from new_rows;
    return null;
  end $$;
create function sum_upd() returns trigger language plpgsql as $$
  declare d numeric;
  begin
    select sum(n.total - o.total) into d from new_rows n join old_rows o using (id);
    insert into summary(op, olds, news, diff)
      select tg_op, (select string_agg(id || ':' || total, ',' order by id) from old_rows), (select string_agg(id || ':' || total, ',' order by id) from new_rows), d;
    return null;
  end $$;
create function sum_del() returns trigger language plpgsql as $$
  begin
    insert into summary(op, olds, diff) select tg_op, string_agg(id::text, ',' order by id), -sum(total) from old_rows;
    return null;
  end $$;
create function cap_qty() returns trigger language plpgsql as $$
  begin
    if new.grp = 'skip' then return null; end if;
    new.qty := least(new.qty, 10);
    return new;
  end $$;
create trigger t_cap before insert or update on items for each row execute function cap_qty();
create trigger t_ins after insert on items referencing new table as new_rows for each statement execute function sum_ins();
create trigger t_upd after update on items referencing old table as old_rows new table as new_rows for each statement execute function sum_upd();
create trigger t_del after delete on items referencing old table as old_rows for each statement execute function sum_del();
insert into items(id, grp, qty, price) values (1,'a',5,1.5),(2,'a',50,2),(3,'skip',1,1),(4,'b',null,3)
update items set qty = qty + 4 where grp = 'a'
update items set qty = 1 where false
delete from items where id > 100
insert into items(id, grp, qty, price) values (1,'a',2,9),(5,'c',1,1) on conflict (id) do update set price = excluded.price, qty = excluded.qty returning *
insert into items(id, grp, qty, price) values (1,'a',2,9) on conflict do nothing
insert into items(id, grp, qty, price) select g, 'skip', 1, 1 from generate_series(10,12) g
with gone as (delete from items where id = 2 returning *), more as (insert into items(id, grp, qty, price) select id + 100, grp, qty, price from gone returning id) select * from more
truncate items
select * from summary order by n

-- UPDATE OF looks at the columns in SET, not at the values, and not at what BEFORE changed
create table cols(id int primary key, a int, b int, c int generated always as (a + 1) stored);
create table fired(n serial, what text);
create function note_it() returns trigger language plpgsql as $$
  begin
    insert into fired(what) values (tg_name || ' ' || tg_when || ' ' || tg_op || ' ' || tg_level || ' ' || tg_nargs || coalesce(' ' || tg_argv[0], '') || coalesce(' ' || array_to_string(tg_argv, '+'), ''));
    return case when tg_op = 'DELETE' then old else new end;
  end $$;
create function set_b() returns trigger language plpgsql as $$ begin new.b := 100; return new; end $$;
create trigger c1 after update of a on cols for each row execute function note_it();
create trigger c2 after update of b on cols for each row execute function note_it('x');
create trigger c3 after update of c on cols for each row execute function note_it('x', 'y z');
create trigger c4 after update of b on cols for each statement execute function note_it(1, 2.5);
create trigger c5 before update of a on cols for each row execute function set_b();
create trigger c6 after update on cols for each row when (old.b is distinct from new.b) execute function note_it('when');
create trigger c7 after update on cols for each row when (old.* is distinct from new.*) execute function note_it('row');
insert into cols values (1,1,1),(2,2,2)
update cols set a = a where id = 1
update cols set b = b where id = 1
update cols set b = 7
insert into cols values (1,5,5) on conflict (id) do update set b = excluded.b
select what from fired order by n
select * from cols order by id
delete from fired

-- The order of all kinds of triggers in one statement
create table ord(id int primary key, v int);
create trigger b_stmt before insert or update or delete on ord for each statement execute function note_it();
create trigger a_stmt after insert or update or delete on ord for each statement execute function note_it();
create trigger b_row2 before insert or update or delete on ord for each row execute function note_it();
create trigger b_row1 before insert or update or delete on ord for each row execute function note_it();
create trigger a_row2 after insert or update or delete on ord for each row execute function note_it();
create trigger a_row1 after insert or update or delete on ord for each row execute function note_it();
insert into ord values (1,1),(2,2)
insert into ord values (1,1),(3,3) on conflict (id) do update set v = 10
insert into ord values (1,1),(4,4) on conflict do nothing
update ord set v = v + 1 where id < 3
delete from ord where id = 1
delete from ord where id = 77
select what from fired order by n
select * from ord order by id
delete from fired

-- INSTEAD OF on a view over a join
create table people(id int primary key, name text, deleted bool not null default false);
create table emails(person int references people(id) on delete cascade, email text, primary key(person, email));
create view contacts as select p.id, p.name, e.email from people p left join emails e on e.person = p.id where not p.deleted;
create function contacts_write() returns trigger language plpgsql as $$
  begin
    if tg_op = 'DELETE' then
      update people set deleted = true where id = old.id and not deleted;
      if not found then return null; end if;
      return old;
    elsif tg_op = 'UPDATE' then
      if new.name = 'nobody' then return null; end if;
      update people set name = new.name where id = old.id;
      update emails set email = new.email where person = old.id and email = old.email;
      new.name := upper(new.name);
      return new;
    end if;
    insert into people(id, name) values (new.id, new.name) on conflict (id) do nothing;
    if new.email is not null then insert into emails values (new.id, new.email); end if;
    return new;
  end $$;
create trigger contacts_iud instead of insert or update or delete on contacts for each row execute function contacts_write();
insert into contacts values (1,'ann','ann@a'),(1,'ann','ann@b'),(2,'bob',null) returning *
insert into contacts(id, name) select 3, 'cat' returning id, email
select * from contacts order by id, email
update contacts set name = name || '!', email = replace(email, '@', '.') where id = 1 returning id, name, email
update contacts set name = 'nobody'
delete from contacts where id = 1 returning *
delete from contacts c using people p where p.id = c.id and p.name = 'cat' returning c.id, p.name
select * from contacts order by id, email
select * from people order by id
drop trigger contacts_iud on contacts

-- A block with an exception handler undoes only what it did itself
create table src(id int primary key, v text);
create table dst(id int primary key, v text check (v <> 'bad'));
create table problems(n serial primary key, state text, msg text, con text, tab text);
create function copy_row() returns trigger language plpgsql as $$
  declare s text; m text; c text; t text;
  begin
    new.v := new.v || '';
    begin
      insert into dst values (new.id * 1000, 'first');
      insert into dst values (new.id, new.v);
      delete from dst where id = new.id * 1000;
    exception
      when check_violation or unique_violation then
        get stacked diagnostics s = returned_sqlstate, m = message_text, c = constraint_name, t = table_name;
        insert into problems(state, msg, con, tab) values (s, m, c, t);
        new.v := 'failed: ' || sqlstate;
      when division_by_zero then null;
    end;
    return new;
  end $$;
create trigger copy_row before insert on src for each row execute function copy_row();
insert into dst values (2, 'here')
insert into src values (1,'ok'),(2,'dup'),(3,'bad'),(4,'fine') returning *
select * from dst order by id
select * from problems order by n
insert into src values (5,'ok'),(1,'again')
select * from dst order by id
begin; insert into src values (6,'six'); savepoint s; insert into src values (7,'bad'); rollback to s; insert into src values (8,'bad'); commit;
select * from src order by id
select * from dst order by id
select state, tab from problems order by n

-- Triggers that write to their own table
create table tree(id int primary key, parent int references tree(id) on delete cascade, depth int not null default 0, kids int not null default 0);
create function tree_ins() returns trigger language plpgsql as $$
  begin
    select depth + 1 into new.depth from tree where id = new.parent;
    new.depth := coalesce(new.depth, 0);
    return new;
  end $$;
create function tree_count() returns trigger language plpgsql as $$
  begin
    update tree set kids = kids + case tg_op when 'INSERT' then 1 else -1 end where id = coalesce(new.parent, old.parent);
    return null;
  end $$;
create trigger tree_ins before insert on tree for each row execute function tree_ins();
create trigger tree_count after insert or delete on tree for each row execute function tree_count();
insert into tree(id, parent) values (1,null),(2,1),(3,2),(4,2),(5,1)
select * from tree order by id
delete from tree where id = 3
select * from tree order by id
delete from tree where id = 2 returning id, kids
select * from tree order by id
create function self_change() returns trigger language plpgsql as $$ begin update tree set kids = 50 where id = old.id; return old; end $$;
create trigger self_change before delete on tree for each row execute function self_change();
delete from tree where id = 5
drop trigger self_change on tree

-- What a trigger may return, and what it sees
create table rets(id int primary key, v int);
create function no_return() returns trigger language plpgsql as $$ begin new.v := 1; end $$;
create function other_row() returns trigger language plpgsql as $$ declare r record; begin select 1 as x into r; return r; end $$;
create function see_count() returns trigger language plpgsql as $$ begin new.v := (select count(*) from rets); return new; end $$;
create trigger r before insert on rets for each row execute function no_return();
insert into rets values (1,1)
drop trigger r on rets; create trigger r before insert on rets for each row execute function other_row();
insert into rets values (1,1)
drop trigger r on rets; create trigger r before insert on rets for each row execute function see_count();
insert into rets values (1,-1),(2,-1),(3,-1) returning *
insert into rets select g, -1 from generate_series(4,5) g returning *
create or replace trigger r after insert on rets for each row execute function no_return();
insert into rets values (6,1)
select * from rets order by id
create trigger r before insert on rets for each row execute function see_count();
create trigger bad after insert on rets for each row when (old.v > 1) execute function see_count();
create trigger bad before insert on rets for each statement when (new.v > 1) execute function see_count();
create trigger bad before update on rets referencing old table as o for each row execute function see_count();
create trigger bad instead of insert on rets for each row execute function see_count();
create trigger bad before update of nope on rets for each row execute function see_count();
create trigger bad before update on nope for each row execute function see_count();
drop trigger nope on rets
drop trigger if exists nope on rets
drop function see_count()
select see_count()

-- Session state and errors in triggers
create table strict_t(id int primary key, v int);
create function strict_f() returns trigger language plpgsql as $$
  begin
    if new.v > 10 then raise exception using message = format('%s is too much', new.v), detail = format('row %s', new.id), errcode = 'P0042', table = tg_table_name, column = 'v'; end if;
    assert new.v is not null, 'v is null';
    new.v := 100 / new.v;
    return new;
  end $$;
create trigger strict_f before insert or update on strict_t for each row execute function strict_f();
insert into strict_t values (1,5),(2,11)
insert into strict_t values (1,5),(2,0)
insert into strict_t values (1,5),(2,null)
insert into strict_t values (1,5),(2,7) returning *
update strict_t set v = v - 14 returning *
select * from strict_t
select tgname, tgenabled, tgtype, tgnargs from pg_trigger where not tgisinternal and tgrelid = 'cols'::regclass order by tgname
select pg_get_triggerdef(oid) from pg_trigger where not tgisinternal and tgrelid in ('cols'::regclass, 'items'::regclass, 'accounts'::regclass) order by tgname

-- Changes to keys that foreign keys pass on, with triggers on each side
create table par(id int primary key, v text);
create table chi(id int primary key, pid int default 0 references par(id) on update cascade on delete set default, v text);
create table chi2(id int primary key, pid int references par(id) on update cascade on delete set null);
create function log_change() returns trigger language plpgsql as $$
  begin
    insert into fired(what) values (tg_table_name || ' ' || tg_op || ' ' || coalesce(old::text, '-') || ' ' || coalesce(new::text, '-'));
    return coalesce(new, old);
  end $$;
create function log_tables() returns trigger language plpgsql as $$
  begin
    insert into fired(what) select tg_table_name || ' all ' || (select count(*) from o) || ' ' || (select string_agg(n::text, ',' order by n.id) from n);
    return null;
  end $$;
create trigger p_log after update or delete on par for each row execute function log_change();
create trigger c_log before update or delete on chi for each row execute function log_change();
create trigger c2_log after update of pid on chi2 for each row execute function log_change();
create trigger c2_all after update on chi2 referencing old table as o new table as n for each statement execute function log_tables();
insert into par values (0,'zero'),(1,'one'),(2,'two'); insert into chi values (1,1,'a'),(2,1,'b'),(3,2,'c'); insert into chi2 values (1,1),(2,2),(3,1);
update par set id = 10 where id = 1
select what from fired order by n
delete from fired
delete from par where id = 10
select what from fired order by n
select * from chi order by id
select * from chi2 order by id
create function keep() returns trigger language plpgsql as $$ begin return null; end $$;
create trigger c_keep before update on chi for each row execute function keep();
delete from par where id = 2
select * from chi where id = 3

-- Depth and order, also of what foreign keys do
drop table if exists t1, t2, s, k, e, r
create table lg(n serial, m text)
create function say() returns trigger language plpgsql as $$ begin insert into lg(m) values (tg_table_name || '.' || tg_name || ' ' || tg_op || ' ' || tg_level || ' d' || pg_trigger_depth()); if tg_level = 'STATEMENT' or tg_when = 'AFTER' then return null; end if; return case when tg_op = 'DELETE' then old else new end; end $$;
create table a(id int primary key); create table b(id int primary key, a int references a on delete cascade on update cascade); create table c(id int primary key, b int references b on delete cascade, a int references a on delete set null);
create trigger t_a after delete or update on a for each row execute function say(); create trigger t_as after delete or update on a for each statement execute function say(); create trigger t_b after delete or update on b for each row execute function say(); create trigger t_bb before delete or update on b for each row execute function say(); create trigger t_bs after delete on b for each statement execute function say(); create trigger t_bbs before delete on b for each statement execute function say(); create trigger t_c after delete or update on c for each row execute function say(); create trigger t_cs after delete on c for each statement execute function say();
insert into a values (1),(2); insert into b values (1,1),(2,1),(3,2); insert into c values (1,1,1),(2,2,null),(3,3,1),(4,3,null)
delete from a where id = 1
select m from lg order by n
truncate lg
update a set id = 5 where id = 2
select m from lg order by n
truncate lg
delete from a
select m from lg order by n
truncate lg
insert into a values (1); insert into a values (2),(1) on conflict do nothing; select count(*) from lg
-- nested statement inside trigger
create table t1(id int primary key, v int); create table t2(id int primary key, v int);
create function f1() returns trigger language plpgsql as $$ declare n int; begin update t2 set v = v + new.v where id <= new.id; get diagnostics n = row_count; insert into lg(m) values ('rows ' || n || found::text); insert into t2 values (new.id + 10, new.v) on conflict (id) do update set v = t2.v + 100; return new; end $$;
create trigger x after insert or update on t1 for each row execute function f1();
insert into t2 values (1,0),(2,0); insert into t1 values (1,1),(2,2); update t1 set v = 5;
select * from t2 order by id
select m from lg order by n
-- recursion
create table r(id int primary key, d int); create function rf() returns trigger language plpgsql as $$ begin if new.d > 0 then insert into r values (new.id * 10, new.d - 1); insert into r values (new.id * 10 + 1, new.d - 1); end if; insert into lg(m) values ('r' || new.id || ' ' || pg_trigger_depth()); return null; end $$; create trigger rf after insert on r for each row execute function rf();
truncate lg; insert into r values (1, 2), (2, 1);
select * from r order by id
select m from lg order by n
-- transition tables with row triggers and joins; statement called twice
create table s(id int primary key, v int); create function sf() returns trigger language plpgsql as $$ declare c int; begin select count(*) into c from nt; insert into lg(m) values (tg_op || new.id || ' of ' || c || ' avg ' || (select round(avg(v), 2) from nt)); return null; end $$; create trigger sf after insert on s referencing new table as nt for each row execute function sf(); create trigger su after update on s referencing new table as nt for each row execute function sf();
truncate lg; insert into s values (1,1),(2,4); insert into s values (3,3); insert into s values (3,9),(4,1) on conflict (id) do update set v = excluded.v;
insert into s values (7,7);
with x as (update s set v = 0 where id = 7 returning *) insert into s select id + 100, v from x
select m from lg order by n
-- update moving pk, before trigger changing key
create table k(id int primary key, v text unique); create function kf() returns trigger language plpgsql as $$ begin new.id := new.id + 100; new.v := new.v || new.id; return new; end $$; create trigger kf before insert or update on k for each row execute function kf();
insert into k values (1,'a'),(2,'b') returning *
insert into k values (1,'z') on conflict (id) do update set v = 'conf' returning *
update k set v = 'c' where id = 102 returning *
select * from k order by id
insert into k values (101,'a') on conflict (id) do nothing
select id from k where v = 'c202'
-- error in after trigger undone in block
create table e(id int primary key); create function ef() returns trigger language plpgsql as $$ begin if new.id = 3 then raise exception 'three'; end if; insert into lg(m) values ('e' || new.id); return null; end $$; create trigger ef after insert on e for each row execute function ef();
truncate lg
create function tryit(n int) returns text language plpgsql as $$ begin insert into e select generate_series(1, n); return 'ok'; exception when raise_exception then return 'caught ' || sqlerrm || ' ' || (select count(*) from e); end $$;
select tryit(4)
select tryit(2)
select (select count(*) from e), (select string_agg(m, ',' order by n) from lg)
begin; savepoint a; insert into e values (9); savepoint b; insert into e values (8); release b; rollback to a; insert into e values (7); commit; select string_agg(m, ',' order by n) from lg; select * from e order by id;
-- copy
create table cp(id int, v text default 'd'); create trigger cp1 before insert on cp for each row execute function say();
-- serial columns in triggers
create table seqt(id serial primary key, v text); create function sq() returns trigger language plpgsql as $$ begin insert into lg(m) values ('id ' || new.id); new.v := lower(new.v); return new; end $$; create trigger sq before insert on seqt for each row execute function sq();
insert into seqt(v) values ('A'),('B') returning id, v
insert into seqt(v) select 'C' || g from generate_series(1, 2) g returning id, v
select string_agg(m, ',' order by n) from lg
-- not null and checks after before-trigger
create table nn(id int primary key, v int not null, w int check (w > 0)); create function nf() returns trigger language plpgsql as $$ begin new.v := coalesce(new.v, 1); new.w := abs(new.w); return new; end $$; create trigger nf before insert or update on nn for each row execute function nf();
insert into nn values (1, null, -5), (2, 2, null) returning *
update nn set v = null, w = -w returning *
insert into nn(id) values (3) returning *
-- column default / generated seen by before trigger
create table g(id int primary key, a int default 7, b int generated always as (a * 2) stored); create function gf() returns trigger language plpgsql as $$ begin insert into lg(m) values ('g ' || coalesce(new.a::text, '-') || ' ' || coalesce(new.b::text, '-') || case when tg_op = 'UPDATE' then ' ' || old.b else '' end); new.a := new.a + 1; return new; end $$; create trigger gf before insert or update on g for each row execute function gf();
truncate lg; insert into g(id) values (1) returning *; insert into g values (2, 1) returning *; update g set a = 10 where id = 1 returning *;
select m from lg order by n
create or replace function gf() returns trigger language plpgsql as $$ begin new.b := 999; return new; end $$;
insert into g values (3, 1) returning *
update g set a = a where id = 3 returning *
