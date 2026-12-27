//! `CREATE TYPE name AS (...)`, values of such types, and `(expr).field`.

mod common;

use common::{code, rows as q, run, sess, store};
use kvist_sql::Session;
use kvist_store::KvistStore;

const TICKETS: &str = "
    CREATE TYPE contact AS (name text, phone varchar(12));
    CREATE TYPE ticket_info AS (priority_level int, owner contact, tags text[], due date);
    CREATE TABLE tickets (id int PRIMARY KEY, info ticket_info);
    INSERT INTO tickets VALUES
      (1, ROW(3, ROW('Ann', '555'), ARRAY['a','b'], '2026-01-02')),
      (2, ROW(1, ROW('Bo B', NULL), NULL, NULL)::ticket_info),
      (3, NULL);";

fn session(sql: &str) -> (KvistStore, Session) {
    let st = store();
    let mut s = sess(&st);
    run(&mut s, sql);
    (st, s)
}

#[test]
fn fields_of_a_column() {
    let (_d, mut s) = session(TICKETS);
    assert_eq!(
        q(&mut s, "SELECT id, info FROM tickets ORDER BY id"),
        "1|(3,\"(Ann,555)\",\"{a,b}\",2026-01-02)\n2|(1,\"(\"\"Bo B\"\",)\",,)\n3|~"
    );
    let fields = "SELECT (t.info).priority_level, (info).owner, ((info).owner).name,
        (info).owner.phone, (info).tags[2], (info).due + 1 FROM tickets t ORDER BY id";
    assert_eq!(
        q(&mut s, fields),
        "3|(Ann,555)|Ann|555|b|2026-01-03\n1|(\"Bo B\",)|Bo B|~|~|~\n~|~|~|~|~|~"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM tickets WHERE (info).priority_level > 1"
        ),
        "1"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM tickets ORDER BY (info).priority_level NULLS FIRST"
        ),
        "3\n2\n1"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT (info).priority_level, count(*) FROM tickets GROUP BY (info).priority_level
             ORDER BY 1"
        ),
        "1|1\n3|1\n~|1"
    );
    assert_eq!(code(&mut s, "SELECT (info).nothing FROM tickets"), "42703");
    assert_eq!(code(&mut s, "SELECT (id).x FROM tickets"), "42809");
}

#[test]
fn columns_are_named_after_the_field() {
    let (_d, mut s) = session(TICKETS);
    let result = s.execute_sql("SELECT (info).priority_level, (info).owner.name FROM tickets");
    let names: Vec<_> = (result.unwrap()[0].columns.iter().map(|c| c.name.clone())).collect();
    assert_eq!(names, ["priority_level", "name"]);
    let result = s.execute_sql("SELECT (info).* FROM tickets WHERE id = 1");
    let result = result.unwrap().remove(0);
    let names: Vec<_> = (result.columns.iter().map(|c| c.name.clone())).collect();
    assert_eq!(names, ["priority_level", "owner", "tags", "due"]);
    assert_eq!(
        q(&mut s, "SELECT id, (info).* FROM tickets WHERE id = 1"),
        "1|3|(Ann,555)|{a,b}|2026-01-02"
    );
}

#[test]
fn rows_and_casts() {
    let (_d, mut s) = session("CREATE TYPE my_type AS (n int, t text)");
    for (sql, expected) in [
        ("SELECT ROW(1, 'a')::my_type", "(1,a)"),
        ("SELECT (ROW(1, 'a')::my_type).t", "a"),
        ("SELECT ROW('7', 'a')::my_type", "(7,a)"),
        ("SELECT (1, 'a')::my_type", "(1,a)"),
        ("SELECT CAST(ROW(1, NULL) AS my_type)", "(1,)"),
        (
            "SELECT '(5,\"x \"\"y\"\"\")'::my_type",
            "(5,\"x \"\"y\"\"\")",
        ),
        ("SELECT ('(5,)'::my_type).t IS NULL", "t"),
        ("SELECT ROW(1, 'a')::my_type::text", "(1,a)"),
        ("SELECT ROW(1, 'a')::my_type = ROW(1, 'a')::my_type", "t"),
        ("SELECT ROW(1, 'a')::my_type < ROW(1, 'b')::my_type", "t"),
        ("SELECT ROW(2, 'a')::my_type > ROW(10, 'a')::my_type", "f"),
        ("SELECT ROW(1, NULL)::my_type IS NULL", "f"),
        ("SELECT ROW(1, NULL)::my_type IS NOT NULL", "f"),
        ("SELECT ROW(NULL, NULL)::my_type IS NULL", "t"),
        ("SELECT NULL::my_type IS NULL", "t"),
        (
            "SELECT (ARRAY[ROW(1,'a')::my_type, ROW(2,'b')])[2]",
            "(2,b)",
        ),
        (
            "SELECT ((ARRAY[ROW(1,'a')::my_type, ROW(2,'b')::my_type])[2]).t",
            "b",
        ),
        (
            "SELECT to_jsonb(ROW(1, 'a')::my_type)",
            "{\"n\": 1, \"t\": \"a\"}",
        ),
        ("SELECT pg_typeof(ROW(1, 'a')::my_type)", "my_type"),
        (
            "SELECT max((x).n) FROM (VALUES (ROW(1,'a')::my_type), (ROW(4,'b')::my_type)) v(x)",
            "4",
        ),
        (
            "SELECT DISTINCT x FROM (VALUES (ROW(1,'a')::my_type), (ROW(1,'a')::my_type)) v(x)",
            "(1,a)",
        ),
    ] {
        assert_eq!(q(&mut s, sql), expected, "{sql}");
    }
    assert_eq!(code(&mut s, "SELECT ROW(1)::my_type"), "42846");
    assert_eq!(code(&mut s, "SELECT ROW('x', 'a')::my_type"), "22P02");
    assert_eq!(code(&mut s, "SELECT '(1,2,3)'::my_type"), "22P02");
    assert_eq!(code(&mut s, "SELECT 'x'::my_type"), "22P02");
}

#[test]
fn rows_of_tables() {
    let (_d, mut s) = session(
        "CREATE TABLE people (id int PRIMARY KEY, name text, born date);
         INSERT INTO people VALUES (1, 'Ann', '1990-05-06'), (2, 'Bo', NULL);
         CREATE FUNCTION person(i int) RETURNS people LANGUAGE sql AS
           'SELECT * FROM people WHERE id = i';
         CREATE FUNCTION older(p people) RETURNS date LANGUAGE sql AS
           'SELECT (p).born + 365';",
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT (p).name, (p).born FROM people p ORDER BY id"
        ),
        "Ann|1990-05-06\nBo|~"
    );
    assert_eq!(q(&mut s, "SELECT (person(1)).name"), "Ann");
    assert_eq!(
        q(&mut s, "SELECT (person(id)).born FROM people WHERE id = 1"),
        "1990-05-06"
    );
    assert_eq!(
        q(&mut s, "SELECT older(p) FROM people p WHERE id = 1"),
        "1991-05-06"
    );
    assert_eq!(code(&mut s, "SELECT (person(1)).nothing"), "42703");
    assert_eq!(code(&mut s, "SELECT (p).nothing FROM people p"), "42703");
}

#[test]
fn functions_take_and_return_them() {
    let (_d, mut s) = session(
        "CREATE TYPE contact_info AS (contact_date date, note text);
         CREATE FUNCTION my_func(x int) RETURNS contact_info LANGUAGE plpgsql AS $$
         DECLARE r contact_info;
         BEGIN
           r.contact_date := date '2026-01-01' + x;
           r.note := 'day ' || x;
           RETURN r;
         END $$;
         CREATE FUNCTION as_row(x int) RETURNS contact_info LANGUAGE plpgsql AS $$
         BEGIN RETURN ROW('2026-02-03', x::text); END $$;
         CREATE FUNCTION in_sql(x int) RETURNS contact_info LANGUAGE sql AS
           $$ SELECT date '2026-03-04', 'sql ' || x $$;
         CREATE FUNCTION note_of(c contact_info) RETURNS text LANGUAGE plpgsql AS $$
         BEGIN RETURN (c).note || '/' || c.contact_date; END $$;
         CREATE FUNCTION many(n int) RETURNS SETOF contact_info LANGUAGE plpgsql AS $$
         DECLARE r contact_info;
         BEGIN
           FOR i IN 1..n LOOP
             r := my_func(i);
             RETURN NEXT r;
           END LOOP;
         END $$;
         CREATE FUNCTION nothing() RETURNS contact_info LANGUAGE plpgsql AS $$
         BEGIN RETURN NULL; END $$;",
    );
    for (sql, expected) in [
        ("SELECT my_func(2)", "(2026-01-03,\"day 2\")"),
        ("SELECT (my_func(2)).contact_date", "2026-01-03"),
        ("SELECT * FROM my_func(2)", "2026-01-03|day 2"),
        ("SELECT note FROM my_func(3) f", "day 3"),
        (
            "SELECT (as_row(7)).note, (as_row(7)).contact_date",
            "7|2026-02-03",
        ),
        ("SELECT (in_sql(1)).note", "sql 1"),
        ("SELECT note_of(my_func(1))", "day 1/2026-01-02"),
        ("SELECT note_of(ROW('2026-05-05', 'x'))", "x/2026-05-05"),
        (
            "SELECT note_of(ROW('2026-05-05', 'x')::contact_info)",
            "x/2026-05-05",
        ),
        (
            "SELECT * FROM many(2)",
            "2026-01-02|day 1\n2026-01-03|day 2",
        ),
        ("SELECT nothing() IS NULL", "t"),
        ("SELECT (nothing()).note IS NULL", "t"),
        ("SELECT (my_func(2)).*", "2026-01-03|day 2"),
    ] {
        assert_eq!(q(&mut s, sql), expected, "{sql}");
    }
    assert_eq!(code(&mut s, "SELECT (my_func(1)).nothing"), "42703");
}

#[test]
fn variables_in_plpgsql() {
    let (_d, mut s) = session(TICKETS);
    run(
        &mut s,
        "CREATE FUNCTION describe(i int) RETURNS text LANGUAGE plpgsql AS $$
         DECLARE
           t tickets%ROWTYPE;
           new_info ticket_info;
           c contact;
           level int;
         BEGIN
           SELECT * INTO t FROM tickets WHERE id = i;
           new_info := t.info;
           SELECT ((x.info).owner).* INTO c FROM tickets x WHERE x.id = i;
           level := (t.info).priority_level + 1;
           new_info.priority_level := level * 10;
           UPDATE tickets SET info = new_info WHERE id = i;
           RETURN format('%s %s %s', level, c.name, (new_info).priority_level);
         END $$;
         CREATE FUNCTION set_owner() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
           IF (NEW.info).owner IS NULL THEN
             NEW.info := ROW((NEW.info).priority_level, ROW('nobody', NULL), NULL, NULL);
           END IF;
           RETURN NEW;
         END $$;
         CREATE TRIGGER own BEFORE INSERT ON tickets FOR EACH ROW EXECUTE FUNCTION set_owner();",
    );
    let sql = "SELECT describe(1)";
    assert_eq!(q(&mut s, sql), "4 Ann 40");
    assert_eq!(
        q(&mut s, "SELECT info FROM tickets WHERE id = 1"),
        "(40,\"(Ann,555)\",\"{a,b}\",2026-01-02)"
    );
    run(
        &mut s,
        "INSERT INTO tickets VALUES (9, ROW(5, NULL, NULL, NULL))",
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT ((info).owner).name FROM tickets WHERE id = 9"
        ),
        "nobody"
    );
}

#[test]
fn enums_and_arrays_in_fields() {
    let (_d, mut s) = session(
        "CREATE TYPE mood AS ENUM ('sad', 'ok');
         CREATE TYPE state AS (m mood, at timestamptz);
         CREATE TABLE t (id int PRIMARY KEY, s state, history state[] DEFAULT '{}');
         INSERT INTO t VALUES (1, ROW('ok', NULL), ARRAY[ROW('sad', NULL)::state, ROW('ok', NULL)::state]);",
    );
    assert_eq!(
        q(&mut s, "SELECT (s).m, history, (history[1]).m FROM t"),
        "ok|{\"(sad,)\",\"(ok,)\"}|sad"
    );
    assert_eq!(
        code(&mut s, "INSERT INTO t VALUES (2, ROW('glad', NULL))"),
        "22P02"
    );
    assert_eq!(
        code(
            &mut s,
            "INSERT INTO t (id, history) VALUES (2, ARRAY[ROW('glad', NULL)::state])"
        ),
        "22P02"
    );
}

#[test]
fn the_catalog_describes_them() {
    let (_d, mut s) = session(TICKETS);
    let sql = "SELECT t.typname, t.typtype, t.typcategory, c.relkind, c.relname, c.relnatts,
                      e.typname, e.typelem = t.oid
               FROM pg_type t JOIN pg_class c ON c.oid = t.typrelid JOIN pg_type e ON e.oid = t.typarray
               WHERE t.typtype = 'c' AND c.relkind = 'c' ORDER BY 1";
    assert_eq!(
        q(&mut s, sql),
        "contact|c|C|c|contact|2|_contact|t\nticket_info|c|C|c|ticket_info|4|_ticket_info|t"
    );
    let sql = "SELECT a.attnum, a.attname, format_type(a.atttypid, a.atttypmod), a.attnotnull
               FROM pg_attribute a JOIN pg_type t ON t.typrelid = a.attrelid
               WHERE t.typname = 'ticket_info' AND a.attnum > 0 ORDER BY a.attnum";
    assert_eq!(
        q(&mut s, sql),
        "1|priority_level|integer|f\n2|owner|contact|f\n3|tags|text[]|f\n4|due|date|f"
    );
    let sql = "SELECT format_type(atttypid, atttypmod) FROM pg_attribute
               WHERE attrelid = 'tickets'::regclass AND attname = 'info'";
    assert_eq!(q(&mut s, sql), "ticket_info");
    let sql = "SELECT format_type(atttypid, atttypmod) FROM pg_attribute a JOIN pg_type t
               ON t.typrelid = a.attrelid WHERE t.typname = 'contact' AND attnum = 2";
    assert_eq!(q(&mut s, sql), "character varying(12)");
    assert_eq!(
        q(&mut s, "SELECT format_type('contact'::regtype, NULL)"),
        "contact"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT 'contact[]'::regtype::oid = typarray FROM pg_type WHERE typname = 'contact'"
        ),
        "t"
    );
    let sql = "SELECT data_type, udt_schema, udt_name FROM information_schema.columns
               WHERE table_name = 'tickets' ORDER BY ordinal_position";
    assert_eq!(
        q(&mut s, sql),
        "integer|pg_catalog|int4\nUSER-DEFINED|public|ticket_info"
    );
    // Only tables and views are in there.
    let sql = "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public'";
    assert_eq!(q(&mut s, sql), "tickets");
}

#[test]
fn creating_and_dropping() {
    let (_d, mut s) = session("CREATE SCHEMA crm; CREATE TYPE crm.pair AS (a int, b int);");
    assert_eq!(q(&mut s, "SELECT (ROW(1, 2)::crm.pair).b"), "2");
    assert_eq!(code(&mut s, "SELECT ROW(1, 2)::pair"), "42704");
    assert_eq!(code(&mut s, "CREATE TYPE crm.pair AS (a int)"), "42710");
    assert_eq!(code(&mut s, "CREATE TYPE crm.pair AS ENUM ('a')"), "42710");
    assert_eq!(code(&mut s, "CREATE TYPE x AS (a int, a int)"), "42701");
    assert_eq!(code(&mut s, "CREATE TYPE x AS (a nothing)"), "42704");
    assert_eq!(code(&mut s, "CREATE TABLE crm.pair (a int)"), "42P07");
    run(&mut s, "CREATE TABLE people (a int)");
    assert_eq!(code(&mut s, "CREATE TYPE people AS (a int)"), "42P07");
    assert_eq!(code(&mut s, "DROP TYPE nothing"), "42704");
    run(
        &mut s,
        "CREATE TYPE empty AS (); DROP TYPE empty RESTRICT; DROP TYPE IF EXISTS empty;",
    );
    assert_eq!(
        code(&mut s, "ALTER TYPE crm.pair ADD ATTRIBUTE c int"),
        "0A000"
    );

    run(
        &mut s,
        "CREATE TABLE t (id int PRIMARY KEY, p crm.pair);
         INSERT INTO t VALUES (1, ROW(1, 2));
         CREATE VIEW v AS SELECT id, (p).a FROM t;
         CREATE VIEW w AS SELECT ROW(id, 1)::crm.pair AS p FROM t;
         CREATE FUNCTION f(p crm.pair) RETURNS int LANGUAGE sql AS 'SELECT (p).a';",
    );
    assert_eq!(q(&mut s, "SELECT * FROM v"), "1|1");
    assert_eq!(q(&mut s, "SELECT * FROM w"), "(1,1)");
    let e = s.execute_sql("DROP TYPE crm.pair").unwrap_err();
    assert_eq!(e.sqlstate(), "2BP01");
    let detail = e.fields().and_then(|f| f.detail.clone()).unwrap();
    for what in ["column p of table t", "function f(crm.pair)", "view w"] {
        assert!(detail.contains(what), "{detail}");
    }
    run(&mut s, "DROP TYPE crm.pair CASCADE");
    let columns = "SELECT column_name FROM information_schema.columns WHERE table_name = 't'";
    assert_eq!(q(&mut s, columns), "id");
    assert_eq!(
        q(&mut s, "SELECT count(*) FROM pg_proc WHERE proname = 'f'"),
        "0"
    );
    run(
        &mut s,
        "CREATE TYPE crm.a AS (n int); CREATE TYPE crm.b AS (a crm.a)",
    );
    assert_eq!(code(&mut s, "DROP TYPE crm.a"), "2BP01");
    assert_eq!(code(&mut s, "DROP SCHEMA crm"), "2BP01");
    run(&mut s, "DROP SCHEMA crm CASCADE");
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM pg_type WHERE typname IN ('a', 'b', 'pair')"
        ),
        "0"
    );
}

#[test]
fn writes_and_defaults() {
    let (_d, mut s) = session(
        "CREATE TYPE point2 AS (x int, y int);
         CREATE TABLE t (
           id serial PRIMARY KEY,
           p point2 DEFAULT ROW(0, 0)::point2 NOT NULL,
           far boolean GENERATED ALWAYS AS ((p).x > 10) STORED,
           CHECK ((p).x >= 0));
         INSERT INTO t (p) VALUES (DEFAULT), (ROW(11, 2)), ('(3,4)');",
    );
    assert_eq!(
        q(&mut s, "SELECT id, p, far FROM t ORDER BY id"),
        "1|(0,0)|f\n2|(11,2)|t\n3|(3,4)|f"
    );
    assert_eq!(
        code(&mut s, "INSERT INTO t (p) VALUES (ROW(-1, 0))"),
        "23514"
    );
    assert_eq!(code(&mut s, "INSERT INTO t (p) VALUES (NULL)"), "23502");
    run(
        &mut s,
        "UPDATE t SET p = ROW((p).x + 1, (p).y) WHERE id = 1; CREATE INDEX ON t (p);",
    );
    assert_eq!(
        q(&mut s, "SELECT id FROM t WHERE p = ROW(1, 0)::point2"),
        "1"
    );
    assert_eq!(q(&mut s, "SELECT id FROM t ORDER BY p DESC"), "2\n3\n1");
    let result = s.execute_sql("UPDATE t SET p = ROW(5, 5) WHERE id = 3 RETURNING (p).y");
    assert_eq!(result.unwrap()[0].rows[0][0].to_pg_text(), "5");
    run(
        &mut s,
        "ALTER TABLE t ADD COLUMN q point2; UPDATE t SET q = p;",
    );
    assert_eq!(q(&mut s, "SELECT (q).x FROM t WHERE id = 2"), "11");
}

#[test]
fn is_null_filter_row_star_order_by_and_hash_equality() {
    let (_d, mut s) = session(
        "CREATE TYPE pair AS (a int, b text);
         CREATE TABLE t (id int PRIMARY KEY, p pair);
         INSERT INTO t VALUES
           (1, ROW(1, 'z')),
           (2, ROW(1, NULL)),
           (3, ROW(NULL, NULL)),
           (4, NULL);
         CREATE FUNCTION make_pair(n int) RETURNS pair LANGUAGE sql AS
           'SELECT ROW(n, ''v'' || n)::pair';",
    );
    // CompiledExpr IS NULL / IS NOT NULL semantics on composite columns.
    assert_eq!(
        q(&mut s, "SELECT id FROM t WHERE p IS NULL ORDER BY id"),
        "3\n4"
    );
    assert_eq!(
        q(&mut s, "SELECT id FROM t WHERE p IS NOT NULL ORDER BY id"),
        "1"
    );
    // Late user function call with (func()).* expansion.
    assert_eq!(
        q(
            &mut s,
            "SELECT id, (make_pair(id)).* FROM t WHERE id <= 2 ORDER BY id"
        ),
        "1|1|v1\n2|2|v2"
    );
    // Positional ORDER BY after (p).* must not push wrong column into PK scan.
    run(
        &mut s,
        "CREATE TABLE o (id int PRIMARY KEY, p pair);
         INSERT INTO o VALUES (1, ROW(10, 'z')), (2, ROW(20, 'a'));",
    );
    assert_eq!(
        q(&mut s, "SELECT (p).*, id FROM o ORDER BY 2 LIMIT 1"),
        "20|a|2"
    );
    // Hash join, DISTINCT, and GROUP BY on composite values with differing text forms.
    run(
        &mut s,
        "CREATE TYPE amt AS (n numeric, d interval);
         CREATE TABLE a (id int PRIMARY KEY, v amt);
         CREATE TABLE b (id int PRIMARY KEY, v amt);
         INSERT INTO a VALUES (1, ROW(1.0, '1 day')), (2, ROW(1.00, '24:00:00'));
         INSERT INTO b VALUES (10, ROW(1.000, '24 hours'));",
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT a.id, b.id FROM a JOIN b ON a.v = b.v ORDER BY a.id"
        ),
        "1|10\n2|10"
    );
    assert_eq!(q(&mut s, "SELECT count(DISTINCT v) FROM a"), "1");
    assert_eq!(q(&mut s, "SELECT count(*) FROM a GROUP BY v"), "2");
}

#[test]
fn overloads_casts_enum_deps_and_catalog_lookups() {
    let (_d, mut s) = session(
        "CREATE TYPE mood AS ENUM ('sad', 'ok');
         CREATE TYPE pair AS (a int, b text);
         CREATE TYPE state AS (m mood, n int);
         CREATE FUNCTION tag(p pair) RETURNS text LANGUAGE sql AS $$ SELECT 'one' $$;
         CREATE FUNCTION tag(ps pair[]) RETURNS text LANGUAGE sql AS $$ SELECT 'many' $$;
         CREATE FUNCTION only_one(p pair) RETURNS text LANGUAGE sql AS $$ SELECT 'one' $$;",
    );
    // Composite scalar vs array overload resolution.
    assert_eq!(q(&mut s, "SELECT tag(ROW(1, 'a')::pair)"), "one");
    assert_eq!(q(&mut s, "SELECT tag(ARRAY[ROW(1, 'a')::pair])"), "many");
    assert_eq!(
        code(&mut s, "SELECT only_one(ARRAY[ROW(1, 'a')::pair])"),
        "42883"
    );
    // Casting composite to composite array or enum gives 42846 (not 42704).
    assert_eq!(code(&mut s, "SELECT ROW(1, 'a')::pair[]"), "42846");
    assert_eq!(code(&mut s, "SELECT ROW(1, 'a')::mood"), "42846");
    // regclass and schema-qualified regtype under custom search_path.
    assert_eq!(
        q(
            &mut s,
            "SELECT 'pair'::regclass::oid = oid FROM pg_class WHERE relname = 'pair'"
        ),
        "t"
    );
    run(&mut s, "CREATE SCHEMA empty_s; SET search_path = empty_s;");
    assert_eq!(
        q(
            &mut s,
            "SELECT 'public.pair'::regtype::oid = oid FROM pg_type WHERE typname = 'pair'"
        ),
        "t"
    );
    run(&mut s, "SET search_path = public;");
    // Without an enum, a composite type only loses the field. DROP SCHEMA CASCADE drops cleanly.
    assert_eq!(code(&mut s, "DROP TYPE mood"), "2BP01");
    run(&mut s, "DROP TYPE mood CASCADE");
    assert_eq!(
        q(
            &mut s,
            "SELECT typname FROM pg_type WHERE typname IN ('mood', 'state')"
        ),
        "state"
    );
    assert_eq!(q(&mut s, "SELECT ROW(1)::state"), "(1)");
    run(
        &mut s,
        "CREATE SCHEMA s1;
         CREATE TYPE s1.e AS ENUM ('a');
         CREATE TYPE s1.c AS (x s1.e);
         DROP SCHEMA s1 CASCADE;",
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM pg_type WHERE typname IN ('e', 'c')"
        ),
        "0"
    );
}

/// Columns name a type in `public` without its schema, and an enum in the search path can have the
/// same name. Column `real` is of that enum, the others are not.
const SAME_NAME: &str = "
    CREATE SCHEMA app; CREATE TYPE zz AS (x INT, y TEXT); CREATE TYPE app.zz AS ENUM ('b', 'a');
    CREATE TYPE pair AS (z zz, n INT);
    CREATE TABLE t (id INT PRIMARY KEY, e zz, l zz[], p pair, real app.zz);
    INSERT INTO t VALUES (1, ROW(5, 'a'), ARRAY[ROW(1, 'b')::zz], ROW(ROW(2, 'a'), 3), 'a');
    SET search_path = app, public";

fn others(s: &mut Session) -> String {
    q(s, "SELECT concat_ws(' ', id, e, l, p) FROM t ORDER BY id")
}

const OTHERS: &str = r#"1 (5,a) {"(1,b)"} ("(2,a)",3)"#;

#[test]
fn dropping_an_enum_keeps_columns_of_a_composite_type_with_its_name() {
    let (_store, mut s) = session(SAME_NAME);
    run(&mut s, "DROP TYPE app.zz CASCADE");
    assert_eq!(others(&mut s), OTHERS);
    assert_eq!(code(&mut s, "SELECT real FROM t"), "42703");
    run(
        &mut s,
        "INSERT INTO t VALUES (2, ROW(6, 'z'), NULL, ROW(NULL, 1))",
    );
}

#[test]
fn a_composite_type_is_no_reason_to_keep_an_enum_with_its_name() {
    let (_store, mut s) = session(SAME_NAME);
    let error = s.execute_sql("DROP TYPE app.zz").unwrap_err();
    assert_eq!(error.sqlstate(), "2BP01");
    let error = format!("{error:?}");
    assert!(error.contains("column real of table t"), "{error}");
    assert!(
        !error.contains("column e") && !error.contains("pair"),
        "{error}"
    );
    run(&mut s, "ALTER TABLE t DROP COLUMN real; DROP TYPE app.zz");
    assert_eq!(others(&mut s), OTHERS);
}

#[test]
fn renaming_an_enum_does_not_rename_a_composite_type_with_its_name() {
    let (_store, mut s) = session(SAME_NAME);
    let types = "SELECT string_agg(format_type(atttypid, atttypmod), ' ' ORDER BY attnum)
                 FROM pg_attribute WHERE attrelid = 't'::regclass AND attnum > 1";
    let before = q(&mut s, types);
    run(
        &mut s,
        "ALTER TYPE app.zz ADD VALUE 'c'; ALTER TYPE app.zz RENAME VALUE 'a' TO 'd'",
    );
    assert_eq!(others(&mut s), OTHERS);
    assert_eq!(q(&mut s, "SELECT real FROM t"), "d");
    run(&mut s, "ALTER TYPE app.zz RENAME TO yy");
    assert_eq!(q(&mut s, types), before.replace("app.zz", "app.yy"));
}
