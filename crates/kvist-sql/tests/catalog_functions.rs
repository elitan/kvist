//! Tests for functions that look objects up in the catalog, such as `pg_get_indexdef`.

mod common;

use std::sync::{Arc, Mutex};

use common::*;

const INDEXDEFS: &str = "SELECT pg_get_indexdef(indexrelid) FROM pg_index ORDER BY 1";
const FKS: &str = "SELECT conrelid::regclass, pg_get_constraintdef(oid) FROM pg_constraint
                   WHERE contype = 'f' ORDER BY 1";
const TYPES: &str = "SELECT attrelid::regclass, attname, format_type(atttypid, atttypmod)
                     FROM pg_attribute WHERE attname = 'm' ORDER BY 1";

#[test]
fn every_type_has_functions_that_are_known() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TYPE mood AS ENUM ('sad'); CREATE TYPE pair AS (a INT); CREATE TABLE _t (id INT)",
    );
    let sql =
        "SELECT count(*) > 70, count(*) = count(nullif(typinput, '-')), count(*) = count(typsend),
                      count(DISTINCT typinput) = count(DISTINCT typinput::regproc::oid),
                      count(DISTINCT typsend::regprocedure::text) > 30 FROM pg_type";
    assert_eq!(q(&mut s, sql), "t|t|t|t|t");
    let sql =
        "SELECT typname, typinput::regprocedure::text, typoutput::regprocedure::text FROM pg_type
               WHERE typname IN ('geometry', 'geography', 'vector', '_vector', '_t') ORDER BY 1";
    assert_eq!(
        q(&mut s, sql),
        "_t|record_in(cstring,oid,integer)|record_out(record);\
         _vector|array_in(cstring,oid,integer)|array_out(anyarray);\
         geography|geography_in(cstring,oid,integer)|geography_out(geography);\
         geometry|geometry_in(cstring)|geometry_out(geometry);\
         vector|vector_in(cstring,oid,integer)|vector_out(vector)"
    );
}

#[test]
fn catalog_functions_resolve_every_kind_of_object() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE SCHEMA app;
         CREATE TYPE mood AS ENUM ('sad', 'ok');
         CREATE TABLE a (id SERIAL PRIMARY KEY, m mood, n INT);
         CREATE TABLE app.b (x INT, y INT, a_id INT REFERENCES public.a(id), PRIMARY KEY (y, x));
         CREATE INDEX a_n ON a (n, m);
         CREATE UNIQUE INDEX a_low ON a ((n + 1)) WHERE n > 0;
         CREATE VIEW app.v AS SELECT 1 AS one;
         CREATE SEQUENCE app.s;",
    );
    assert_eq!(
        q(&mut s, INDEXDEFS),
        "CREATE INDEX a_n ON public.a USING btree (n, m);\
         CREATE UNIQUE INDEX a_low ON public.a USING btree ((n + 1)) WHERE (n > 0);\
         CREATE UNIQUE INDEX a_pkey ON public.a USING btree (id);\
         CREATE UNIQUE INDEX b_pkey ON app.b USING btree (y, x)"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT indexrelid::regclass::text, pg_get_indexdef(indexrelid, 1, true),
                    pg_get_indexdef(indexrelid, 2, true) FROM pg_index ORDER BY 1"
        ),
        "a_low|(n + 1)|NULL;a_n|n|m;a_pkey|id|NULL;app.b_pkey|y|x"
    );
    assert_eq!(q(&mut s, FKS), "app.b|FOREIGN KEY (a_id) REFERENCES a(id)");
    assert_eq!(q(&mut s, TYPES), "a|m|mood");
    assert_eq!(
        q(
            &mut s,
            "SELECT pg_get_serial_sequence('a', 'id'), pg_get_serial_sequence('public.a', 'n'),
                    pg_get_serial_sequence('app.b', 'x'), pg_get_indexdef(1),
                    pg_get_constraintdef(1), 1::regclass, 'mood'::regtype::regtype"
        ),
        "public.a_id_seq|NULL|NULL|NULL|NULL|1|mood"
    );
    // Names of all kinds of relations, and back. The search path decides about those without schema.
    let names = "SELECT 'a'::regclass::oid::regclass::text, 'A_N'::regclass::oid::regclass::text,
                        'app.b_pkey'::regclass::oid::regclass::text, 'app.v'::regclass::oid::regclass::text,
                        'app.s'::regclass::oid::regclass::text, 'a_id_seq'::regclass::oid::regclass::text";
    assert_eq!(q(&mut s, names), "a|a_n|app.b_pkey|app.v|app.s|a_id_seq");
    assert!(s.execute_sql("SELECT 'v'::regclass").is_err());
    run(&mut s, "SET search_path = app, public");
    assert_eq!(q(&mut s, "SELECT 'v'::regclass::text"), "app.v");
}

#[test]
fn catalog_functions_follow_schema_changes() {
    let st = store();
    let (mut s, mut other) = (sess(&st), sess(&st));
    run(&mut s, "CREATE TABLE a (id INT PRIMARY KEY)");
    let one = "CREATE UNIQUE INDEX a_pkey ON public.a USING btree (id)";
    let two = format!("CREATE INDEX a_id ON public.a USING btree (id);{one}");
    assert_eq!(q(&mut s, INDEXDEFS), one);
    let before = q(&mut s, "SELECT kvist_last_commit()");

    // The transaction sees its own uncommitted schema, and nobody else does.
    run(&mut s, "BEGIN");
    assert_eq!(q(&mut s, INDEXDEFS), one);
    run(&mut s, "SAVEPOINT p; CREATE INDEX a_id ON a (id)");
    assert_eq!(q(&mut s, INDEXDEFS), two);
    assert_eq!(q(&mut other, INDEXDEFS), one);
    run(&mut s, "ROLLBACK TO p");
    assert_eq!(q(&mut s, INDEXDEFS), one);
    run(
        &mut s,
        "CREATE TYPE mood AS ENUM ('ok');
         CREATE TABLE b (id INT PRIMARY KEY, a_id INT REFERENCES a, m mood)",
    );
    let fk = "b|FOREIGN KEY (a_id) REFERENCES a(id)";
    assert_eq!(q(&mut s, FKS), fk);
    assert_eq!(q(&mut s, TYPES), "b|m|mood");
    assert_eq!(q(&mut other, FKS), "");
    run(&mut s, "COMMIT");
    assert_eq!(q(&mut other, FKS), fk);

    // Changes by another session are seen by the next statement.
    run(&mut other, "DROP TABLE b; CREATE INDEX a_id ON a (id)");
    assert_eq!(q(&mut s, FKS), "");
    assert_eq!(q(&mut s, INDEXDEFS), two);

    // Time travel shows the old schema.
    run(&mut s, &format!("SET kvist.as_of_commit = {before}"));
    assert_eq!(q(&mut s, INDEXDEFS), one);
    run(&mut s, "SET kvist.as_of_commit = latest");
    assert_eq!(q(&mut s, INDEXDEFS), two);
}

#[test]
fn catalog_functions_read_the_catalog_once_per_statement() {
    let st = store();
    let mut s = sess(&st);
    run(&mut s, "CREATE TYPE mood AS ENUM ('ok')");
    for i in 0..20 {
        run(
            &mut s,
            &format!("CREATE TABLE t{i} (id SERIAL PRIMARY KEY, up INT REFERENCES t{i}(id))"),
        );
    }
    let last = q(&mut s, "SELECT kvist_last_commit()");
    let pages = |s: &mut _, call: &str, rows: u32| {
        let before = st.stats().cache_hits;
        run(
            s,
            &format!("SELECT {call} FROM generate_series(1, {rows}) i"),
        );
        st.stats().cache_hits - before
    };
    let calls = [
        "pg_get_serial_sequence('t' || (i - i), 'id')",
        "pg_get_indexdef(32868 + i - i)",
        "pg_get_constraintdef(50000 + i - i)",
        "(16385 + i - i)::regclass::text",
        "('t' || (i - i))::regclass",
        "format_type(500000 + i - i, -1)",
        "(500000 + i - i)::regtype",
    ];
    for call in calls {
        let (few, many) = (pages(&mut s, call, 2), pages(&mut s, call, 500));
        assert!(many <= few + 5, "{call}: {few} pages, then {many}");
    }
    // The same without a catalog version: with uncommitted schema changes, and in the past. There
    // `pg_get_serial_sequence` still looks up its one table for each row.
    for setup in [
        "BEGIN; CREATE INDEX t0_up ON t0 (up)".to_string(),
        format!("ROLLBACK; SET kvist.as_of_commit = {last}"),
    ] {
        run(&mut s, &setup);
        for call in &calls[1..] {
            let (few, many) = (pages(&mut s, call, 2), pages(&mut s, call, 500));
            assert!(many <= few + 5, "{setup}, {call}: {few} pages, then {many}");
        }
    }
}

#[test]
fn catalog_functions_know_sequences() {
    let st = store();
    let (mut s, mut other) = (sess(&st), sess(&st));
    run(
        &mut s,
        "CREATE SCHEMA app;
         CREATE SEQUENCE free;
         CREATE TABLE t (id SERIAL PRIMARY KEY, i INT GENERATED ALWAYS AS IDENTITY,
                         f BIGINT DEFAULT nextval('free'))",
    );
    let relations =
        "SELECT oid::regclass::text, oid::regclass::text::regclass::oid = oid FROM pg_class
                     WHERE relkind = 'S' ORDER BY 1";
    let sequences = "SELECT seqrelid::regclass::text, format_type(seqtypid, NULL)
                     FROM pg_sequence ORDER BY 1";
    let defaults = "SELECT adrelid::regclass::text, adnum, pg_get_expr(adbin, adrelid)
                    FROM pg_attrdef ORDER BY adnum";
    let owners = "SELECT objid::regclass::text, refobjid::regclass::text, refobjsubid
                  FROM pg_depend WHERE classid = 'pg_class'::regclass ORDER BY 1";
    let serials = "SELECT pg_get_serial_sequence('t', a) FROM unnest(ARRAY['id', 'i', 'f']) a";

    let old_defaults = "t|1|nextval('t_id_seq'::regclass);t|3|nextval('free'::regclass)";
    let check_old = |s: &mut _| {
        assert_eq!(q(s, relations), "free|t;t_i_seq|t;t_id_seq|t");
        assert_eq!(
            q(s, sequences),
            "free|bigint;t_i_seq|integer;t_id_seq|integer"
        );
        assert_eq!(q(s, defaults), old_defaults);
        assert_eq!(q(s, owners), "t_i_seq|t|2;t_id_seq|t|1");
        assert_eq!(q(s, serials), "public.t_id_seq;public.t_i_seq;NULL");
    };
    check_old(&mut s);

    // Uncommitted changes of sequences, seen by this transaction only.
    run(
        &mut s,
        "BEGIN; CREATE SEQUENCE app.more; ALTER SEQUENCE free OWNED BY t.f",
    );
    assert_eq!(
        q(&mut s, relations),
        "app.more|t;free|t;t_i_seq|t;t_id_seq|t"
    );
    assert_eq!(q(&mut s, owners), "free|t|3;t_i_seq|t|2;t_id_seq|t|1");
    assert_eq!(
        q(&mut s, serials),
        "public.t_id_seq;public.t_i_seq;public.free"
    );
    check_old(&mut other);
    run(&mut s, "ROLLBACK");
    check_old(&mut s);
}

#[test]
fn catalog_functions_follow_the_search_path() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE SCHEMA one; CREATE SCHEMA two; CREATE SCHEMA three;
         CREATE TABLE x (id SERIAL PRIMARY KEY);
         CREATE TABLE one.x (id SERIAL PRIMARY KEY);
         CREATE TABLE two.x (id SERIAL PRIMARY KEY);
         CREATE VIEW three.x AS SELECT 1 AS id",
    );
    let names = "SELECT n::regclass::text FROM unnest(ARRAY['x', 'X', 'one.x', 'public.x']) n";
    let serial = "SELECT pg_get_serial_sequence('x', 'id') FROM generate_series(1, 2)";
    for (path, first) in [
        ("public, one", "x"),
        ("one, two, public", "one.x"),
        ("two, one", "two.x"),
    ] {
        run(&mut s, &format!("SET search_path = {path}"));
        assert_eq!(q(&mut s, names), format!("{first};{first};one.x;x"));
        let schema = first.strip_suffix(".x").unwrap_or("public");
        let sequence = format!("{schema}.x_id_seq");
        assert_eq!(q(&mut s, serial), format!("{sequence};{sequence}"));
    }
    // A view hides the tables of later schemas.
    run(&mut s, "SET search_path = three, one");
    assert_eq!(q(&mut s, names), "three.x;three.x;one.x;x");
    assert_eq!(q(&mut s, serial), "NULL;NULL");
}

/// Only the first row of these reads the catalog, and that must be enough for a live query.
#[test]
fn live_queries_depend_on_the_catalog_that_these_functions_read() {
    let st = store();
    let events = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&events);
    st.on_commit_event(move |e| sink.lock().unwrap().push(e.clone()));
    let (mut s, mut other) = (sess(&st), sess(&st));
    run(
        &mut s,
        "CREATE TYPE mood AS ENUM ('ok');
         CREATE TABLE t (id SERIAL PRIMARY KEY, up INT REFERENCES t(id))",
    );
    let table_change = "CREATE INDEX t_up ON t (up)";
    for (n, (call, change)) in [
        ("pg_get_serial_sequence('t', 'id')", table_change),
        ("pg_get_indexdef(32868 + i - i)", table_change),
        ("pg_get_constraintdef(50000 + i - i)", table_change),
        ("(16385 + i - i)::regclass::text", table_change),
        ("'t'::regclass", table_change),
        ("'t'::regclass", "CREATE SEQUENCE more"),
        ("'t'::regclass", "CREATE VIEW v AS SELECT 1 AS one"),
        (
            "format_type(500000 + i - i, -1)",
            "CREATE TYPE a AS ENUM ('x')",
        ),
        ("(500000 + i - i)::regtype", "CREATE TYPE b AS ENUM ('x')"),
    ]
    .into_iter()
    .enumerate()
    {
        let query = format!("SELECT {call} FROM generate_series(1, 3) i");
        // Fills the caches that outlive a statement.
        run(&mut s, &query);
        run(
            &mut s,
            &format!(
                "BEGIN READ ONLY; SET LOCAL kvist.track_reads = on; {query};
                 SELECT kvist_register_read_set('tx{n}'); COMMIT;
                 SET kvist.track_reads = on; {query};
                 SELECT kvist_register_read_set('auto{n}'); SET kvist.track_reads = off"
            ),
        );
        run(&mut other, &change.replace("t_up", &format!("t_up{n}")));
        let event = events.lock().unwrap().last().unwrap().clone();
        let matched = st.reactive().match_commit(&event);
        for id in [format!("tx{n}"), format!("auto{n}")] {
            assert!(matched.contains(&id), "{id}: {call} does not see {change}");
        }
    }
}

#[test]
fn catalog_functions_in_serializable_transactions() {
    let st = store();
    let (mut s, mut other) = (sess(&st), sess(&st));
    run(
        &mut s,
        "CREATE TABLE log (id INT PRIMARY KEY);
         CREATE TABLE t (id SERIAL PRIMARY KEY, v INT);
         INSERT INTO t (v) VALUES (0), (0)",
    );
    let oid = q(&mut s, "SELECT 't'::regclass::oid");
    let read = format!("SELECT {oid}::regclass::text, v FROM t ORDER BY id");

    // The rows are tracked, also those whose name came from the decoded catalog.
    run(&mut s, "BEGIN ISOLATION LEVEL SERIALIZABLE");
    assert_eq!(q(&mut s, &read), "t|0;t|0");
    run(&mut other, "UPDATE t SET v = 1 WHERE id = 2");
    assert_eq!(q(&mut s, &read), "t|0;t|0");
    run(&mut s, "INSERT INTO log VALUES (1)");
    assert_eq!(code(&mut s, "COMMIT"), "40001");

    // The names are those of the snapshot, until the transaction ends.
    let name = format!("SELECT {oid}::regclass::text FROM generate_series(1, 2)");
    run(&mut s, "BEGIN ISOLATION LEVEL SERIALIZABLE");
    assert_eq!(q(&mut s, &name), "t;t");
    run(&mut other, "ALTER TABLE t RENAME TO renamed");
    assert_eq!(q(&mut s, &name), "t;t");
    run(&mut s, "COMMIT");
    assert_eq!(q(&mut s, &name), "renamed;renamed");
}

#[test]
fn safe_object_lookups_follow_search_path_and_keep_cast_errors() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        r#"CREATE SCHEMA app;
        CREATE TABLE items (id INT PRIMARY KEY);
        CREATE TABLE app.items (id INT);
        CREATE INDEX ix ON app.items (id);
        CREATE VIEW app."Odd View" AS SELECT id FROM app.items;
        CREATE SEQUENCE app.seq;
        CREATE FUNCTION app.twice(n int) RETURNS int LANGUAGE sql AS 'SELECT $1*2';
        SET search_path = app, public"#,
    );
    assert_eq!(
        rows(
            &mut s,
            r#"SELECT to_regclass('public.items'), pg_catalog.to_regclass('public.items'::text),
        to_regclass('items') = 'app.items'::regclass, to_regclass('ix')::oid = 'app.ix'::regclass::oid,
        to_regclass('app."Odd View"')::oid = 'app."Odd View"'::regclass::oid,
        to_regclass('seq')::oid = 'app.seq'::regclass::oid"#
        ),
        "public.items|public.items|t|t|t|t"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT to_regclass('nosuch'), to_regclass('absent.t'), to_regclass(NULL),
        to_regtype('absent'), to_regnamespace('absent'), to_regproc('absent'),
        to_regprocedure('absent(integer)'), to_regrole('absent')"
        ),
        "~|~|~|~|~|~|~|~"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT to_regtype('int') = 23, to_regnamespace('app') = 'app'::regnamespace,
        to_regproc('twice') = to_regprocedure('app.twice(integer)'), to_regrole('postgres') = 10"
        ),
        "t|t|t|t"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT to_regclass('items'), to_regclass('pg_catalog.pg_description'), to_regclass('app.items')::text"
        ),
        "items|pg_description|items"
    );
    assert_eq!(code(&mut s, "SELECT 'absent'::regclass"), "42P01");
}

#[test]
fn control_privileges_and_blockers_have_pg_shapes() {
    use kvist_sql::types::DataType::*;
    let st = store();
    let mut s = sess(&st);
    let result = s
        .execute_sql("SELECT * FROM pg_catalog.pg_control_system()")
        .unwrap()
        .remove(0);
    assert_eq!(result.rows.len(), 1);
    assert_eq!(
        result
            .columns
            .iter()
            .map(|c| (c.name.as_str(), c.data_type.clone()))
            .collect::<Vec<_>>(),
        [
            ("pg_control_version", Int4),
            ("catalog_version_no", Int4),
            ("system_identifier", Int8),
            ("pg_control_last_modified", Timestamptz)
        ]
    );
    assert!(result.rows[0].iter().all(|v| !v.is_null()));
    assert_eq!(
        rows(
            &mut s,
            "SELECT has_parameter_privilege('postgres','work_mem','SET'),
        has_parameter_privilege('postgres'::text,'work_mem'::text,'SET'::text),
        has_parameter_privilege('work_mem','alter system'), has_parameter_privilege(NULL,'SET'),
        pg_blocking_pids(pg_backend_pid()), pg_typeof(pg_blocking_pids(0)), pg_blocking_pids(NULL)"
        ),
        "t|t|t|~|{}|integer[]|~"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT has_parameter_privilege('work_mem','SELECT')"
        ),
        "22023"
    );
}

#[test]
fn system_columns_describe_the_written_version() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE items (id INT PRIMARY KEY, name TEXT); BEGIN",
    );
    let id = rows(
        &mut s,
        "INSERT INTO items VALUES (1,'alpha') RETURNING xmin",
    );
    assert!(id.parse::<u32>().unwrap() > 0);
    assert_eq!(rows(&mut s, "SELECT txid_current()"), id);
    run(&mut s, "COMMIT");
    assert_eq!(rows(&mut s,&format!("SELECT items.*, items.xmin::text, xmin::int8, pg_typeof(xmin),
        tableoid = 'items'::regclass, cmin, cmax, xmax FROM items WHERE xmin = '{id}'::xid ORDER BY xmin")),
        format!("1|alpha|{id}|{id}|xid|t|0|0|0"));
    assert_eq!(
        rows(&mut s, "SELECT * FROM items WHERE xmin <> 0"),
        "1|alpha"
    );
    assert_eq!(
        rows(
            &mut s,
            "INSERT INTO items VALUES(2,'two'), (1,'one')
        ON CONFLICT(id) DO UPDATE SET name = excluded.name
        RETURNING *, (xmin = 0), (xmax = 0), xmin::int8 = txid_current()"
        ),
        "2|two|f|t|t\n1|one|f|f|t"
    );
    let next = rows(&mut s, "SELECT DISTINCT xmin FROM items");
    assert_ne!(next, id);
    let updated = rows(
        &mut s,
        &format!(
            "UPDATE items SET name = 'new' WHERE xmin = {next} AND id = 1 RETURNING items.xmin"
        ),
    );
    assert_ne!(updated, next);
    assert_eq!(rows(&mut s, "SELECT xmin FROM items WHERE id = 1"), updated);
    assert_eq!(
        rows(&mut s, "DELETE FROM items WHERE id = 1 RETURNING xmin"),
        updated
    );
}

#[test]
fn descriptions_follow_renames_transactions_branches_and_reopen() {
    use kvist_store::{KvistStore, SimIo, StoreConfig, SystemClock};
    let (data, wal) = (Arc::new(SimIo::new()), Arc::new(SimIo::new()));
    let reopen = || {
        KvistStore::open_with_io(
            data.clone(),
            wal.clone(),
            Arc::new(SystemClock),
            StoreConfig::default(),
        )
        .unwrap()
    };
    let lookup = "SELECT obj_description('items'::regclass), obj_description('items'::regclass,'pg_class'),
        col_description('items'::regclass, 2), col_description('items'::regclass,0), obj_description('items'::regclass,'pg_proc')";
    let original_xid;
    {
        let st = reopen();
        let mut s = sess(&st);
        run(
            &mut s,
            "CREATE TABLE items (id INT PRIMARY KEY, name TEXT);
          COMMENT ON TABLE public.items IS 'table description';
          COMMENT ON COLUMN public.items.name IS 'item description';
          ALTER TABLE items RENAME COLUMN name TO label",
        );
        original_xid = rows(&mut s, "INSERT INTO items VALUES (1, 'a') RETURNING xmin");
        assert_eq!(
            rows(
                &mut s,
                "SELECT objsubid, description FROM pg_catalog.pg_description
          WHERE objoid = 'items'::regclass AND classoid = 'pg_class'::regclass ORDER BY objsubid"
            ),
            "0|table description\n2|item description"
        );
        run(
            &mut s,
            "BEGIN; COMMENT ON TABLE items IS 'changed'; COMMENT ON COLUMN items.label IS NULL",
        );
        assert_eq!(rows(&mut s, lookup), "changed|changed|~|~|~");
        run(&mut s, "ROLLBACK");
        st.create_branch("dev", "main").unwrap();
        let mut dev = kvist_sql::Session::new(st.clone(), "dev");
        assert_eq!(rows(&mut dev, "SELECT xmin FROM items"), original_xid);
        assert_ne!(
            rows(&mut dev, "UPDATE items SET label = 'b' RETURNING xmin"),
            original_xid
        );
        assert_eq!(
            rows(&mut dev, lookup),
            "table description|table description|item description|~|~"
        );
        run(
            &mut dev,
            "COMMENT ON TABLE items IS NULL; COMMENT ON COLUMN items.label IS NULL",
        );
        assert_eq!(rows(&mut dev, lookup), "~|~|~|~|~");
    }
    let st = reopen();
    let mut s = sess(&st);
    assert_eq!(rows(&mut s, "SELECT xmin FROM items"), original_xid);
    assert_eq!(
        rows(&mut s, lookup),
        "table description|table description|item description|~|~"
    );
    assert_eq!(
        rows(&mut kvist_sql::Session::new(st, "dev"), lookup),
        "~|~|~|~|~"
    );
    run(
        &mut s,
        "DROP TABLE items; CREATE TABLE items (id int, name text)",
    );
    assert_eq!(rows(&mut s, lookup), "~|~|~|~|~");
    assert_eq!(
        code(&mut s, "COMMENT ON COLUMN items.unknown IS 'oops'"),
        "42703"
    );
}

#[test]
fn descriptions_use_the_owning_catalog_and_current_oid() {
    let st = store();
    let mut s = sess(&st);
    run(&mut s,"CREATE SCHEMA app; CREATE TABLE items(id INT PRIMARY KEY);
        CREATE VIEW v AS SELECT id FROM items; CREATE SEQUENCE seq;
        CREATE INDEX ix ON items(id); CREATE TYPE mood AS ENUM ('ok');
        CREATE DOMAIN amount AS int; CREATE TYPE pair AS (a int,b int);
        CREATE FUNCTION twice(n int) RETURNS int LANGUAGE sql AS 'SELECT $1*2';
        COMMENT ON SCHEMA app IS 'schema'; COMMENT ON VIEW v IS 'view'; COMMENT ON COLUMN v.id IS 'field';
        COMMENT ON INDEX items_pkey IS 'key'; COMMENT ON INDEX ix IS 'index'; COMMENT ON SEQUENCE seq IS 'seq';
        COMMENT ON TYPE mood IS 'enum'; COMMENT ON DOMAIN amount IS 'domain'; COMMENT ON TYPE pair IS 'pair';
        COMMENT ON FUNCTION twice(int) IS 'function';
        CREATE OR REPLACE FUNCTION twice(n int) RETURNS int LANGUAGE sql AS 'SELECT $1+$1';
        CREATE OR REPLACE VIEW v AS SELECT id FROM items; CREATE VIEW a AS SELECT 1; CREATE TYPE abc AS ENUM ('x')");
    assert_eq!(rows(&mut s,"SELECT obj_description('app'::regnamespace, 'pg_namespace'),
        obj_description('v'::regclass), col_description('v'::regclass,1), obj_description('items_pkey'::regclass),
        obj_description('ix'::regclass), obj_description('seq'::regclass),
        obj_description('mood'::regtype, 'pg_type'), obj_description('amount'::regtype,'pg_type'),
        obj_description('pair'::regtype,'pg_type'), obj_description('twice(int)'::regprocedure,'pg_proc')"),
        "schema|view|field|key|index|seq|enum|domain|pair|function");
}

#[test]
fn explicit_system_column_outputs_survive_derived_stars() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t(id integer); INSERT INTO t VALUES (1), (2)",
    );
    let xid = rows(&mut s, "SELECT DISTINCT xmin FROM t");
    assert_eq!(
        rows(
            &mut s,
            "WITH versions AS (SELECT id, xmin FROM t) SELECT * FROM versions ORDER BY id"
        ),
        format!("1|{xid}\n2|{xid}")
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT t.*, a.xmin = t.xmin FROM t JOIN t a ON a.id=t.id ORDER BY t.id"
        ),
        "1|t\n2|t"
    );
    assert_eq!(rows(&mut s, "SELECT count(*) FROM t WHERE xmin = 0"), "0");
}

#[test]
fn to_regclass_compares_against_oid_columns_and_numeric_oids() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE items (id INT PRIMARY KEY, name TEXT);
         COMMENT ON TABLE items IS 'item table';",
    );
    let oid = rows(&mut s, "SELECT 'items'::regclass::oid");
    assert_eq!(
        rows(
            &mut s,
            &format!(
                "SELECT to_regclass('items') = 'items'::regclass::oid,
                        to_regclass('items') = {oid},
                        {oid} = to_regclass('items'),
                        to_regclass('items') = 'items',
                        to_regclass('nosuch') = {oid}"
            )
        ),
        "t|t|t|t|~"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT description FROM pg_description WHERE objoid = to_regclass('items')"
        ),
        "item table"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT relname FROM pg_class WHERE oid = to_regclass('items')"
        ),
        "items"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT relname FROM pg_class WHERE oid IN (SELECT to_regclass('items'))"
        ),
        "items"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT relname FROM pg_class WHERE oid = to_regclass(relname) AND relname = 'items'"
        ),
        "items"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT relname FROM pg_class
             WHERE oid IN (SELECT to_regclass(relname) FROM pg_class WHERE relname = 'items')"
        ),
        "items"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT relname FROM pg_class WHERE oid = (SELECT to_regclass('items'))"
        ),
        "items"
    );
}

#[test]
fn ddl_rejects_system_column_names() {
    let st = store();
    let mut s = sess(&st);
    run(&mut s, "CREATE TABLE ok (id INT PRIMARY KEY, a TEXT)");

    for col in [
        "xmin", "xmax", "ctid", "cmin", "cmax", "tableoid", "\"XMIN\"", "\"CTID\"", "TableOid",
    ] {
        for sql in [
            format!("CREATE TABLE bad ({col} INT)"),
            format!("CREATE TABLE bad AS SELECT 1 AS {col}"),
            format!("ALTER TABLE ok ADD COLUMN {col} INT"),
            format!("ALTER TABLE ok RENAME COLUMN a TO {col}"),
        ] {
            let err = s.execute_sql(&sql).unwrap_err();
            assert_eq!(err.sqlstate(), "42701", "{sql}: {err}");
            assert!(
                err.to_string()
                    .contains("conflicts with a system column name"),
                "{sql}: {err}"
            );
        }
    }

    // Views do not have system columns, so regular output columns may use those names.
    run(&mut s, "CREATE VIEW v AS SELECT 1 AS xmin");
    assert_eq!(rows(&mut s, "SELECT xmin FROM v"), "1");
}

#[test]
fn comment_on_legacy_implicit_sequence_adopts_without_duplicates() {
    use kvist_sql::catalog::{list_sequences, load_table};
    use kvist_store::WriteBatch;

    let st = store();
    let mut s = sess(&st);
    run(&mut s, "CREATE TABLE t (id SERIAL PRIMARY KEY, v INT)");

    // Rewrite into legacy implicit-sequence layout (before explicit sequence catalog entries).
    let snap = st.read_branch("main").unwrap();
    let mut t = load_table(&snap, "t").unwrap().unwrap();
    let mut wb = WriteBatch::new("main");
    for seq in list_sequences(&snap).unwrap() {
        if seq.owner.as_ref().is_some_and(|o| o.0 == t.id) {
            wb.delete(seq.catalog_key());
            wb.delete(seq.state_key());
        }
    }
    let c = t
        .columns
        .iter()
        .position(|c| c.default_expr.is_some())
        .unwrap();
    t.columns[c].default_expr = None;
    t.columns[c].auto_increment = true;
    wb.put(t.catalog_key(), serde_json::to_vec(&t).unwrap());
    let key = [
        b"\x01cat/seq/",
        &t.id.to_be_bytes()[..],
        &(c as u32).to_be_bytes(),
    ]
    .concat();
    wb.put(key, 8i64.to_le_bytes().to_vec());
    st.commit(wb).unwrap();

    run(&mut s, "COMMENT ON SEQUENCE t_id_seq IS 'legacy sequence'");
    assert_eq!(
        rows(
            &mut s,
            "SELECT count(*) FROM pg_class WHERE relname = 't_id_seq' AND relkind = 'S'"
        ),
        "1"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT count(*) FROM information_schema.sequences WHERE sequence_name = 't_id_seq'"
        ),
        "1"
    );
    assert_eq!(
        rows(&mut s, "SELECT obj_description('t_id_seq'::regclass)"),
        "legacy sequence"
    );
    assert_eq!(
        rows(&mut s, "INSERT INTO t (v) VALUES (10) RETURNING id"),
        "8"
    );
}

#[test]
fn on_conflict_do_update_reads_target_system_columns() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE items (id INT PRIMARY KEY, name TEXT);
         INSERT INTO items VALUES (1, 'alpha'), (2, 'beta');",
    );
    let old_xid = rows(&mut s, "SELECT xmin FROM items WHERE id = 1");

    // Qualified system column in SET and WHERE.
    assert_eq!(
        rows(
            &mut s,
            &format!(
                "INSERT INTO items VALUES (1, 'gamma')
                 ON CONFLICT (id) DO UPDATE
                 SET name = excluded.name || ':' || items.xmin::text
                 WHERE items.xmin = '{old_xid}'::xid AND items.xmin <> 0
                 RETURNING id, name"
            )
        ),
        format!("1|gamma:{old_xid}")
    );

    // False WHERE on system column skips the update.
    assert_eq!(
        rows(
            &mut s,
            "INSERT INTO items VALUES (2, 'delta')
             ON CONFLICT (id) DO UPDATE SET name = excluded.name
             WHERE items.xmin = 0
             RETURNING id, name"
        ),
        ""
    );
    assert_eq!(rows(&mut s, "SELECT name FROM items WHERE id = 2"), "beta");

    // Unqualified system column in WHERE also resolves to the target table.
    assert_eq!(
        rows(
            &mut s,
            "INSERT INTO items VALUES (2, 'delta')
             ON CONFLICT (id) DO UPDATE SET name = excluded.name
             WHERE xmin <> 0
             RETURNING id, name"
        ),
        "2|delta"
    );
}

#[test]
fn safe_lookup_edge_cases_and_syntax_errors() {
    let st = store();
    let mut s = sess(&st);
    run(&mut s, "CREATE TABLE items (id INT PRIMARY KEY)");

    // Numeric OIDs (quoted or unquoted), '-', and 'public' role return NULL.
    assert_eq!(
        rows(
            &mut s,
            r#"SELECT to_regclass('123'), to_regclass('"123"'),
                      to_regtype('123'), to_regtype('"123"'),
                      to_regnamespace('123'), to_regnamespace('"123"'),
                      to_regrole('10'), to_regrole('"10"'),
                      to_regrole('public'), to_regrole('-'), to_regrole('"-"'),
                      to_regrole('"POSTGRES"')"#
        ),
        "~|~|~|~|~|~|~|~|~|~|~|~"
    );
    assert_eq!(
        rows(
            &mut s,
            r#"SELECT to_regrole('postgres') = 10, to_regrole('"postgres"') = 10, to_regrole('POSTGRES') = 10"#
        ),
        "t|t|t"
    );

    // Syntax errors are not swallowed.
    for sql in [
        r#"SELECT to_regclass('foo"bar')"#,
        r#"SELECT to_regclass('"foo')"#,
        r#"SELECT to_regtype('int(')"#,
        r#"SELECT to_regtype('foo"bar')"#,
        r#"SELECT to_regnamespace('foo"bar')"#,
        r#"SELECT to_regrole('foo"bar')"#,
        "COMMENT ON SCHEMA a.b IS 'x'",
    ] {
        assert_eq!(code(&mut s, sql), "42601", "{sql}");
    }
}

#[test]
fn xid_parity_and_pk_lookup_for_xmin() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE items (id INT PRIMARY KEY, name TEXT);
         INSERT INTO items SELECT i, 'n' || i FROM generate_series(1, 20) i;",
    );
    let xid = rows(&mut s, "SELECT xmin FROM items WHERE id = 1");
    let xid_num: i64 = xid.parse().unwrap();

    // Xid arithmetic, ANY array, and settle_types mixing Xid with wide Int8.
    assert_eq!(
        rows(
            &mut s,
            &format!(
                "SELECT xmin + 1, 1 + xmin, xmin = ANY(ARRAY[{xid_num}, 999]),
                        CASE WHEN id = 1 THEN xmin ELSE 5000000000 END
                 FROM items WHERE id IN (1, 2) ORDER BY id"
            )
        ),
        format!(
            "{}|{}|t|{}\n{}|{}|t|5000000000",
            xid_num + 1,
            xid_num + 1,
            xid_num,
            xid_num + 1,
            xid_num + 1
        )
    );

    // Selecting xmin on a PK lookup does not force a full scan.
    let plan = rows(&mut s, "EXPLAIN SELECT xmin FROM items WHERE id = 1");
    assert!(
        !plan.contains("Seq Scan"),
        "expected PK lookup for SELECT xmin WHERE id = 1, got:\n{plan}"
    );

    // Combining PK filter, xmin filter, ORDER BY, and LIMIT works cleanly.
    assert_eq!(
        rows(
            &mut s,
            "SELECT id, name FROM items WHERE id > 0 AND xmin <> 0 ORDER BY id LIMIT 1"
        ),
        "1|n1"
    );
}

#[test]
fn noop_update_preserves_xmin_consistently_for_single_and_multi_row_batches() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE items (id INT PRIMARY KEY, v INT);
         INSERT INTO items VALUES (1, 10), (2, 20);",
    );
    let initial = rows(&mut s, "SELECT id, xmin FROM items ORDER BY id");
    let xid1 = rows(&mut s, "SELECT xmin FROM items WHERE id = 1");

    // 1-row no-op UPDATE (both fast PK path and RETURNING path) preserves xmin.
    run(&mut s, "UPDATE items SET v = 10 WHERE id = 1");
    assert_eq!(rows(&mut s, "SELECT xmin FROM items WHERE id = 1"), xid1);
    assert_eq!(
        rows(
            &mut s,
            "UPDATE items SET v = v WHERE id = 1 RETURNING id, xmin"
        ),
        format!("1|{xid1}")
    );
    assert_eq!(rows(&mut s, "SELECT xmin FROM items WHERE id = 1"), xid1);

    // 2-row no-op UPDATE inside an explicit transaction matches across RETURNING, intra-tx, and post-COMMIT.
    run(&mut s, "BEGIN");
    assert_eq!(
        rows(&mut s, "UPDATE items SET v = v RETURNING id, xmin"),
        initial
    );
    assert_eq!(
        rows(&mut s, "SELECT id, xmin FROM items ORDER BY id"),
        initial
    );
    run(&mut s, "COMMIT");
    assert_eq!(
        rows(&mut s, "SELECT id, xmin FROM items ORDER BY id"),
        initial
    );

    // A real UPDATE still advances xmin consistently in RETURNING and post-COMMIT.
    let updated = rows(
        &mut s,
        "UPDATE items SET v = 11 WHERE id = 1 RETURNING xmin",
    );
    assert_ne!(updated, xid1);
    assert_eq!(rows(&mut s, "SELECT xmin FROM items WHERE id = 1"), updated);

    // ON CONFLICT DO UPDATE with unchanged value still marks xmax <> 0 in RETURNING.
    assert_eq!(
        rows(
            &mut s,
            "INSERT INTO items VALUES (1, 11)
             ON CONFLICT (id) DO UPDATE SET v = excluded.v
             RETURNING id, xmin, (xmax <> 0)"
        ),
        format!("1|{updated}|t")
    );

    // Wire fast_update path: no-op preserves xmin in both autocommit and explicit tx;
    // real update advances xmin consistently.
    let snap = st.read_branch("main").unwrap();
    let schema = kvist_sql::catalog::load_table(&snap, "items")
        .unwrap()
        .unwrap();
    let cat_key = schema.catalog_key();
    let compiled = kvist_sql::CompiledFor {
        catalog_key: &cat_key,
        catalog_ver: s.visible_catalog_version(),
    };
    let noop_1 = kvist_sql::PkUpdate {
        table_id: schema.id,
        pk: 1,
        column: 1,
        data_type: &kvist_sql::types::DataType::Int4,
        value: 11,
        is_add: false,
        negate: false,
    };
    let noop_2 = kvist_sql::PkUpdate {
        pk: 2,
        value: 20,
        ..noop_1
    };
    let xid2 = rows(&mut s, "SELECT xmin FROM items WHERE id = 2");

    // Autocommit no-op fast_update preserves xmin.
    assert_eq!(s.fast_update(&compiled, &noop_1).unwrap(), Some(1));
    assert_eq!(rows(&mut s, "SELECT xmin FROM items WHERE id = 1"), updated);

    // Multi-op explicit transaction no-op fast_update preserves xmin intra-tx and post-COMMIT.
    run(&mut s, "BEGIN");
    assert_eq!(s.fast_update(&compiled, &noop_1).unwrap(), Some(1));
    assert_eq!(s.fast_update(&compiled, &noop_2).unwrap(), Some(1));
    assert_eq!(
        rows(&mut s, "SELECT id, xmin FROM items ORDER BY id"),
        format!("1|{updated}\n2|{xid2}")
    );
    run(&mut s, "COMMIT");
    assert_eq!(
        rows(&mut s, "SELECT id, xmin FROM items ORDER BY id"),
        format!("1|{updated}\n2|{xid2}")
    );

    // Real fast_update advances xmin.
    let inc_1 = kvist_sql::PkUpdate {
        value: 1,
        is_add: true,
        ..noop_1
    };
    assert_eq!(s.fast_update(&compiled, &inc_1).unwrap(), Some(1));
    let after_fast = rows(&mut s, "SELECT xmin FROM items WHERE id = 1");
    assert_ne!(after_fast, updated);
    assert_eq!(rows(&mut s, "SELECT v FROM items WHERE id = 1"), "12");
}
