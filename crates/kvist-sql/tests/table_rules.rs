//! `NULLS NOT DISTINCT`, `ON DELETE SET ... (columns)`, and functions of the user in constraints,
//! generated columns and indexes. `golden/table_rules.txt` compares most of it with PostgreSQL; this
//! has what depends on Kvist: plans, stored schemas, triggers, transactions and messages.

mod common;

use std::sync::Arc;

use common::*;
use kvist_sql::catalog::{
    encode_index_key, encode_row_key, load_table, table_catalog_key_in_schema,
};
use kvist_sql::{DataType, Session, Value, parse_one};
use kvist_store::{KvistStore, RegisterSummary, SimIo, StoreConfig, SystemClock};

fn error(s: &mut Session, sql: &str) -> String {
    let e = s.execute_sql(sql).expect_err(sql);
    let detail = e
        .fields()
        .and_then(|f| f.detail.clone())
        .unwrap_or_default();
    format!("{} {e} [{detail}]", e.sqlstate())
}

fn explain(s: &mut Session, sql: &str) -> String {
    q(s, &format!("EXPLAIN {sql}"))
}

fn full_scans(s: &mut Session, sql: &str) -> Vec<String> {
    run(s, "BEGIN READ ONLY; SET LOCAL kvist.track_reads = on");
    run(s, sql);
    let raw = q(s, "SELECT kvist_register_read_set('test')");
    run(s, "COMMIT");
    let summary: RegisterSummary = serde_json::from_str(&raw).unwrap();
    summary.full_table_scans
}

const RULES: &str = "
    CREATE FUNCTION is_even(n int) RETURNS bool LANGUAGE sql IMMUTABLE AS 'SELECT n % 2 = 0';
    CREATE FUNCTION slug(s text) RETURNS text LANGUAGE plpgsql IMMUTABLE AS
        $$ BEGIN RETURN lower(replace(s, ' ', '-')); END $$;
    CREATE TABLE teams (id INT PRIMARY KEY, code INT, UNIQUE NULLS NOT DISTINCT (code));
    CREATE TABLE docs (
        id INT PRIMARY KEY, team INT, author INT DEFAULT 1,
        title TEXT, s TEXT GENERATED ALWAYS AS (slug(title)) STORED,
        CONSTRAINT even CHECK (is_even(id)),
        UNIQUE NULLS NOT DISTINCT (team, title));
    CREATE TABLE people (team INT, id INT, PRIMARY KEY (team, id));
    ALTER TABLE docs ADD CONSTRAINT written
        FOREIGN KEY (team, author) REFERENCES people ON DELETE SET NULL (author);
    CREATE UNIQUE INDEX docs_slug ON docs (slug(title)) WHERE id > 100;
    CREATE INDEX docs_find ON docs (slug(title));
    INSERT INTO people VALUES (1, 1), (1, 2);
    INSERT INTO teams VALUES (1, NULL);
    INSERT INTO docs VALUES (2, 1, 1, 'Hello World'), (4, 1, 2, NULL);
";

#[test]
fn rules_are_there_after_reopening() {
    let (data, wal) = (Arc::new(SimIo::new()), Arc::new(SimIo::new()));
    let open = || {
        let (data, wal) = (Arc::clone(&data), Arc::clone(&wal));
        let clock = Arc::new(SystemClock);
        KvistStore::open_with_io(data, wal, clock, StoreConfig::default()).unwrap()
    };
    run(&mut sess(&open()), RULES);
    let mut s = sess(&open());
    for (sql, want) in [
        ("INSERT INTO teams VALUES (2, NULL)", "23505"),
        ("INSERT INTO docs VALUES (3, 1, 1, 'x')", "23514"),
        ("INSERT INTO docs VALUES (6, 1, 1, NULL)", "23505"),
        ("INSERT INTO docs VALUES (6, NULL, 9, NULL)", "ok"),
        ("INSERT INTO docs VALUES (8, NULL, 9, NULL)", "23505"),
        ("INSERT INTO docs VALUES (102, 1, 1, 'A b')", "ok"),
        ("INSERT INTO docs VALUES (104, 1, 1, 'a B')", "23505"),
        ("DELETE FROM people WHERE id = 1", "ok"),
        ("DROP FUNCTION slug(text)", "2BP01"),
    ] {
        assert_eq!(code(&mut s, sql), want, "{sql}");
    }
    assert_eq!(
        q(&mut s, "SELECT * FROM docs ORDER BY id"),
        "2|1|NULL|Hello World|hello-world;4|1|2|NULL|NULL;6|NULL|9|NULL|NULL;102|1|NULL|A b|a-b"
    );
    let found = "SELECT id FROM docs WHERE slug(title) = 'hello-world'";
    assert_eq!(q(&mut s, found), "2");
    assert!(explain(&mut s, found).contains("IndexScan on docs using docs_find"));
}

/// Schemas from before these fields were there.
#[test]
fn old_schemas_still_work() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE p (a INT, b INT, PRIMARY KEY (a, b));
         CREATE TABLE t (x INT, y INT, name TEXT, UNIQUE (x, y),
             FOREIGN KEY (x, y) REFERENCES p ON DELETE SET NULL);
         CREATE INDEX low ON t (lower(name))",
    );
    let key = table_catalog_key_in_schema("public", "t");
    let raw = st.read_branch("main").unwrap().get(&key).unwrap().unwrap();
    let text = String::from_utf8(raw.to_vec()).unwrap();
    // Nothing is written that older versions do not know, unless it is used.
    assert!(!text.contains("nulls_not_distinct") && !text.contains("on_delete_columns"));
    let mut table: serde_json::Value = serde_json::from_str(&text).unwrap();
    for index in table["indexes"].as_array_mut().unwrap() {
        index.as_object_mut().unwrap().remove("expression_types");
    }
    st.put("main", key, table.to_string().into_bytes()).unwrap();

    let mut s = sess(&st);
    run(
        &mut s,
        "INSERT INTO p VALUES (1, 1);
         INSERT INTO t VALUES (1, 1, 'A'), (NULL, NULL, 'a'), (NULL, NULL, 'b');
         DELETE FROM p",
    );
    let found = "SELECT x, y, name FROM t WHERE lower(name) = 'a' ORDER BY name";
    assert_eq!(q(&mut s, found), "NULL|NULL|A;NULL|NULL|a");
    // Its entries may have other types than a lookup expects.
    assert!(explain(&mut s, found).contains("SeqScan"));
}

#[test]
fn lookups_use_expression_indexes() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE FUNCTION slug(s text) RETURNS text LANGUAGE sql IMMUTABLE AS 'SELECT lower(s)';
         CREATE SCHEMA o;
         CREATE FUNCTION o.slug(s text) RETURNS text LANGUAGE sql IMMUTABLE AS $$ SELECT 'o' || s $$;
         CREATE TABLE t (id INT, k INT, title TEXT, n INT, PRIMARY KEY (id, k));
         INSERT INTO t SELECT i, i % 3, 'T' || i, i FROM generate_series(1, 500) i;
         CREATE INDEX by_slug ON t (slug(title), n);
         CREATE INDEX by_sum ON t ((n + 1));
         CREATE INDEX by_time ON t ((now() < '2100-01-01'));
         CREATE TABLE u (id INT PRIMARY KEY, title TEXT);
         INSERT INTO u VALUES (1, 't7'), (2, 't8')",
    );
    for (sql, index, want) in [
        ("SELECT id FROM t WHERE slug(title) = 't7'", "by_slug", "7"),
        (
            "SELECT id FROM t x WHERE 't7' = public.slug(x.title) AND n < 100",
            "by_slug",
            "7",
        ),
        ("SELECT id FROM t WHERE n + 1 = 8", "by_sum", "7"),
        ("SELECT id FROM t WHERE n + 1 = 8.0", "by_sum", "7"),
        ("SELECT id FROM t WHERE n + 1 = 8.5", "by_sum", ""),
        (
            "SELECT id FROM t WHERE slug(title) = 't7' ORDER BY id LIMIT 3",
            "by_slug",
            "7",
        ),
        // The leading column of the primary key must not be mixed up with the index.
        (
            "SELECT id FROM t WHERE slug(title) = 't7' AND id = 7 ORDER BY k LIMIT 1",
            "",
            "7",
        ),
        // Another function, or another argument.
        (
            "SELECT id FROM t WHERE o.slug(title) = 'oT7'",
            "SeqScan",
            "7",
        ),
        (
            "SELECT id FROM t WHERE slug(title || '') = 't7'",
            "SeqScan",
            "7",
        ),
        (
            "SELECT id FROM t WHERE slug(title) = 't7' OR id = 9 ORDER BY id",
            "SeqScan",
            "7;9",
        ),
        (
            "SELECT id FROM t WHERE slug(title) = slug('T7')",
            "SeqScan",
            "7",
        ),
        // What is in the index may be out of date.
        (
            "SELECT id FROM t WHERE (now() < '2100-01-01') = false",
            "SeqScan",
            "",
        ),
    ] {
        assert_eq!(q(&mut s, sql), want, "{sql}");
        let plan = explain(&mut s, sql);
        assert!(plan.contains(index), "{sql}: {plan}");
    }
    // The search path decides which one is meant.
    run(&mut s, "SET search_path = o, public");
    let sql = "SELECT id FROM t WHERE slug(title) = 'oT7'";
    assert_eq!(q(&mut s, sql), "7");
    assert!(explain(&mut s, sql).contains("SeqScan"));
    assert_eq!(q(&mut s, "SELECT id FROM t WHERE slug(title) = 't7'"), "");
    run(&mut s, "RESET search_path");

    // With a parameter, in joins, and for each row of another query.
    let stmt = parse_one("SELECT id FROM t WHERE slug(title) = $1").unwrap();
    let args = [Value::Text("t8".into())];
    let found = s
        .execute_typed(&stmt, &args, vec![Some(DataType::Text)])
        .unwrap();
    assert_eq!(found.rows, [[Value::Int64(8)]]);
    let joined = "SELECT t.id FROM t JOIN u ON slug(t.title) = u.title ORDER BY 1";
    assert_eq!(q(&mut s, joined), "7;8");
    let correlated = "SELECT (SELECT id FROM t WHERE slug(t.title) = u.title) FROM u ORDER BY 1";
    assert_eq!(q(&mut s, correlated), "7;8");
    run(
        &mut s,
        "UPDATE t SET n = -1 WHERE slug(title) = 't7'; DELETE FROM t WHERE slug(title) = 't8'",
    );
    assert_eq!(q(&mut s, "SELECT id FROM t WHERE n + 1 = 0"), "7");
    assert_eq!(q(&mut s, "SELECT count(*) FROM t"), "499");
}

#[test]
fn a_gin_index_can_be_on_a_function() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE FUNCTION words(t text, b text) RETURNS tsvector LANGUAGE sql IMMUTABLE
             AS $$ SELECT to_tsvector('english', t || ' ' || coalesce(b, '')) $$;
         CREATE TABLE d (id INT PRIMARY KEY, title TEXT, body TEXT);
         INSERT INTO d VALUES (1, 'Foxes', NULL);
         CREATE INDEX d_words ON d USING gin (words(title, body));
         INSERT INTO d VALUES (2, 'Dogs', 'and a fox'), (3, 'Cats', NULL);
         UPDATE d SET title = 'Hens' WHERE id = 1",
    );
    let sql = "SELECT id FROM d WHERE words(title, body) @@ to_tsquery('english', 'fox')";
    assert_eq!(q(&mut s, sql), "2");
    assert!(explain(&mut s, sql).contains("GinTextScan on d using d_words"));
}

/// Triggers write the rows of cascades one by one.
#[test]
fn cascades_with_triggers_set_the_same_columns() {
    for trigger in [
        "",
        "CREATE TRIGGER noted AFTER UPDATE ON c FOR EACH ROW EXECUTE FUNCTION note();",
    ] {
        let mut s = sess(&store());
        run(
            &mut s,
            &format!(
                "CREATE TABLE log (id INT, a INT, b INT);
                 CREATE FUNCTION note() RETURNS trigger LANGUAGE plpgsql AS
                     $$ BEGIN INSERT INTO log VALUES (new.id, new.a, new.b); RETURN new; END $$;
                 CREATE SEQUENCE seq START 20;
                 CREATE TABLE p (a INT, b INT, PRIMARY KEY (a, b));
                 CREATE TABLE c (id INT, a INT, b INT DEFAULT nextval('seq'),
                     g INT GENERATED ALWAYS AS (coalesce(b, 0) * 2) STORED,
                     FOREIGN KEY (a, b) REFERENCES p ON DELETE SET DEFAULT (b));
                 {trigger}
                 INSERT INTO p VALUES (1, 1), (1, 20), (1, 21), (1, 22);
                 INSERT INTO c VALUES (1, 1, 1), (2, 1, 1);
                 DELETE FROM p WHERE b = 1;"
            ),
        );
        // Each row gets a default of its own.
        let rows = q(&mut s, "SELECT * FROM c ORDER BY id");
        assert_eq!(rows, "1|1|20|40;2|1|21|42", "{trigger}");
        let logged = q(&mut s, "SELECT * FROM log ORDER BY id");
        assert_eq!(
            logged,
            if trigger.is_empty() {
                ""
            } else {
                "1|1|20;2|1|21"
            }
        );
        // The next default is there, but the one after that is not.
        assert_eq!(code(&mut s, "DELETE FROM p WHERE b < 22"), "23503");
        assert_eq!(q(&mut s, "SELECT * FROM c ORDER BY id"), rows);
    }
}

#[test]
fn checks_can_read_and_write_tables() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE allowed (n INT); INSERT INTO allowed VALUES (1), (2);
         CREATE TABLE seen (n INT);
         CREATE FUNCTION is_allowed(x int) RETURNS bool LANGUAGE sql STABLE AS
             'SELECT EXISTS (SELECT 1 FROM allowed WHERE n = x)';
         CREATE FUNCTION see(x int) RETURNS bool LANGUAGE plpgsql AS
             $$ BEGIN INSERT INTO seen VALUES (x); RETURN true; END $$;
         CREATE TABLE t (n INT CHECK (is_allowed(n)));
         CREATE TABLE w (id INT PRIMARY KEY, n INT CHECK (see(n)))",
    );
    run(&mut s, "INSERT INTO t VALUES (1), (2)");
    assert_eq!(code(&mut s, "INSERT INTO t VALUES (3)"), "23514");
    run(
        &mut s,
        "BEGIN; INSERT INTO allowed VALUES (3); INSERT INTO t VALUES (3); COMMIT",
    );
    run(&mut s, "INSERT INTO w VALUES (1, 10), (2, 20)");
    run(&mut s, "UPDATE w SET n = 30 WHERE id = 1");
    assert_eq!(
        code(&mut s, "INSERT INTO w VALUES (3, 40), (1, 50)"),
        "23505"
    );
    assert_eq!(q(&mut s, "SELECT * FROM w ORDER BY id"), "1|30;2|20");
    // What the failed statement did is gone, and nothing happened twice.
    assert_eq!(q(&mut s, "SELECT n FROM seen ORDER BY n"), "10;20;30");
    run(&mut s, "BEGIN; INSERT INTO w VALUES (4, 60); ROLLBACK");
    assert_eq!(q(&mut s, "SELECT count(*) FROM seen"), "3");
}

#[test]
fn errors_of_functions_stop_the_write() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE FUNCTION inverse(n int) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT 100 / n';
         CREATE FUNCTION deep(n int) RETURNS bool LANGUAGE plpgsql AS
             $$ BEGIN INSERT INTO loops VALUES (n + 1); RETURN true; END $$;
         CREATE TABLE t (n INT);
         CREATE INDEX ON t (inverse(n));
         INSERT INTO t VALUES (5);
         CREATE TABLE loops (n INT CHECK (deep(n)))",
    );
    assert_eq!(code(&mut s, "INSERT INTO t VALUES (4), (0)"), "22012");
    assert_eq!(code(&mut s, "UPDATE t SET n = 0"), "22012");
    assert_eq!(q(&mut s, "SELECT n FROM t WHERE inverse(n) = 20"), "5");
    assert_eq!(code(&mut s, "INSERT INTO loops VALUES (1)"), "54001");
    assert_eq!(q(&mut s, "SELECT count(*) FROM loops"), "0");
}

#[test]
fn messages_are_those_of_postgres() {
    let mut s = sess(&store());
    run(&mut s, RULES);
    run(
        &mut s,
        "CREATE FUNCTION loose(s text) RETURNS text LANGUAGE sql AS 'SELECT s';
         CREATE FUNCTION many(n int) RETURNS SETOF int LANGUAGE sql IMMUTABLE AS 'SELECT n'",
    );
    for (sql, want) in [
        (
            "INSERT INTO docs VALUES (6, 1, 2, NULL)",
            "23505 duplicate key value violates unique constraint \"docs_team_title_key\" \
             [Key (team, title)=(1, null) already exists.]",
        ),
        (
            "CREATE TABLE x (a INT, b INT, FOREIGN KEY (a) REFERENCES teams ON DELETE SET NULL (b))",
            "42P10 column \"b\" referenced in ON DELETE SET action must be part of foreign key []",
        ),
        (
            "CREATE TABLE x (a INT, FOREIGN KEY (a) REFERENCES teams ON DELETE SET DEFAULT (b))",
            "42703 column \"b\" referenced in foreign key constraint does not exist []",
        ),
        (
            "CREATE TABLE x (a INT, FOREIGN KEY (a) REFERENCES teams ON UPDATE SET DEFAULT (a))",
            "0A000 a column list with SET DEFAULT is only supported for ON DELETE actions []",
        ),
        (
            "CREATE TABLE x (a TEXT, b TEXT GENERATED ALWAYS AS (loose(a)) STORED)",
            "42P17 generation expression is not immutable []",
        ),
        (
            "CREATE INDEX ON docs (loose(title))",
            "42P17 functions in index expression must be marked IMMUTABLE []",
        ),
        (
            "CREATE INDEX ON docs (id) WHERE loose(title) = ''",
            "42P17 functions in index predicate must be marked IMMUTABLE []",
        ),
        (
            "CREATE TABLE x (a INT CHECK (many(a) = 1))",
            "0A000 set-returning functions are not allowed in check constraints []",
        ),
        (
            "CREATE TABLE x (a INT CHECK (to_nothing(a) = 1))",
            "42883 function to_nothing(integer) does not exist []",
        ),
        (
            "DROP FUNCTION is_even(int)",
            "2BP01 cannot drop function is_even(integer) because other objects depend on it \
             [constraint even on table docs depends on function is_even(integer)]",
        ),
        (
            "DROP FUNCTION slug(text)",
            "2BP01 cannot drop function slug(text) because other objects depend on it \
             [column s of table docs depends on function slug(text)\n\
             index docs_slug depends on function slug(text)\n\
             index docs_find depends on function slug(text)]",
        ),
    ] {
        assert_eq!(error(&mut s, sql), want, "{sql}");
    }
    run(&mut s, "DROP FUNCTION slug(text) CASCADE");
    assert_eq!(code(&mut s, "SELECT s FROM docs"), "42703");
    run(
        &mut s,
        "INSERT INTO docs VALUES (102, 1, 2, 'A b'), (104, 1, 2, 'a B')",
    );
}

#[test]
fn copy_and_large_inserts_follow_the_rules() {
    let mut s = sess(&store());
    run(&mut s, RULES);
    let rows = |from: i32, to: i32| {
        format!(
            "INSERT INTO docs (id, title) SELECT i * 2, 'No ' || i FROM generate_series({from}, {to}) i"
        )
    };
    run(&mut s, &rows(100, 200));
    assert_eq!(
        q(&mut s, "SELECT id FROM docs WHERE slug(title) = 'no-150'"),
        "300"
    );
    assert_eq!(code(&mut s, &rows(200, 300)), "23505");
    let odd = "INSERT INTO docs (id, title) SELECT i, 'x' || i FROM generate_series(1000, 1100) i";
    assert_eq!(code(&mut s, odd), "23514");
    assert_eq!(q(&mut s, "SELECT count(*) FROM docs"), "103");
}

#[test]
fn new_overload_does_not_rebind_existing_table_rules() {
    let (data, wal) = (Arc::new(SimIo::new()), Arc::new(SimIo::new()));
    let open = || {
        let (data, wal) = (Arc::clone(&data), Arc::clone(&wal));
        let clock = Arc::new(SystemClock);
        KvistStore::open_with_io(data, wal, clock, StoreConfig::default()).unwrap()
    };
    {
        let mut s = sess(&open());
        run(
            &mut s,
            "CREATE FUNCTION kind(n numeric) RETURNS text LANGUAGE sql IMMUTABLE
                 AS $$ SELECT 'num:' || n $$;
             CREATE TABLE t (
                 id INT PRIMARY KEY,
                 a INT,
                 g TEXT GENERATED ALWAYS AS (kind(a)) STORED,
                 CONSTRAINT kind_check CHECK (kind(a) LIKE 'num:%')
             );
             CREATE UNIQUE INDEX t_kind ON t (kind(a));
             INSERT INTO t (id, a) VALUES (1, 10);",
        );
    }

    // Reopen to confirm bound function ids survive catalog serialization.
    let mut s = sess(&open());
    run(
        &mut s,
        "CREATE FUNCTION kind(n int) RETURNS text LANGUAGE sql IMMUTABLE
             AS $$ SELECT 'int:' || n $$;",
    );

    // Existing generated column, CHECK, and unique index stay pinned to kind(numeric).
    run(&mut s, "INSERT INTO t (id, a) VALUES (2, 20)");
    assert_eq!(
        code(&mut s, "INSERT INTO t (id, a) VALUES (3, 10)"),
        "23505"
    );
    assert_eq!(
        q(&mut s, "SELECT id, a, g FROM t ORDER BY id"),
        "1|10|num:10;2|20|num:20"
    );

    // Adding or altering an unrelated column must not rebind kind(a) to kind(int).
    run(&mut s, "ALTER TABLE t ADD COLUMN extra INT");
    run(&mut s, "ALTER TABLE t ALTER COLUMN extra TYPE TEXT");
    run(&mut s, "INSERT INTO t (id, a, extra) VALUES (4, 30, 'ok')");
    assert_eq!(q(&mut s, "SELECT g FROM t WHERE id = 4"), "num:30");

    // Queries now resolve kind(a) to kind(int), so they must NOT use the kind(numeric) index.
    let q_int = "SELECT id FROM t WHERE kind(a) = 'int:10'";
    assert_eq!(q(&mut s, q_int), "1");
    assert!(explain(&mut s, q_int).contains("SeqScan"));
    assert_eq!(full_scans(&mut s, q_int), ["t"]);

    let q_num = "SELECT id FROM t WHERE kind(a) = 'num:10'";
    assert_eq!(q(&mut s, q_num), "");
    assert!(explain(&mut s, q_num).contains("SeqScan"));
    assert_eq!(full_scans(&mut s, q_num), ["t"]);

    // Dependency tracking stays pinned to kind(numeric), not kind(int).
    let err = error(&mut s, "DROP FUNCTION kind(numeric)");
    assert!(err.starts_with("2BP01 "), "{err}");
    assert!(err.contains("constraint kind_check"), "{err}");
    assert!(err.contains("column g"), "{err}");
    assert!(err.contains("index t_kind"), "{err}");
    assert_eq!(code(&mut s, "DROP FUNCTION kind(int)"), "ok");

    // Once kind(int) is gone, queries bind back to kind(numeric) and use t_kind again.
    assert_eq!(q(&mut s, q_num), "1");
    assert!(explain(&mut s, q_num).contains("IndexScan on t using t_kind"));
    assert!(full_scans(&mut s, q_num).is_empty());
}

#[test]
fn replaced_or_broken_index_functions_do_not_leave_orphans_or_block_deletes() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE FUNCTION tag(n int) RETURNS text LANGUAGE sql IMMUTABLE
             AS $$ SELECT 'v1_' || n $$;
         CREATE TABLE t (id INT PRIMARY KEY, n INT);
         CREATE UNIQUE INDEX t_tag ON t (tag(n));
         INSERT INTO t VALUES (1, 10), (2, 20);
         CREATE OR REPLACE FUNCTION tag(n int) RETURNS text LANGUAGE sql IMMUTABLE
             AS $$ SELECT 'v2_' || n $$;",
    );

    // DELETE and UPDATE clean stale entries left by the old function body.
    run(&mut s, "DELETE FROM t WHERE id = 1");
    run(&mut s, "UPDATE t SET n = 20 WHERE id = 2");

    // Switching back to v1_ must not collide with deleted row 1 or updated row 2.
    run(
        &mut s,
        "CREATE OR REPLACE FUNCTION tag(n int) RETURNS text LANGUAGE sql IMMUTABLE
             AS $$ SELECT 'v1_' || n $$;",
    );
    run(&mut s, "INSERT INTO t VALUES (3, 10), (4, 20)");
    assert_eq!(
        q(&mut s, "SELECT id, n FROM t ORDER BY id"),
        "2|20;3|10;4|20"
    );

    // Even a pre-existing orphan index entry pointing to a nonexistent row is ignored by conflict checks.
    let tbl = load_table(&st.read_branch("main").unwrap(), "t")
        .unwrap()
        .unwrap();
    let idx = tbl.indexes.iter().find(|i| i.name == "t_tag").unwrap();
    let ghost_rk = encode_row_key(tbl.id, &[Value::Int64(999)]);
    let orphan_ik = encode_index_key(tbl.id, idx.id, &[Value::Text("v1_50".into())], &ghost_rk);
    st.put("main", orphan_ik, Vec::new()).unwrap();
    run(
        &mut s,
        "INSERT INTO t VALUES (5, 50) ON CONFLICT (id) DO UPDATE SET n = excluded.n",
    );
    assert_eq!(q(&mut s, "SELECT id FROM t WHERE id = 5"), "5");

    // Partial index predicate changing from true to false still cleans stale entries on DELETE.
    run(
        &mut s,
        "CREATE FUNCTION keep(n int) RETURNS bool LANGUAGE sql IMMUTABLE AS 'SELECT true';
         CREATE TABLE p (id INT PRIMARY KEY, n INT);
         CREATE UNIQUE INDEX p_n ON p (n) WHERE keep(n);
         INSERT INTO p VALUES (1, 10);
         CREATE OR REPLACE FUNCTION keep(n int) RETURNS bool LANGUAGE sql IMMUTABLE AS 'SELECT false';
         DELETE FROM p WHERE id = 1;
         CREATE OR REPLACE FUNCTION keep(n int) RETURNS bool LANGUAGE sql IMMUTABLE AS 'SELECT true';
         INSERT INTO p VALUES (2, 10);",
    );
    assert_eq!(q(&mut s, "SELECT id, n FROM p"), "2|10");

    // Dropping a callee or making the index function error must not block DELETE.
    run(
        &mut s,
        "CREATE FUNCTION helper(n int) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT n + 1';
         CREATE FUNCTION wrap(n int) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT helper(n)';
         CREATE TABLE b (id INT PRIMARY KEY, n INT);
         CREATE UNIQUE INDEX b_wrap ON b (wrap(n));
         INSERT INTO b VALUES (1, 10), (2, 20);
         DROP FUNCTION helper(int);
         DELETE FROM b WHERE id = 1;",
    );
    run(
        &mut s,
        "CREATE OR REPLACE FUNCTION wrap(n int) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT 1 / 0';
         DELETE FROM b WHERE id = 2;",
    );
    assert_eq!(q(&mut s, "SELECT count(*) FROM b"), "0");

    // GIN index on a replaced or broken user function also deletes cleanly.
    run(
        &mut s,
        "CREATE FUNCTION words(t text) RETURNS tsvector LANGUAGE sql IMMUTABLE
             AS $$ SELECT to_tsvector('english', t) $$;
         CREATE TABLE g (id INT PRIMARY KEY, body TEXT);
         CREATE INDEX g_words ON g USING gin (words(body));
         INSERT INTO g VALUES (1, 'fox dog'), (2, 'wolf');
         CREATE OR REPLACE FUNCTION words(t text) RETURNS tsvector LANGUAGE sql IMMUTABLE
             AS $$ SELECT to_tsvector('english', 'cat') $$;
         DELETE FROM g WHERE id = 1;
         CREATE OR REPLACE FUNCTION words(t text) RETURNS tsvector LANGUAGE sql IMMUTABLE
             AS $$ SELECT to_tsvector('english', (1 / 0)::text) $$;
         DELETE FROM g WHERE id = 2;",
    );
    assert_eq!(q(&mut s, "SELECT count(*) FROM g"), "0");
}

#[test]
fn expression_index_matching_checks_literal_types() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, a INT);
         CREATE INDEX t_div ON t ((a / 2));
         INSERT INTO t VALUES (1, 5), (2, 4);",
    );

    let int_sql = "SELECT id FROM t WHERE a / 2 = 2 ORDER BY id";
    assert_eq!(q(&mut s, int_sql), "1;2");
    assert!(explain(&mut s, int_sql).contains("IndexScan on t using t_div"));
    assert!(full_scans(&mut s, int_sql).is_empty());

    // `2.` (numeric) and `2e0` (float8) format as `2`, but must NOT match integer `a / 2`.
    for sql in [
        "SELECT id FROM t WHERE a / 2. = 2.5",
        "SELECT id FROM t WHERE a / 2.0 = 2.5",
        "SELECT id FROM t WHERE a / 2e0 = 2.5",
    ] {
        assert_eq!(q(&mut s, sql), "1", "{sql}");
        assert!(explain(&mut s, sql).contains("SeqScan"), "{sql}");
        assert_eq!(full_scans(&mut s, sql), ["t"], "{sql}");
    }
}

#[test]
fn update_from_and_delete_using_keep_joined_column_overloads() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE SCHEMA o;
         CREATE FUNCTION o.pick(n int) RETURNS text LANGUAGE sql IMMUTABLE
             AS $$ SELECT 'int:' || n $$;
         CREATE FUNCTION public.pick(s text) RETURNS text LANGUAGE sql IMMUTABLE
             AS $$ SELECT 'text:' || s $$;
         SET search_path = o, public;
         CREATE TABLE t (id INT PRIMARY KEY, x INT, v TEXT);
         CREATE INDEX t_pick ON t (pick(x));
         CREATE TABLE u (id INT PRIMARY KEY, n INT);
         INSERT INTO t VALUES (1, 10, 'old'), (2, 20, 'old');
         INSERT INTO u VALUES (1, 10), (2, 20);",
    );

    run(
        &mut s,
        "UPDATE t SET v = 'updated' FROM u WHERE t.id = u.id AND pick(u.n) = 'int:10'",
    );
    assert_eq!(
        q(&mut s, "SELECT id, v FROM t ORDER BY id"),
        "1|updated;2|old"
    );

    run(
        &mut s,
        "DELETE FROM t USING u WHERE t.id = u.id AND pick(u.n) = 'int:20'",
    );
    assert_eq!(q(&mut s, "SELECT id, v FROM t ORDER BY id"), "1|updated");

    // Single-table UPDATE still uses the expression index and evaluates correctly.
    run(&mut s, "UPDATE t SET v = 'direct' WHERE pick(x) = 'int:10'");
    assert_eq!(q(&mut s, "SELECT id, v FROM t ORDER BY id"), "1|direct");
}

#[test]
fn integer_arithmetic_expression_indexes_run_as_index_scans() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE FUNCTION bump(n int) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT n * 2';
         CREATE TABLE t (id INT PRIMARY KEY, n INT, s SMALLINT, f REAL);
         INSERT INTO t SELECT i, i, i::smallint, i::real FROM generate_series(1, 500) i;
         CREATE INDEX by_sum ON t ((n + 1));
         CREATE INDEX by_small ON t ((s + 1::smallint));
         CREATE INDEX by_neg ON t ((-n));
         CREATE INDEX by_abs ON t (abs(n));
         CREATE INDEX by_fn_sum ON t ((bump(n) + 1));
         CREATE INDEX by_narrow_cast ON t (((n + 2)::smallint));",
    );

    for (sql, index, want) in [
        ("SELECT id FROM t WHERE n + 1 = 8", "by_sum", "7"),
        (
            "SELECT id FROM t WHERE s + 1::smallint = 8",
            "by_small",
            "7",
        ),
        ("SELECT id FROM t WHERE -n = -7", "by_neg", "7"),
        ("SELECT id FROM t WHERE abs(n) = 7", "by_abs", "7"),
        ("SELECT id FROM t WHERE bump(n) + 1 = 15", "by_fn_sum", "7"),
        (
            "SELECT id FROM t WHERE (n + 2)::smallint = 9",
            "by_narrow_cast",
            "7",
        ),
    ] {
        assert_eq!(q(&mut s, sql), want, "{sql}");
        let plan = explain(&mut s, sql);
        assert!(plan.contains(index), "{sql}: {plan}");
        assert!(
            full_scans(&mut s, sql).is_empty(),
            "{sql} fell back to a full scan at runtime"
        );
    }

    // Explicit casts that differ from the indexed expression must NOT use by_sum.
    for sql in [
        "SELECT id FROM t WHERE (n + 1)::bigint = 8",
        "SELECT id FROM t WHERE (n + 1)::smallint = 8",
    ] {
        assert_eq!(q(&mut s, sql), "7", "{sql}");
        assert!(explain(&mut s, sql).contains("SeqScan"), "{sql}");
        assert_eq!(full_scans(&mut s, sql), ["t"], "{sql}");
    }
}

#[test]
fn on_conflict_qualifies_partial_index_predicate() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE SCHEMA s;
         SET search_path = s, public;
         CREATE FUNCTION s.ok(x int) RETURNS bool LANGUAGE sql IMMUTABLE AS 'SELECT x > 0';
         CREATE TABLE t (k INT, x INT, v TEXT);
         CREATE UNIQUE INDEX t_k ON t (k) WHERE ok(x);
         INSERT INTO t VALUES (1, 1, 'a');",
    );

    run(
        &mut s,
        "INSERT INTO t VALUES (1, 2, 'b') ON CONFLICT (k) WHERE ok(x) DO UPDATE SET v = excluded.v",
    );
    run(
        &mut s,
        "INSERT INTO t VALUES (1, 3, 'c') ON CONFLICT (k) WHERE s.ok(x) DO NOTHING",
    );
    run(
        &mut s,
        "INSERT INTO t VALUES (1, -1, 'd') ON CONFLICT (k) WHERE ok(x) DO NOTHING",
    );
    assert_eq!(
        q(&mut s, "SELECT k, x, v FROM t ORDER BY x"),
        "1|-1|d;1|1|b"
    );

    // A same-named function in another schema must NOT match s.ok(x).
    run(
        &mut s,
        "CREATE FUNCTION public.ok(x int) RETURNS bool LANGUAGE sql IMMUTABLE AS 'SELECT x > 0';
         SET search_path = public;",
    );
    assert_eq!(
        code(
            &mut s,
            "INSERT INTO s.t VALUES (1, 2, 'e') ON CONFLICT (k) WHERE ok(x) DO NOTHING"
        ),
        "42P10"
    );

    // Adding a new overload must NOT match an existing partial index bound to the older overload.
    run(
        &mut s,
        "CREATE FUNCTION ov_ok(x numeric) RETURNS bool LANGUAGE sql IMMUTABLE AS 'SELECT x > 0';
         CREATE TABLE p (k INT, x INT);
         CREATE UNIQUE INDEX p_k ON p (k) WHERE ov_ok(x);
         CREATE FUNCTION ov_ok(x int) RETURNS bool LANGUAGE sql IMMUTABLE AS 'SELECT x < 0';",
    );
    assert_eq!(
        code(
            &mut s,
            "INSERT INTO p VALUES (1, 1) ON CONFLICT (k) WHERE ov_ok(x) DO NOTHING"
        ),
        "42P10"
    );
}
