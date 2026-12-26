//! `NULLS NOT DISTINCT`, `ON DELETE SET ... (columns)`, and functions of the user in constraints,
//! generated columns and indexes. `golden/table_rules.txt` compares most of it with PostgreSQL; this
//! has what depends on Kvist: plans, stored schemas, triggers, transactions and messages.

mod common;

use std::sync::Arc;

use common::*;
use kvist_sql::catalog::table_catalog_key_in_schema;
use kvist_sql::{DataType, Session, Value, parse_one};
use kvist_store::{KvistStore, SimIo, StoreConfig, SystemClock};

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
