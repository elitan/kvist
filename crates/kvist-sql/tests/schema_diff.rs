//! `branch_diff` must show every change of the schema, and count changed rows without a flood.

mod common;

use std::collections::{BTreeMap, BTreeSet};

use common::*;
use kvist_sql::{BranchDiff, Change, DiffOptions, Session, TableDiff, branch_diff};
use kvist_store::{KvistStore, WriteBatch};

fn on(st: &KvistStore, branch: &str, db: &str, sql: &str) {
    let mut s = Session::new_for_database(st.clone(), branch, db);
    run(&mut s, sql);
}

/// What `new` changed compared to `old`, after checking what must hold for every diff.
#[track_caller]
fn diff(st: &KvistStore, old: &str, new: &str) -> BranchDiff {
    let forth = branch_diff(st, old, new, DiffOptions::default()).unwrap();
    let back = branch_diff(st, new, old, DiffOptions::default()).unwrap();
    for d in [&forth, &back] {
        assert_eq!(d.identical, d.schema.is_empty() && d.tables.is_empty());
        for c in &d.schema {
            // A comma is only there because of the next line.
            let lines = |sign: char| -> BTreeSet<&str> {
                let lines = c.diff.lines().filter_map(|l| l.strip_prefix(sign));
                lines.map(|l| l.trim_end_matches(',')).collect()
            };
            let (gone, added) = (lines('-'), lines('+'));
            assert!(gone.len() + added.len() > 0, "nothing changed:\n{}", c.diff);
            assert!(gone.is_disjoint(&added), "the same line:\n{}", c.diff);
            let (all_gone, all_new) = (added.is_empty(), gone.is_empty());
            match c.change {
                Change::Added => assert!(all_new && lines(' ').is_empty(), "{}", c.diff),
                Change::Removed => assert!(all_gone && lines(' ').is_empty(), "{}", c.diff),
                Change::Modified => {}
            }
        }
    }
    let names = |d: &BranchDiff| -> BTreeSet<_> {
        let names = d.schema.iter().map(|c| c.database.clone());
        names.collect()
    };
    assert_eq!(names(&forth), names(&back));
    forth
}

/// The changed lines of all definitions, below a line that says of what.
fn changed_lines(d: &BranchDiff) -> String {
    let mut out = Vec::new();
    for c in &d.schema {
        out.push(format!("{:?} {} {}", c.change, c.kind, c.name).to_lowercase());
        let lines = c.diff.lines().filter(|l| !l.starts_with(' '));
        out.extend(lines.map(|l| {
            let (sign, text) = l.split_at(1);
            format!("{sign}{}", text.trim())
        }));
    }
    out.join("\n")
}

/// What the matrix changes. Each case starts from here.
const BASE: &str = "
    CREATE SCHEMA app;
    CREATE EXTENSION vector;
    CREATE TYPE mood AS ENUM ('sad', 'ok');
    CREATE TYPE pair AS (a INT, b TEXT);
    CREATE SEQUENCE seq;
    CREATE TABLE parent (id INT PRIMARY KEY, a INT, b INT, UNIQUE (a, b));
    CREATE TABLE t (
        id INT PRIMARY KEY,
        n INT,
        m INT,
        s VARCHAR(10) DEFAULT 'x',
        must TEXT NOT NULL,
        mood mood,
        p pair,
        e vector(3),
        CONSTRAINT n_pos CHECK (n > 0),
        CONSTRAINT m_key UNIQUE (m),
        CONSTRAINT n_fk FOREIGN KEY (n) REFERENCES parent (id)
    );
    CREATE INDEX t_n ON t (n);
    CREATE VIEW v AS SELECT id FROM t;
    CREATE FUNCTION f(x INT) RETURNS INT LANGUAGE sql AS 'SELECT x + 1';
    CREATE PROCEDURE proc(x INT) LANGUAGE plpgsql AS $$ BEGIN PERFORM x; END $$;
    CREATE FUNCTION tf() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$;
    CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION tf();
    CREATE TABLE app.other (id INT PRIMARY KEY);
    INSERT INTO parent VALUES (1, 1, 1), (2, 1, 2);
    INSERT INTO t (id, n, m, must, mood) VALUES (1, 1, 1, 'a', 'ok'), (2, 1, 2, 'b', NULL)";

/// Statements, and the lines that they change. Leading spaces are left out.
const MATRIX: &str = include_str!("fixtures/schema_diff.txt");

/// Set `UPDATE_FIXTURES=1` to write the answers, and look at what changed.
#[test]
fn every_change_of_the_schema_shows() {
    let is_update = std::env::var_os("UPDATE_FIXTURES").is_some();
    let st = store();
    on(&st, "main", "postgres", BASE);
    let mut answers = String::new();
    for (i, case) in MATRIX.split("### ").skip(1).enumerate() {
        let (sql, want) = case.split_once('\n').unwrap();
        let branch = format!("b{i}");
        st.create_branch(&branch, "main").unwrap();
        assert!(diff(&st, "main", &branch).identical);
        on(&st, &branch, "postgres", sql);
        let d = diff(&st, "main", &branch);
        assert!(!d.schema.is_empty(), "{sql}");
        let got = changed_lines(&d) + "\n";
        assert!(is_update || got == want, "### {sql}\n{got}");
        answers.push_str(&format!("### {sql}\n{got}"));
        // None of these change a row, except those that throw it away or change its text.
        let has_same_rows = d.tables.is_empty();
        let may_change = [
            "DROP TABLE",
            "DROP SCHEMA",
            "RENAME VALUE",
            "x RENAME TO parent",
        ];
        assert!(
            has_same_rows || may_change.iter().any(|s| sql.contains(s)),
            "{sql}: {:?}",
            d.tables
        );
    }
    if is_update {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/schema_diff.txt"
        );
        std::fs::write(path, answers).unwrap();
    }
}

#[test]
fn finds_changes_in_every_database_and_on_both_sides() {
    const TABLES: &str = "
        CREATE TABLE keep (id INT PRIMARY KEY, v TEXT);
        CREATE TABLE gone (id SERIAL PRIMARY KEY);
        INSERT INTO keep SELECT g, 'v' FROM generate_series(1, 2000) g;";
    let st = store();
    let dbs = ["postgres", "a", "ab", "zoo"];
    for db in dbs {
        if db != "postgres" {
            on(&st, "main", "postgres", &format!("CREATE DATABASE {db}"));
        }
        on(&st, "main", db, TABLES);
    }
    st.create_branch("dev", "main").unwrap();
    on(
        &st,
        "dev",
        "postgres",
        "UPDATE keep SET v = 'w' WHERE id < 3",
    );
    on(&st, "dev", "ab", "DELETE FROM keep; DROP TABLE gone");
    on(&st, "dev", "postgres", "DROP DATABASE a");
    on(&st, "dev", "postgres", "CREATE DATABASE fresh");
    on(&st, "dev", "fresh", "CREATE TABLE first (id INT)");
    on(&st, "main", "zoo", "ALTER TABLE keep DROP COLUMN v");

    let d = diff(&st, "main", "dev");
    let schema: Vec<_> = (d.schema.iter())
        .map(|c| format!("{:?} {} {} {}", c.change, c.database, c.kind, c.name))
        .collect();
    let want = "Removed postgres database a
        Added postgres database fresh
        Removed a sequence gone_id_seq
        Removed a table gone
        Removed a table keep
        Removed ab sequence gone_id_seq
        Removed ab table gone
        Added fresh table first
        Modified zoo table keep";
    let want: Vec<_> = want.lines().map(str::trim).collect();
    assert_eq!(schema, want);
    let rows: Vec<_> = d.tables.iter().map(counts).collect();
    let want = [
        "postgres.keep +0 -0 ~2",
        "a.keep +0 -2000 ~0",
        "ab.keep +0 -2000 ~0",
        // Only this side has the values of the column.
        "zoo.keep +0 -0 ~2000",
    ];
    assert_eq!(rows, want);
}

#[test]
fn the_same_definition_made_again_is_the_same() {
    let st = store();
    on(&st, "main", "postgres", BASE);
    st.create_branch("dev", "main").unwrap();
    on(
        &st,
        "dev",
        "postgres",
        "DROP VIEW v; CREATE VIEW v AS SELECT id FROM t;
         DROP INDEX t_n; CREATE INDEX t_n ON t (n);
         DROP SEQUENCE seq; CREATE SEQUENCE seq;
         ALTER TABLE t DROP CONSTRAINT m_key; ALTER TABLE t ADD CONSTRAINT m_key UNIQUE (m);
         ALTER TABLE t ALTER COLUMN n SET NOT NULL; ALTER TABLE t ALTER COLUMN n DROP NOT NULL;
         CREATE INDEX a_n ON t (n); DROP INDEX a_n;
         ALTER TABLE t RENAME TO t2; ALTER TABLE t2 RENAME TO t;
         ALTER TABLE t DROP CONSTRAINT t_pkey; ALTER TABLE t ADD CONSTRAINT t_pkey PRIMARY KEY (id);
         ALTER TABLE t ADD COLUMN extra INT DEFAULT 1; ALTER TABLE t DROP COLUMN extra;
         ALTER TABLE t ALTER COLUMN s SET DEFAULT 'x'::character varying;
         ALTER TABLE t ALTER COLUMN n SET DEFAULT NULL;
         SELECT nextval('seq')",
    );
    let d = diff(&st, "main", "dev");
    assert!(d.identical, "{d:?}");
    assert_ne!(d.branch_commit, d.base_commit);
}

fn counts(t: &TableDiff) -> String {
    let mut text = format!(
        "{}.{} +{} -{} ~{}",
        t.database, t.name, t.added, t.removed, t.modified
    );
    if t.truncated {
        text.push_str(" and more");
    }
    if !t.not_compared.is_empty() {
        text.push_str(&format!(" without {}", t.not_compared.join(", ")));
    }
    text
}

/// The changed rows after running `sql` on a new branch of a table of 500 rows.
#[track_caller]
fn rows_after(st: &KvistStore, sql: &str) -> String {
    let branch = format!("b{}", st.list_branches().len());
    st.create_branch(&branch, "main").unwrap();
    on(st, &branch, "postgres", sql);
    let d = diff(st, "main", &branch);
    d.tables.iter().map(counts).collect::<Vec<_>>().join("; ")
}

#[test]
fn a_changed_definition_is_no_change_of_the_rows() {
    let st = store();
    on(
        &st,
        "main",
        "postgres",
        "CREATE TABLE t (id INT PRIMARY KEY, a INT, b TEXT);
         CREATE TABLE no_key (a INT, b TEXT);
         INSERT INTO t SELECT g, g % 7, 'b' || g FROM generate_series(1, 500) g;
         INSERT INTO no_key SELECT a, b FROM t",
    );
    for sql in [
        "ALTER TABLE t ADD COLUMN c INT",
        "ALTER TABLE t ADD COLUMN c INT DEFAULT 1",
        "ALTER TABLE t ADD COLUMN c TEXT NOT NULL DEFAULT 'x' || 'y'",
        "ALTER TABLE t ADD COLUMN c NUMERIC(10, 2) DEFAULT 1",
        "ALTER TABLE t ADD COLUMN c TIMESTAMPTZ DEFAULT now()",
        "ALTER TABLE t ADD COLUMN c INT GENERATED ALWAYS AS (a * 2) STORED",
        "ALTER TABLE t DROP COLUMN b",
        "ALTER TABLE t RENAME COLUMN b TO c",
        "ALTER TABLE t RENAME TO other",
        "ALTER TABLE t ALTER COLUMN a TYPE BIGINT",
        "ALTER TABLE t ALTER COLUMN b SET NOT NULL",
        "ALTER TABLE t DROP CONSTRAINT t_pkey",
        "ALTER TABLE no_key ADD PRIMARY KEY (b)",
        "CREATE INDEX ON t (b)",
        "ALTER TABLE t RENAME TO x; ALTER TABLE x RENAME TO t",
        "ALTER TABLE t RENAME COLUMN a TO x; ALTER TABLE t DROP COLUMN b",
        "CREATE TABLE n (id INT PRIMARY KEY, a INT, b TEXT); INSERT INTO n SELECT * FROM t; DROP TABLE t;
         ALTER TABLE n RENAME TO t",
    ] {
        assert_eq!(rows_after(&st, sql), "", "{sql}");
    }
    for (sql, want) in [
        // The default does not hide what happened to the rows after it, nor before.
        (
            "ALTER TABLE t ADD COLUMN c INT DEFAULT 1; UPDATE t SET c = 2 WHERE id <= 3",
            "postgres.t +0 -0 ~3",
        ),
        (
            "ALTER TABLE t ADD COLUMN c INT; UPDATE t SET c = a WHERE id <= 6",
            "postgres.t +0 -0 ~6",
        ),
        (
            "DELETE FROM t WHERE id = 1; UPDATE t SET a = 9 WHERE id = 2;
             ALTER TABLE t DROP COLUMN b; INSERT INTO t VALUES (1000, 1)",
            "postgres.t +1 -1 ~1",
        ),
        (
            "ALTER TABLE t ALTER COLUMN b TYPE VARCHAR(2) USING substr(b, 1, 2)",
            "postgres.t +0 -0 ~491",
        ),
        (
            "DROP TABLE t; CREATE TABLE t (id INT PRIMARY KEY); INSERT INTO t VALUES (1), (2)",
            "postgres.t +2 -500 ~0",
        ),
        // Under another name, with another table in its place.
        (
            "CREATE TABLE n (id INT PRIMARY KEY, a INT, b TEXT); INSERT INTO n VALUES (1, 1, '');
             ALTER TABLE t RENAME TO old; ALTER TABLE n RENAME TO t",
            "postgres.old +500 -0 ~0; postgres.t +1 -500 ~0",
        ),
        (
            "DELETE FROM no_key WHERE a = 1; ALTER TABLE no_key RENAME TO x;
             ALTER TABLE t RENAME TO no_key; ALTER TABLE x RENAME TO t",
            "postgres.no_key +500 -500 ~0; postgres.t +428 -500 ~0",
        ),
        // A column under another name.
        (
            "ALTER TABLE t RENAME COLUMN b TO c; UPDATE t SET c = NULL WHERE id <= 4",
            "postgres.t +0 -0 ~4",
        ),
        (
            "ALTER TABLE t RENAME COLUMN a TO c; ALTER TABLE t ALTER COLUMN c TYPE TEXT;
             UPDATE t SET c = NULL WHERE id <= 5",
            "postgres.t +0 -0 ~5",
        ),
        // Stable defaults keep their initial value in the catalog, so updates to them diff cleanly.
        (
            "ALTER TABLE t ADD COLUMN c TIMESTAMPTZ DEFAULT now();
             UPDATE t SET c = c + interval '1 hour' WHERE id <= 2",
            "postgres.t +0 -0 ~2",
        ),
        // Nobody knows what volatile defaults were at first.
        (
            "ALTER TABLE t ADD COLUMN c TIMESTAMPTZ DEFAULT clock_timestamp()",
            "postgres.t +0 -0 ~0 without c",
        ),
        (
            "ALTER TABLE t ADD COLUMN c UUID DEFAULT gen_random_uuid(), ADD COLUMN d SERIAL;
             UPDATE t SET c = NULL WHERE id = 1; UPDATE t SET a = 100 WHERE id = 2",
            "postgres.t +0 -0 ~2 without c, d",
        ),
        // With other keys, no row can be found again if one of them changed.
        (
            "ALTER TABLE no_key ADD PRIMARY KEY (b); UPDATE no_key SET a = 9 WHERE b = 'b5'",
            "postgres.no_key +500 -500 ~0",
        ),
        (
            "ALTER TABLE t RENAME TO other; DELETE FROM other WHERE id = 5",
            "postgres.other +0 -1 ~0",
        ),
    ] {
        assert_eq!(rows_after(&st, sql), want, "{sql}");
    }
}

#[test]
fn rows_are_counted_and_a_few_shown() {
    let st = store();
    let xs = "x".repeat(5000);
    on(
        &st,
        "main",
        "postgres",
        &format!(
            "CREATE TABLE t (id INT PRIMARY KEY, a INT, long TEXT);
         INSERT INTO t SELECT g, 0, '{xs}' || g FROM generate_series(1, 1000) g"
        ),
    );
    st.create_branch("dev", "main").unwrap();
    on(
        &st,
        "dev",
        "postgres",
        &format!(
            "UPDATE t SET a = NULL WHERE id > 100;
         UPDATE t SET long = '{xs}new' WHERE id = 101;
         DELETE FROM t WHERE id <= 10;
         INSERT INTO t VALUES (2000, 7, '{}')",
            "é".repeat(5000)
        ),
    );
    let get = |samples, max_row_changes| {
        let options = DiffOptions {
            samples,
            max_row_changes,
            ..DiffOptions::default()
        };
        branch_diff(&st, "main", "dev", options).unwrap()
    };
    let d = diff(&st, "main", "dev");
    let table = &d.tables[0];
    assert_eq!(counts(table), "postgres.t +1 -10 ~900");
    assert!(!d.truncated && d.schema.is_empty());
    // One of each kind, before more of the same.
    let kinds: Vec<_> = table.samples.iter().map(|s| s.change).collect();
    assert_eq!(kinds, [Change::Added, Change::Removed, Change::Modified]);

    let cells = |cells: &Option<BTreeMap<String, Option<String>>>| -> Vec<(String, String)> {
        let cells = cells.iter().flatten();
        let text = |v: &Option<String>| v.clone().unwrap_or("NULL".into());
        cells.map(|(name, v)| (name.clone(), text(v))).collect()
    };
    let pair = |name: &str, value: &str| (name.to_string(), value.to_string());
    let [added, removed, modified] = &table.samples[..] else {
        panic!("{table:?}");
    };
    assert!(added.before.is_none() && removed.after.is_none());
    let cut = |c: &str| format!("{}…", c.repeat(100));
    let want = [pair("a", "7"), pair("id", "2000"), pair("long", &cut("é"))];
    assert_eq!(cells(&added.after), want);
    let want = [pair("a", "0"), pair("id", "1"), pair("long", &cut("x"))];
    assert_eq!(cells(&removed.before), want);
    // The key and what differs, where it differs.
    let end = |text: &str| format!("…{}{text}", "x".repeat(20));
    let want = [pair("a", "0"), pair("id", "101"), pair("long", &end("101"))];
    assert_eq!(cells(&modified.before), want);
    let want = [
        pair("a", "NULL"),
        pair("id", "101"),
        pair("long", &end("new")),
    ];
    assert_eq!(cells(&modified.after), want);

    // As many as asked for.
    assert_eq!(get(0, 10_000).tables[0].samples, []);
    assert_eq!(get(40, 10_000).tables[0].samples.len(), 40);
    assert_eq!(get(5_000, 10_000).tables[0].samples.len(), 100);
    assert!(DiffOptions::with_samples(Some(101)).is_err());

    // Stops at the limit, and says so.
    let d = get(3, 50);
    assert!(d.truncated && d.tables[0].truncated && !d.identical);
    assert_eq!(counts(&d.tables[0]), "postgres.t +0 -10 ~40 and more");
    assert!(!get(3, 911).truncated);
    assert!(get(3, 910).truncated);
}

#[test]
fn long_definitions_are_cut_off() {
    let st = store();
    st.create_branch("dev", "main").unwrap();
    let mut sql = String::new();
    for i in 0..20 {
        sql.push_str(&format!("CREATE TABLE t{i} (id INT PRIMARY KEY, é TEXT);"));
    }
    on(&st, "dev", "postgres", &sql);
    for max_schema_text in [0, 1, 250, 1_000, 5_000] {
        let options = DiffOptions {
            max_schema_text,
            ..DiffOptions::default()
        };
        let d = branch_diff(&st, "main", "dev", options).unwrap();
        // Every change is there, even if its text is not.
        assert_eq!(d.schema.len(), 20);
        let whole = d.schema.iter().filter(|c| c.diff.ends_with(");")).count();
        assert_eq!(d.truncated, whole < 20);
        assert_eq!(d.truncated, max_schema_text < 5_000);
        let text: usize = d.schema.iter().map(|c| c.diff.len()).sum();
        assert!(text <= max_schema_text + 20 * 30, "{text}");
    }
}

#[test]
fn a_damaged_definition_does_not_hide_the_others() {
    let st = store();
    let tables = "CREATE TABLE a (id INT); CREATE TABLE b (id INT)";
    on(&st, "main", "postgres", tables);
    st.create_branch("dev", "main").unwrap();
    on(&st, "dev", "postgres", "ALTER TABLE b ADD COLUMN c INT");
    let dev = st.read_branch("dev").unwrap();
    let tables = dev.range(Some(b"\x01cat/tbl/"), None).unwrap();
    let mut batch = WriteBatch::new("dev");
    batch.put(tables[0].0.clone(), b"{damaged".to_vec());
    st.commit(batch).unwrap();
    let d = branch_diff(&st, "main", "dev", DiffOptions::default()).unwrap();
    let names: Vec<_> = d.schema.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names.len(), 2, "{names:?}");
    assert!(
        d.schema.iter().any(|c| c.diff.contains("+{damaged")),
        "{d:?}"
    );
}

#[test]
fn random_changes_give_the_right_counts() {
    let mut seed = 0x9e37_79b9_7f4a_7c15_u64;
    let mut below = move |n: u64| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        (seed >> 20) % n
    };
    let st = store();
    let table = "CREATE TABLE t (id INT PRIMARY KEY, v INT);
                 INSERT INTO t SELECT g, 0 FROM generate_series(1, 1500) g";
    on(&st, "main", "postgres", table);
    st.create_branch("dev", "main").unwrap();
    for _ in 0..40 {
        let branch = ["main", "dev"][below(2) as usize];
        let (from, count) = (below(2000), [1, 20, 300][below(3) as usize]);
        let ids = format!("BETWEEN {from} AND {}", from + count);
        let sql = match below(3) {
            0 => format!("DELETE FROM t WHERE id {ids}"),
            1 => format!("UPDATE t SET v = {} WHERE id {ids}", below(3)),
            _ => format!(
                "INSERT INTO t SELECT g, 1 FROM generate_series({from}, {}) g
                 ON CONFLICT DO NOTHING",
                from + count
            ),
        };
        on(&st, branch, "postgres", &sql);
        let read = |branch: &str| -> BTreeMap<String, String> {
            let mut s = Session::new(st.clone(), branch);
            let rows = rows(&mut s, "SELECT id, v FROM t");
            let rows = rows.lines().filter_map(|l| l.split_once('|'));
            rows.map(|(id, v)| (id.into(), v.into())).collect()
        };
        let (old, new) = (read("main"), read("dev"));
        let added = new.keys().filter(|id| !old.contains_key(*id)).count();
        let removed = old.keys().filter(|id| !new.contains_key(*id)).count();
        let differs = |(id, v): &(&String, &String)| old.get(*id).is_some_and(|was| was != *v);
        let modified = new.iter().filter(differs).count();
        let want = match added + removed + modified {
            0 => String::new(),
            _ => format!("postgres.t +{added} -{removed} ~{modified}"),
        };
        let got: Vec<_> = diff(&st, "main", "dev").tables.iter().map(counts).collect();
        assert_eq!(got.join("; "), want, "{branch}: {sql}");
    }
}
