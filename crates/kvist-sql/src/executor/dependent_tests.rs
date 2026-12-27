//! Statements that drop or change something find what refers to it as if they decoded every table.

use std::sync::Arc;

use kvist_store::{KvistStore, SimIo, StoreConfig, SystemClock};
use rand::rngs::StdRng;
use rand::seq::IndexedRandom;
use rand::{Rng, SeedableRng};
use serde_json::{Value as Json, json};

use super::*;
use crate::catalog::{DECODED_TABLES, DECODED_VIEWS};
use crate::entry_search::DECODE_ALL;
use crate::eval::pg_quote_ident;

fn store() -> KvistStore {
    let (data, wal) = (Arc::new(SimIo::new()), Arc::new(SimIo::new()));
    KvistStore::open_with_io(data, wal, Arc::new(SystemClock), StoreConfig::default()).unwrap()
}

const SCHEMAS: [&str; 3] = ["public", "app", "\"Odd.Schema\""];

/// Some are only equal without case, some are written with escapes, and some look like others with a
/// schema.
const NAMES: [&str; 9] = [
    "a",
    "\"A\"",
    "b",
    "mood",
    "\"app.a\"",
    "\"it's\"",
    "\"say \"\"hi\"\"\"",
    "\"back\\slash\"",
    "\"tab\tÅ\"",
];

/// What a statement needs.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Kind {
    Table,
    Enum,
    Composite,
    Sequence,
    Function,
    TriggerFunction,
    View,
}

struct Script {
    rng: StdRng,
    /// The names of what there is.
    existing: HashMap<Kind, Vec<String>>,
    /// Indexes and primary keys with their tables.
    indexes: Vec<String>,
    keys: Vec<(String, String)>,
}

impl Script {
    fn look(&mut self, s: &Session) {
        let quote = |schema: &str, name: &str| {
            format!("{}.{}", pg_quote_ident(schema), pg_quote_ident(name))
        };
        let (tables, enums, composites, sequences, functions, views) = s
            .with_view(|v| {
                Ok((
                    list_tables(v)?,
                    list_enums(v)?,
                    list_composites(v)?,
                    list_sequences(v)?,
                    list_functions(v)?,
                    list_views(v)?,
                ))
            })
            .unwrap();
        let (triggers, functions): (Vec<_>, Vec<_>) =
            functions.iter().partition(|f| f.is_trigger());
        let names =
            |of: Vec<&FunctionSchema>| of.iter().map(|f| quote(&f.schema, &f.name)).collect();
        self.existing = HashMap::from([
            (
                Kind::Table,
                tables.iter().map(|t| quote(&t.schema, &t.name)).collect(),
            ),
            (
                Kind::Enum,
                enums.iter().map(|t| quote(&t.schema, &t.name)).collect(),
            ),
            (
                Kind::Composite,
                composites
                    .iter()
                    .map(|t| quote(&t.schema, &t.name))
                    .collect(),
            ),
            (
                Kind::Sequence,
                sequences
                    .iter()
                    .map(|t| quote(&t.schema, &t.name))
                    .collect(),
            ),
            (Kind::Function, names(functions)),
            (Kind::TriggerFunction, names(triggers)),
            (
                Kind::View,
                views.iter().map(|t| quote(&t.schema, &t.name)).collect(),
            ),
        ]);
        self.indexes = (tables.iter())
            .flat_map(|t| t.indexes.iter().map(|i| quote(&t.schema, &i.name)))
            .collect();
        self.keys = (tables.iter())
            .filter(|t| !t.primary_key.is_empty())
            .map(|t| {
                let key = pg_quote_ident(&t.primary_key_constraint_name());
                (quote(&t.schema, &t.name), key)
            })
            .collect();
    }

    fn pick<'a>(&mut self, from: &[&'a str]) -> &'a str {
        from.choose(&mut self.rng).unwrap()
    }

    /// Most have a schema, others are looked up in the search path.
    fn name(&mut self) -> String {
        let name = self.pick(&NAMES);
        match self.rng.random_bool(0.8) {
            true => format!("{}.{name}", self.pick(&SCHEMAS)),
            false => name.into(),
        }
    }

    /// Mostly something that is there.
    fn a(&mut self, kind: Kind) -> String {
        let found = self
            .existing
            .get(&kind)
            .and_then(|e| e.choose(&mut self.rng));
        match found.cloned() {
            Some(name) if self.rng.random_bool(0.9) => name,
            _ => self.name(),
        }
    }

    fn column(&mut self) -> String {
        match self.rng.random_range(0..12) {
            0 | 1 => format!("e {}", self.a(Kind::Enum)),
            2 => format!("e TEXT CHECK (e::{} <> 'x')", self.a(Kind::Enum)),
            3 => format!("e {}", self.a(Kind::Composite)),
            4 => format!("e {}[]", self.a(Kind::Composite)),
            5 | 6 => {
                let sequence = self.a(Kind::Sequence).replace('\'', "''");
                format!("n INT DEFAULT nextval('{sequence}')")
            }
            7 => format!("n INT CHECK ({}(n) > 0)", self.a(Kind::Function)),
            8 => format!("n INT DEFAULT {}(1)", self.a(Kind::Function)),
            9 => {
                let function = self.a(Kind::Function);
                format!("n INT, g INT GENERATED ALWAYS AS ({function}(n)) STORED")
            }
            _ => format!("n INT REFERENCES {}", self.a(Kind::Table)),
        }
    }

    fn creation(&mut self) -> String {
        let (name, table) = (self.name(), self.a(Kind::Table));
        match self.rng.random_range(0..28) {
            0..=7 => {
                let id = self.pick(&[
                    "id SERIAL PRIMARY KEY",
                    "id SERIAL PRIMARY KEY",
                    "id INT PRIMARY KEY",
                    "id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY",
                ]);
                let mut columns = self.column();
                if self.rng.random_bool(0.5) {
                    let more = self.column();
                    if more[..1] != columns[..1] {
                        columns = format!("{columns}, {more}");
                    }
                }
                format!("CREATE TABLE {name} ({id}, {columns})")
            }
            8..=10 => {
                let parent = self.a(Kind::Table);
                match self.rng.random_bool(0.5) {
                    true => format!("ALTER TABLE {table} ADD FOREIGN KEY (n) REFERENCES {parent}"),
                    false => format!(
                        "CREATE UNIQUE INDEX ON {parent} (n);
                         ALTER TABLE {table} ADD FOREIGN KEY (n) REFERENCES {parent} (n)"
                    ),
                }
            }
            11 | 12 => format!("CREATE TYPE {name} AS ENUM ('x', 'y')"),
            13 => {
                let kind = *[Kind::Enum, Kind::Composite].choose(&mut self.rng).unwrap();
                format!("CREATE TYPE {name} AS (x INT, y {})", self.a(kind))
            }
            14 => format!("CREATE TYPE {name} AS (x INT)"),
            15 => format!("CREATE SEQUENCE {name}"),
            16 | 17 => format!(
                "CREATE FUNCTION {name}(i INT) RETURNS INT LANGUAGE sql IMMUTABLE AS 'SELECT i'"
            ),
            18 => format!(
                "CREATE FUNCTION {name}() RETURNS TRIGGER LANGUAGE plpgsql AS 'BEGIN RETURN NEW; END'"
            ),
            19 => {
                let function = self.a(Kind::TriggerFunction);
                format!(
                    "CREATE TRIGGER t BEFORE INSERT ON {table} FOR EACH ROW EXECUTE FUNCTION {function}()"
                )
            }
            20 => {
                let (called, function) = (self.a(Kind::Function), self.a(Kind::TriggerFunction));
                format!(
                    "CREATE TRIGGER w BEFORE INSERT ON {table} FOR EACH ROW WHEN ({called}(NEW.id) > 0) EXECUTE FUNCTION {function}()"
                )
            }
            21 => format!("CREATE INDEX ON {table} (({}(id)))", self.a(Kind::Function)),
            22 => format!("CREATE UNIQUE INDEX ON {table} (n)"),
            23..=25 => {
                let kind = *[Kind::Table, Kind::View, Kind::View]
                    .choose(&mut self.rng)
                    .unwrap();
                let from = self.a(kind);
                let column = self.pick(&["id", "id", "n", "*", "*"]);
                format!("CREATE VIEW {name} AS SELECT {column} FROM {from}")
            }
            26 => {
                let sequence = self.a(Kind::Sequence).replace('\'', "''");
                format!("CREATE VIEW {name} AS SELECT nextval('{sequence}') AS id")
            }
            _ => format!("INSERT INTO {table} (id) VALUES (1)"),
        }
    }

    fn change(&mut self) -> (&'static str, String) {
        let (table, other) = (self.a(Kind::Table), self.a(Kind::Table));
        let (new, cascade) = (self.pick(&NAMES), self.pick(&["", " CASCADE"]));
        let column = self.pick(&["id", "id", "n", "e"]);
        let sequence = self.a(Kind::Sequence);
        let kind = self.pick(&[
            "DROP TABLE",
            "DROP TABLE",
            "TRUNCATE",
            "RENAME TABLE",
            "RENAME COLUMN",
            "DROP COLUMN",
            "ALTER COLUMN",
            "DROP CONSTRAINT",
            "DROP INDEX",
            "DROP SEQUENCE",
            "ALTER SEQUENCE",
            "ALTER SEQUENCE",
            "DROP TYPE",
            "ALTER TYPE",
            "ALTER TYPE",
            "DROP FUNCTION",
            "DROP SCHEMA",
            "DROP VIEW",
        ]);
        let sql = match kind {
            "DROP TABLE" => match self.rng.random_bool(0.6) {
                true => format!("DROP TABLE {table}{cascade}"),
                false => format!("DROP TABLE IF EXISTS {table}, {other}{cascade}"),
            },
            "TRUNCATE" => {
                let restart = self.pick(&["", " RESTART IDENTITY"]);
                format!("TRUNCATE {table}{restart}{cascade}")
            }
            "RENAME TABLE" => format!("ALTER TABLE {table} RENAME TO {new}"),
            "RENAME COLUMN" => {
                format!(
                    "ALTER TABLE {table} RENAME COLUMN {column} TO z; ALTER TABLE {table} RENAME COLUMN z TO {column}"
                )
            }
            "DROP COLUMN" => format!("ALTER TABLE {table} DROP COLUMN {column}{cascade}"),
            "ALTER COLUMN" => {
                let ty = self.pick(&["BIGINT", "INT"]);
                format!("ALTER TABLE {table} ALTER COLUMN id TYPE {ty}")
            }
            "DROP CONSTRAINT" => match self.keys.choose(&mut self.rng) {
                Some((table, key)) => format!("ALTER TABLE {table} DROP CONSTRAINT {key}{cascade}"),
                None => "SELECT 1/0".into(),
            },
            "DROP INDEX" => match self.indexes.choose(&mut self.rng) {
                Some(index) => format!("DROP INDEX {index}{cascade}"),
                None => "SELECT 1/0".into(),
            },
            "DROP SEQUENCE" => format!("DROP SEQUENCE {sequence}{cascade}"),
            "DROP VIEW" => format!("DROP VIEW {}{cascade}", self.a(Kind::View)),
            "ALTER SEQUENCE" => {
                let schema = self.pick(&SCHEMAS);
                let action = match self.rng.random_range(0..6) {
                    0..3 => format!("RENAME TO {new}"),
                    3 => format!("SET SCHEMA {schema}"),
                    4 => format!("OWNED BY {table}.id"),
                    _ => self.pick(&["RESTART", "OWNED BY NONE"]).into(),
                };
                format!("ALTER SEQUENCE {sequence} {action}")
            }
            "DROP TYPE" => {
                let kind = *[Kind::Enum, Kind::Composite].choose(&mut self.rng).unwrap();
                format!("DROP TYPE {}{cascade}", self.a(kind))
            }
            "ALTER TYPE" => {
                let ty = self.a(Kind::Enum);
                match self.rng.random_bool(0.6) {
                    true => format!("ALTER TYPE {ty} RENAME TO {new}"),
                    false => format!(
                        "ALTER TYPE {ty} ADD VALUE '{}' BEFORE 'x'",
                        self.rng.random_range(0..99)
                    ),
                }
            }
            "DROP FUNCTION" => {
                let kind = *[Kind::Function, Kind::Function, Kind::TriggerFunction]
                    .choose(&mut self.rng)
                    .unwrap();
                format!("DROP FUNCTION {}{cascade}", self.a(kind))
            }
            _ => {
                let schema = self.pick(&SCHEMAS);
                match self.rng.random_bool(0.4) {
                    true => format!("DROP SCHEMA {schema} CASCADE; CREATE SCHEMA {schema}"),
                    false => format!("DROP SCHEMA {schema}"),
                }
            }
        };
        (kind, sql)
    }

    fn other(&mut self) -> &'static str {
        self.pick(&[
            "BEGIN",
            "BEGIN",
            "COMMIT",
            "COMMIT",
            "COMMIT",
            "ROLLBACK",
            "SAVEPOINT s",
            "ROLLBACK TO SAVEPOINT s",
            "SET search_path = public",
            "SET search_path = app, public",
        ])
    }
}

/// A session, and one that does the same in another store but decodes everything.
struct Both([Session; 2]);

impl Both {
    fn each<T>(&mut self, mut f: impl FnMut(&mut Session) -> T) -> [T; 2] {
        let [searches, decodes] = &mut self.0;
        let one = f(searches);
        DECODE_ALL.set(true);
        let other = f(decodes);
        DECODE_ALL.set(false);
        [one, other]
    }

    /// Returns the error code, if any.
    fn run(&mut self, sql: &str, about: &str) -> Option<&'static str> {
        let [one, other] = self.each(|s| {
            s.execute_sql(sql)
                .map(|_| ())
                .map_err(|e| (e.sqlstate(), format!("{e:?}")))
        });
        assert_eq!(one, other, "{sql} {about}");
        let [one_kv, other_kv] = self.each(|s| {
            let mut all = s.with_view(|v| v.kv_range(None, None)).unwrap();
            // Rows without a primary key have ids that start with the time. Keep the table only.
            for (key, _) in all.iter_mut().filter(|(key, _)| key[0] != 1) {
                key.truncate(5);
            }
            all.sort();
            all
        });
        for (a, b) in one_kv.iter().zip(&other_kv) {
            let show = |kv: &(Vec<u8>, Vec<u8>)| {
                [&kv.0, &kv.1].map(|b| String::from_utf8_lossy(b).into_owned())
            };
            assert_eq!(show(a), show(b), "{sql} {about}");
        }
        assert_eq!(one_kv.len(), other_kv.len(), "{sql} {about}");
        one.err().map(|(code, _)| code)
    }

    fn leave_failed_transaction(&mut self) {
        self.each(|s| {
            if s.check_not_aborted().is_err() && s.execute_sql("ROLLBACK TO SAVEPOINT s").is_err() {
                s.execute_sql("ROLLBACK").unwrap();
            }
        });
    }
}

/// Rewrite the tables as they were before there were schemas and sequences.
fn make_old(s: &mut Session, st: &KvistStore) -> usize {
    let entries = s.with_view(|v| v.kv_scan_prefix(PREFIX_CAT_TABLE)).unwrap();
    let mut wb = WriteBatch::new("main");
    let mut made = 0;
    for (key, raw) in entries {
        let mut table: Json = serde_json::from_slice(&raw).unwrap();
        let has_columns = table["columns"][0].is_object();
        if table["schema"] != "public" || !has_columns {
            continue;
        }
        let fields = table.as_object_mut().unwrap();
        fields.remove("schema");
        for fk in fields["foreign_keys"].as_array_mut().unwrap() {
            if fk["ref_schema"] == "public" {
                fk.as_object_mut().unwrap().remove("ref_schema");
            }
        }
        let name = fields["name"].as_str().unwrap().to_string();
        let sequence = sequence_catalog_key("public", &format!("{name}_id_seq"));
        let id = &mut fields["columns"][0];
        let has_sequence = s.with_view(|v| v.kv_get(&sequence)).unwrap().is_some();
        let default = id["default_expr"].to_string();
        if has_sequence && id["identity"].is_null() && default.contains(&format!("{name}_id_seq")) {
            id["default_expr"] = Json::Null;
            id["auto_increment"] = json!(true);
            wb.delete(sequence);
            made += 1;
        }
        wb.put(key, serde_json::to_vec(&table).unwrap());
    }
    if !wb.is_empty() {
        st.commit(wb).unwrap();
    }
    made
}

fn compare(seeds: std::ops::Range<u64>) {
    let mut done: HashMap<&str, [usize; 2]> = HashMap::new();
    let mut old = 0;
    for seed in seeds {
        let mut script = Script {
            rng: StdRng::seed_from_u64(seed),
            existing: HashMap::new(),
            indexes: Vec::new(),
            keys: Vec::new(),
        };
        let stores = [store(), store()];
        let mut both = Both(stores.each_ref().map(|st| Session::new(st.clone(), "main")));
        both.run("CREATE SCHEMA app; CREATE SCHEMA \"Odd.Schema\"", "");
        for step in 0..260 {
            let about = format!("in step {step} of seed {seed}");
            if step % 25 == 24 && both.0[0].tx.is_none() {
                let made = [0, 1].map(|i| make_old(&mut both.0[i], &stores[i]));
                assert_eq!(made[0], made[1]);
                old += made[0];
                both.0 = stores.each_ref().map(|st| Session::new(st.clone(), "main"));
            }
            if step % 90 == 89 && both.0[0].tx.is_none() {
                let branch = format!("b{step}");
                for st in &stores {
                    st.create_branch(&branch, "main").unwrap();
                }
                let main = std::mem::replace(
                    &mut both.0,
                    stores
                        .each_ref()
                        .map(|st| Session::new(st.clone(), &branch)),
                );
                for _ in 0..15 {
                    script.look(&both.0[0]);
                    let (_, sql) = script.change();
                    both.run(&sql, &format!("on a branch {about}"));
                }
                both.0 = main;
            }
            script.look(&both.0[0]);
            let (kind, sql) = match script.rng.random_range(0..100) {
                0..55 => ("", script.creation()),
                55..63 => ("", script.other().into()),
                _ => script.change(),
            };
            let error = both.run(&sql, &about);
            both.leave_failed_transaction();
            let counts = done.entry(kind).or_default();
            counts[0] += usize::from(error.is_none());
            counts[1] += usize::from(matches!(error, Some("2BP01" | "0A000")));
        }
    }
    println!("{done:?}, {old} old sequences");
    for (kind, [worked, refused]) in &done {
        assert!(*worked >= 10, "{kind} worked {worked} times: {done:?}");
        // Few views are read by others, and finding those does not need the tables.
        let has_cascade = kind.starts_with("DROP") && *kind != "DROP VIEW" || *kind == "TRUNCATE";
        assert!(*refused >= 2 || !has_cascade, "{kind}: {done:?}");
    }
    assert!(old >= 10, "{old}");
}

#[test]
fn dependents_are_found_as_if_every_table_was_decoded() {
    compare(0..14);
}

#[test]
fn dependents_are_found_as_if_every_table_was_decoded_again() {
    compare(100..114);
}

#[test]
fn statements_decode_only_dependents() {
    let mut s = Session::new(store(), "main");
    s.execute_sql(
        "CREATE SCHEMA app; CREATE TYPE mood AS ENUM ('x'); CREATE TYPE pair AS (a INT, b INT);
         CREATE FUNCTION f(i INT) RETURNS INT LANGUAGE sql IMMUTABLE AS 'SELECT i';
         CREATE FUNCTION tr() RETURNS TRIGGER LANGUAGE plpgsql AS 'BEGIN RETURN NEW; END';
         CREATE SEQUENCE q; CREATE SEQUENCE q2;
         CREATE TABLE a (id SERIAL PRIMARY KEY, u INT UNIQUE, m mood, p pair);
         CREATE TABLE b (id SERIAL PRIMARY KEY, a INT REFERENCES a, n INT DEFAULT nextval('q'));
         CREATE TABLE app.c (id SERIAL PRIMARY KEY, a INT REFERENCES a, m mood);
         CREATE TRIGGER t BEFORE INSERT ON a FOR EACH ROW EXECUTE FUNCTION tr();
         CREATE INDEX i ON a (f(id)); INSERT INTO a VALUES (1, 1, 'x', NULL)",
    )
    .unwrap();
    for i in 0..80 {
        s.execute_sql(&format!(
            "CREATE TABLE t{i} (id SERIAL PRIMARY KEY, x TEXT DEFAULT 'a')"
        ))
        .unwrap();
    }
    for sql in [
        "TRUNCATE a, b, app.c",
        "TRUNCATE a RESTART IDENTITY CASCADE",
        "INSERT INTO a VALUES (1, 1, 'x', NULL)",
        "ALTER TABLE a RENAME COLUMN u TO v",
        "ALTER TABLE a ALTER COLUMN v TYPE BIGINT",
        "ALTER TABLE a RENAME TO a2",
        "ALTER TYPE mood ADD VALUE 'z'",
        "ALTER TYPE mood RENAME TO mood2",
        "ALTER SEQUENCE q RENAME TO r",
        "ALTER SEQUENCE a_id_seq RESTART",
        "ALTER SEQUENCE q2 OWNED BY b.n",
        "DROP INDEX i",
        "DROP SEQUENCE r CASCADE",
        "DROP FUNCTION f",
        "DROP FUNCTION tr CASCADE",
        "DROP TYPE pair CASCADE",
        "ALTER TABLE a2 DROP CONSTRAINT a_u_key",
        "ALTER TABLE a2 DROP COLUMN v",
        "DROP TYPE mood2 CASCADE",
        "DROP TABLE a2 CASCADE",
        "DROP SCHEMA app CASCADE",
        "DROP TABLE t0, t1, t2, t3, t4, t5",
        "DROP TABLE b",
    ] {
        let before = DECODED_TABLES.get();
        s.execute_sql(sql).unwrap_or_else(|e| panic!("{e}: {sql}"));
        let decoded = DECODED_TABLES.get() - before;
        assert!(decoded < 40, "{decoded} tables decoded: {sql}");
    }
}

/// What a statement about many tables decodes grows with those tables, not with all others for each
/// of them.
#[test]
fn many_tables_in_one_statement_decode_the_others_once() {
    let decoded = |dropped: usize, others: usize, sql: &dyn Fn(&str) -> String| {
        let mut s = Session::new(store(), "main");
        s.execute_sql("CREATE SCHEMA app; BEGIN").unwrap();
        for i in 0..others {
            s.execute_sql(&format!("CREATE TABLE o{i} (id SERIAL PRIMARY KEY)"))
                .unwrap();
        }
        let mut names = Vec::new();
        for i in 0..dropped {
            let parent = i.saturating_sub(1);
            s.execute_sql(&format!(
                "CREATE TABLE app.t{i} (id SERIAL PRIMARY KEY, u INT UNIQUE,
                     p INT REFERENCES app.t{parent})"
            ))
            .unwrap();
            names.push(format!("app.t{i}"));
        }
        s.execute_sql("COMMIT").unwrap();
        let sql = sql(&names.join(", "));
        let before = DECODED_TABLES.get();
        s.execute_sql(&sql).unwrap_or_else(|e| panic!("{e}: {sql}"));
        DECODED_TABLES.get() - before
    };
    let statements: [&dyn Fn(&str) -> String; 4] = [
        &|names| format!("DROP TABLE {names}"),
        &|_| "DROP SCHEMA app CASCADE".into(),
        &|names| format!("TRUNCATE {names}"),
        &|_| "TRUNCATE app.t0 CASCADE".into(),
    ];
    for sql in statements {
        let few = decoded(20, 20, sql);
        assert_eq!(decoded(20, 120, sql), few, "{}", sql("..."));
        let many = decoded(80, 20, sql);
        assert!(many <= 5 * 80, "{many} for 80 tables: {}", sql("..."));
    }
}

/// Another table can lose a foreign key and a default because of one statement.
#[test]
fn a_table_loses_all_that_refers_to_dropped_tables() {
    for sql in [
        "DROP TABLE a, b CASCADE",
        "DROP TABLE b, a CASCADE",
        "DROP TABLE a CASCADE; DROP TABLE b CASCADE",
        "DROP SCHEMA app CASCADE",
    ] {
        let mut s = Session::new(store(), "main");
        s.execute_sql(
            "CREATE SCHEMA app; SET search_path = app, public;
             CREATE TABLE a (id SERIAL PRIMARY KEY); CREATE TABLE b (id SERIAL PRIMARY KEY);
             CREATE TABLE public.c (x INT DEFAULT nextval('a_id_seq') REFERENCES a,
                 y INT DEFAULT nextval('b_id_seq') REFERENCES b)",
        )
        .unwrap();
        s.execute_sql(sql).unwrap();
        s.execute_sql("INSERT INTO c DEFAULT VALUES").unwrap();
        let c = s.with_view(|v| load_table(v, "c")).unwrap().unwrap();
        assert!(c.foreign_keys.is_empty(), "{sql}");
        assert!(c.columns.iter().all(|c| c.default_expr.is_none()), "{sql}");
    }
}

/// So can one that loses a column, or a generated column that depends on it.
#[test]
fn a_table_loses_all_that_refers_to_a_dropped_column() {
    let mut s = Session::new(store(), "main");
    s.execute_sql(
        "CREATE TABLE a (id SERIAL PRIMARY KEY, g INT GENERATED ALWAYS AS (id + 1) STORED UNIQUE, k INT);
         CREATE TABLE c (x INT DEFAULT nextval('a_id_seq') REFERENCES a, y INT REFERENCES a (g),
             z INT DEFAULT nextval('a_id_seq') REFERENCES a (g));
         ALTER TABLE a DROP COLUMN id CASCADE; INSERT INTO c VALUES (1, 2, 3); INSERT INTO c DEFAULT VALUES",
    )
    .unwrap();
    let c = s.with_view(|v| load_table(v, "c")).unwrap().unwrap();
    assert!(c.foreign_keys.is_empty(), "{:?}", c.foreign_keys);
    assert!(c.columns.iter().all(|c| c.default_expr.is_none()));
}

/// A table with many parents is decoded once.
#[test]
fn children_of_many_tables_are_decoded_once() {
    let decoded = |has_keys: bool, sql: &str| {
        let mut s = Session::new(store(), "main");
        let mut columns = Vec::new();
        for i in 0..50 {
            s.execute_sql(&format!("CREATE TABLE p{i} (id INT PRIMARY KEY)"))
                .unwrap();
            let key = if has_keys {
                format!(" REFERENCES p{i}")
            } else {
                String::new()
            };
            columns.push(format!("c{i} INT{key}"));
        }
        s.execute_sql(&format!("CREATE TABLE wide ({})", columns.join(", ")))
            .unwrap();
        let parents: Vec<String> = (0..50).map(|i| format!("p{i}")).collect();
        let sql = sql.replace("*", &parents.join(", "));
        let before = DECODED_TABLES.get();
        s.execute_sql(&sql).unwrap_or_else(|e| panic!("{e}: {sql}"));
        DECODED_TABLES.get() - before
    };
    for sql in [
        "TRUNCATE *, wide",
        "TRUNCATE * CASCADE",
        "DROP TABLE * CASCADE",
    ] {
        let (with, without) = (decoded(true, sql), decoded(false, sql));
        assert!(with <= without + 5, "{with}, {without} without keys: {sql}");
    }
}

#[test]
fn drops_decode_the_views_once_or_twice() {
    let mut s = Session::new(store(), "main");
    s.execute_sql(
        "CREATE TABLE t (id INT); CREATE TABLE p1 (id INT); CREATE TABLE p2 (id INT);
         CREATE TABLE s1 (id SERIAL); CREATE TABLE s2 (id SERIAL); CREATE TABLE s3 (id SERIAL);
         CREATE TABLE s4 (id SERIAL)",
    )
    .unwrap();
    for i in 0..10 {
        s.execute_sql(&format!("CREATE VIEW v{i} AS SELECT id FROM t"))
            .unwrap();
    }
    for (sql, times) in [
        ("DROP TABLE IF EXISTS nothing, app.nothing", 0),
        ("DROP TABLE p1", 1),
        ("DROP TABLE p2 CASCADE", 1),
        ("DROP TABLE s1", 2),
        ("DROP TABLE s2 CASCADE", 2),
        ("DROP TABLE s3, s4", 2),
    ] {
        let before = DECODED_VIEWS.get();
        s.execute_sql(sql).unwrap();
        assert_eq!(DECODED_VIEWS.get() - before, times * 10, "{sql}");
    }
}

/// Older versions could leave a foreign key and a default when they dropped a table.
#[test]
fn leftovers_of_dropped_tables_can_be_removed() {
    let st = store();
    let mut s = Session::new(st.clone(), "main");
    s.execute_sql("CREATE TABLE a (id SERIAL PRIMARY KEY); CREATE TABLE c (x INT DEFAULT nextval('a_id_seq') REFERENCES a)")
        .unwrap();
    let key = table_catalog_key("c");
    let left = s.with_view(|v| v.kv_get(&key)).unwrap().unwrap();
    s.execute_sql("DROP TABLE a CASCADE").unwrap();
    let mut wb = WriteBatch::new("main");
    wb.put(key, left);
    st.commit(wb).unwrap();

    let mut s = Session::new(st, "main");
    let error = s.execute_sql("INSERT INTO c VALUES (NULL)").unwrap_err();
    assert_eq!(error.sqlstate(), "42P01");
    s.execute_sql(
        "ALTER TABLE c DROP CONSTRAINT c_x_fkey; ALTER TABLE c ALTER COLUMN x DROP DEFAULT;
         INSERT INTO c DEFAULT VALUES; INSERT INTO c VALUES (7)",
    )
    .unwrap();
}
