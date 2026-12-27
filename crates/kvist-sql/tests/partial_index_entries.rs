//! A query that uses a partial index trusts its entries. Whatever changes a table, they must be those
//! of the same index made anew.

mod common;
use common::*;
use kvist_sql::catalog::index_prefix;
use kvist_sql::list_tables;
use kvist_store::KvistStore;

type Entries = Vec<(String, Vec<Vec<u8>>)>;

fn entries(st: &KvistStore, branch: &str) -> Entries {
    let view = st.read_branch(branch).unwrap();
    let mut all = Vec::new();
    for t in list_tables(&view).unwrap() {
        for i in &t.indexes {
            let found = view.scan_prefix(&index_prefix(t.id, i.id)).unwrap();
            let keys = found.into_iter().map(|(k, _)| k[9..].to_vec()).collect();
            all.push((i.name.clone(), keys));
        }
    }
    all.sort();
    all
}

/// Names of the indexes that differ from new ones.
fn wrong(st: &KvistStore, branch: &str) -> Vec<String> {
    let before = entries(st, branch);
    let copy = format!("check_{branch}");
    st.create_branch(&copy, branch).unwrap();
    let mut s = kvist_sql::Session::new(st.clone(), &copy);
    let defs = rows(
        &mut s,
        "SELECT c.relname || '~' || pg_get_indexdef(i.indexrelid) FROM pg_index i
        JOIN pg_class c ON c.oid = i.indexrelid WHERE NOT i.indisprimary ORDER BY 1",
    );
    for line in defs.lines() {
        let (name, def) = line.split_once('~').unwrap();
        run(&mut s, &format!("DROP INDEX {name}; {def}"));
    }
    let after = entries(st, &copy);
    drop(s);
    st.delete_branch(&copy).unwrap();
    assert_eq!(before.len(), after.len());
    (before.into_iter().zip(after))
        .filter(|(a, b)| a != b)
        .map(|(a, b)| format!("{} has {} entries, not {}", a.0, a.1.len(), b.1.len()))
        .collect()
}

const TABLES: &str = "
    CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy');
    CREATE TABLE p (id INT PRIMARY KEY, name TEXT);
    INSERT INTO p SELECT i, 'p' || i FROM generate_series(1, 20) i;
    CREATE TABLE t (id INT PRIMARY KEY, k INT, status TEXT, gone TIMESTAMPTZ, n NUMERIC, f FLOAT8, m mood,
        parent INT REFERENCES p ON DELETE SET NULL ON UPDATE CASCADE, d INT DEFAULT 7, g INT GENERATED ALWAYS AS (k * 2) STORED);
    CREATE TABLE u (k INT, status TEXT, gone TIMESTAMPTZ, parent INT REFERENCES p ON DELETE CASCADE);
    CREATE INDEX t_gone ON t (id) WHERE gone IS NULL; CREATE INDEX t_kept ON t (k) WHERE gone IS NOT NULL;
    CREATE INDEX t_open ON t (k) WHERE status = 'open'; CREATE UNIQUE INDEX t_one ON t (id) WHERE status IN ('open', 'new');
    CREATE INDEX t_n ON t (k) WHERE n > 1.5; CREATE INDEX t_f ON t (n) WHERE f >= 0; CREATE INDEX t_m ON t (k) WHERE m = 'ok';
    CREATE INDEX t_m2 ON t (k) WHERE m > 'sad'; CREATE INDEX t_orphan ON t (k) WHERE parent IS NULL;
    CREATE INDEX t_parent ON t (parent) WHERE parent IS NOT NULL; CREATE INDEX t_d ON t (k) WHERE d = 7;
    CREATE INDEX t_g ON t (id) WHERE g > 20; CREATE INDEX t_lower ON t (lower(status)) WHERE gone IS NULL;
    CREATE INDEX t_plain ON t (k, status); CREATE INDEX u_open ON u (k) WHERE status = 'open'; CREATE INDEX u_gone ON u (k) WHERE gone IS NULL;
    INSERT INTO t (id, k, status, gone, n, f, m, parent) SELECT i, i % 17, (ARRAY['open', 'new', 'done', NULL])[i % 4 + 1],
        CASE WHEN i % 3 = 0 THEN '2025-01-01'::timestamptz END, (i % 5) / 2.0, i % 7 - 3, (ARRAY['sad', 'ok', 'happy'])[i % 3 + 1]::mood, i % 20 + 1
        FROM generate_series(1, 100) i;
    INSERT INTO u SELECT i % 9, (ARRAY['open', 'done'])[i % 2 + 1], CASE WHEN i % 3 = 0 THEN '2025-01-01'::timestamptz END, i % 20 + 1 FROM generate_series(1, 60) i;";

const CHANGES: &[&str] = &[
    "SELECT 1",
    "UPDATE t SET gone = now() WHERE id = 1",
    "UPDATE t SET gone = NULL WHERE id = 3",
    "UPDATE t SET gone = now() WHERE k = 5; UPDATE u SET gone = now() WHERE k = 5; UPDATE u SET status = 'open'",
    "UPDATE t SET status = 'open'; UPDATE t SET status = 'done' WHERE id % 2 = 0; UPDATE t SET status = NULL WHERE id < 9",
    "UPDATE t SET n = n + 1, f = -f; UPDATE t SET f = 'NaN' WHERE id < 5; UPDATE t SET f = '-0' WHERE id > 95; UPDATE t SET n = 1.50 WHERE id = 50",
    "UPDATE t SET id = id + 1000, gone = NULL WHERE id < 20",
    "UPDATE t SET k = k + 10, m = 'ok' WHERE id < 30; UPDATE t SET d = DEFAULT; UPDATE t SET d = NULL WHERE id = 8",
    "DELETE FROM t WHERE status = 'open'; DELETE FROM u WHERE gone IS NULL",
    "DELETE FROM p WHERE id = 5; DELETE FROM p WHERE id < 4",
    "DELETE FROM u; UPDATE p SET id = id + 500 WHERE id > 6; DELETE FROM p WHERE id > 510",
    "ALTER TABLE t DROP CONSTRAINT t_parent_fkey, ADD FOREIGN KEY (parent) REFERENCES p ON DELETE SET DEFAULT; DELETE FROM u; DELETE FROM p WHERE id = 9",
    "INSERT INTO t (id, status) VALUES (1, 'x'), (2, 'open'), (900, 'open') ON CONFLICT (id) DO UPDATE SET status = excluded.status, gone = now()",
    "INSERT INTO t (id, status) VALUES (4, 'open') ON CONFLICT (id) WHERE status IN ('open', 'new') DO UPDATE SET status = 'done'",
    "CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN UPDATE t SET gone = NULL, status = 'open' WHERE id = NEW.id + 1; RETURN NULL; END $$;
     CREATE TRIGGER g AFTER UPDATE OF k ON t FOR EACH ROW EXECUTE FUNCTION f(); UPDATE t SET k = 1, gone = now() WHERE id < 30",
    "UPDATE t SET status = 'open', gone = now() FROM p WHERE p.id = t.parent AND p.id < 9; DELETE FROM t USING p WHERE p.id = t.parent AND p.id = 11",
    "INSERT INTO u SELECT k, status, gone, parent FROM t; INSERT INTO t SELECT id + 5000, k, status, gone FROM t",
    "ALTER TABLE t ALTER COLUMN g SET EXPRESSION AS (k * 5); UPDATE t SET k = 3 WHERE id < 9",
    "ALTER TABLE t ADD COLUMN h INT GENERATED ALWAYS AS (k + 1) STORED; CREATE INDEX t_h ON t (id) WHERE h > 4; UPDATE t SET k = 3 WHERE id < 9",
    "BEGIN; UPDATE t SET status = 'open'; SAVEPOINT a; UPDATE t SET status = 'done', gone = NULL; ROLLBACK TO a; UPDATE t SET gone = now() WHERE id < 40; COMMIT",
    "BEGIN; UPDATE t SET status = 'open'; CREATE INDEX t_late ON t (n) WHERE status = 'open'; UPDATE t SET status = 'done' WHERE id < 40; COMMIT",
    "WITH a AS (UPDATE t SET gone = NULL RETURNING id) UPDATE u SET gone = NULL WHERE k IN (SELECT id FROM a)",
    "ALTER TABLE t ADD COLUMN e INT DEFAULT 5; CREATE INDEX t_e ON t (id) WHERE e = 5; UPDATE t SET e = 6 WHERE id < 10; ALTER TABLE t ADD COLUMN e2 INT",
    "ALTER TABLE u ADD COLUMN e INT DEFAULT 5; CREATE INDEX u_e ON u (k) WHERE e = 5; UPDATE u SET e = NULL WHERE k = 2; ALTER TABLE u DROP COLUMN k",
    "ALTER TABLE t ALTER COLUMN n TYPE INT; UPDATE t SET n = 2 WHERE id < 10",
    "ALTER TABLE t ALTER COLUMN f TYPE FLOAT4; ALTER TABLE t ALTER COLUMN d TYPE BIGINT; ALTER TABLE t ALTER COLUMN gone TYPE DATE",
    "ALTER TABLE t ALTER COLUMN gone TYPE TIMESTAMPTZ USING CASE WHEN id % 2 = 0 THEN now() END",
    "ALTER TABLE t ALTER COLUMN status TYPE VARCHAR(4) USING left(status, 3)",
    "ALTER TABLE t RENAME COLUMN gone TO deleted_at; UPDATE t SET deleted_at = NULL WHERE id < 50; ALTER TABLE t RENAME TO t9; UPDATE t9 SET status = 'open'",
    "ALTER TABLE t DROP COLUMN n; UPDATE t SET gone = now()",
    "ALTER TYPE mood RENAME VALUE 'ok' TO 'fine'; UPDATE t SET m = 'fine' WHERE id < 30",
    "ALTER TYPE mood ADD VALUE 'low' BEFORE 'sad'; UPDATE t SET m = 'low' WHERE id < 30",
    "ALTER TYPE mood ADD VALUE 'mid' AFTER 'sad'; UPDATE t SET m = 'mid' WHERE id < 30",
    "ALTER TABLE t DROP CONSTRAINT t_pkey; UPDATE t SET status = 'open' WHERE id < 30; ALTER TABLE t ADD PRIMARY KEY (id)",
    "TRUNCATE t, u; INSERT INTO t (id, status) VALUES (1, 'open')",
    "CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.gone := now(); NEW.status := 'open'; RETURN NEW; END $$;
     CREATE TRIGGER g BEFORE INSERT OR UPDATE ON t FOR EACH ROW EXECUTE FUNCTION f(); UPDATE t SET k = 1 WHERE id < 30; INSERT INTO t (id) VALUES (777); DELETE FROM p WHERE id = 7",
];

#[test]
fn entries_are_those_of_a_new_index() {
    let mut bad = Vec::new();
    std::thread::scope(|sc| {
        let checks: Vec<_> = (CHANGES.iter())
            .map(|change| {
                sc.spawn(move || {
                    let st = store();
                    let mut s = sess(&st);
                    run(&mut s, TABLES);
                    if let Err(e) = s.execute_sql(change) {
                        return vec![format!("FAILED {change}: {e}")];
                    }
                    (wrong(&st, "main").into_iter())
                        .map(|w| format!("{w} after {change}"))
                        .collect()
                })
            })
            .collect();
        for c in checks {
            bad.extend(c.join().unwrap());
        }
    });
    assert!(bad.is_empty(), "{}", bad.join("\n"));
}

#[test]
fn entries_are_right_after_random_changes() {
    let words = ["'open'", "'new'", "'done'", "NULL"];
    std::thread::scope(|sc| {
        for seed in 0..6u64 {
            sc.spawn(move || {
                let mut x = seed * 7_919 + 1;
                let mut below = |n: u64| { x ^= x << 13; x ^= x >> 7; x ^= x << 17; x % n };
                let st = store();
                let mut s = sess(&st);
                run(&mut s, TABLES);
                let mut log = Vec::new();
                for i in 0..250 {
                    let (id, w, v) = (below(130), words[below(4) as usize], below(6));
                    let gone = ["NULL", "now()"][below(2) as usize];
                    let sql = match below(10) {
                        0 => format!("DELETE FROM t WHERE id = {id}"),
                        1 => format!("UPDATE t SET status = {w} WHERE id = {id}"),
                        2 => format!("UPDATE t SET gone = {gone} WHERE k = {}", id % 17),
                        3 => format!("UPDATE t SET n = {v}, f = {v} - 3, k = {v} WHERE id BETWEEN {id} AND {id} + 5"),
                        4 => format!("INSERT INTO t (id, k, status, gone, n) VALUES ({id}, {v}, {w}, {gone}, {v}) ON CONFLICT (id) DO UPDATE SET status = excluded.status, gone = excluded.gone"),
                        5 => format!("DELETE FROM p WHERE id = {}", id % 20),
                        6 => format!("INSERT INTO p VALUES ({}) ON CONFLICT DO NOTHING", id % 20),
                        7 => format!("UPDATE t SET parent = (SELECT max(id) FROM p), m = 'ok' WHERE id = {id}"),
                        8 => format!("BEGIN; UPDATE t SET status = {w}; ROLLBACK"),
                        _ => format!("BEGIN; UPDATE t SET gone = {gone} WHERE id = {id}; UPDATE t SET status = {w} WHERE id = {id}; COMMIT"),
                    };
                    let _ = s.execute_sql(&sql);
                    log.push(sql);
                    if i % 25 == 24 {
                        assert_eq!(wrong(&st, "main"), Vec::<String>::new(), "{}", log.join(";\n"));
                        log.clear();
                    }
                }
            });
        }
    });
}

#[test]
fn entries_are_right_with_other_writers() {
    let st = store();
    run(&mut sess(&st), TABLES);
    parallel(&st, 6, |t, s| {
        for i in 0..60 {
            let id = (i * 7 + t * 13) % 100 + 1;
            let _ = s.execute_sql(&match t {
                0 if i % 6 == 0 => "DROP INDEX IF EXISTS t_late; CREATE INDEX t_late ON t (k) WHERE status = 'open' AND gone IS NULL".into(),
                1 => format!("INSERT INTO t (id, status) VALUES ({id}, 'open') ON CONFLICT (id) DO UPDATE SET status = 'open', gone = NULL"),
                2 => format!("DELETE FROM t WHERE id = {id}"),
                3 => format!("BEGIN ISOLATION LEVEL SERIALIZABLE; UPDATE t SET status = 'done' WHERE id = {id}; UPDATE t SET gone = now() WHERE id = {id}; COMMIT"),
                4 => format!("DELETE FROM p WHERE id = {}; INSERT INTO p VALUES ({})", id % 20, id % 20),
                _ => format!("UPDATE t SET status = 'open', k = k + 1 WHERE id = {id}"),
            });
            let _ = s.execute_sql("ROLLBACK");
        }
    });
    assert_eq!(wrong(&st, "main"), Vec::<String>::new());
}

/// The condition of an index can mean something else with other settings, but not its entries.
#[test]
fn settings_change_no_result() {
    let zones = ["UTC", "Asia/Tokyo", "America/New_York"];
    let (mut made, mut used) = (0, 0);
    for condition in [
        "at > '2025-01-01 12:00'",
        "at > '2025-01-01 12:00'::timestamptz",
        "at > '2025-01-01 12:00'::timestamp",
        "at > '2025-01-02'::date",
        "at::date = '2025-01-01'",
        "at > local",
        "local > '2025-01-01 12:00'",
        "local > '2025-01-01 12:00+00'::timestamptz",
        "day > at",
        "at IS NOT NULL",
        "f::text = '0.3'",
        "extract(hour FROM at) = 12",
        "date_trunc('day', at) = at",
        "at::text LIKE '%12:00%'",
        "txt::timestamptz > '2025-01-01 12:00+00'",
        "at > 'yesterday'",
        "raw::text = E'\\\\x01'",
        "span::text = '1 day'",
        "at BETWEEN '2025-01-01 05:00' AND '2025-01-01 09:00'",
    ] {
        for zone in zones {
            let st = store();
            let mut s = sess(&st);
            let columns = "id INT PRIMARY KEY, at TIMESTAMPTZ, local TIMESTAMP, day DATE, f FLOAT8, txt TEXT, raw BYTEA, span INTERVAL";
            run(&mut s, &format!("CREATE TABLE w ({columns}); CREATE TABLE copy ({columns});
                SET timezone = '{zone}'; SET extra_float_digits = 0; SET intervalstyle = 'iso_8601'"));
            if s.execute_sql(&format!("CREATE INDEX w_i ON w (id) WHERE {condition}"))
                .is_err()
            {
                continue;
            }
            made += 1;
            // With only the rows below, reading the table is cheaper.
            run(
                &mut s,
                "INSERT INTO copy (id) SELECT generate_series(10001, 13000)",
            );
            for (i, zone) in zones.iter().enumerate() {
                run(&mut s, &format!("SET timezone = '{zone}';
                    INSERT INTO copy SELECT {i} * 100 + i, '2025-01-01 00:00+00'::timestamptz + i * interval '1 hour', '2025-01-01'::timestamp + i * interval '61 minutes',
                        '2025-01-01'::date + i / 5, 0.3, '2025-01-01 ' || lpad((i % 24)::text, 2, '0') || ':00', '\\x01', '1 day'
                        FROM generate_series(0, 40) i;
                    INSERT INTO copy (id, at, local, txt) SELECT id + 3000, at, local, txt FROM copy WHERE id BETWEEN {i} * 100 AND {i} * 100 + 40;
                    INSERT INTO w SELECT * FROM copy ON CONFLICT DO NOTHING"));
            }
            for zone in zones {
                run(&mut s, &format!("SET timezone = '{zone}'"));
                let find = |s: &mut kvist_sql::Session, t| {
                    q(
                        s,
                        &format!("SELECT id FROM {t} WHERE {condition} ORDER BY id"),
                    )
                };
                assert_eq!(
                    find(&mut s, "w"),
                    find(&mut s, "copy"),
                    "{condition} in {zone}"
                );
                used += usize::from(
                    q(
                        &mut s,
                        &format!("EXPLAIN SELECT id FROM w WHERE {condition}"),
                    )
                    .contains("w_i"),
                );
            }
        }
    }
    assert!(made > 20 && used > 20, "{made} indexes, {used} plans");
}

#[test]
fn entries_are_right_after_a_copy() {
    let st = store();
    let mut s = sess(&st);
    run(&mut s, TABLES);
    let columns = ["id", "k", "status", "gone"].map(String::from);
    let text = "801\t1\topen\t\\N\n802\t2\tdone\t2025-01-01 00:00+00\n803\t3\t\\N\t\\N\n";
    s.exec_copy_from_text("t", Some(&columns), '\t', text)
        .unwrap();
    assert_eq!(q(&mut s, "SELECT count(*) FROM t WHERE id > 800"), "3");
    assert_eq!(wrong(&st, "main"), Vec::<String>::new());
}
