//! `ORDER BY ... LIMIT` above a join gives the same rows, in the same order, whether it joins all
//! rows of the first table or only the first ones.

mod common;

use std::time::{Duration, Instant};

use common::{code, q, run, sess, store};
use kvist_sql::{Session, Value};

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        ((self.0 >> 11) % n as u64) as usize
    }
    fn pick<'a>(&mut self, from: &[&'a str]) -> &'a str {
        from[self.below(from.len())]
    }
    fn one_in(&mut self, n: usize) -> bool {
        self.below(n) == 0
    }
}

const ORDERS: usize = 500;
const USERS: usize = 60;

fn order(rng: &mut Rng, id: usize) -> String {
    let user = match rng.below(6) {
        0 => "NULL".into(),
        // Some have no user.
        _ => (1 + rng.below(USERS * 5 / 4)).to_string(),
    };
    let parent = match rng.one_in(3) {
        true => (1 + rng.below(ORDERS)).to_string(),
        false => "NULL".into(),
    };
    let org = rng.below(4);
    let day = 1 + rng.below(28);
    let at = match rng.one_in(8) {
        true => "NULL".into(),
        false => format!("'2025-01-{day:02} 00:00:00+00'"),
    };
    let f = rng.pick(&["NULL", "0", "'NaN'", "-1.5", "2", "'Infinity'", "1e-9"]);
    let num = rng.pick(&["NULL", "0", "1.0", "1.00", "-3", "'NaN'", "12.5", "7"]);
    let name = rng.pick(&["NULL", "''", "'a'", "'ab'", "'B'", "'é'", "'a b'"]);
    format!("({id}, {user}, {parent}, {org}, {at}, {f}, {num}, {name})")
}

/// Tables `o`, `u` and `t` with indexes, and copies `o0`, `u0` and `t0` without.
fn setup(s: &mut Session, rng: &mut Rng) {
    for n in ["", "0"] {
        run(
            s,
            &format!(
                "CREATE TABLE u{n} (id INT PRIMARY KEY, name TEXT, n INT);
                 CREATE TABLE o{n} (id INT8 PRIMARY KEY, u_id INT, parent INT8, org INT NOT NULL,
                     at TIMESTAMPTZ, f FLOAT8, num NUMERIC, name TEXT);
                 CREATE TABLE t{n} (o_id INT8, tag INT, PRIMARY KEY (o_id, tag));
                 INSERT INTO u{n} SELECT i, 'user ' || i % 7, i % 5 FROM generate_series(1, {USERS}) i;
                 INSERT INTO t{n} SELECT i % {ORDERS}, i % 7 FROM generate_series(1, {ORDERS}, 2) i;
                 INSERT INTO t{n} SELECT i, 9 FROM generate_series(1, {ORDERS}, 5) i"
            ),
        );
    }
    let rows: Vec<String> = (1..=ORDERS).map(|id| order(rng, id)).collect();
    for n in ["", "0"] {
        run(s, &format!("INSERT INTO o{n} VALUES {}", rows.join(", ")));
    }
    run(
        s,
        "CREATE INDEX ON o (at); CREATE INDEX ON o (org, at DESC); CREATE INDEX ON o (u_id, at);
         CREATE INDEX ON o (num); CREATE INDEX ON o (f); CREATE INDEX ON o (name, at);
         CREATE INDEX ON o (parent, org); CREATE INDEX ON t (tag); CREATE INDEX ON u (n, name)",
    );
}

/// Joins to `o`, and conditions that need them.
const JOINS: &[(&str, &[&str])] = &[
    ("LEFT JOIN u ON u.id = o.u_id", &["u.n = 2", "u.id IS NULL"]),
    ("JOIN u ON u.id = o.u_id", &["u.n = 2", "u.n < o.org"]),
    ("JOIN u ON u.n = o.org", &["u.name > 'user 3'"]),
    ("LEFT JOIN u ON u.n = o.org AND u.id < o.id", &["u.id < 9"]),
    ("JOIN u ON u.id = o.u_id AND u.n < o.org", &["u.n = 1"]),
    ("JOIN u ON u.id = o.u_id + 1", &["u.n = 2", "u.n < o.org"]),
    ("JOIN u ON u.id + 1 = o.u_id AND u.n < o.org", &["u.n = 1"]),
    ("LEFT JOIN u ON u.id = abs(o.u_id - 9)", &["u.n = 2"]),
    ("LEFT JOIN t ON t.o_id = o.id", &["t.tag = 9"]),
    ("JOIN t ON t.o_id = o.id", &["t.tag = 9", "t.tag = 3"]),
    (
        "LEFT JOIN u ON u.id = o.u_id LEFT JOIN t ON t.o_id = o.id",
        &["t.tag = u.n", "u.n = 1"],
    ),
    (
        "JOIN t ON t.o_id = o.id JOIN u ON u.id = o.u_id",
        &["t.tag = u.n", "u.n = 1"],
    ),
    // Several columns, of one key or not.
    ("JOIN t ON t.o_id = o.id AND t.tag = o.org", &["t.tag > 1"]),
    ("JOIN t ON t.o_id = o.id AND t.tag > o.org", &["t.tag = 9"]),
    (
        "LEFT JOIN o p ON p.parent = o.id AND p.org = o.org",
        &["p.at IS NULL", "p.id > o.id"],
    ),
    (
        "JOIN o p ON p.u_id = o.u_id AND p.at = o.at AND p.id <> o.id",
        &["p.org = 1"],
    ),
    ("LEFT JOIN o p ON p.id = o.parent", &["p.org = 1"]),
    ("LEFT JOIN o p ON p.parent = o.id", &["p.at IS NULL"]),
    ("JOIN o p ON p.u_id = o.u_id", &["p.id <> o.id"]),
    (", u", &["u.id = o.u_id", "u.id = o.u_id AND u.n = 3"]),
    (
        ", u",
        &["u.id = o.u_id + 1", "u.id + 1 = o.u_id AND u.n < o.org"],
    ),
    (", t, u", &["u.id = o.u_id AND t.o_id = o.id"]),
    // Several users for each order.
    (", u", &["u.n = o.org + 1", "u.n - 1 = o.org AND u.id < 40"]),
    (", t, u", &["u.id = abs(o.u_id - 9) AND t.o_id = o.id"]),
    (
        "LEFT JOIN LATERAL (SELECT count(*) AS c, json_agg(t.tag) AS tags FROM t WHERE t.o_id = o.id) l ON true",
        &["l.c > 1"],
    ),
    (
        "LEFT JOIN LATERAL (SELECT x.id, x.at FROM o x WHERE x.u_id = o.u_id ORDER BY x.at DESC, x.id LIMIT 2) l ON true",
        &["l.id <> o.id"],
    ),
    (
        "CROSS JOIN LATERAL (SELECT t.tag FROM t WHERE t.o_id = o.id ORDER BY t.tag LIMIT 1) l",
        &["l.tag > 3"],
    ),
    (
        "LEFT JOIN u ON u.id = o.u_id LEFT JOIN LATERAL (SELECT y.name FROM t LEFT JOIN u y ON y.id = t.tag WHERE t.o_id = o.id ORDER BY t.tag LIMIT 1) l ON true",
        &["l.name <> u.name"],
    ),
    ("CROSS JOIN LATERAL unnest(ARRAY[o.org, 7]) x", &["x = 7"]),
    (
        "JOIN (SELECT id, n FROM u WHERE n > 1) s ON s.id = o.u_id",
        &["s.n = 3"],
    ),
    (
        "LEFT JOIN (SELECT u_id, count(*) AS c FROM o GROUP BY u_id) s ON s.u_id = o.u_id",
        &["s.c > 5"],
    ),
    // Without a join, a subquery decides which rows are left.
    ("", SUBQUERIES),
    ("", SUBQUERIES),
    ("", SUBQUERIES),
    ("RIGHT JOIN u ON u.id = o.u_id", &["u.n = 2"]),
    ("FULL JOIN u ON u.id = o.u_id", &["u.n = 2"]),
];

const SUBQUERIES: &[&str] = &[
    "EXISTS (SELECT 1 FROM t WHERE t.o_id = o.id)",
    "EXISTS (SELECT 1 FROM t WHERE t.o_id = o.id AND t.tag = 9)",
    "NOT EXISTS (SELECT 1 FROM t WHERE t.o_id = o.id)",
    "EXISTS (SELECT 1 FROM u WHERE u.id = o.u_id AND u.n = 2)",
    "EXISTS (SELECT 1 FROM o p WHERE p.parent = o.id)",
    "EXISTS (SELECT 1 FROM u WHERE u.n > o.org)",
    "o.u_id IN (SELECT u.id FROM u WHERE u.n < 3)",
    "o.u_id IN (SELECT u.id FROM u WHERE u.id = 7)",
    "o.u_id NOT IN (SELECT u.id FROM u WHERE u.n = 1)",
    "o.org IN (SELECT t.tag FROM t WHERE t.o_id = o.id)",
    "(SELECT count(*) FROM t WHERE t.o_id = o.id) > 1",
];

const CONDITIONS: &[&str] = &[
    "o.org = 2",
    "o.org = 2",
    "o.org IN (1, 3)",
    "o.at > '2025-01-10 00:00:00+00'",
    "o.at <= '2025-01-20 00:00:00+00'",
    "o.at IS NOT NULL",
    "o.num < 5",
    "o.f >= 0",
    "o.name LIKE 'a%'",
    "o.name = 'a'",
    "o.id % 3 = 0",
    "o.u_id = 7",
    "o.id < 0",
    "1 = 1",
    "1 = 0",
    "EXISTS (SELECT 1 FROM t e WHERE e.o_id = o.id)",
    "o.org = (SELECT 2)",
    "o.at >= (SELECT max(p.at) - interval '20 days' FROM o p WHERE p.org = 2)",
    "o.at <= (SELECT p.at FROM o p WHERE p.id = 40)",
];

/// Joins to `o`, conditions and sort keys.
fn random_parts(rng: &mut Rng) -> (&'static str, Vec<&'static str>, String) {
    let (join, conditions) = JOINS[rng.below(JOINS.len())];
    let mut filter = Vec::new();
    if join.is_empty() || join.starts_with(',') || rng.one_in(4) {
        filter.push(rng.pick(conditions));
    }
    while rng.one_in(2) {
        filter.push(rng.pick(CONDITIONS));
    }
    let mut keys = Vec::new();
    loop {
        let columns = ["at", "at", "at", "id", "org", "num", "f", "name", "u_id"];
        let key = match rng.below(8) {
            0 if join.contains("JOIN u ON") || join.ends_with(", u") => "u.name",
            _ => &format!("o.{}", rng.pick(&columns)),
        };
        let nulls = rng.pick(&["", "", "", " NULLS FIRST", " NULLS LAST"]);
        keys.push(format!("{key}{}{nulls}", rng.pick(&["", " DESC"])));
        if !rng.one_in(3) {
            break;
        }
    }
    (join, filter, keys.join(", "))
}

/// The query for the tables with indexes, and for those without.
fn random_query(rng: &mut Rng) -> [String; 2] {
    let (join, filter, keys) = random_parts(rng);
    let filter = match filter.is_empty() {
        true => String::new(),
        false => format!("WHERE {}", filter.join(" AND ")),
    };
    let sql = format!("SELECT * FROM o {join} {filter} ORDER BY {keys}");
    // Names of tables only follow these, and may have an alias.
    let mut plain = String::new();
    let mut words = sql.split(' ').peekable();
    let mut is_table = false;
    while let Some(word) = words.next() {
        let (name, comma) = match word.strip_suffix(',') {
            Some(name) => (name, ","),
            None => (word, ""),
        };
        plain += word;
        if is_table && ["o", "u", "t"].contains(&name) {
            plain.truncate(plain.len() - comma.len());
            plain += "0";
            let next = words.peek().unwrap_or(&"");
            if !comma.is_empty() || !["o", "p", "x", "e", "y"].contains(next) {
                plain += &format!(" {name}");
            }
            plain += comma;
        }
        plain += " ";
        is_table = ["FROM", "JOIN", ","].contains(&word) || is_table && comma == ",";
    }
    [sql, plain]
}

fn lines(s: &mut Session, sql: &str) -> Vec<String> {
    let res = s.execute_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    (res.last().unwrap().rows.iter())
        .map(|r| r.iter().map(Value::to_string).collect::<Vec<_>>().join("|"))
        .collect()
}

/// Joins only the first rows, if it finds enough.
fn stops_early(s: &mut Session, sql: &str) -> bool {
    q(s, &format!("EXPLAIN {sql}")).contains("LIMIT pushdown")
}

/// Compare random pages with the same part of the complete, sorted result. Returns how many of the
/// queries could stop early.
fn compare(s: &mut Session, rng: &mut Rng, queries: usize) -> usize {
    let mut early = 0;
    for _ in 0..queries {
        let [sql, plain] = random_query(rng);
        // With such a limit, all rows are joined.
        let all = lines(s, &format!("{sql} LIMIT 1000000"));
        let mut of_plain = lines(s, &format!("{plain} LIMIT 1000000"));
        let mut found = all.clone();
        // Rows that tie have a fixed order only if some page needs it.
        if !stops_early(s, &format!("{sql} LIMIT 1")) {
            found.sort();
            of_plain.sort();
        }
        assert_eq!(found, of_plain, "{sql}\n{plain}");
        for _ in 0..3 {
            let (limit, offset) = (1 + rng.below(12), [0, rng.below(20)][rng.below(2)]);
            let sql = format!("{sql} LIMIT {limit} OFFSET {offset}");
            early += usize::from(stops_early(s, &sql));
            let from = offset.min(all.len());
            let page = &all[from..all.len().min(from + limit)];
            assert_eq!(lines(s, &sql), page, "{sql}");
        }
    }
    early
}

#[test]
fn pages_are_parts_of_the_whole_result() {
    std::thread::scope(|sc| {
        for seed in 1..=4 {
            sc.spawn(move || {
                let mut rng = Rng(seed * 7_919);
                let st = store();
                let mut s = sess(&st);
                setup(&mut s, &mut rng);
                let mut early = compare(&mut s, &mut rng, 25);
                // The same with changes that are not committed.
                run(&mut s, "BEGIN");
                for _ in 0..60 {
                    let id = 1 + rng.below(ORDERS + 20);
                    let row = order(&mut rng, id);
                    let user = rng.below(USERS);
                    for n in ["", "0"] {
                        run(
                            &mut s,
                            &format!(
                                "DELETE FROM o{n} WHERE id = {id}; INSERT INTO o{n} VALUES {row};
                                 DELETE FROM u{n} WHERE id = {user}"
                            ),
                        );
                    }
                }
                run(&mut s, "SAVEPOINT a; DELETE FROM o; ROLLBACK TO a");
                early += compare(&mut s, &mut rng, 25);
                assert!(early > 40, "only {early} queries stopped early");
            });
        }
    });
}

/// The columns of a view on the joins. Some have the name of another column of `o`.
const VIEW: &str =
    "o.id AS o_id, o.u_id AS o_u_id, o.org AS o_org, o.at AS o_at, o.f AS o_f, o.num AS o_num,
    o.name AS o_name, o.org AS at, o.at AS org, o.id + 1 AS more";

/// Pages of a view with joins inside are parts of the whole result, whose rows come in the same order
/// as those of the joins without a view.
fn compare_views(s: &mut Session, rng: &mut Rng, queries: usize) -> usize {
    let mut early = 0;
    while early < queries * 4 {
        let (join, filter, mut order) = random_parts(rng);
        // Many rows with the same values.
        if rng.one_in(3) {
            order = rng
                .pick(&["o.org", "o.org DESC", "o.name", "o.f DESC"])
                .into();
        }
        if join.is_empty() || order.contains("u.") || filter.iter().any(|c| c.contains("SELECT")) {
            continue;
        }
        let (mut inside, mut outside) = (vec!["1 = 1"], vec!["1 = 1"]);
        for c in &filter {
            match CONDITIONS.contains(c) && rng.one_in(2) {
                true => outside.push(c),
                false => inside.push(c),
            }
        }
        // The first rows are too few, so all are joined.
        if rng.one_in(3) {
            outside.push(rng.pick(&["o.id % 23 = 0", "o.num = 12.5", "o.id > 470"]));
        }
        let of_view = |text: &str| text.replace("o.", "o_");
        let direct = format!(
            "SELECT {VIEW} FROM o {join} WHERE {} AND {} ORDER BY {order}",
            inside.join(" AND "),
            outside.join(" AND ")
        );
        let view = format!("SELECT {VIEW} FROM o {join} WHERE {}", inside.join(" AND "));
        run(
            s,
            &format!("CREATE VIEW v AS {view}; CREATE VIEW w AS SELECT * FROM v WHERE o_id <> 11"),
        );
        let (from, is_all) = match rng.below(5) {
            0 => (format!("({view}) AS v"), true),
            1 => ("(SELECT * FROM v) AS y".into(), true),
            2 => ("w".into(), false),
            3 => (
                "(SELECT more AS m, * FROM w WHERE more > 0) AS z".into(),
                false,
            ),
            _ => ("v".into(), true),
        };
        let columns = "o_id, o_u_id, o_org, o_at, o_f, o_num, o_name, at, org, more";
        let sql = format!(
            "SELECT {columns} FROM {from} WHERE {} ORDER BY {}",
            of_view(&outside.join(" AND ")),
            of_view(&order)
        );
        let all = lines(s, &format!("{sql} LIMIT 1000000"));
        let mut direct = lines(s, &format!("{direct} LIMIT 1000000"));
        if !is_all {
            direct.retain(|row| !row.starts_with("11|") && !row.starts_with("NULL|"));
        }
        let mut found = all.clone();
        // Rows that tie have a fixed order only if some page needs it.
        if !stops_early(s, &format!("{sql} LIMIT 1")) {
            found.sort();
            direct.sort();
        }
        assert_eq!(found, direct, "{view}\n{sql}");
        for _ in 0..3 {
            let offsets = [0, rng.below(20), rng.below(all.len() + 1)];
            let (limit, offset) = (1 + rng.below(12), offsets[rng.below(3)]);
            let sql = format!("{sql} LIMIT {limit} OFFSET {offset}");
            early += usize::from(stops_early(s, &sql));
            let from = offset.min(all.len());
            let page = &all[from..all.len().min(from + limit)];
            assert_eq!(lines(s, &sql), page, "{view}\n{sql}");
        }
        run(s, "DROP VIEW w; DROP VIEW v");
    }
    early
}

#[test]
fn pages_of_a_view_are_parts_of_the_whole_result() {
    std::thread::scope(|sc| {
        for seed in 1..=4 {
            sc.spawn(move || {
                let mut rng = Rng(seed * 104_729);
                let st = store();
                let mut s = sess(&st);
                run(&mut s, "SET statement_timeout = '20s'");
                setup(&mut s, &mut rng);
                compare_views(&mut s, &mut rng, 10);
                run(&mut s, "BEGIN");
                for _ in 0..60 {
                    let id = 1 + rng.below(ORDERS + 20);
                    let row = order(&mut rng, id);
                    run(
                        &mut s,
                        &format!("DELETE FROM o WHERE id = {id}; INSERT INTO o VALUES {row}"),
                    );
                }
                compare_views(&mut s, &mut rng, 10);
            });
        }
    });
}

/// 3,000 orders of 300 users, newest last.
fn feed(s: &mut Session) {
    run(
        s,
        "CREATE TABLE users (id INT PRIMARY KEY, name TEXT);
         CREATE TABLE orders (id INT8 PRIMARY KEY, user_id INT, n INT, at TIMESTAMP NOT NULL);
         CREATE TABLE log (n INT);
         INSERT INTO users SELECT i, 'user ' || i FROM generate_series(0, 299) i;
         INSERT INTO orders SELECT i, i % 300, i % 10, '2025-01-01'::timestamp + i * interval '1 minute'
             FROM generate_series(1, 3000) i;
         CREATE INDEX orders_at ON orders (at); CREATE INDEX orders_n_at ON orders (n, at)",
    );
}

#[test]
fn explain_shows_how_the_first_table_is_read() {
    let mut s = sess(&store());
    feed(&mut s);
    let walk = "IndexRangeScan on orders using orders_at (LIMIT pushdown=20, backward)";
    let scan = "SeqScan on orders (CoW B+Tree cursor scan)";
    for (sql, plan) in [
        (
            "LEFT JOIN users u ON u.id = o.user_id ORDER BY o.at DESC LIMIT 20",
            walk,
        ),
        (
            "JOIN users u ON u.id = o.user_id ORDER BY o.at DESC LIMIT 15 OFFSET 5",
            walk,
        ),
        (
            ", users u WHERE u.id = o.user_id ORDER BY o.at DESC LIMIT 20",
            walk,
        ),
        (
            "LEFT JOIN orders p ON p.id = o.id - 1 ORDER BY o.at DESC LIMIT 20",
            walk,
        ),
        (
            "LEFT JOIN LATERAL (SELECT count(*) FROM users u WHERE u.id = o.user_id) l ON true ORDER BY o.at DESC LIMIT 20",
            walk,
        ),
        (
            "LEFT JOIN users u ON u.id = o.user_id WHERE o.n = 7 ORDER BY o.at DESC LIMIT 20",
            "IndexScan on orders using orders_n_at (LIMIT pushdown=20, backward)",
        ),
        (
            "LEFT JOIN users u ON u.id = o.user_id ORDER BY o.id LIMIT 20",
            "IndexRangeScan on orders using PRIMARY KEY (LIMIT pushdown=20)",
        ),
        (
            "RIGHT JOIN users u ON u.id = o.user_id ORDER BY o.at DESC LIMIT 20",
            "SeqScan on users (CoW B+Tree cursor scan)",
        ),
        (
            "LEFT JOIN users u ON u.id = o.user_id ORDER BY u.name DESC LIMIT 20",
            scan,
        ),
        (
            "LEFT JOIN users u ON u.id = o.user_id ORDER BY o.user_id LIMIT 20",
            scan,
        ),
        (
            "LEFT JOIN users u ON u.id = o.user_id ORDER BY o.at DESC",
            scan,
        ),
        (
            "LEFT JOIN users u ON u.id = o.user_id ORDER BY o.at LIMIT 2000",
            scan,
        ),
        (
            "LEFT JOIN users u ON u.id = o.user_id GROUP BY o.id ORDER BY o.id LIMIT 20",
            scan,
        ),
        // Each time it would read the whole subquery again.
        (
            "JOIN (SELECT id FROM users) u ON u.id = o.user_id ORDER BY o.at LIMIT 20",
            scan,
        ),
    ] {
        let sql = format!("EXPLAIN SELECT o.id FROM orders o {sql}");
        let lines = q(&mut s, &sql);
        assert!(lines.contains(plan), "{sql}: {lines}");
    }
}

#[test]
fn names_in_order_by_mean_the_same_as_ever() {
    let mut s = sess(&store());
    feed(&mut s);
    run(
        &mut s,
        "CREATE SCHEMA x; CREATE TABLE x.orders (id INT8 PRIMARY KEY, at TIMESTAMP, z INT);
         INSERT INTO x.orders SELECT i, '2025-01-01'::timestamp - i * interval '1 minute', i
             FROM generate_series(2801, 3000) i;
         CREATE TABLE notes (id INT8 PRIMARY KEY, body TEXT);
         INSERT INTO notes SELECT i, 'note ' || 5000 - i FROM generate_series(1, 3000) i",
    );
    let users = "LEFT JOIN users u ON u.id = o.user_id";
    for (sql, early) in [
        (
            format!("SELECT o.at AS day, u.name FROM orders o {users} ORDER BY day DESC"),
            true,
        ),
        (
            format!("SELECT o.at, u.name FROM orders o {users} ORDER BY 1 DESC"),
            true,
        ),
        (
            format!("SELECT o.id, -o.id AS at FROM orders o {users} ORDER BY at"),
            false,
        ),
        (
            format!("SELECT u.name AS at, o.id FROM orders o {users} ORDER BY at DESC, 2"),
            false,
        ),
        (
            format!("SELECT * FROM orders o {users} ORDER BY at DESC"),
            true,
        ),
        (
            format!("SELECT o.id FROM orders o {users} ORDER BY o.at + interval '1 day' DESC"),
            false,
        ),
        (
            format!("SELECT o.id FROM orders o {users} ORDER BY -o.id"),
            false,
        ),
        (
            "SELECT * FROM orders JOIN notes USING (id) ORDER BY id DESC".into(),
            true,
        ),
        (
            "SELECT * FROM orders LEFT JOIN notes USING (id) ORDER BY id DESC".into(),
            true,
        ),
        // These two have the same name.
        (
            "SELECT z FROM orders JOIN x.orders ON x.orders.z = 2805 ORDER BY public.orders.at DESC"
                .into(),
            true,
        ),
        (
            "SELECT z FROM orders o JOIN x.orders p ON p.id = o.id ORDER BY o.at DESC".into(),
            true,
        ),
        (
            "SELECT z FROM orders o JOIN x.orders p ON p.id = o.id ORDER BY p.at DESC".into(),
            false,
        ),
    ] {
        let page = format!("{sql} LIMIT 10 OFFSET 3");
        assert_eq!(stops_early(&mut s, &page), early, "{sql}");
        let all = lines(&mut s, &format!("{sql} LIMIT 1000000"));
        assert_eq!(lines(&mut s, &page), all[3..13], "{sql}");
    }
    for sql in [
        "SELECT o.at FROM orders o JOIN notes n ON n.id = o.id ORDER BY id LIMIT 5",
        "SELECT o.at FROM orders o JOIN notes n ON n.id = o.id WHERE id > 5 ORDER BY o.at LIMIT 5",
        "SELECT id FROM orders o JOIN notes n ON n.id = o.id ORDER BY o.at LIMIT 5",
    ] {
        assert_eq!(code(&mut s, sql), "42702", "{sql}");
    }
}

/// A row that a join leaves out does not fail, and one that is not returned does not have to.
#[test]
fn errors_are_those_of_the_whole_join() {
    let mut s = sess(&store());
    feed(&mut s);
    run(
        &mut s,
        "UPDATE orders SET user_id = NULL, n = 0 WHERE id = 2995",
    );
    for (sql, want) in [
        // The row has no user, but its condition is checked before the join.
        (
            "SELECT o.id FROM orders o JOIN users u ON u.id = o.user_id WHERE 10 / (o.id - 2995) < 100 ORDER BY o.at DESC LIMIT 7",
            "22012",
        ),
        (
            "SELECT o.id FROM orders o LEFT JOIN users u ON u.id = o.user_id WHERE 10 / (o.id - 2995) < 100 ORDER BY o.at DESC LIMIT 7",
            "22012",
        ),
        (
            "SELECT 1 / (o.id - 2995) FROM orders o LEFT JOIN users u ON u.id = o.user_id ORDER BY o.at DESC LIMIT 6",
            "22012",
        ),
        (
            "SELECT 1 / (o.id - 2995) FROM orders o LEFT JOIN users u ON u.id = o.user_id ORDER BY o.at DESC LIMIT 5",
            "ok",
        ),
        (
            "SELECT (SELECT 1 / (o.id - 9)) FROM orders o LEFT JOIN users u ON u.id = o.user_id ORDER BY o.at DESC LIMIT 5",
            "ok",
        ),
        (
            "SELECT o.id FROM orders o LEFT JOIN LATERAL (SELECT 1 / (o.id - 9) AS x) l ON true ORDER BY o.at DESC LIMIT 5",
            "ok",
        ),
        (
            "SELECT o.id FROM orders o WHERE EXISTS (SELECT 1 FROM users u WHERE u.id = o.user_id AND 1 / (o.id - 9) = 0) ORDER BY o.at DESC LIMIT 5",
            "ok",
        ),
        (
            "SELECT o.none FROM orders o LEFT JOIN users u ON u.id = o.user_id ORDER BY o.at DESC LIMIT 5",
            "42703",
        ),
    ] {
        assert_eq!(code(&mut s, sql), want, "{sql}");
    }
}

#[test]
fn explain_shows_the_walk_before_a_subquery() {
    let mut s = sess(&store());
    feed(&mut s);
    let walk = "IndexRangeScan on orders using orders_at (LIMIT pushdown=20, backward)";
    let scan = "SeqScan on orders (CoW B+Tree cursor scan)";
    let of_user = "SELECT 1 FROM users u WHERE u.id = o.user_id";
    for (filter, order, plan) in [
        (format!("EXISTS ({of_user})"), "o.at DESC", walk),
        (format!("NOT EXISTS ({of_user})"), "o.at DESC", walk),
        (format!("EXISTS ({of_user})"), "o.user_id", scan),
        (
            format!("EXISTS ({of_user} AND random() >= 0)"),
            "o.at DESC",
            scan,
        ),
        // It may find the keys of the rows.
        ("o.id IN (SELECT id FROM users)".into(), "o.at DESC", scan),
    ] {
        let sql =
            format!("EXPLAIN SELECT o.id FROM orders o WHERE {filter} ORDER BY {order} LIMIT 20");
        let lines = q(&mut s, &sql);
        assert!(lines.contains(plan), "{sql}: {lines}");
    }
}

/// Functions with an effect run as often as before.
#[test]
fn a_function_with_an_effect_runs_once_for_each_row() {
    let mut s = sess(&store());
    feed(&mut s);
    run(&mut s, "CREATE SEQUENCE q");
    let sql = "SELECT o.id, nextval('q') FROM orders o JOIN users u ON u.id = o.user_id
               WHERE u.id = 3 ORDER BY o.at DESC LIMIT 2";
    assert!(!stops_early(&mut s, sql));
    run(&mut s, sql);
    assert_eq!(q(&mut s, "SELECT nextval('q')"), "11");
    // The view is read for every order.
    run(&mut s, "CREATE VIEW v AS SELECT nextval('q') AS n");
    let sql =
        "SELECT o.id, l.n FROM orders o CROSS JOIN LATERAL (SELECT v.n FROM v WHERE o.id > 0) l
               JOIN users u ON u.id = o.user_id WHERE u.id = 3 ORDER BY o.at DESC LIMIT 2";
    assert!(!stops_early(&mut s, sql));
    run(&mut s, sql);
    assert_eq!(q(&mut s, "SELECT nextval('q')"), "3012");
}

#[test]
fn a_change_to_the_first_page_is_a_conflict() {
    let st = store();
    let mut s = sess(&st);
    feed(&mut s);
    let feed =
        "SELECT * FROM orders o LEFT JOIN users u ON u.id = o.user_id ORDER BY o.at DESC LIMIT 20";
    let inner = "SELECT * FROM orders o JOIN users u ON u.id = o.user_id WHERE u.id <> 299 ORDER BY o.at DESC LIMIT 20";
    let exists = "SELECT * FROM orders o WHERE EXISTS (SELECT 1 FROM users u WHERE u.id = o.user_id) ORDER BY o.at DESC LIMIT 20";
    for sql in [feed, inner, exists] {
        for (write, expected) in [
            (
                "INSERT INTO orders VALUES (9999, 1, 1, '2025-12-31')",
                "40001",
            ),
            ("INSERT INTO orders VALUES (9999, 1, 1, '2024-12-31')", "ok"),
            ("UPDATE users SET name = 'x' WHERE id = 290", "40001"),
            ("DELETE FROM orders WHERE id = 2990", "40001"),
            ("DELETE FROM orders WHERE id = 100", "ok"),
        ] {
            run(&mut s, "BEGIN ISOLATION LEVEL SERIALIZABLE");
            run(&mut s, sql);
            run(&mut s, "INSERT INTO log VALUES (1)");
            let mut other = sess(&st);
            run(&mut other, "BEGIN");
            run(&mut other, write);
            run(&mut other, "COMMIT");
            assert_eq!(code(&mut s, "COMMIT"), expected, "{sql}, {write}");
            run(
                &mut other,
                "DELETE FROM orders WHERE id = 9999; UPDATE users SET name = 'user 290' WHERE id = 290;
                 INSERT INTO orders SELECT i, i % 300, i % 10, '2025-01-01'::timestamp + i * interval '1 minute'
                     FROM unnest(ARRAY[100, 2990]) i ON CONFLICT DO NOTHING",
            );
        }
    }
}

#[test]
fn only_the_rows_of_the_page_are_locked() {
    let st = store();
    let mut s = sess(&st);
    feed(&mut s);
    let sql = "SELECT o.id FROM orders o LEFT JOIN users u ON u.id = o.user_id
               ORDER BY o.at DESC LIMIT 2 OFFSET 1 FOR UPDATE OF o";
    run(&mut s, "BEGIN");
    assert_eq!(q(&mut s, sql), "2999;2998");
    let mut other = sess(&st);
    for (id, want) in [(2998, "55P03"), (3000, "55P03"), (2997, "ok")] {
        let sql = format!("SELECT id FROM orders WHERE id = {id} FOR UPDATE NOWAIT");
        assert_eq!(code(&mut other, &sql), want, "{id}");
    }
    run(&mut s, "COMMIT");
}

/// It does not go on with all rows after that.
#[test]
fn a_timeout_ends_the_statement() {
    let mut s = sess(&store());
    feed(&mut s);
    run(&mut s, "SET statement_timeout = '200ms'");
    let sql = "SELECT o.id, l.c FROM orders o LEFT JOIN LATERAL (
                   SELECT count(*) AS c FROM generate_series(1, 5000000) i WHERE i > o.id
               ) l ON true ORDER BY o.at DESC LIMIT 20";
    assert!(stops_early(&mut s, sql));
    let start = Instant::now();
    assert_eq!(code(&mut s, sql), "57014");
    assert!(start.elapsed() < Duration::from_secs(5));
}
