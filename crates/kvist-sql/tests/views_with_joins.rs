//! `ORDER BY .. LIMIT` on a view or subquery with joins only joins the first rows, and never changes
//! a result. `ordered_joins.rs` compares random pages.

mod common;

use common::{code, q, run, sess, store};
use kvist_sql::Session;
use kvist_store::KvistStore;

/// 3,000 orders of 300 users, newest last. The newest ten have no user.
const FEED: &str = "
    CREATE TABLE users (id INT PRIMARY KEY, name TEXT, city INT);
    CREATE TABLE cities (id INT PRIMARY KEY, name TEXT);
    CREATE TABLE orders (id INT8 PRIMARY KEY, user_id INT, n INT, at TIMESTAMP NOT NULL);
    INSERT INTO cities SELECT i, 'city ' || i FROM generate_series(0, 19) i;
    INSERT INTO users SELECT i, 'user ' || i, i % 20 FROM generate_series(0, 299) i;
    INSERT INTO orders SELECT i, CASE WHEN i <= 2990 THEN i % 300 END, i % 10,
        '2025-01-01'::timestamp + i / 2 * interval '1 minute' FROM generate_series(1, 3000) i;
    CREATE INDEX orders_at ON orders (at);
    CREATE VIEW list AS SELECT o.id, o.at, o.n, u.name FROM orders o LEFT JOIN users u ON u.id = o.user_id;
    CREATE VIEW inner_list AS SELECT o.id, o.at, o.n, u.name FROM orders o JOIN users u ON u.id = o.user_id;
    CREATE VIEW three AS SELECT o.id, o.at, o.n, u.name, c.name AS city FROM orders o
        LEFT JOIN users u ON u.id = o.user_id LEFT JOIN cities c ON c.id = u.city;
    CREATE VIEW outer_list AS SELECT id AS key, at AS day, upper(name) AS name FROM list WHERE n < 9";

fn feed(st: &KvistStore) -> Session {
    let mut s = sess(st);
    run(&mut s, FEED);
    s
}

/// Pages looked at by a query.
fn pages(s: &mut Session, st: &KvistStore, sql: &str) -> u64 {
    q(s, sql); // the schema is cached from now on
    let before = st.stats();
    q(s, sql);
    let after = st.stats();
    after.cache_hits + after.cache_misses - before.cache_hits - before.cache_misses
}

/// Does it join only the first rows?
fn stops_early(s: &mut Session, sql: &str) -> bool {
    q(s, &format!("EXPLAIN {sql}")).contains("LIMIT pushdown")
}

#[test]
fn a_page_of_a_view_reads_a_few_pages() {
    let st = store();
    let mut s = feed(&st);
    run(
        &mut s,
        "INSERT INTO orders SELECT i, i % 300, i % 10, '2020-01-01' FROM generate_series(3001, 60000) i",
    );
    for (view, direct) in [
        (
            "SELECT * FROM list ORDER BY at DESC, id LIMIT 20",
            "SELECT o.id, o.at, o.n, u.name FROM orders o LEFT JOIN users u ON u.id = o.user_id
             ORDER BY o.at DESC, o.id LIMIT 20",
        ),
        (
            "SELECT name, id FROM inner_list ORDER BY at DESC, id LIMIT 20",
            "SELECT u.name, o.id FROM orders o JOIN users u ON u.id = o.user_id
             ORDER BY o.at DESC, o.id LIMIT 20",
        ),
        (
            "SELECT * FROM three t WHERE t.n <> 3 ORDER BY t.at DESC, t.id LIMIT 20 OFFSET 5",
            "SELECT o.id, o.at, o.n, u.name, c.name AS city FROM orders o LEFT JOIN users u ON u.id = o.user_id
             LEFT JOIN cities c ON c.id = u.city WHERE o.n <> 3 ORDER BY o.at DESC, o.id LIMIT 20 OFFSET 5",
        ),
        (
            "SELECT * FROM outer_list ORDER BY day DESC, key LIMIT 20",
            "SELECT o.id AS key, o.at AS day, upper(u.name) AS name FROM orders o
             LEFT JOIN users u ON u.id = o.user_id WHERE o.n < 9 ORDER BY o.at DESC, o.id LIMIT 20",
        ),
    ] {
        let all = pages(&mut s, &st, &view.replace("LIMIT 20", "LIMIT 100000"));
        let (of_view, of_direct) = (pages(&mut s, &st, view), pages(&mut s, &st, direct));
        assert!(
            of_view <= of_direct + 100 && of_view * 2 < all,
            "{view}: {of_view} pages, {of_direct} without a view, {all} for all rows"
        );
        let [a, b] = [view, direct].map(|sql| s.execute_sql(sql).unwrap().remove(0));
        assert_eq!(a.columns, b.columns, "{view}");
        assert_eq!(a.rows, b.rows, "{view}");
        assert_eq!(a.rows.len(), 20, "{view}");
        assert!(stops_early(&mut s, view), "{view}");
    }
}

/// Orders at the same minute come in the same order on all pages, also on those that join all rows.
#[test]
fn pages_fit_together() {
    let st = store();
    let mut s = feed(&st);
    run(
        &mut s,
        "CREATE TABLE days (id INT PRIMARY KEY, day INT, user_id INT);
         INSERT INTO days SELECT 2001 - i, i / 200, i % 300 FROM generate_series(1, 2000) i;
         UPDATE days SET user_id = NULL WHERE id = 13;
         CREATE INDEX days_day ON days (day);
         CREATE VIEW days_list AS SELECT d.id, d.day, u.name FROM days d JOIN users u ON u.id = d.user_id;
         CREATE VIEW days_outer AS SELECT id AS i, day AS d, name FROM days_list WHERE id > 3",
    );
    for (sql, rows) in [
        ("SELECT * FROM days_list ORDER BY day DESC", 1999),
        ("SELECT * FROM days_list ORDER BY day", 1999),
        ("SELECT * FROM days_outer ORDER BY d DESC", 1996),
        // A page further back does not find enough and joins all.
        (
            "SELECT * FROM days_list WHERE name < 'user 2' ORDER BY day",
            782,
        ),
        (
            "SELECT * FROM days_list WHERE 10 / id >= 0 ORDER BY day DESC",
            1999,
        ),
        // The day 13 has no user. Further back, the joins fail for it without the view.
        (
            "SELECT * FROM days_list WHERE 10 / (id - 13) < 9 ORDER BY day",
            1998,
        ),
    ] {
        let all = q(&mut s, &format!("{sql} LIMIT 100000"));
        let all: Vec<_> = all.split(';').collect();
        assert_eq!(all.len(), rows, "{sql}");
        let mut early = 0;
        for offset in (0..rows).step_by(rows / 20) {
            for limit in [20, 90] {
                let page = format!("{sql} LIMIT {limit} OFFSET {offset}");
                early += usize::from(stops_early(&mut s, &page));
                let end = rows.min(offset + limit);
                let found = q(&mut s, &page);
                assert_eq!(found, all[offset..end].join(";"), "{page}");
            }
        }
        assert!(
            (1..40).contains(&early),
            "{sql}: {early} pages stopped early"
        );
    }
}

/// Which queries may join the first rows alone. All return the same as when nothing can.
#[test]
fn names_keep_their_meaning() {
    let st = store();
    let mut s = feed(&st);
    run(
        &mut s,
        "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy');
         CREATE TABLE moods (id INT PRIMARY KEY, m mood); CREATE INDEX moods_m ON moods (m);
         INSERT INTO moods SELECT i, (ARRAY['sad', 'ok', 'happy'])[1 + i % 3]::mood FROM generate_series(1, 900) i;
         CREATE VIEW swapped AS SELECT o.id AS n, o.n AS id, o.at, u.id AS user_id, u.city AS at2
             FROM orders o JOIN users u ON u.id = o.user_id;
         CREATE VIEW bare AS SELECT at AS day, name AS at, n FROM orders LEFT JOIN users ON users.id = user_id;
         CREATE VIEW computed AS SELECT o.at, o.id, o.n * 2 AS twice, 7 AS seven, coalesce(u.name, '-') AS name
             FROM orders o LEFT JOIN users u ON u.id = o.user_id;
         CREATE VIEW mood_list AS SELECT m.id, m.m, u.name FROM moods m LEFT JOIN users u ON u.id = m.id;
         CREATE VIEW used AS SELECT o.id, o.at FROM orders o JOIN users u USING (id);
         CREATE VIEW all_users AS SELECT o.id, o.at, u.id AS u FROM orders o RIGHT JOIN users u ON u.id = o.user_id;
         CREATE VIEW both_all AS SELECT o.id, o.at, u.id AS u FROM orders o FULL JOIN users u ON u.id = o.user_id;
         CREATE VIEW once AS SELECT DISTINCT o.n, u.city FROM orders o JOIN users u ON u.id = o.user_id;
         CREATE VIEW counted AS SELECT o.at, count(u.id) AS c FROM orders o LEFT JOIN users u ON u.id = o.user_id GROUP BY o.at;
         CREATE VIEW top AS SELECT o.id, o.at FROM orders o JOIN users u ON u.id = o.user_id ORDER BY o.id LIMIT 50;
         CREATE VIEW ranked AS SELECT o.id, o.at, row_number() OVER (ORDER BY o.id DESC) AS r FROM orders o JOIN users u ON u.id = o.user_id;
         CREATE VIEW sub AS SELECT o.id, o.at, (SELECT count(*) FROM cities) AS c FROM orders o JOIN users u ON u.id = o.user_id;
         CREATE VIEW places AS SELECT o.id, o.at, o.ctid AS place FROM orders o JOIN users u ON u.id = o.user_id;
         CREATE VIEW dice AS SELECT o.id, o.at, random() < 2 AS r FROM orders o JOIN users u ON u.id = o.user_id;
         CREATE VIEW latest AS SELECT u.id, u.name, l.at FROM users u LEFT JOIN LATERAL
             (SELECT o.at FROM orders o WHERE o.user_id = u.id ORDER BY o.at DESC LIMIT 1) l ON true",
    );
    for (sql, early) in [
        ("SELECT * FROM swapped ORDER BY at DESC, n", true),
        ("SELECT n, id FROM swapped ORDER BY n DESC", true),
        // This is the number `n` of the order, which has no index.
        ("SELECT n, id FROM swapped ORDER BY id DESC, n", false),
        (
            "SELECT n AS at FROM swapped ORDER BY swapped.at DESC, swapped.n",
            true,
        ),
        ("SELECT * FROM bare ORDER BY day DESC, n", true),
        ("SELECT * FROM bare ORDER BY at DESC, n, day", false),
        (
            "SELECT day AS n, n AS day FROM bare x ORDER BY x.day DESC, x.n",
            true,
        ),
        (
            "SELECT id, name FROM computed c WHERE twice > 4 ORDER BY at DESC, id",
            true,
        ),
        // It would compute `twice` twice.
        (
            "SELECT * FROM computed c WHERE twice > 4 ORDER BY at DESC, id",
            false,
        ),
        ("SELECT * FROM computed ORDER BY twice, id", false),
        ("SELECT * FROM computed ORDER BY seven, id", false),
        ("SELECT * FROM mood_list ORDER BY id DESC", true),
        // An index has enums in the order of their texts.
        ("SELECT * FROM mood_list ORDER BY m DESC, id", false),
        ("SELECT * FROM used ORDER BY at DESC, id", false),
        ("SELECT * FROM all_users ORDER BY at DESC, id, u", false),
        ("SELECT * FROM both_all ORDER BY at DESC, id, u", false),
        ("SELECT * FROM once ORDER BY n, city", false),
        ("SELECT * FROM counted ORDER BY at DESC", false),
        ("SELECT * FROM ranked ORDER BY at DESC, id", false),
        ("SELECT * FROM sub ORDER BY at DESC, id", false),
        ("SELECT * FROM places ORDER BY at DESC, id", false),
        ("SELECT * FROM dice ORDER BY at DESC, id", false),
        ("SELECT * FROM latest ORDER BY id DESC", true),
        ("SELECT DISTINCT n FROM list ORDER BY n", false),
        ("SELECT n, count(*) FROM list GROUP BY n ORDER BY n", false),
        (
            "SELECT id, row_number() OVER (ORDER BY id) FROM list ORDER BY at DESC, id",
            false,
        ),
        (
            "SELECT id FROM list WHERE n IN (SELECT 3) ORDER BY at DESC, id",
            false,
        ),
        (
            "SELECT a, b FROM (SELECT * FROM list) AS x (a, b) ORDER BY b DESC, a",
            true,
        ),
        // Here `u` and `users` are not the tables in the view.
        ("SELECT (SELECT u.id) AS i FROM (SELECT 5 AS id) u", false),
    ] {
        let page = format!("{sql} LIMIT 7");
        assert_eq!(stops_early(&mut s, &page), early, "{sql}");
        let all = q(&mut s, &format!("SELECT * FROM ({sql} OFFSET 0) x"));
        let want: Vec<_> = all.split(';').take(7).collect();
        assert_eq!(q(&mut s, &page), want.join(";"), "{sql}");
    }
    // The first 50 orders, not the newest ones.
    assert_eq!(
        q(&mut s, "SELECT id FROM top ORDER BY at DESC LIMIT 1"),
        "50"
    );
    assert_eq!(
        q(&mut s, "SELECT m FROM mood_list ORDER BY m DESC LIMIT 1"),
        "happy"
    );
    for sql in [
        // None of these names can be used outside of the view.
        "SELECT o.id FROM list ORDER BY at LIMIT 5",
        "SELECT u.name FROM list ORDER BY at LIMIT 5",
        "SELECT user_id FROM list ORDER BY at LIMIT 5",
        "SELECT id FROM list WHERE city = 3 ORDER BY at LIMIT 5",
        "SELECT id FROM list ORDER BY user_id LIMIT 5",
        "SELECT ctid FROM list ORDER BY at LIMIT 5",
    ] {
        let code = code(&mut s, sql);
        assert!(["42P01", "42703"].contains(&code), "{sql}: {code}");
    }
}

/// An outer query can have the names that tables have in the view.
#[test]
fn names_of_outer_queries_do_not_mean_tables_inside() {
    let st = store();
    let mut s = feed(&st);
    for (sql, want) in [
        (
            "SELECT o.id, l.id, l.x FROM (SELECT 77 AS id, 5 AS user_id) o,
             LATERAL (SELECT id, o.id AS x FROM list ORDER BY at DESC, id LIMIT 2) l",
            "77|3000|77;77|2998|77",
        ),
        (
            "SELECT l.id, l.user_id FROM (SELECT 5 AS user_id) z,
             LATERAL (SELECT id, user_id FROM list ORDER BY at DESC, id LIMIT 1) l",
            "3000|5",
        ),
        (
            "SELECT (SELECT id FROM list WHERE n = u.id ORDER BY at DESC, id LIMIT 1) FROM users u WHERE u.id < 3 ORDER BY u.id",
            "3000;2991;2992",
        ),
        // The view cannot see these.
        (
            "WITH orders AS (SELECT 1 AS id), users AS (SELECT 2 AS id)
             SELECT id, name FROM list ORDER BY at DESC, id LIMIT 1",
            "3000|NULL",
        ),
        // But a subquery can.
        (
            "WITH users AS (SELECT i AS id, 'me' AS name FROM generate_series(1, 400) i)
             SELECT id, name FROM (SELECT o.id, o.at, u.name FROM orders o JOIN users u ON u.id = o.n) x
             ORDER BY at DESC, id DESC LIMIT 1",
            "2999|me",
        ),
        (
            "WITH orders AS (SELECT i AS id, -i AS at FROM generate_series(1, 400) i)
             SELECT id, name FROM (SELECT o.id, o.at, u.name FROM orders o JOIN users u ON u.id = o.id) x
             ORDER BY at DESC, id LIMIT 1",
            "1|user 1",
        ),
    ] {
        assert_eq!(q(&mut s, sql), want, "{sql}");
    }
}

/// A view reads the tables it was made for, whatever `search_path` is now.
#[test]
fn a_view_does_not_follow_the_search_path() {
    let st = store();
    let mut s = feed(&st);
    run(
        &mut s,
        "CREATE SCHEMA other;
         CREATE TABLE other.orders (id INT8 PRIMARY KEY, user_id INT, n INT, at TIMESTAMP NOT NULL);
         CREATE TABLE other.users (id INT PRIMARY KEY, name TEXT, city INT);
         INSERT INTO other.orders SELECT i, 1, 1, '2030-01-01' FROM generate_series(5001, 6000) i;
         INSERT INTO other.users VALUES (1, 'wrong', 1);
         CREATE INDEX other_at ON other.orders (at)",
    );
    let sql = "SELECT id, name FROM public.inner_list ORDER BY at DESC, id LIMIT 3";
    let want = "2990|user 290;2988|user 288;2989|user 289";
    assert_eq!(q(&mut s, sql), want);
    run(&mut s, "SET search_path = other, public");
    assert_eq!(q(&mut s, sql), want);
    assert!(stops_early(&mut s, sql));
    // This one has a table of each schema.
    run(
        &mut s,
        "CREATE VIEW other.mixed AS SELECT o.id, o.at, u.name FROM orders o JOIN public.users u ON u.id = o.user_id;
         CREATE VIEW other.twice AS SELECT public.orders.id, public.orders.at, other.orders.id AS mine
             FROM public.orders JOIN other.orders ON other.orders.id = public.orders.id + 5000",
    );
    for path in ["other, public", "public, other", "public"] {
        run(&mut s, &format!("SET search_path = {path}"));
        for sql in [
            "SELECT * FROM other.mixed ORDER BY at DESC, id LIMIT 3",
            "SELECT * FROM other.twice ORDER BY at DESC, id LIMIT 3",
        ] {
            let all = q(
                &mut s,
                &sql.replace("ORDER", "OFFSET 0) x ORDER")
                    .replace("* FROM", "* FROM (SELECT * FROM"),
            );
            assert_eq!(q(&mut s, sql), all, "{path}: {sql}");
            assert!(!all.contains("wrong") && !all.is_empty(), "{path}: {all}");
        }
    }
}

/// Rows that are not on the page do not fail, and an error on it stays.
#[test]
fn errors_are_those_of_the_whole_view() {
    let st = store();
    let mut s = feed(&st);
    run(
        &mut s,
        "CREATE VIEW ratio AS SELECT o.id, o.at, 10 / (o.n - 1) AS r, u.name FROM orders o LEFT JOIN users u ON u.id = o.user_id",
    );
    let sql = "SELECT id FROM inner_list WHERE 10 / (3000 - id) > 0 ORDER BY at DESC, id LIMIT 2";
    // The order 3000 has no user, so nothing computes this for it.
    assert_eq!(q(&mut s, sql), "2990");
    let fails = "SELECT * FROM ratio ORDER BY at DESC, id LIMIT 20";
    assert_eq!(code(&mut s, fails), "22012");
    let done = "SELECT * FROM ratio WHERE n = 1 ORDER BY at DESC, id LIMIT 20";
    assert_eq!(code(&mut s, done), "42703");
    run(&mut s, "SET statement_timeout = '1ms'");
    let slow = "SELECT count(*) FROM (SELECT id FROM list WHERE name > repeat('x', 3000) ORDER BY at LIMIT 2900) x, orders a, orders b";
    assert_eq!(code(&mut s, slow), "57014");
}

#[test]
fn prepared_statements_and_transactions_follow_changes() {
    let st = store();
    let mut s = feed(&st);
    let page = kvist_sql::parse_one("SELECT * FROM list WHERE n = $1 ORDER BY at DESC, id LIMIT 2")
        .unwrap();
    let ids = |s: &mut Session, change: &str| {
        run(s, change);
        let found = s
            .execute_stmt(&page, &[kvist_sql::Value::Int64(4)])
            .unwrap();
        let first = |r: &Vec<kvist_sql::Value>| r[0].to_string() + "/" + &r[3].to_string();
        found.rows.iter().map(first).collect::<Vec<_>>().join(" ")
    };
    assert_eq!(ids(&mut s, "SELECT 1"), "2994/NULL 2984/user 284");
    assert_eq!(
        ids(&mut s, "UPDATE orders SET user_id = 7 WHERE id = 2994"),
        "2994/user 7 2984/user 284"
    );
    assert_eq!(
        ids(&mut s, "BEGIN; DELETE FROM orders WHERE id = 2994"),
        "2984/user 284 2974/user 274"
    );
    assert_eq!(ids(&mut s, "ROLLBACK"), "2994/user 7 2984/user 284");
    let other = "CREATE OR REPLACE VIEW list AS SELECT o.id, o.at, o.n, c.name FROM orders o JOIN cities c ON c.id = o.user_id";
    assert_eq!(ids(&mut s, other), "2994/city 7 2714/city 14");
    let old = "CREATE OR REPLACE VIEW list AS SELECT o.id, o.at, o.n, u.name FROM orders o LEFT JOIN users u ON u.id = o.user_id";
    assert_eq!(ids(&mut s, old), "2994/user 7 2984/user 284");
    assert_eq!(
        ids(&mut s, "DROP INDEX orders_at"),
        "2994/user 7 2984/user 284"
    );
}

#[test]
fn a_serializable_transaction_sees_changes_to_the_page() {
    let st = store();
    let mut s = feed(&st);
    run(&mut s, "CREATE TABLE log (id INT PRIMARY KEY)");
    let mut other = sess(&st);
    for (i, (write, fails)) in [
        ("UPDATE orders SET n = 5 WHERE id = 100", false),
        ("UPDATE orders SET n = 77 WHERE id = 2985", true),
        ("UPDATE users SET name = 'new' WHERE id = 285", true),
        ("INSERT INTO orders VALUES (9000, 1, 1, '2026-01-01')", true),
    ]
    .into_iter()
    .enumerate()
    {
        run(&mut s, "BEGIN ISOLATION LEVEL SERIALIZABLE");
        q(
            &mut s,
            "SELECT * FROM inner_list ORDER BY at DESC, id LIMIT 20",
        );
        run(&mut other, write);
        run(&mut s, &format!("INSERT INTO log VALUES ({i})"));
        let done = s.execute_sql("COMMIT");
        assert_eq!(done.is_err(), fails, "{write}: {done:?}");
        let _ = s.execute_sql("ROLLBACK");
    }
}

#[test]
fn time_travel_reads_the_old_page() {
    let st = store();
    let mut s = feed(&st);
    let sql = "SELECT id, name FROM list ORDER BY at DESC, id LIMIT 2";
    let old = s.active_commit_id().unwrap();
    run(
        &mut s,
        "UPDATE orders SET at = '2026-01-01', user_id = 3 WHERE id = 5",
    );
    assert_eq!(q(&mut s, sql), "5|user 3;3000|NULL");
    run(&mut s, &format!("SET kvist.as_of_commit = {}", old.0));
    assert_eq!(q(&mut s, sql), "3000|NULL;2998|NULL");
}
