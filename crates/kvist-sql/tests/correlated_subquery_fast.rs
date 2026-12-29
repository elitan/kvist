//! Correctness tests for PR 1 correlated subquery fast paths (no cache):
//! - Correlated `IndexCount` and index-end `min`/`max` (`Ends`) with outer values
//! - `where_done` on exact PK/secondary-index/ordered lookups
//! - Compiled `json_build_object` / `jsonb_build_object` and single-group aggregation
//! - `EXISTS` / `NOT EXISTS` inside `ordered::run` with capped waste
//!
//! Covers NULLs, types, coercions, UTF-8, enum ordering, RLS + `as_of_commit`,
//! same-transaction uncommitted writes, prepared statements, errors, and volatile functions.

mod common;

use common::*;
use kvist_sql::{Session, Value, parse_one};

fn outcome(s: &mut Session, sql: &str) -> String {
    match s.execute_sql(sql) {
        Ok(res) => format!("{:?}", res.last().unwrap().rows),
        Err(e) => format!("{} {e}", e.sqlstate()),
    }
}

#[test]
fn correlated_count_and_ends_nulls_types_and_outer_refs() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE users (id INT PRIMARY KEY, ref_id INT, f FLOAT8, n NUMERIC, tag TEXT, ch CHAR(4));
         INSERT INTO users VALUES
           (1, 1, 1.0, 1.00, 'alpha', 'a'),
           (2, 2, 1.5, 2.50, 'βeta', 'b '),
           (3, 3, -0.0, 0.0, 'empty', 'c'),
           (4, NULL, NULL, NULL, NULL, NULL),
           (5, 999, 999.0, 999, 'missing', 'z');
         CREATE TABLE orders (
           id INT PRIMARY KEY,
           user_id INT,
           created_at INT,
           amount INT,
           f FLOAT8,
           n NUMERIC,
           tag TEXT,
           ch CHAR(4),
           active BOOL
         );
         INSERT INTO orders VALUES
           (10, 1, 100, 50, 1.0, 1.0, 'alpha', 'a   ', true),
           (11, 1, 300, 20, 1.0, 1.00, 'alpha', 'a', false),
           (12, 1, NULL, 90, 1.0, 1.0, 'alpha', 'a', true),
           (20, 2, 200, 10, 1.5, 2.5, 'βeta', 'b', true),
           (21, 2, NULL, NULL, 0.0, 0.0, 'βeta', 'b', true),
           (30, 3, NULL, NULL, 0.0, 0.00, 'empty', 'c', false),
           (40, NULL, 500, 77, NULL, NULL, NULL, NULL, true);
         CREATE INDEX idx_o_user ON orders (user_id);
         CREATE INDEX idx_o_user_created ON orders (user_id, created_at);
         CREATE INDEX idx_o_tag ON orders (tag);
         CREATE INDEX idx_o_ch ON orders (ch);
         CREATE INDEX idx_o_f ON orders (f);
         CREATE INDEX idx_o_n ON orders (n);
         CREATE INDEX idx_o_active_user ON orders (user_id) WHERE active;",
    );

    // Correlated count(*), count(1), count(col), min/max via composite index, NULL outer/inner.
    assert_eq!(
        outcome(
            &mut s,
            "SELECT u.id,
                    (SELECT count(*) FROM orders o WHERE o.user_id = u.ref_id),
                    (SELECT count(1) FROM orders o WHERE o.user_id = u.ref_id),
                    (SELECT count(o.created_at) FROM orders o WHERE o.user_id = u.ref_id),
                    (SELECT min(o.created_at) FROM orders o WHERE o.user_id = u.ref_id),
                    (SELECT max(o.created_at) FROM orders o WHERE o.user_id = u.ref_id),
                    (SELECT count(*) FROM orders o WHERE o.user_id = u.ref_id AND o.active),
                    (SELECT count(DISTINCT o.amount) FROM orders o WHERE o.user_id = u.ref_id)
             FROM users u ORDER BY u.id"
        ),
        format!(
            "{:?}",
            vec![
                vec![
                    Value::Int64(1),
                    Value::Int64(3),
                    Value::Int64(3),
                    Value::Int64(2),
                    Value::Int64(100),
                    Value::Int64(300),
                    Value::Int64(2),
                    Value::Int64(3),
                ],
                vec![
                    Value::Int64(2),
                    Value::Int64(2),
                    Value::Int64(2),
                    Value::Int64(1),
                    Value::Int64(200),
                    Value::Int64(200),
                    Value::Int64(2),
                    Value::Int64(1),
                ],
                vec![
                    Value::Int64(3),
                    Value::Int64(1),
                    Value::Int64(1),
                    Value::Int64(0),
                    Value::Null,
                    Value::Null,
                    Value::Int64(0),
                    Value::Int64(0),
                ],
                vec![
                    Value::Int64(4),
                    Value::Int64(0),
                    Value::Int64(0),
                    Value::Int64(0),
                    Value::Null,
                    Value::Null,
                    Value::Int64(0),
                    Value::Int64(0),
                ],
                vec![
                    Value::Int64(5),
                    Value::Int64(0),
                    Value::Int64(0),
                    Value::Int64(0),
                    Value::Null,
                    Value::Null,
                    Value::Int64(0),
                    Value::Int64(0),
                ],
            ]
        )
    );

    // Outer expression in projection (`u.id + count(*)`), outer arithmetic in WHERE (`u.id - 1`),
    // and HAVING on correlated count.
    assert_eq!(
        outcome(
            &mut s,
            "SELECT u.id,
                    (SELECT u.id * 10 + count(*) FROM orders o WHERE o.user_id = u.id),
                    (SELECT count(*) FROM orders o WHERE o.user_id = u.id - 1),
                    (SELECT count(*) FROM orders o WHERE o.user_id = u.id HAVING count(*) >= 2)
             FROM users u ORDER BY u.id"
        ),
        format!(
            "{:?}",
            vec![
                vec![
                    Value::Int64(1),
                    Value::Int64(13),
                    Value::Int64(0),
                    Value::Int64(3),
                ],
                vec![
                    Value::Int64(2),
                    Value::Int64(22),
                    Value::Int64(3),
                    Value::Int64(2),
                ],
                vec![
                    Value::Int64(3),
                    Value::Int64(31),
                    Value::Int64(2),
                    Value::Null,
                ],
                vec![
                    Value::Int64(4),
                    Value::Int64(40),
                    Value::Int64(1),
                    Value::Null,
                ],
                vec![
                    Value::Int64(5),
                    Value::Int64(50),
                    Value::Int64(0),
                    Value::Null,
                ],
            ]
        )
    );

    // Cross-type coercions, UTF-8 text, CHAR(4), float -0.0/0.0, numeric 1.0/1.00 must match the
    // general path (`AND random() >= 0`) identically.
    let fast_types = outcome(
        &mut s,
        "SELECT u.id,
                (SELECT count(*) FROM orders o WHERE o.user_id = u.f),
                (SELECT count(*) FROM orders o WHERE o.user_id = u.n),
                (SELECT count(*) FROM orders o WHERE o.tag = u.tag),
                (SELECT count(*) FROM orders o WHERE o.ch = u.ch),
                (SELECT count(*) FROM orders o WHERE o.f = u.f),
                (SELECT count(*) FROM orders o WHERE o.n = u.n)
         FROM users u ORDER BY u.id",
    );
    let general_types = outcome(
        &mut s,
        "SELECT u.id,
                (SELECT count(*) FROM orders o WHERE o.user_id = u.f AND random() >= 0),
                (SELECT count(*) FROM orders o WHERE o.user_id = u.n AND random() >= 0),
                (SELECT count(*) FROM orders o WHERE o.tag = u.tag AND random() >= 0),
                (SELECT count(*) FROM orders o WHERE o.ch = u.ch AND random() >= 0),
                (SELECT count(*) FROM orders o WHERE o.f = u.f AND random() >= 0),
                (SELECT count(*) FROM orders o WHERE o.n = u.n AND random() >= 0)
         FROM users u ORDER BY u.id",
    );
    assert_eq!(fast_types, general_types);
    assert_eq!(
        fast_types,
        format!(
            "{:?}",
            vec![
                vec![
                    Value::Int64(1),
                    Value::Int64(3),
                    Value::Int64(3),
                    Value::Int64(3),
                    Value::Int64(2),
                    Value::Int64(3),
                    Value::Int64(3),
                ],
                vec![
                    Value::Int64(2),
                    Value::Int64(0),
                    Value::Int64(0),
                    Value::Int64(2),
                    Value::Int64(0),
                    Value::Int64(1),
                    Value::Int64(1),
                ],
                vec![
                    Value::Int64(3),
                    Value::Int64(0),
                    Value::Int64(0),
                    Value::Int64(1),
                    Value::Int64(1),
                    Value::Int64(2),
                    Value::Int64(2),
                ],
                vec![
                    Value::Int64(4),
                    Value::Int64(0),
                    Value::Int64(0),
                    Value::Int64(0),
                    Value::Int64(0),
                    Value::Int64(0),
                    Value::Int64(0),
                ],
                vec![
                    Value::Int64(5),
                    Value::Int64(0),
                    Value::Int64(0),
                    Value::Int64(0),
                    Value::Int64(0),
                    Value::Int64(0),
                    Value::Int64(0),
                ],
            ]
        )
    );

    // Contradictory equality on indexed column must NOT falsely set where_done.
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM users u WHERE EXISTS (SELECT 1 FROM orders o WHERE o.user_id = u.id AND o.user_id = u.id + 1)"
        ),
        "0"
    );
    assert_eq!(
        outcome(
            &mut s,
            "SELECT u.id, (SELECT max(o.amount) FROM orders o WHERE o.user_id = u.id AND o.user_id = u.id + 1) FROM users u WHERE u.id <= 2 ORDER BY u.id"
        ),
        format!(
            "{:?}",
            vec![
                vec![Value::Int64(1), Value::Null],
                vec![Value::Int64(2), Value::Null],
            ]
        )
    );

    // PK lookup scalar subquery: 1 row, missing row -> NULL, and >1 row -> 21000 error.
    assert_eq!(
        outcome(
            &mut s,
            "SELECT o.id, (SELECT u.tag FROM users u WHERE u.id = o.user_id) FROM orders o WHERE o.id IN (10, 20, 40) ORDER BY o.id"
        ),
        format!(
            "{:?}",
            vec![
                vec![Value::Int64(10), Value::Text("alpha".into())],
                vec![Value::Int64(20), Value::Text("βeta".into())],
                vec![Value::Int64(40), Value::Null],
            ]
        )
    );
    let err = s
        .execute_sql("SELECT u.id, (SELECT o.id FROM orders o WHERE o.user_id = u.id) FROM users u WHERE u.id = 1")
        .unwrap_err();
    assert_eq!(err.sqlstate(), "21000");
}

#[test]
fn enum_order_preserved_in_correlated_min_max_and_exists_ordered() {
    let mut s = sess(&store());
    // Declaration order: 'low' < 'med' < 'high' (opposite of ASCII 'high' < 'low' < 'med').
    run(
        &mut s,
        "CREATE TYPE prio AS ENUM ('low', 'med', 'high');
         CREATE TABLE users (id INT PRIMARY KEY, p prio);
         INSERT INTO users VALUES (1, 'low'), (2, 'med'), (3, 'high'), (4, 'med');
         CREATE TABLE tasks (id INT PRIMARY KEY, user_id INT, p prio);
         INSERT INTO tasks VALUES
           (1, 1, 'low'), (2, 1, 'high'), (3, 1, 'med'),
           (4, 2, 'low'), (5, 2, 'med');
         CREATE INDEX idx_tasks_user_p ON tasks (user_id, p);
         CREATE INDEX idx_users_p ON users (p);",
    );

    assert_eq!(
        outcome(
            &mut s,
            "SELECT u.id,
                    (SELECT min(t.p) FROM tasks t WHERE t.user_id = u.id),
                    (SELECT max(t.p) FROM tasks t WHERE t.user_id = u.id),
                    (SELECT count(*) FROM tasks t WHERE t.user_id = u.id AND t.p > u.p)
             FROM users u ORDER BY u.id"
        ),
        format!(
            "{:?}",
            vec![
                vec![
                    Value::Int64(1),
                    Value::Text("low".into()),
                    Value::Text("high".into()),
                    Value::Int64(2),
                ],
                vec![
                    Value::Int64(2),
                    Value::Text("low".into()),
                    Value::Text("med".into()),
                    Value::Int64(0),
                ],
                vec![Value::Int64(3), Value::Null, Value::Null, Value::Int64(0)],
                vec![Value::Int64(4), Value::Null, Value::Null, Value::Int64(0)],
            ]
        )
    );

    // ORDER BY enum + NOT EXISTS + LIMIT must use enum order, not ASCII index order.
    assert_eq!(
        outcome(
            &mut s,
            "SELECT u.id, u.p FROM users u
             WHERE NOT EXISTS (SELECT 1 FROM tasks t WHERE t.user_id = u.id)
             ORDER BY u.p ASC, u.id ASC LIMIT 2"
        ),
        format!(
            "{:?}",
            vec![
                vec![Value::Int64(4), Value::Text("med".into())],
                vec![Value::Int64(3), Value::Text("high".into())],
            ]
        )
    );
}

#[test]
fn compiled_json_build_object_and_nested_postgrest() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE users (id INT PRIMARY KEY, name TEXT);
         INSERT INTO users VALUES (1, 'u1'), (2, 'u2'), (3, 'empty');
         CREATE TABLE orders (id INT PRIMARY KEY, user_id INT, total INT, flag BOOL, note TEXT);
         INSERT INTO orders VALUES
           (10, 1, 100, true, 'ümlaut'),
           (11, 1, 250, false, NULL),
           (20, 2, 50, true, 'ok');
         CREATE INDEX idx_o_user ON orders (user_id);
         CREATE TABLE items (id INT PRIMARY KEY, order_id INT, qty INT);
         INSERT INTO items VALUES (1, 10, 2), (2, 10, 3), (3, 20, 1);
         CREATE INDEX idx_i_order ON items (order_id);",
    );

    // Compiled json_build_object / jsonb_build_object inside json_agg (single-group, no HashMap).
    let direct = outcome(
        &mut s,
        "SELECT u.id,
                (SELECT json_agg(json_build_object('id', o.id, 'total', o.total, 'flag', o.flag, 'note', o.note))
                 FROM orders o WHERE o.user_id = u.id),
                (SELECT jsonb_agg(jsonb_build_object(o.flag, o.total, o.id, o.note))
                 FROM orders o WHERE o.user_id = u.id)
         FROM users u ORDER BY u.id",
    );
    // Force uncompiled path via volatile no-op in arg to compare byte-for-byte.
    let uncompiled = outcome(
        &mut s,
        "SELECT u.id,
                (SELECT json_agg(CASE WHEN random() >= 0 THEN json_build_object('id', o.id, 'total', o.total, 'flag', o.flag, 'note', o.note) END)
                 FROM orders o WHERE o.user_id = u.id),
                (SELECT jsonb_agg(CASE WHEN random() >= 0 THEN jsonb_build_object(o.flag, o.total, o.id, o.note) END)
                 FROM orders o WHERE o.user_id = u.id)
         FROM users u ORDER BY u.id",
    );
    assert_eq!(direct, uncompiled);

    // Two-level PostgREST nested query with outer-outer reference.
    assert_eq!(
        outcome(
            &mut s,
            "SELECT u.id,
                    (SELECT coalesce(
                        json_agg(json_build_object(
                            'id', o.id,
                            'owner', u.name,
                            'items', (SELECT count(*) FROM items i WHERE i.order_id = o.id)
                        )),
                        '[]'::json
                    ) FROM orders o WHERE o.user_id = u.id)
             FROM users u ORDER BY u.id"
        ),
        outcome(
            &mut s,
            "SELECT u.id,
                    (SELECT coalesce(
                        json_agg(json_build_object(
                            'id', o.id,
                            'owner', u.name,
                            'items', (SELECT count(*) FROM items i WHERE i.order_id = o.id AND random() >= 0)
                        )),
                        '[]'::json
                    ) FROM orders o WHERE o.user_id = u.id AND random() >= 0)
             FROM users u ORDER BY u.id"
        )
    );

    // Error cases: NULL key on non-empty table errors, NULL key on empty table does NOT error,
    // odd argument count errors, non-scalar key errors.
    let err = s
        .execute_sql("SELECT json_agg(json_build_object(NULL, id)) FROM users")
        .unwrap_err();
    assert_eq!(err.sqlstate(), "22023");
    assert!(err.to_string().contains("argument 1: key must not be null"));

    assert_eq!(
        q(
            &mut s,
            "SELECT json_agg(json_build_object(NULL, id)) FROM users WHERE id < 0"
        ),
        "NULL"
    );

    let err = s
        .execute_sql("SELECT json_agg(json_build_object('a', id, 'b')) FROM users")
        .unwrap_err();
    assert_eq!(err.sqlstate(), "22023");

    let err = s
        .execute_sql("SELECT json_agg(json_build_object(ARRAY[1], id)) FROM users")
        .unwrap_err();
    assert_eq!(err.sqlstate(), "22023");
}

#[test]
fn exists_in_ordered_scan_with_limit_ties_zero_match_and_errors() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE users (id INT PRIMARY KEY, grp INT);
         INSERT INTO users SELECT g, g % 5 FROM generate_series(1, 500) g;
         CREATE INDEX idx_u_grp ON users (grp);
         CREATE TABLE orders (id INT PRIMARY KEY, user_id INT);
         INSERT INTO orders SELECT g, g FROM generate_series(1, 500) g WHERE g % 10 <> 0;
         CREATE INDEX idx_o_user ON orders (user_id);",
    );

    // ASC, DESC, ties on non-unique index, and CTE in outer query.
    for sql in [
        "SELECT u.id FROM users u WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.user_id = u.id) ORDER BY u.id ASC LIMIT 10",
        "SELECT u.id FROM users u WHERE NOT EXISTS (SELECT * FROM orders o WHERE o.user_id = u.id) ORDER BY u.id DESC LIMIT 10",
        "SELECT u.id FROM users u WHERE NOT EXISTS (SELECT o.id FROM orders o WHERE o.user_id = u.id) ORDER BY u.grp ASC, u.id ASC LIMIT 10",
        "WITH active AS (SELECT 10 AS min_id)
         SELECT u.id FROM users u WHERE u.id >= (SELECT min_id FROM active) AND NOT EXISTS (SELECT 1 FROM orders o WHERE o.user_id = u.id) ORDER BY u.id LIMIT 5",
    ] {
        // Compare against unsorted + outer sort via subquery to verify exact match.
        let expected = outcome(&mut s, &format!("SELECT * FROM ({sql}) q"));
        let actual = outcome(&mut s, sql);
        assert_eq!(actual, expected, "{sql}");
    }
    assert_eq!(
        outcome(
            &mut s,
            "SELECT u.id FROM users u WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.user_id = u.id) ORDER BY u.id ASC LIMIT 5"
        ),
        format!(
            "{:?}",
            vec![
                vec![Value::Int64(10)],
                vec![Value::Int64(20)],
                vec![Value::Int64(30)],
                vec![Value::Int64(40)],
                vec![Value::Int64(50)],
            ]
        )
    );

    // Zero-match case (hits waste cap and falls back cleanly).
    assert_eq!(
        outcome(
            &mut s,
            "SELECT u.id FROM users u WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.user_id = u.id) AND u.id % 10 <> 0 ORDER BY u.id LIMIT 5"
        ),
        "[]"
    );

    // Fallible projection inside EXISTS must NOT be stripped to SELECT 1.
    let err = s
        .execute_sql(
            "SELECT u.id FROM users u WHERE EXISTS (SELECT 1 / 0 FROM orders o WHERE o.user_id = u.id) ORDER BY u.id LIMIT 1",
        )
        .unwrap_err();
    assert_eq!(err.sqlstate(), "22012");
}

#[test]
fn rls_security_barrier_as_of_commit_and_transactions() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE users (id INT PRIMARY KEY, tenant INT);
         INSERT INTO users VALUES (1, 1), (2, 1), (3, 2);
         CREATE TABLE orders (id INT PRIMARY KEY, user_id INT, tenant INT, created_at INT, secret INT);
         INSERT INTO orders VALUES
           (10, 1, 1, 100, 1),
           (11, 1, 2, 999, 0),
           (12, 2, 1, 200, 2),
           (13, 3, 2, 300, 0);
         CREATE INDEX idx_o_user ON orders (user_id);
         CREATE INDEX idx_o_user_created ON orders (user_id, created_at);
         CREATE INDEX idx_o_tenant_user ON orders (tenant, user_id);",
    );

    // Capture commit before enabling RLS to test `SET kvist.as_of_commit` with today's policies.
    let hist_commit = q(&mut s, "SELECT kvist_current_commit()");

    run(
        &mut s,
        "ALTER TABLE orders ENABLE ROW LEVEL SECURITY;
         ALTER TABLE orders FORCE ROW LEVEL SECURITY;
         CREATE POLICY p_tenant ON orders FOR ALL
           USING (tenant = current_setting('app.tenant_id')::int)
           WITH CHECK (tenant = current_setting('app.tenant_id')::int);
         SET app.tenant_id = '1';",
    );

    // Correlated count(*), max(created_at), NOT EXISTS, and security barrier (1 / secret must NOT
    // run on tenant=2 rows where secret=0!).
    assert_eq!(
        outcome(
            &mut s,
            "SELECT u.id,
                    (SELECT count(*) FROM orders o WHERE o.user_id = u.id),
                    (SELECT max(o.created_at) FROM orders o WHERE o.user_id = u.id),
                    (SELECT count(*) FROM orders o WHERE o.user_id = u.id AND 10 / o.secret > 0)
             FROM users u ORDER BY u.id"
        ),
        format!(
            "{:?}",
            vec![
                vec![
                    Value::Int64(1),
                    Value::Int64(1),
                    Value::Int64(100),
                    Value::Int64(1),
                ],
                vec![
                    Value::Int64(2),
                    Value::Int64(1),
                    Value::Int64(200),
                    Value::Int64(1),
                ],
                vec![
                    Value::Int64(3),
                    Value::Int64(0),
                    Value::Null,
                    Value::Int64(0)
                ],
            ]
        )
    );
    assert_eq!(
        outcome(
            &mut s,
            "SELECT u.id FROM users u WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.user_id = u.id) ORDER BY u.id LIMIT 5"
        ),
        format!("{:?}", vec![vec![Value::Int64(3)]])
    );

    // Time-travel with `SET kvist.as_of_commit`: today's RLS policies still apply!
    run(&mut s, &format!("SET kvist.as_of_commit = {hist_commit}"));
    assert_eq!(
        outcome(
            &mut s,
            "SELECT u.id,
                    (SELECT count(*) FROM orders o WHERE o.user_id = u.id),
                    (SELECT max(o.created_at) FROM orders o WHERE o.user_id = u.id)
             FROM users u ORDER BY u.id"
        ),
        format!(
            "{:?}",
            vec![
                vec![Value::Int64(1), Value::Int64(1), Value::Int64(100)],
                vec![Value::Int64(2), Value::Int64(1), Value::Int64(200)],
                vec![Value::Int64(3), Value::Int64(0), Value::Null],
            ]
        )
    );
    run(&mut s, "RESET kvist.as_of_commit");

    // Same-transaction uncommitted INSERT / DELETE / UPDATE visibility + ROLLBACK.
    run(&mut s, "BEGIN");
    run(
        &mut s,
        "INSERT INTO orders VALUES (14, 1, 1, 500, 5);
         DELETE FROM orders WHERE id = 12;",
    );
    assert_eq!(
        outcome(
            &mut s,
            "SELECT u.id,
                    (SELECT count(*) FROM orders o WHERE o.user_id = u.id),
                    (SELECT max(o.created_at) FROM orders o WHERE o.user_id = u.id)
             FROM users u ORDER BY u.id"
        ),
        format!(
            "{:?}",
            vec![
                vec![Value::Int64(1), Value::Int64(2), Value::Int64(500)],
                vec![Value::Int64(2), Value::Int64(0), Value::Null],
                vec![Value::Int64(3), Value::Int64(0), Value::Null],
            ]
        )
    );
    assert_eq!(
        outcome(
            &mut s,
            "SELECT u.id FROM users u WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.user_id = u.id) ORDER BY u.id LIMIT 5"
        ),
        format!("{:?}", vec![vec![Value::Int64(2)], vec![Value::Int64(3)]])
    );
    run(&mut s, "ROLLBACK");

    // Prepared statements with parameters ($1).
    let stmt = parse_one(
        "SELECT u.id,
                (SELECT count(*) FROM orders o WHERE o.user_id = u.id),
                (SELECT max(o.created_at) FROM orders o WHERE o.user_id = u.id)
         FROM users u WHERE u.id <= $1 ORDER BY u.id",
    )
    .unwrap();
    let res = s.execute_stmt(&stmt, &[Value::Int64(2)]).unwrap();
    assert_eq!(
        res.rows,
        vec![
            vec![Value::Int64(1), Value::Int64(1), Value::Int64(100)],
            vec![Value::Int64(2), Value::Int64(1), Value::Int64(200)],
        ]
    );
}

#[test]
fn track_reads_untyped_params_distinct_on_and_skipped_eval_errors() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE users (id INT PRIMARY KEY, grp INT, tag TEXT);
         INSERT INTO users VALUES (1, 1, 'a'), (2, 1, 'b'), (3, 2, 'c'), (4, 2, 'd');
         CREATE TABLE orders (id INT PRIMARY KEY, user_id INT, created_at INT, note TEXT);
         INSERT INTO orders VALUES
           (10, 1, 100, 'x'), (11, 1, 200, 'y'), (20, 2, 300, 'z');
         CREATE INDEX idx_o_user ON orders (user_id);
         CREATE INDEX idx_o_user_created ON orders (user_id, created_at);",
    );

    // 1. `track_reads` guard: results match with tracking enabled and read sets are recorded.
    run(&mut s, "SET kvist.track_reads = on");
    assert_eq!(
        outcome(
            &mut s,
            "SELECT u.id,
                    (SELECT count(*) FROM orders o WHERE o.user_id = u.id),
                    (SELECT max(o.created_at) FROM orders o WHERE o.user_id = u.id)
             FROM users u ORDER BY u.id"
        ),
        format!(
            "{:?}",
            vec![
                vec![Value::Int64(1), Value::Int64(2), Value::Int64(200)],
                vec![Value::Int64(2), Value::Int64(1), Value::Int64(300)],
                vec![Value::Int64(3), Value::Int64(0), Value::Null],
                vec![Value::Int64(4), Value::Int64(0), Value::Null],
            ]
        )
    );
    assert_eq!(
        outcome(
            &mut s,
            "SELECT u.id FROM users u
             WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.user_id = u.id)
             ORDER BY u.id LIMIT 2"
        ),
        format!("{:?}", vec![vec![Value::Int64(3)], vec![Value::Int64(4)]])
    );
    run(&mut s, "SET kvist.track_reads = off");

    // 2. DISTINCT ON in outer query and inside correlated subqueries.
    assert_eq!(
        outcome(
            &mut s,
            "SELECT DISTINCT ON (u.grp) u.id,
                    (SELECT count(*) FROM orders o WHERE o.user_id = u.id),
                    (SELECT DISTINCT ON (o.user_id) o.created_at FROM orders o WHERE o.user_id = u.id ORDER BY o.user_id, o.created_at DESC)
             FROM users u
             WHERE EXISTS (SELECT DISTINCT ON (o.user_id) o.id FROM orders o WHERE o.user_id = u.id ORDER BY o.user_id, o.id)
             ORDER BY u.grp, u.id LIMIT 2"
        ),
        format!(
            "{:?}",
            vec![vec![Value::Int64(1), Value::Int64(2), Value::Int64(200)]]
        )
    );

    // 3. Untyped params ($1/$2 with None param_types, text/int/NULL/cast error) match general path.
    let fast_sql = "SELECT u.id,
                (SELECT count(*) FROM orders o WHERE o.user_id = u.id AND o.created_at >= $1),
                (SELECT json_agg(json_build_object('k', $2, 'id', o.id)) FROM orders o WHERE o.user_id = u.id)
         FROM users u WHERE u.id = 1";
    let gen_sql = "SELECT u.id,
                (SELECT count(*) FROM orders o WHERE o.user_id = u.id AND o.created_at >= $1 AND random() >= 0),
                (SELECT json_agg(CASE WHEN random() >= 0 THEN json_build_object('k', $2, 'id', o.id) END) FROM orders o WHERE o.user_id = u.id)
         FROM users u WHERE u.id = 1";
    let fast_stmt = parse_one(fast_sql).unwrap();
    let gen_stmt = parse_one(gen_sql).unwrap();
    for params in [
        vec![Value::Int64(150), Value::Text("v".into())],
        vec![Value::Text("150".into()), Value::Text("v".into())],
        vec![Value::Null, Value::Text("v".into())],
        vec![Value::Text("not_a_number".into()), Value::Text("v".into())],
    ] {
        let f = s
            .execute_typed(&fast_stmt, &params, vec![None, None])
            .unwrap();
        let g = s
            .execute_typed(&gen_stmt, &params, vec![None, None])
            .unwrap();
        assert_eq!(f.rows, g.rows, "untyped params mismatch for {params:?}");
    }
    let cast_stmt = parse_one(
        "SELECT u.id, (SELECT count(*) FROM orders o WHERE o.user_id = u.id AND o.created_at >= $1::int) FROM users u WHERE u.id = 1",
    )
    .unwrap();
    let bad = s
        .execute_typed(
            &cast_stmt,
            &[Value::Text("not_a_number".into())],
            vec![None],
        )
        .unwrap_err();
    assert_eq!(bad.sqlstate(), "22P02");

    // 4. Errors PG raises must NOT be hidden by `first_row_of` projection normalization.
    let div_zero = s
        .execute_sql(
            "SELECT u.id FROM users u WHERE EXISTS (SELECT 1 / (o.id - o.id) FROM orders o WHERE o.user_id = u.id) LIMIT 1",
        )
        .unwrap_err();
    assert_eq!(div_zero.sqlstate(), "22012");

    let missing_param_stmt = parse_one(
        "SELECT u.id FROM users u WHERE EXISTS (SELECT $2 FROM orders o WHERE o.user_id = u.id) LIMIT 1",
    )
    .unwrap();
    assert!(
        s.execute_stmt(&missing_param_stmt, &[Value::Int64(1)])
            .is_err()
    );
}

#[test]
fn review_fixes_side_effect_exists_and_composite_json_key() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE big_u (id INT PRIMARY KEY);
         INSERT INTO big_u SELECT g FROM generate_series(1, 500) g;
         CREATE TABLE big_o (id INT PRIMARY KEY, uid INT);
         INSERT INTO big_o SELECT g, g FROM generate_series(1, 500) g;
         CREATE INDEX idx_big_o_uid ON big_o (uid);
         CREATE TYPE pair_t AS (a INT, b INT);
         CREATE TABLE comp_t (id INT PRIMARY KEY, p pair_t);
         INSERT INTO comp_t VALUES (1, ROW(10, 20)::pair_t);",
    );

    // 1. Side-effecting / volatile EXISTS must NOT run twice when ordered::run would give up.
    for sql in [
        "SELECT u.id FROM big_u u
         WHERE NOT EXISTS (
             SELECT 1 FROM big_o o
             WHERE o.uid = u.id AND pg_notify('ch', u.id::text || '-' || random()::text) = ''
         ) ORDER BY u.id LIMIT 1",
        "SELECT u.id FROM big_u u
         WHERE NOT EXISTS (
             SELECT 1 FROM big_o o
             WHERE o.uid = u.id AND pg_notify('ch', u.id::text) = ''
         ) ORDER BY u.id LIMIT 1",
        "SELECT u.id FROM big_u u
         WHERE NOT EXISTS (
             SELECT 1 FROM big_o o
             WHERE o.uid = u.id AND pg_catalog.pg_notify('ch', u.id::text) = ''
         ) ORDER BY u.id LIMIT 1",
        "SELECT u.id FROM big_u u
         WHERE pg_notify('ch', u.id::text) = ''
           AND NOT EXISTS (SELECT 1 FROM big_o o WHERE o.uid = u.id)
         ORDER BY u.id LIMIT 1",
    ] {
        s.take_channel_actions();
        let res = s.execute_sql(sql).unwrap();
        assert!(res[0].rows.is_empty(), "{sql}");
        let sent = s.take_channel_actions().len();
        assert_eq!(
            sent, 500,
            "expected exactly 500 notifications for {sql}, got {sent}"
        );
    }

    // 2. Composite (Value::Row) keys in json_build_object / jsonb_build_object must raise 22023
    // on both the compiled path (json_agg) and the general eval path.
    for sql in [
        "SELECT json_build_object(ROW(1, 2), 1)",
        "SELECT jsonb_build_object(ROW(1, 2), 1)",
        "SELECT json_build_object(p, id) FROM comp_t",
        "SELECT json_agg(json_build_object(p, id)) FROM comp_t",
        "SELECT jsonb_agg(jsonb_build_object(p, id)) FROM comp_t",
    ] {
        let err = s.execute_sql(sql).unwrap_err();
        assert_eq!(err.sqlstate(), "22023", "{sql}: {err}");
    }
    // Empty table with composite key still yields NULL (no premature error at compile time).
    assert_eq!(
        q(
            &mut s,
            "SELECT json_agg(json_build_object(p, id)) FROM comp_t WHERE id < 0"
        ),
        "NULL"
    );
}
