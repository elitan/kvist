//! Integration tests for PostgreSQL 15–18 `MERGE INTO`.

mod common;

use std::sync::mpsc::channel;
use std::time::Duration;

use common::{code, q, rows, run, sess, store};
use kvist_sql::{SqlError, Value, parse_one};
use kvist_store::{KvistStore, RegisterSummary};

#[test]
fn merge_classic_upsert_sources_and_command_tag() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT NOT NULL, balance INT NOT NULL);
         CREATE TABLE incoming (id INT PRIMARY KEY, name TEXT, delta INT);
         INSERT INTO accounts VALUES (1, 'Alice', 100), (2, 'Bob', 200);
         INSERT INTO incoming VALUES (1, 'Alice', 50), (3, 'Cara', 300);",
    );

    // 1. Table source
    let res = s
        .execute_sql(
            "MERGE INTO accounts AS a
             USING incoming AS i
             ON a.id = i.id
             WHEN MATCHED THEN UPDATE SET balance = a.balance + i.delta
             WHEN NOT MATCHED THEN INSERT (id, name, balance) VALUES (i.id, i.name, i.delta);",
        )
        .unwrap();
    assert_eq!(res[0].command_tag, "MERGE 2");
    assert_eq!(res[0].rows_affected, 2);
    assert_eq!(
        rows(&mut s, "SELECT id, name, balance FROM accounts ORDER BY id"),
        "1|Alice|150\n2|Bob|200\n3|Cara|300"
    );

    // 2. Parenthesized subquery source + ONLY keyword
    let res = s
        .execute_sql(
            "MERGE INTO ONLY accounts a
             USING (SELECT 2 AS id, 'Bob V2' AS name, 25 AS delta UNION ALL SELECT 4, 'Dan', 400) s
             ON a.id = s.id
             WHEN MATCHED THEN UPDATE SET name = s.name, balance = a.balance + s.delta
             WHEN NOT MATCHED BY TARGET THEN INSERT VALUES (s.id, s.name, s.delta);",
        )
        .unwrap();
    assert_eq!(res[0].command_tag, "MERGE 2");
    assert_eq!(
        rows(&mut s, "SELECT id, name, balance FROM accounts ORDER BY id"),
        "1|Alice|150\n2|Bob V2|225\n3|Cara|300\n4|Dan|400"
    );

    // 3. VALUES source with column aliases
    let res = s
        .execute_sql(
            "MERGE INTO accounts t
             USING (VALUES (3, 'Cara', -100), (5, 'Eve', 500)) AS v(id, name, delta)
             ON t.id = v.id
             WHEN MATCHED THEN UPDATE SET balance = t.balance + v.delta
             WHEN NOT MATCHED THEN INSERT (id, name, balance) VALUES (id, name, delta);",
        )
        .unwrap();
    assert_eq!(res[0].command_tag, "MERGE 2");
    assert_eq!(
        rows(&mut s, "SELECT id, name, balance FROM accounts ORDER BY id"),
        "1|Alice|150\n2|Bob V2|225\n3|Cara|200\n4|Dan|400\n5|Eve|500"
    );

    // 4. WITH CTE and WITH RECURSIVE CTE
    let res = s
        .execute_sql(
            "WITH RECURSIVE seq(n) AS (
                 SELECT 4
                 UNION ALL
                 SELECT n + 1 FROM seq WHERE n < 6
             )
             MERGE INTO accounts t
             USING seq s
             ON t.id = s.n
             WHEN MATCHED THEN UPDATE SET balance = t.balance + 1
             WHEN NOT MATCHED THEN INSERT (id, name, balance) VALUES (s.n, 'User' || s.n, 600);",
        )
        .unwrap();
    assert_eq!(res[0].command_tag, "MERGE 3");
    assert_eq!(
        rows(&mut s, "SELECT id, name, balance FROM accounts ORDER BY id"),
        "1|Alice|150\n2|Bob V2|225\n3|Cara|200\n4|Dan|401\n5|Eve|501\n6|User6|600"
    );
}

#[test]
fn merge_when_priority_order_do_nothing_and_not_matched_by_source() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE inv (id INT PRIMARY KEY, qty INT NOT NULL, status TEXT NOT NULL);
         INSERT INTO inv VALUES
            (1, 10, 'active'),
            (2, 5, 'active'),
            (3, 2, 'active'),
            (4, 20, 'active'),
            (5, 0, 'legacy');",
    );

    // Strict top-to-bottom first-match evaluation across WHEN MATCHED, WHEN NOT MATCHED,
    // and PG 17 WHEN NOT MATCHED BY SOURCE.
    let res = s
        .execute_sql(
            "MERGE INTO inv t
             USING (VALUES
                (1, -10),   -- qty becomes 0 -> DELETE (1st WHEN MATCHED)
                (2, 0),     -- delta = 0 -> DO NOTHING (2nd WHEN MATCHED; must not hit 3rd!)
                (3, 8),     -- falls through to 3rd WHEN MATCHED -> UPDATE
                (6, 0),     -- delta = 0 -> DO NOTHING (1st WHEN NOT MATCHED)
                (7, 15)     -- falls through to 2nd WHEN NOT MATCHED -> INSERT
             ) AS s(id, delta)
             ON t.id = s.id
             WHEN MATCHED AND t.qty + s.delta <= 0 THEN DELETE
             WHEN MATCHED AND s.delta = 0 THEN DO NOTHING
             WHEN MATCHED THEN UPDATE SET qty = t.qty + s.delta
             WHEN NOT MATCHED AND s.delta <= 0 THEN DO NOTHING
             WHEN NOT MATCHED THEN INSERT (id, qty, status) VALUES (s.id, s.delta, 'new')
             WHEN NOT MATCHED BY SOURCE AND status = 'legacy' THEN DELETE
             WHEN NOT MATCHED BY SOURCE AND qty >= 20 THEN UPDATE SET status = 'stale'
             WHEN NOT MATCHED BY SOURCE THEN DO NOTHING;",
        )
        .unwrap();

    // Affected: id 1 (DELETE), id 3 (UPDATE), id 7 (INSERT), id 4 (UPDATE by source), id 5 (DELETE by source) = 5.
    // id 2 and id 6 hit DO NOTHING and MUST NOT increment command tag!
    assert_eq!(res[0].command_tag, "MERGE 5");
    assert_eq!(res[0].rows_affected, 5);
    assert_eq!(
        rows(&mut s, "SELECT id, qty, status FROM inv ORDER BY id"),
        "2|5|active\n3|10|active\n4|20|stale\n7|15|new"
    );
}

#[test]
fn merge_self_table_and_unmatched_when_does_not_trigger_not_matched() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE users (id INT PRIMARY KEY, name TEXT);
         INSERT INTO users VALUES (1, 'Ada'), (2, 'Linus');",
    );

    // A matched row where no WHEN MATCHED condition is true must NOT fall into WHEN NOT MATCHED BY SOURCE!
    let res = s
        .execute_sql(
            "MERGE INTO users
             USING (VALUES (1)) AS s(id)
             ON users.id = s.id
             WHEN MATCHED AND users.name = 'Nobody' THEN DELETE
             WHEN NOT MATCHED BY SOURCE THEN UPDATE SET name = name || '!';",
        )
        .unwrap();
    assert_eq!(res[0].command_tag, "MERGE 1");
    assert_eq!(
        rows(&mut s, "SELECT id, name FROM users ORDER BY id"),
        "1|Ada\n2|Linus!"
    );

    // Self-merge (the exact example formerly in docs/sql.md Not supported!)
    let res = s
        .execute_sql(
            "MERGE INTO users USING users AS u ON users.id = u.id WHEN MATCHED THEN DELETE;",
        )
        .unwrap();
    assert_eq!(res[0].command_tag, "MERGE 2");
    assert_eq!(q(&mut s, "SELECT COUNT(*) FROM users"), "0");
}

#[test]
fn merge_double_modify_cardinality_violation_21000_rolls_back_atomically() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE items (id INT PRIMARY KEY, val INT NOT NULL);
         INSERT INTO items VALUES (1, 10), (2, 20);",
    );

    // 1. Two source rows UPDATE the same target row (id=2), after id=1 was updated and id=99 inserted.
    // Must fail with SQLSTATE 21000 and roll back ALL writes (id=1 and id=99 too!).
    let err = s
        .execute_sql(
            "MERGE INTO items t
             USING (VALUES (1, 100), (99, 999), (2, 200), (2, 300)) AS s(id, val)
             ON t.id = s.id
             WHEN MATCHED THEN UPDATE SET val = s.val
             WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.val);",
        )
        .unwrap_err();
    assert_eq!(err.sqlstate(), "21000", "expected 21000, got: {err}");
    assert!(
        err.to_string().contains("cannot affect row a second time"),
        "unexpected message: {err}"
    );
    assert_eq!(
        rows(&mut s, "SELECT id, val FROM items ORDER BY id"),
        "1|10\n2|20",
        "entire MERGE must roll back atomically on 21000"
    );

    // 2. First source row UPDATES target row, second DELETES the same target row -> 21000 + rollback.
    let err = s
        .execute_sql(
            "MERGE INTO items t
             USING (VALUES (1, 1), (2, 1), (2, 0)) AS s(id, op)
             ON t.id = s.id
             WHEN MATCHED AND s.op = 1 THEN UPDATE SET val = t.val + 5
             WHEN MATCHED AND s.op = 0 THEN DELETE;",
        )
        .unwrap_err();
    assert_eq!(err.sqlstate(), "21000");
    assert_eq!(
        rows(&mut s, "SELECT id, val FROM items ORDER BY id"),
        "1|10\n2|20"
    );

    // 3. First source row DELETES target row, second DELETES same target row -> 21000 + rollback.
    let err = s
        .execute_sql(
            "MERGE INTO items t
             USING (VALUES (1), (1)) AS s(id)
             ON t.id = s.id
             WHEN MATCHED THEN DELETE;",
        )
        .unwrap_err();
    assert_eq!(err.sqlstate(), "21000");
    assert_eq!(
        rows(&mut s, "SELECT id, val FROM items ORDER BY id"),
        "1|10\n2|20"
    );

    // 4. DO NOTHING does NOT count as modifying a target row!
    // First source row hits DO NOTHING on id=2, second hits UPDATE on id=2, third hits DO NOTHING on id=2 -> OK!
    let res = s
        .execute_sql(
            "MERGE INTO items t
             USING (VALUES (2, 0), (2, 77), (2, 0)) AS s(id, val)
             ON t.id = s.id
             WHEN MATCHED AND s.val = 0 THEN DO NOTHING
             WHEN MATCHED THEN UPDATE SET val = s.val;",
        )
        .unwrap();
    assert_eq!(res[0].command_tag, "MERGE 1");
    assert_eq!(
        rows(&mut s, "SELECT id, val FROM items ORDER BY id"),
        "1|10\n2|77"
    );

    // 5. One source row matching TWO DIFFERENT target rows is completely valid!
    let res = s
        .execute_sql(
            "MERGE INTO items t
             USING (VALUES (100)) AS s(min_val)
             ON t.val < s.min_val
             WHEN MATCHED THEN UPDATE SET val = t.val + 1;",
        )
        .unwrap();
    assert_eq!(res[0].command_tag, "MERGE 2");
    assert_eq!(
        rows(&mut s, "SELECT id, val FROM items ORDER BY id"),
        "1|11\n2|78"
    );
}

#[test]
fn merge_returning_with_merge_action_and_source_target_columns() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE products (
            id INT PRIMARY KEY,
            price INT NOT NULL,
            qty INT NOT NULL,
            total INT GENERATED ALWAYS AS (price * qty) STORED
         );
         INSERT INTO products (id, price, qty) VALUES (1, 10, 2), (2, 20, 3), (3, 30, 4);",
    );

    let res = s
        .execute_sql(
            "MERGE INTO products p
             USING (VALUES
                (1, 15, 2),  -- UPDATE
                (2, 0, 0),   -- DO NOTHING (must not appear in RETURNING!)
                (4, 40, 5)   -- INSERT
             ) AS s(id, price, qty)
             ON p.id = s.id
             WHEN MATCHED AND s.price = 0 THEN DO NOTHING
             WHEN MATCHED THEN UPDATE SET price = s.price, qty = s.qty
             WHEN NOT MATCHED THEN INSERT (id, price, qty) VALUES (s.id, s.price, s.qty)
             WHEN NOT MATCHED BY SOURCE THEN DELETE
             RETURNING merge_action(), lower(merge_action()) AS act_low, p.id, p.total, s.id AS src_id;",
        )
        .unwrap();

    assert_eq!(res[0].command_tag, "MERGE 3");
    assert_eq!(res[0].rows_affected, 3);
    let col_names: Vec<&str> = res[0].columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(
        col_names,
        vec!["merge_action", "act_low", "id", "total", "src_id"]
    );
    let rendered: Vec<String> = res[0]
        .rows
        .iter()
        .map(|r| {
            r.iter()
                .map(|v| {
                    if v.is_null() {
                        "~".into()
                    } else {
                        v.to_pg_text()
                    }
                })
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect();
    assert_eq!(
        rendered,
        vec![
            "UPDATE|update|1|30|1",
            "INSERT|insert|4|200|4",
            "DELETE|delete|3|120|~",
        ]
    );

    // RETURNING * excludes the hidden merge_action placeholder column and returns target + source cols.
    let star = s
        .execute_sql(
            "MERGE INTO products p
             USING (VALUES (4, 50)) AS s(id, price)
             ON p.id = s.id
             WHEN MATCHED THEN UPDATE SET price = s.price
             RETURNING *;",
        )
        .unwrap();
    let star_cols: Vec<&str> = star[0].columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(
        star_cols,
        vec!["id", "price", "qty", "total", "id", "price"]
    );
    assert_eq!(star[0].rows.len(), 1);
    assert_eq!(star[0].rows[0][3], Value::Int64(250));

    // merge_action() outside MERGE RETURNING must error!
    assert_eq!(code(&mut s, "SELECT merge_action()"), "42601");
    assert_eq!(
        code(
            &mut s,
            "MERGE INTO products p USING (VALUES (1)) AS s(id) ON p.id = s.id
             WHEN MATCHED AND merge_action() = 'UPDATE' THEN DO NOTHING"
        ),
        "42601"
    );
}

#[test]
fn merge_constraints_indexes_defaults_fk_and_generated_columns() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE parents (id INT PRIMARY KEY, tag TEXT UNIQUE);
         CREATE TABLE children (
             id INT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
             parent_id INT NOT NULL REFERENCES parents(id) ON DELETE CASCADE,
             code TEXT NOT NULL UNIQUE,
             score INT NOT NULL DEFAULT 10 CHECK (score >= 0),
             doubled INT GENERATED ALWAYS AS (score * 2) STORED
         );
         CREATE INDEX idx_children_code ON children (code);
         INSERT INTO parents VALUES (1, 'p1'), (2, 'p2');
         INSERT INTO children (parent_id, code, score) VALUES (1, 'a', 5);",
    );

    // 1. Default values + identity + generated column + secondary index update
    let res = s
        .execute_sql(
            "MERGE INTO children c
             USING (VALUES (1, 1, 'a2', 20), (NULL::int, 2, 'b', NULL::int)) AS s(id, pid, code, score)
             ON c.id = s.id
             WHEN MATCHED THEN UPDATE SET code = s.code, score = s.score
             WHEN NOT MATCHED THEN INSERT (parent_id, code, score) VALUES (s.pid, s.code, DEFAULT)
             RETURNING merge_action(), c.id, c.code, c.score, c.doubled;",
        )
        .unwrap();
    assert_eq!(res[0].command_tag, "MERGE 2");
    assert_eq!(
        rows(
            &mut s,
            "SELECT id, parent_id, code, score, doubled FROM children ORDER BY id"
        ),
        "1|1|a2|20|40\n2|2|b|10|20"
    );
    // Secondary index sees updated key 'a2' and no longer sees 'a'.
    assert_eq!(q(&mut s, "SELECT id FROM children WHERE code = 'a'"), "");
    assert_eq!(q(&mut s, "SELECT id FROM children WHERE code = 'a2'"), "1");
    assert_eq!(q(&mut s, "SELECT id FROM children WHERE code = 'b'"), "2");

    // 2. CHECK constraint violation rolls back atomically (23514)
    assert_eq!(
        code(
            &mut s,
            "MERGE INTO children c
             USING (VALUES (1, 99), (2, -5)) AS s(id, score)
             ON c.id = s.id
             WHEN MATCHED THEN UPDATE SET score = s.score;"
        ),
        "23514"
    );
    assert_eq!(q(&mut s, "SELECT score FROM children WHERE id = 1"), "20");

    // 3. UNIQUE constraint violation rolls back atomically (23505)
    assert_eq!(
        code(
            &mut s,
            "MERGE INTO children c
             USING (VALUES (1, 'b')) AS s(id, code)
             ON c.id = s.id
             WHEN MATCHED THEN UPDATE SET code = s.code;"
        ),
        "23505"
    );
    assert_eq!(q(&mut s, "SELECT code FROM children WHERE id = 1"), "a2");

    // 4. Two unmatched source rows inserting duplicate PK -> 23505 (newly inserted row not visible to join)
    assert_eq!(
        code(
            &mut s,
            "MERGE INTO parents p
             USING (VALUES (10, 'x'), (10, 'y')) AS s(id, tag)
             ON p.id = s.id
             WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.tag);"
        ),
        "23505"
    );
    assert_eq!(q(&mut s, "SELECT COUNT(*) FROM parents WHERE id = 10"), "0");

    // 5. Outgoing FK violation (23503)
    assert_eq!(
        code(
            &mut s,
            "MERGE INTO children c
             USING (VALUES (999, 'orphan')) AS s(pid, code)
             ON c.code = s.code
             WHEN NOT MATCHED THEN INSERT (parent_id, code) VALUES (s.pid, s.code);"
        ),
        "23503"
    );

    // 6. Incoming FK ON DELETE CASCADE when MERGE deletes parent!
    let res = s
        .execute_sql(
            "MERGE INTO parents p
             USING (VALUES (1)) AS s(id)
             ON p.id = s.id
             WHEN MATCHED THEN DELETE;",
        )
        .unwrap();
    assert_eq!(res[0].command_tag, "MERGE 1");
    assert_eq!(q(&mut s, "SELECT id FROM children ORDER BY id"), "2");

    // 7. Reject writing directly to generated column (428C9)
    assert_eq!(
        code(
            &mut s,
            "MERGE INTO children c
             USING (VALUES (2, 100)) AS s(id, d)
             ON c.id = s.id
             WHEN MATCHED THEN UPDATE SET doubled = s.d;"
        ),
        "428C9"
    );
}

#[test]
fn merge_default_values_and_triggers() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE log (msg TEXT);
         CREATE TABLE t (id SERIAL PRIMARY KEY, label TEXT DEFAULT 'def');
         CREATE FUNCTION audit_before() RETURNS TRIGGER LANGUAGE plpgsql AS $$
         BEGIN
             IF TG_OP = 'INSERT' AND NEW.label = 'skip' THEN
                 RETURN NULL;
             END IF;
             IF TG_OP = 'UPDATE' THEN
                 NEW.label := NEW.label || '_trig';
             END IF;
             RETURN NEW;
         END $$;
         CREATE FUNCTION audit_after() RETURNS TRIGGER LANGUAGE plpgsql AS $$
         BEGIN
             INSERT INTO log VALUES (TG_OP || ':' || COALESCE(NEW.label, OLD.label));
             RETURN NULL;
         END $$;
         CREATE TRIGGER t_before BEFORE INSERT OR UPDATE ON t
             FOR EACH ROW EXECUTE FUNCTION audit_before();
         CREATE TRIGGER t_after AFTER INSERT OR UPDATE OR DELETE ON t
             FOR EACH ROW EXECUTE FUNCTION audit_after();
         INSERT INTO t (label) VALUES ('one');",
    );

    let res = s
        .execute_sql(
            "MERGE INTO t
             USING (VALUES (1, 'upd'), (2, 'skip'), (3, 'keep')) AS s(id, label)
             ON t.id = s.id
             WHEN MATCHED THEN UPDATE SET label = s.label
             WHEN NOT MATCHED AND s.label = 'keep' THEN INSERT DEFAULT VALUES
             WHEN NOT MATCHED THEN INSERT (label) VALUES (s.label)
             RETURNING merge_action(), t.id, t.label;",
        )
        .unwrap();
    // id=2 was skipped by BEFORE trigger (sequence still consumed 2) -> affected = 2 (1 update + 1 insert)
    assert_eq!(res[0].command_tag, "MERGE 2");
    assert_eq!(
        rows(&mut s, "SELECT id, label FROM t ORDER BY id"),
        "1|upd_trig\n3|def"
    );
    assert_eq!(
        rows(&mut s, "SELECT msg FROM log"),
        "INSERT:one\nUPDATE:upd_trig\nINSERT:def"
    );
}

#[test]
fn merge_transactions_savepoints_params_errors_and_plpgsql() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE kv (k INT PRIMARY KEY, v TEXT);
         CREATE VIEW kv_view AS SELECT * FROM kv;
         INSERT INTO kv VALUES (1, 'a');",
    );

    // 1. Transaction + SAVEPOINT + ROLLBACK TO SAVEPOINT + COMMIT
    run(
        &mut s,
        "BEGIN;
         MERGE INTO kv USING (VALUES (2, 'b')) AS s(k, v) ON kv.k = s.k
         WHEN NOT MATCHED THEN INSERT VALUES (s.k, s.v);
         SAVEPOINT sp1;
         MERGE INTO kv USING (VALUES (1, 'changed'), (3, 'c')) AS s(k, v) ON kv.k = s.k
         WHEN MATCHED THEN UPDATE SET v = s.v
         WHEN NOT MATCHED THEN INSERT VALUES (s.k, s.v);
         ROLLBACK TO SAVEPOINT sp1;
         COMMIT;",
    );
    assert_eq!(rows(&mut s, "SELECT k, v FROM kv ORDER BY k"), "1|a\n2|b");

    // 2. Explicit ROLLBACK undoes MERGE
    run(
        &mut s,
        "BEGIN;
         MERGE INTO kv USING (VALUES (1, 'x')) AS s(k, v) ON kv.k = s.k
         WHEN MATCHED THEN DELETE;
         ROLLBACK;",
    );
    assert_eq!(rows(&mut s, "SELECT k, v FROM kv ORDER BY k"), "1|a\n2|b");

    // 3. Parameterized MERGE ($1, $2) + describe()
    let stmt = parse_one(
        "MERGE INTO kv
         USING (VALUES ($1::int, $2::text)) AS s(k, v)
         ON kv.k = s.k
         WHEN MATCHED THEN UPDATE SET v = s.v
         WHEN NOT MATCHED THEN INSERT VALUES (s.k, s.v)
         RETURNING merge_action(), kv.k, kv.v",
    )
    .unwrap();
    let described = s.describe(&stmt, &[]);
    let desc_names: Vec<&str> = described.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(desc_names, vec!["merge_action", "k", "v"]);

    let r = s
        .execute_stmt(&stmt, &[Value::Int64(1), Value::Text("a2".into())])
        .unwrap();
    assert_eq!(r.command_tag, "MERGE 1");
    assert_eq!(
        r.rows,
        vec![vec![
            Value::Text("UPDATE".into()),
            Value::Int64(1),
            Value::Text("a2".into())
        ]]
    );

    // 4. Error codes: view target (42809), duplicate table name (42712), missing table (42P01)
    assert_eq!(
        code(
            &mut s,
            "MERGE INTO kv_view USING kv ON kv_view.k = kv.k WHEN MATCHED THEN DELETE"
        ),
        "42809"
    );
    assert_eq!(
        code(
            &mut s,
            "MERGE INTO kv USING kv ON kv.k = kv.k WHEN MATCHED THEN DELETE"
        ),
        "42712"
    );
    assert_eq!(
        code(
            &mut s,
            "MERGE INTO missing_tbl USING kv ON missing_tbl.k = kv.k WHEN MATCHED THEN DELETE"
        ),
        "42P01"
    );

    // 5. MERGE inside PL/pgSQL DO block with local variable & ROW_COUNT
    run(
        &mut s,
        "DO $$
         DECLARE
             target_k INT := 3;
             n INT;
         BEGIN
             MERGE INTO kv USING (VALUES (target_k, 'from_plpgsql')) AS s(k, v) ON kv.k = s.k
             WHEN NOT MATCHED THEN INSERT VALUES (s.k, s.v);
             GET DIAGNOSTICS n = ROW_COUNT;
             IF n <> 1 THEN
                 RAISE EXCEPTION 'expected 1 row, got %', n;
             END IF;
         END $$;",
    );
    assert_eq!(
        rows(&mut s, "SELECT k, v FROM kv ORDER BY k"),
        "1|a2\n2|b\n3|from_plpgsql"
    );
}

#[test]
fn merge_review_regressions_meddling_action_scope_ctid_and_subquery() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE items (id INT PRIMARY KEY, v INT NOT NULL);
         CREATE INDEX idx_items_v ON items (v);
         INSERT INTO items VALUES (1, 10), (2, 20), (3, 30);",
    );

    // 1. merge_action() outside MERGE RETURNING must error even when 0 rows match / WHERE false
    assert_eq!(code(&mut s, "SELECT merge_action() WHERE false"), "42601");
    assert_eq!(
        code(&mut s, "SELECT merge_action() FROM items WHERE false"),
        "42601"
    );
    assert_eq!(
        code(
            &mut s,
            "UPDATE items SET v = 1 WHERE merge_action() = 'UPDATE' AND false"
        ),
        "42601"
    );
    assert_eq!(
        code(
            &mut s,
            "MERGE INTO items t USING (VALUES (999)) AS s(id) ON t.id = s.id
             WHEN MATCHED AND merge_action() = 'UPDATE' THEN DELETE"
        ),
        "42601"
    );
    assert_eq!(
        code(
            &mut s,
            "MERGE INTO items t USING (VALUES (1)) AS s(id) ON t.id = s.id
             WHEN MATCHED THEN DO NOTHING
             WHEN NOT MATCHED THEN INSERT VALUES (s.id, length(merge_action()))"
        ),
        "42601"
    );

    // 2. Correlated subquery referencing merge_action() inside MERGE RETURNING + t.ctid on PK table
    let res = s
        .execute_sql(
            "MERGE INTO items t
             USING (VALUES (3, 35)) AS s(id, v)
             ON t.id = s.id
             WHEN MATCHED THEN UPDATE SET v = s.v
             RETURNING t.ctid, (SELECT merge_action()) AS sub_act, t.id, t.v;",
        )
        .unwrap();
    assert_eq!(
        res[0].rows,
        vec![vec![
            Value::Text("(0,3)".into()),
            Value::Text("UPDATE".into()),
            Value::Int64(3),
            Value::Int64(35),
        ]]
    );

    // 3. PL/pgSQL variable scoping: local variable matching target-only column in WHEN NOT MATCHED
    run(
        &mut s,
        "CREATE TABLE labeled (id INT PRIMARY KEY, label TEXT NOT NULL);
         INSERT INTO labeled VALUES (1, 'old');
         DO $$
         DECLARE
             label TEXT := 'from_var';
             src_only TEXT := 'src_var';
         BEGIN
             MERGE INTO labeled t
             USING (VALUES (2, 'ignored')) AS s(id, src_only)
             ON t.id = s.id
             WHEN NOT MATCHED THEN INSERT (id, label) VALUES (s.id, label)
             WHEN NOT MATCHED BY SOURCE THEN UPDATE SET label = src_only;
         END $$;",
    );
    assert_eq!(
        rows(&mut s, "SELECT id, label FROM labeled ORDER BY id"),
        "1|src_var\n2|from_var"
    );

    // 4. BEFORE STATEMENT trigger changes are visible to MERGE target scan
    run(
        &mut s,
        "CREATE TABLE bs (id INT PRIMARY KEY, v INT NOT NULL);
         INSERT INTO bs VALUES (1, 10);
         CREATE FUNCTION bs_seed() RETURNS TRIGGER LANGUAGE plpgsql AS $$
         BEGIN
             IF pg_trigger_depth() = 1 THEN
                 UPDATE bs SET v = 99 WHERE id = 1;
             END IF;
             RETURN NULL;
         END $$;
         CREATE TRIGGER bs_before_stmt BEFORE UPDATE ON bs
             FOR EACH STATEMENT EXECUTE FUNCTION bs_seed();",
    );
    run(
        &mut s,
        "MERGE INTO bs USING (VALUES (1, 1)) AS s(id, d) ON bs.id = s.id
         WHEN MATCHED THEN UPDATE SET v = bs.v + s.d;",
    );
    assert_eq!(q(&mut s, "SELECT v FROM bs WHERE id = 1"), "100");

    // 5. BEFORE ROW trigger modifying another target row raises 27000 and leaves index intact
    run(
        &mut s,
        "CREATE FUNCTION meddle() RETURNS TRIGGER LANGUAGE plpgsql AS $$
         BEGIN
             IF NEW.id = 1 THEN
                 UPDATE items SET v = 200 WHERE id = 2;
             END IF;
             RETURN NEW;
         END $$;
         CREATE TRIGGER items_meddle BEFORE UPDATE ON items
             FOR EACH ROW EXECUTE FUNCTION meddle();",
    );
    assert_eq!(
        code(
            &mut s,
            "MERGE INTO items t
             USING (VALUES (1, 11), (2, 22)) AS s(id, v)
             ON t.id = s.id
             WHEN MATCHED THEN UPDATE SET v = s.v;"
        ),
        "27000"
    );
    // Rollback restored both data and secondary index cleanly.
    assert_eq!(
        rows(&mut s, "SELECT id, v FROM items ORDER BY id"),
        "1|10\n2|20\n3|35"
    );
    assert_eq!(q(&mut s, "SELECT id FROM items WHERE v = 200"), "");
    assert_eq!(q(&mut s, "SELECT id FROM items WHERE v = 20"), "2");
}

/// Does a MERGE statement depend on an unrelated new row in `t`, proving it did a full scan?
fn merge_scans_full_table(st: &KvistStore, sql: &str) -> bool {
    let mut s = sess(st);
    run(&mut s, "BEGIN ISOLATION LEVEL SERIALIZABLE");
    run(&mut s, sql);
    let mut other = sess(st);
    run(
        &mut other,
        "INSERT INTO t VALUES (7777, 'k7777', 77, 77, 7777)",
    );
    let res = code(&mut s, "COMMIT");
    run(&mut other, "DELETE FROM t WHERE id = 7777");
    assert!(["ok", "40001"].contains(&res), "{res}: {sql}");
    res != "ok"
}

fn tracked_reads(s: &mut kvist_sql::Session) -> usize {
    let summary = q(s, "SELECT kvist_register_read_set('merge_idx')");
    let summary: RegisterSummary = serde_json::from_str(&summary).unwrap();
    summary.keys + summary.ranges
}

/// Proves indexed target fetch is used for selective MERGE on PK, secondary index, composite key,
/// and empty source, while keeping full scans for WHEN NOT MATCHED BY SOURCE, unindexed columns,
/// and large sources. Fails without the indexed-target-fetch optimization.
#[test]
fn merge_indexed_lookup_avoids_full_table_scan() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, code TEXT, a INT, b INT, v INT);
         CREATE INDEX t_code ON t (code);
         CREATE INDEX t_ab ON t (a, b);
         INSERT INTO t SELECT i, 'k' || i, i / 50, i % 50, i FROM generate_series(1, 2000) i;",
    );

    // 1. Selective PK, secondary index, composite index, and empty source skip full scan.
    for sql in [
        "MERGE INTO t USING (VALUES (1, 10), (2, 20), (3, 30), (9999, 40)) AS s(id, v)
         ON t.id = s.id
         WHEN MATCHED THEN UPDATE SET v = s.v
         WHEN NOT MATCHED THEN INSERT VALUES (s.id, 'new', 0, 0, s.v)",
        "MERGE INTO t USING (VALUES ('k10', 1), ('k20', 2), ('missing', 3)) AS s(code, v)
         ON t.code = s.code
         WHEN MATCHED THEN UPDATE SET v = s.v",
        "MERGE INTO t USING (VALUES (1, 5, 99), (2, 7, 88)) AS s(a, b, v)
         ON t.a = s.a AND t.b = s.b
         WHEN MATCHED THEN UPDATE SET v = s.v",
        "MERGE INTO t USING (SELECT 1 AS id WHERE false) AS s
         ON t.id = s.id
         WHEN MATCHED THEN DELETE",
    ] {
        assert!(
            !merge_scans_full_table(&st, sql),
            "expected indexed lookup, got full scan: {sql}"
        );
    }

    // Read-set tracking confirms PK lookup touches only the looked-up keys, not a full-table range.
    run(&mut s, "BEGIN; SET LOCAL kvist.track_reads = on;");
    run(
        &mut s,
        "MERGE INTO t USING (VALUES (1, 10), (2, 20), (3, 30)) AS s(id, v)
         ON t.id = s.id
         WHEN MATCHED THEN UPDATE SET v = s.v",
    );
    let r = tracked_reads(&mut s);
    run(&mut s, "ROLLBACK;");
    assert!((3..=12).contains(&r), "expected ~3 key reads, got {r}");

    // 2. WHEN NOT MATCHED BY SOURCE, unindexed ON, and large source keep the full scan.
    for sql in [
        "MERGE INTO t USING (VALUES (1, 10)) AS s(id, v)
         ON t.id = s.id
         WHEN MATCHED THEN UPDATE SET v = s.v
         WHEN NOT MATCHED BY SOURCE AND t.id = 2 THEN UPDATE SET v = -1",
        "MERGE INTO t USING (VALUES (10, 1)) AS s(v, nv)
         ON t.v = s.v
         WHEN MATCHED THEN UPDATE SET v = s.nv",
        "MERGE INTO t USING (SELECT i AS id, i AS v FROM generate_series(1, 900) i) AS s
         ON t.id = s.id
         WHEN MATCHED THEN UPDATE SET v = s.v",
    ] {
        assert!(
            merge_scans_full_table(&st, sql),
            "expected full scan: {sql}"
        );
    }
}

/// Compares indexed MERGE against forced-full-scan MERGE (via `COALESCE(on, false)`) across edge
/// cases: 21000 cardinality violations, NULL keys, duplicates, cross-type comparisons, UTF-8 /
/// collations, enums, target-only ON predicates, RETURNING + merge_action(), ctid, triggers,
/// generated/identity columns, FK cascades, intra-tx writes, savepoints, and prepared statements.
#[test]
fn merge_indexed_matches_full_scan_across_edge_cases() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TYPE prio AS ENUM ('urgent', 'high', 'low');
         CREATE TYPE tag_list AS (i INT, vals NUMERIC[]);
         CREATE TABLE parents (id INT PRIMARY KEY, label TEXT);
         CREATE TABLE tgt (
             id INT PRIMARY KEY,
             code VARCHAR(32),
             num NUMERIC,
             flt FLOAT8,
             p prio,
             a INT,
             b INT,
             tl tag_list,
             parent_id INT REFERENCES parents(id) ON DELETE CASCADE,
             val INT NOT NULL DEFAULT 0,
             doubled INT GENERATED ALWAYS AS (val * 2) STORED
         );
         CREATE INDEX tgt_code ON tgt (code);
         CREATE INDEX tgt_num ON tgt (num);
         CREATE INDEX tgt_flt ON tgt (flt);
         CREATE INDEX tgt_p ON tgt (p);
         CREATE INDEX tgt_ab ON tgt (a, b);
         CREATE INDEX tgt_tl ON tgt (tl);
         INSERT INTO parents SELECT i, 'p' || i FROM generate_series(1, 200) i;
         INSERT INTO tgt (id, code, num, flt, p, a, b, tl, parent_id, val)
         SELECT
             i,
             CASE WHEN i = 10 THEN 'åäö' WHEN i = 11 THEN '日本語' WHEN i = 12 THEN NULL ELSE 'c' || (i % 80) END,
             CASE WHEN i = 20 THEN 'NaN'::numeric ELSE (i::numeric + 0.00) END,
             CASE WHEN i = 30 THEN '-0.0'::float8 WHEN i = 31 THEN 'NaN'::float8 ELSE i::float8 END,
             CASE i % 3 WHEN 0 THEN 'urgent'::prio WHEN 1 THEN 'high'::prio ELSE 'low'::prio END,
             i / 20,
             i % 20,
             ROW(i, '{1.00}'::numeric[])::tag_list,
             1 + (i % 200),
             i
         FROM generate_series(1, 200) i;",
    );

    let compare = |s: &mut kvist_sql::Session, on_fast: &str, body: &str| {
        let sql_fast = format!("MERGE INTO tgt t {body}").replace("ON_COND", on_fast);
        let sql_slow = format!("MERGE INTO tgt t {body}")
            .replace("ON_COND", &format!("COALESCE({on_fast}, false)"));

        let run_one = |s: &mut kvist_sql::Session, sql: &str| {
            run(s, "BEGIN");
            // Intra-transaction writes visible to MERGE before it runs.
            run(
                s,
                "UPDATE tgt SET val = 999, code = 'edited' WHERE id = 5;
                 DELETE FROM tgt WHERE id = 6;
                 INSERT INTO tgt (id, code, num, flt, p, a, b, tl, parent_id, val)
                 VALUES (205, 'tx_new', 205.00, 205.0, 'urgent', 10, 5, ROW(205, '{1.00}')::tag_list, 1, 50);",
            );
            let res = s.execute_sql(sql).map(|v| {
                let r = v.last().unwrap();
                (r.command_tag.clone(), format!("{:?}", r.rows))
            });
            let outcome = match res {
                Ok(ok) => Ok(ok),
                Err(e) => Err(e.sqlstate()),
            };
            let state = outcome.is_ok().then(|| {
                rows(
                    s,
                    "SELECT id, code, num, flt, p, a, b, val, doubled FROM tgt ORDER BY id",
                )
            });
            run(s, "ROLLBACK");
            (outcome, state)
        };

        let (fast_res, fast_state) = run_one(s, &sql_fast);
        let (slow_res, slow_state) = run_one(s, &sql_slow);
        assert_eq!(fast_res, slow_res, "outcome mismatch for:\n{sql_fast}");
        assert_eq!(
            fast_state, slow_state,
            "table state mismatch for:\n{sql_fast}"
        );
    };

    // 1. Cross-type int4 vs int8 (including out-of-int4-range key) + NULLs + RETURNING merge_action()
    compare(
        &mut s,
        "t.id = s.id",
        "USING (VALUES (1::bigint, 100), (5::bigint, 200), (6::bigint, 300), (205::bigint, 400),
                       (NULL::bigint, 500), (5000000000::bigint, 600)) AS s(id, nv)
         ON ON_COND
         WHEN MATCHED AND t.val = 999 THEN UPDATE SET val = s.nv
         WHEN MATCHED THEN DELETE
         WHEN NOT MATCHED AND s.id IS NOT NULL AND s.id < 1000 THEN
             INSERT (id, code, num, flt, p, a, b, parent_id, val)
             VALUES (s.id::int, 'ins', s.id, s.id, 'low', 0, 0, 1, s.nv)
         WHEN NOT MATCHED THEN DO NOTHING
         RETURNING merge_action(), t.id, t.val, t.doubled, s.nv",
    );

    // 2. int4 target vs numeric source (1.00 matches 1, 1.5 does not, NaN falls back cleanly)
    compare(
        &mut s,
        "t.id = s.k",
        "USING (VALUES (1.00::numeric, 11), (2.5::numeric, 22), ('NaN'::numeric, 33)) AS s(k, nv)
         ON ON_COND
         WHEN MATCHED THEN UPDATE SET val = s.nv
         RETURNING merge_action(), t.id, t.val",
    );

    // 3. numeric target vs int4 source
    compare(
        &mut s,
        "t.num = s.k",
        "USING (VALUES (3, 333), (20, 444), (NULL::int, 555)) AS s(k, nv)
         ON ON_COND
         WHEN MATCHED THEN UPDATE SET val = s.nv
         RETURNING merge_action(), t.id, t.val",
    );

    // 4. TEXT vs VARCHAR + UTF-8 + COLLATE "C" + non-unique secondary index matching multiple rows
    compare(
        &mut s,
        "t.code COLLATE \"C\" = s.c",
        "USING (VALUES ('åäö'::text, 701), ('日本語'::text, 702), ('edited'::text, 703),
                       ('c1'::text, 704), (NULL::text, 705)) AS s(c, nv)
         ON ON_COND
         WHEN MATCHED THEN UPDATE SET val = s.nv
         RETURNING merge_action(), t.id, t.code, t.val",
    );

    // 5. Target-only extra condition in ON (decides matched vs not matched) + enum ordering!
    // Note: in `prio`, 'urgent' < 'high' < 'low' (NOT alphabetical order!).
    compare(
        &mut s,
        "t.id = s.id AND t.p > 'urgent'::prio",
        "USING (VALUES (1, 10), (2, 20), (3, 30), (4, 40)) AS s(id, nv)
         ON ON_COND
         WHEN MATCHED THEN UPDATE SET val = s.nv
         WHEN NOT MATCHED THEN DO NOTHING
         RETURNING merge_action(), t.id, t.p, t.val",
    );

    // 6. Enum equality in ON (indexed enum column)
    compare(
        &mut s,
        "t.p = s.p AND t.id <= 10",
        "USING (VALUES ('urgent'::prio, 888)) AS s(p, nv)
         ON ON_COND
         WHEN MATCHED THEN UPDATE SET val = s.nv
         RETURNING merge_action(), t.id, t.val",
    );

    // 7. Target row matched twice -> 21000 (PK and secondary index)
    compare(
        &mut s,
        "t.id = s.id",
        "USING (VALUES (1, 10), (2, 20), (2, 30)) AS s(id, nv)
         ON ON_COND
         WHEN MATCHED THEN UPDATE SET val = s.nv",
    );
    compare(
        &mut s,
        "t.code = s.c",
        "USING (VALUES ('c1', 10), ('c1', 20)) AS s(c, nv)
         ON ON_COND
         WHEN MATCHED THEN DELETE",
    );

    // 8. DO NOTHING on first duplicate match + UPDATE on second match succeeds!
    compare(
        &mut s,
        "t.id = s.id",
        "USING (VALUES (2, 0), (2, 777), (2, 0)) AS s(id, nv)
         ON ON_COND
         WHEN MATCHED AND s.nv = 0 THEN DO NOTHING
         WHEN MATCHED THEN UPDATE SET val = s.nv
         RETURNING merge_action(), t.id, t.val",
    );

    // 9. Duplicate non-existent keys -> 23505 on second insert
    compare(
        &mut s,
        "t.id = s.id",
        "USING (VALUES (900, 1), (900, 2)) AS s(id, nv)
         ON ON_COND
         WHEN NOT MATCHED THEN INSERT (id, parent_id, val) VALUES (s.id, 1, s.nv)",
    );

    // 10. All-NULL source keys
    compare(
        &mut s,
        "t.id = s.id",
        "USING (VALUES (NULL::int, 1), (NULL::int, 2)) AS s(id, nv)
         ON ON_COND
         WHEN MATCHED THEN DELETE
         WHEN NOT MATCHED THEN DO NOTHING
         RETURNING merge_action(), s.nv",
    );

    // 11. Float8 -0.0 / 0.0 / NaN and composite with numeric[] (non-single-key fallbacks)
    compare(
        &mut s,
        "t.flt = s.f",
        "USING (VALUES (0.0::float8, 111), ('NaN'::float8, 222), (4.0::float8, 333)) AS s(f, nv)
         ON ON_COND
         WHEN MATCHED THEN UPDATE SET val = s.nv
         RETURNING merge_action(), t.id, t.val",
    );
    compare(
        &mut s,
        "t.tl = s.tl",
        "USING (VALUES (ROW(7, '{1.0}'::numeric[])::tag_list, 444)) AS s(tl, nv)
         ON ON_COND
         WHEN MATCHED THEN UPDATE SET val = s.nv
         RETURNING merge_action(), t.id, t.val",
    );

    // 12. Composite index (a, b) with duplicates and NULLs
    compare(
        &mut s,
        "t.a = s.a AND t.b = s.b",
        "USING (VALUES (1, 2, 501), (NULL::int, 2, 502), (1, NULL::int, 503), (3, 4, 504)) AS s(a, b, nv)
         ON ON_COND
         WHEN MATCHED THEN UPDATE SET val = s.nv
         RETURNING merge_action(), t.id, t.val",
    );

    // 13. Positional ctid on PK table stays exact (falls back to full scan)
    compare(
        &mut s,
        "t.id = s.id",
        "USING (VALUES (50, 999)) AS s(id, nv)
         ON ON_COND
         WHEN MATCHED THEN UPDATE SET val = s.nv
         RETURNING t.ctid, merge_action(), t.id, t.val",
    );

    // 14. Target-only predicate that would error on non-matching row must not fail when skipped
    compare(
        &mut s,
        "t.id = s.id AND 1 / (t.val - 100) <> 999",
        "USING (VALUES (1, 10), (2, 20)) AS s(id, nv)
         ON ON_COND
         WHEN MATCHED THEN UPDATE SET val = s.nv
         RETURNING merge_action(), t.id, t.val",
    );

    // 15. Non-PK (implicit rowid) table with secondary index + ctid
    run(
        &mut s,
        "CREATE TABLE no_pk (k INT, v INT);
         CREATE INDEX no_pk_k ON no_pk (k);
         INSERT INTO no_pk SELECT i, i * 10 FROM generate_series(1, 200) i;",
    );
    let want_ctid = q(&mut s, "SELECT ctid FROM no_pk WHERE k + 0 = 42");
    let got_ctid = q(
        &mut s,
        "MERGE INTO no_pk t USING (VALUES (42, 999)) AS s(k, v) ON t.k = s.k
         WHEN MATCHED THEN UPDATE SET v = s.v RETURNING t.ctid",
    );
    assert_eq!(got_ctid, want_ctid);

    // 16. FK ON DELETE CASCADE on > 64 row parent table via indexed MERGE
    let res = s
        .execute_sql(
            "MERGE INTO parents p USING (VALUES (1), (2)) AS s(id) ON p.id = s.id
             WHEN MATCHED THEN DELETE;",
        )
        .unwrap();
    assert_eq!(res[0].command_tag, "MERGE 2");
    assert_eq!(
        q(&mut s, "SELECT count(*) FROM tgt WHERE parent_id IN (1, 2)"),
        "0"
    );

    // 17. Parameterized / prepared statement executed multiple times
    let stmt = parse_one(
        "MERGE INTO tgt t USING (VALUES ($1::int, $2::int)) AS s(id, nv) ON t.id = s.id
         WHEN MATCHED THEN UPDATE SET val = s.nv
         RETURNING merge_action(), t.id, t.val",
    )
    .unwrap();
    for (id, nv) in [(10, 1001), (11, 1002)] {
        let r = s
            .execute_stmt(&stmt, &[Value::Int64(id), Value::Int64(nv)])
            .unwrap();
        assert_eq!(
            r.rows,
            vec![vec![
                Value::Text("UPDATE".into()),
                Value::Int64(id),
                Value::Int64(nv),
            ]]
        );
    }

    // 18. Savepoint + ROLLBACK TO SAVEPOINT + writable CTE snapshot visibility
    run(
        &mut s,
        "BEGIN;
         SAVEPOINT sp1;
         MERGE INTO tgt t USING (VALUES (15, 7777)) AS s(id, nv) ON t.id = s.id
         WHEN MATCHED THEN UPDATE SET val = s.nv;
         ROLLBACK TO SAVEPOINT sp1;
         COMMIT;",
    );
    assert_eq!(q(&mut s, "SELECT val FROM tgt WHERE id = 15"), "15");

    run(
        &mut s,
        "BEGIN;
         WITH w AS (UPDATE tgt SET val = 5555 WHERE id = 16 RETURNING id)
         MERGE INTO tgt t USING (VALUES (16, 1)) AS s(id, d) ON t.id = s.id
         WHEN MATCHED THEN UPDATE SET val = t.val + s.d;
         ROLLBACK;",
    );
}

/// Triggers (BEFORE STATEMENT, BEFORE ROW meddling -> 27000, AFTER ROW) and RLS (no leak through
/// errors) on > 64 row tables where the indexed MERGE path is eligible.
#[test]
fn merge_indexed_triggers_and_rls_no_leak() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL);
         INSERT INTO t SELECT i, i FROM generate_series(1, 200) i;
         CREATE TABLE audit (msg TEXT);
         CREATE FUNCTION bs_mod() RETURNS TRIGGER LANGUAGE plpgsql AS $$
         BEGIN
             IF pg_trigger_depth() = 1 THEN
                 UPDATE t SET v = v + 1000 WHERE id = 10;
             END IF;
             RETURN NULL;
         END $$;
         CREATE TRIGGER t_bs BEFORE UPDATE ON t
             FOR EACH STATEMENT EXECUTE FUNCTION bs_mod();
         CREATE FUNCTION br_meddle() RETURNS TRIGGER LANGUAGE plpgsql AS $$
         BEGIN
             IF NEW.id = 20 THEN
                 UPDATE t SET v = 9999 WHERE id = 21;
             END IF;
             RETURN NEW;
         END $$;
         CREATE TRIGGER t_br BEFORE UPDATE ON t
             FOR EACH ROW EXECUTE FUNCTION br_meddle();
         CREATE FUNCTION ar_log() RETURNS TRIGGER LANGUAGE plpgsql AS $$
         BEGIN
             INSERT INTO audit VALUES (TG_OP || ':' || NEW.id || ':' || NEW.v);
             RETURN NULL;
         END $$;
         CREATE TRIGGER t_ar AFTER UPDATE ON t
             FOR EACH ROW EXECUTE FUNCTION ar_log();",
    );

    // BEFORE STATEMENT change to id=10 is visible to indexed MERGE target lookup.
    run(
        &mut s,
        "MERGE INTO t USING (VALUES (10, 5)) AS s(id, d) ON t.id = s.id
         WHEN MATCHED THEN UPDATE SET v = t.v + s.d;",
    );
    assert_eq!(q(&mut s, "SELECT v FROM t WHERE id = 10"), "1015");
    assert_eq!(
        q(&mut s, "SELECT msg FROM audit WHERE msg LIKE 'UPDATE:10:%'"),
        "UPDATE:10:1010;UPDATE:10:1015"
    );

    // BEFORE ROW meddling with another matched row raises 27000 and rolls back atomically.
    assert_eq!(
        code(
            &mut s,
            "MERGE INTO t USING (VALUES (20, 1), (21, 1)) AS s(id, d) ON t.id = s.id
             WHEN MATCHED THEN UPDATE SET v = t.v + s.d;"
        ),
        "27000"
    );
    assert_eq!(q(&mut s, "SELECT v FROM t WHERE id = 20"), "20");
    assert_eq!(q(&mut s, "SELECT v FROM t WHERE id = 21"), "21");

    // RLS on > 64 row table: hidden row must NOT leak via error in ON condition!
    run(
        &mut s,
        "CREATE TABLE sec (id INT PRIMARY KEY, owner TEXT NOT NULL, secret INT NOT NULL, v INT NOT NULL);
         INSERT INTO sec SELECT i, CASE WHEN i <= 100 THEN 'tenant_a' ELSE 'tenant_b' END,
             CASE WHEN i = 150 THEN 0 ELSE i END, i
         FROM generate_series(1, 200) i;
         ALTER TABLE sec ENABLE ROW LEVEL SECURITY;
         CREATE POLICY own_rows ON sec FOR ALL TO tenant_a
             USING (owner = current_user) WITH CHECK (owner = current_user);",
    );
    run(&mut s, "BEGIN; SET LOCAL ROLE tenant_a;");
    // Row 150 belongs to tenant_b and has secret = 0; 1 / secret must NOT fire on hidden row!
    let res = s
        .execute_sql(
            "MERGE INTO sec t USING (VALUES (5, 500), (150, 600)) AS s(id, nv)
             ON t.id = s.id AND (1 / t.secret) >= 0
             WHEN MATCHED THEN UPDATE SET v = s.nv
             WHEN NOT MATCHED THEN DO NOTHING
             RETURNING merge_action(), t.id, t.v;",
        )
        .unwrap();
    assert_eq!(res[0].command_tag, "MERGE 1");
    assert_eq!(res[0].rows.len(), 1);
    assert_eq!(res[0].rows[0][1], Value::Int64(5));
    run(&mut s, "ROLLBACK;");
}

/// Concurrent updates under READ COMMITTED (EvalPlanQual re-check), REPEATABLE READ, and
/// SERIALIZABLE (conflict detection on matched, missing, and secondary-index keys).
#[test]
fn merge_indexed_concurrent_read_committed_and_serializable() {
    let make_store = || {
        let st = store();
        run(
            &mut sess(&st),
            "CREATE TABLE t (id INT PRIMARY KEY, code TEXT, v INT NOT NULL);
             CREATE INDEX t_code ON t (code);
             INSERT INTO t SELECT i, 'k' || i, i FROM generate_series(1, 500) i;",
        );
        st
    };

    // 1. READ COMMITTED re-check on PK update: sees concurrent commit and adds delta to new value.
    {
        let st = make_store();
        let mut first = sess(&st);
        run(&mut first, "BEGIN; UPDATE t SET v = 1000 WHERE id = 2;");
        let (tx, started) = channel();
        std::thread::scope(|scope| {
            let st = &st;
            let second = scope.spawn(move || {
                let mut s = sess(st);
                run(&mut s, "SET lock_timeout = '20s'");
                run(&mut s, "BEGIN ISOLATION LEVEL READ COMMITTED");
                tx.send(()).unwrap();
                run(
                    &mut s,
                    "MERGE INTO t USING (VALUES (2, 5)) AS s(id, d) ON t.id = s.id
                     WHEN MATCHED THEN UPDATE SET v = t.v + s.d;",
                );
                run(&mut s, "COMMIT");
            });
            started.recv().unwrap();
            std::thread::sleep(Duration::from_millis(100));
            run(&mut first, "COMMIT");
            second.join().unwrap();
        });
        assert_eq!(q(&mut sess(&st), "SELECT v FROM t WHERE id = 2"), "1005");
    }

    // 2. READ COMMITTED re-check when concurrent tx changes indexed key so row no longer matches.
    {
        let st = make_store();
        let mut first = sess(&st);
        run(
            &mut first,
            "BEGIN; UPDATE t SET code = 'moved' WHERE id = 3;",
        );
        let (tx, started) = channel();
        std::thread::scope(|scope| {
            let st = &st;
            let second = scope.spawn(move || {
                let mut s = sess(st);
                run(&mut s, "SET lock_timeout = '20s'");
                run(&mut s, "BEGIN ISOLATION LEVEL READ COMMITTED");
                tx.send(()).unwrap();
                let res = s
                    .execute_sql(
                        "MERGE INTO t USING (VALUES ('k3', 999)) AS s(code, nv) ON t.code = s.code
                         WHEN MATCHED THEN UPDATE SET v = s.nv
                         WHEN NOT MATCHED THEN INSERT VALUES (900, s.code, s.nv);",
                    )
                    .unwrap();
                run(&mut s, "COMMIT");
                res[0].rows_affected
            });
            started.recv().unwrap();
            std::thread::sleep(Duration::from_millis(100));
            run(&mut first, "COMMIT");
            assert_eq!(second.join().unwrap(), 1);
        });
        assert_eq!(q(&mut sess(&st), "SELECT v FROM t WHERE id = 3"), "3");
        assert_eq!(q(&mut sess(&st), "SELECT v FROM t WHERE id = 900"), "999");
    }

    // 3. REPEATABLE READ fails with 40001 on concurrent update to matched row.
    {
        let st = make_store();
        let mut first = sess(&st);
        run(&mut first, "BEGIN; UPDATE t SET v = 1000 WHERE id = 2;");
        let (tx, started) = channel();
        std::thread::scope(|scope| {
            let st = &st;
            let second = scope.spawn(move || {
                let mut s = sess(st);
                run(&mut s, "SET lock_timeout = '20s'");
                run(
                    &mut s,
                    "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT 1 FROM t WHERE id = 1;",
                );
                tx.send(()).unwrap();
                let res = s.execute_sql(
                    "MERGE INTO t USING (VALUES (2, 5)) AS s(id, d) ON t.id = s.id
                     WHEN MATCHED THEN UPDATE SET v = t.v + s.d;",
                );
                match res {
                    Ok(_) => code(&mut s, "COMMIT"),
                    Err(e) => e.sqlstate(),
                }
            });
            started.recv().unwrap();
            std::thread::sleep(Duration::from_millis(100));
            run(&mut first, "COMMIT");
            assert_eq!(second.join().unwrap(), "40001");
        });
    }

    // 4. SERIALIZABLE conflict detection: must conflict on matched PK, missing PK, and secondary
    //    index keys, while allowing concurrent changes to unrelated rows.
    for (sql, other, want) in [
        // Matched PK modified concurrently -> 40001
        (
            "MERGE INTO t USING (VALUES (2, 5)) AS s(id, d) ON t.id = s.id
             WHEN MATCHED THEN DO NOTHING",
            "UPDATE t SET v = 99 WHERE id = 2",
            "40001",
        ),
        // Missing PK inserted concurrently -> 40001
        (
            "MERGE INTO t USING (VALUES (777, 5)) AS s(id, d) ON t.id = s.id
             WHEN MATCHED THEN UPDATE SET v = s.d
             WHEN NOT MATCHED THEN DO NOTHING",
            "INSERT INTO t VALUES (777, 'k777', 1)",
            "40001",
        ),
        // Secondary index key inserted concurrently -> 40001
        (
            "MERGE INTO t USING (VALUES ('k888', 5)) AS s(code, d) ON t.code = s.code
             WHEN MATCHED THEN UPDATE SET v = s.d
             WHEN NOT MATCHED THEN DO NOTHING",
            "INSERT INTO t VALUES (888, 'k888', 1)",
            "40001",
        ),
        // Unrelated row updated concurrently -> ok (indexed lookup did not scan whole table)
        (
            "MERGE INTO t USING (VALUES (2, 5)) AS s(id, d) ON t.id = s.id
             WHEN MATCHED THEN UPDATE SET v = s.d",
            "UPDATE t SET v = 99 WHERE id = 400",
            "ok",
        ),
    ] {
        let st = make_store();
        let mut s = sess(&st);
        run(&mut s, "BEGIN ISOLATION LEVEL SERIALIZABLE");
        run(&mut s, sql);
        run(&mut sess(&st), other);
        // Ensure txn has a write so SSI commit check runs even when MERGE did DO NOTHING.
        run(&mut s, "UPDATE t SET v = v WHERE id = 1");
        assert_eq!(code(&mut s, "COMMIT"), want, "{sql} vs {other}");
    }
}

/// Injects `StoreError::NeedsOffload` at every read step during indexed MERGE (PK and secondary
/// index) to verify `NeedsOffload` propagates unchanged and is never swallowed.
#[test]
fn merge_indexed_needs_offload_propagates_unchanged() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, code TEXT, v INT);
         CREATE INDEX t_code ON t (code);
         INSERT INTO t SELECT i, 'k' || i, i FROM generate_series(1, 300) i;",
    );

    for sql in [
        "MERGE INTO t USING (VALUES (5, 100), (6, 200)) AS s(id, nv) ON t.id = s.id
         WHEN MATCHED THEN UPDATE SET v = s.nv",
        "MERGE INTO t USING (VALUES ('k5', 100), ('k6', 200)) AS s(code, nv) ON t.code = s.code
         WHEN MATCHED THEN UPDATE SET v = s.nv",
    ] {
        let stmt = parse_one(sql).unwrap();
        let mut bailed = false;
        for every in 1..=60u64 {
            run(&mut s, "BEGIN");
            let _fault = kvist_store::enter_thread_inline_fault_inject(every);
            let _guard = kvist_store::enter_inline_guard();
            let res = s.execute_stmt(&stmt, &[]);
            drop(_guard);
            drop(_fault);
            if res.as_ref().is_err_and(SqlError::is_needs_offload) {
                bailed = true;
            } else {
                res.unwrap_or_else(|e| panic!("unexpected non-offload error (every={every}): {e}"));
            }
            run(&mut s, "ROLLBACK");
        }
        assert!(bailed, "expected at least one NeedsOffload bail for: {sql}");
    }
}
