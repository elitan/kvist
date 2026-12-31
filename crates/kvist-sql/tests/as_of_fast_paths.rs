//! Correctness tests for inline `AS OF` fast paths:
//! streaming aggregates, index-only counts, streaming joins, mixed now/then queries,
//! schema changes, RLS policies (including subquery policies), subqueries/CTEs/views/UNION,
//! uncommitted transaction rows, prepared statements, relative times, statistics/caches,
//! pruned history errors, FOR UPDATE, and writes reading `AS OF`.

mod common;

use common::{code, rows, run, sess, store};
use kvist_sql::{Value, parse_one};

fn pause() {
    std::thread::sleep(std::time::Duration::from_millis(20));
}

#[test]
fn inline_as_of_uses_index_only_count_and_streaming_paths() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE orgs (id INT PRIMARY KEY, name TEXT NOT NULL);
         INSERT INTO orgs SELECT i, 'org' || i FROM generate_series(1, 50) i;
         CREATE TABLE events (id INT PRIMARY KEY, org_id INT NOT NULL, val INT NOT NULL, label TEXT);
         CREATE INDEX idx_events_org ON events (org_id);
         INSERT INTO events
         SELECT i, (i % 50) + 1, i * 10, CASE WHEN i % 5 = 0 THEN NULL ELSE 'v' || (i % 7) END
         FROM generate_series(1, 3000) i;",
    );
    let c1 = rows(&mut s, "SELECT kvist_current_commit()");
    pause();
    let t1 = rows(&mut s, "SELECT now()");
    pause();

    // Mutate after t1 so historical and current results differ.
    run(
        &mut s,
        "INSERT INTO events SELECT i, 5, i * 100, 'new' FROM generate_series(3001, 3500) i;
         DELETE FROM events WHERE id <= 100;
         UPDATE orgs SET name = 'renamed' WHERE id = 5;",
    );

    // EXPLAIN must choose IndexOnlyCount for inline AS OF just like kvist.as_of_commit.
    let plan_inline = rows(
        &mut s,
        &format!("EXPLAIN SELECT count(*) FROM events AS OF '{t1}' WHERE org_id = 5"),
    );
    assert!(
        plan_inline.contains("IndexOnlyCount"),
        "expected IndexOnlyCount for inline AS OF, got:\n{plan_inline}"
    );

    // Compare inline AS OF against SET kvist.as_of_commit across streaming agg, index-only count,
    // min/max, GROUP BY, DISTINCT ON, window+LIMIT, joins, CTEs, subqueries, UNION.
    let queries = [
        "SELECT count(*), sum(val), count(label), min(id), max(id) FROM events",
        "SELECT count(*) FROM events WHERE org_id = 5",
        "SELECT org_id, count(*), sum(val) FROM events GROUP BY org_id ORDER BY org_id LIMIT 5",
        "SELECT DISTINCT ON (org_id) org_id, id, val FROM events ORDER BY org_id, id LIMIT 5",
        "SELECT id, count(*) OVER () FROM events ORDER BY id DESC LIMIT 4",
        "SELECT id, row_number() OVER (ORDER BY id) FROM events ORDER BY id LIMIT 4",
        "SELECT e.id, o.name FROM events e JOIN orgs o ON o.id = e.org_id WHERE e.org_id = 5 ORDER BY e.id LIMIT 5",
        "SELECT o.id, count(*), sum(e.val) FROM events e JOIN orgs o ON o.id = e.org_id WHERE o.id <= 5 GROUP BY o.id ORDER BY o.id",
        "WITH c AS (SELECT id, org_id, val FROM events WHERE org_id = 5) SELECT count(*), sum(val) FROM c",
        "SELECT count(*) FROM events WHERE org_id IN (SELECT id FROM orgs WHERE id <= 5)",
        "SELECT count(*) FROM events WHERE org_id = 5 UNION ALL SELECT count(*) FROM events WHERE org_id = 6",
    ];

    for q in queries {
        run(&mut s, &format!("SET kvist.as_of_commit = {c1}"));
        let want = rows(&mut s, q);
        run(&mut s, "SET kvist.as_of_commit = 'latest'");

        let q_inline = q
            .replace("FROM events", &format!("FROM events AS OF '{t1}'"))
            .replace("JOIN orgs", &format!("JOIN orgs AS OF '{t1}'"))
            .replace("FROM orgs", &format!("FROM orgs AS OF '{t1}'"));
        let got = rows(&mut s, &q_inline);
        assert_eq!(got, want, "mismatch on {q_inline}");
    }

    // Streaming join via execute_in_parts with uniform AS OF.
    let stream_sql = format!(
        "SELECT e.id, o.name FROM events AS OF '{t1}' e JOIN orgs AS OF '{t1}' o ON o.id = e.org_id ORDER BY e.id"
    );
    let stmt = parse_one(&stream_sql).unwrap();
    assert!(s.can_stream(&stmt));
    let (first, rest) = s
        .execute_in_parts(&stmt, &[], Vec::new(), |_| Ok(()))
        .unwrap();
    let mut streamed = first.rows.len();
    if let Some((mut stream, _wait)) = rest {
        loop {
            let chunk = s.next_rows(&mut stream).unwrap();
            if chunk.is_empty() {
                break;
            }
            streamed += chunk.len();
        }
    }
    assert_eq!(streamed, 3000);
}

#[test]
fn mixed_as_of_different_times_and_cte_shadowing() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE items (id INT PRIMARY KEY, val INT NOT NULL);
         INSERT INTO items SELECT i, i FROM generate_series(1, 500) i;",
    );
    pause();
    let t1 = rows(&mut s, "SELECT now()");
    pause();
    run(&mut s, "UPDATE items SET val = val + 10 WHERE id <= 50;");
    pause();
    let t2 = rows(&mut s, "SELECT now()");
    pause();
    run(&mut s, "UPDATE items SET val = val + 100 WHERE id <= 20;");

    // Join now with then ("what changed" query).
    assert_eq!(
        rows(
            &mut s,
            &format!(
                "SELECT count(*) FROM items n JOIN items AS OF '{t1}' o ON n.id = o.id WHERE n.val <> o.val"
            )
        ),
        "50"
    );
    assert_eq!(
        rows(
            &mut s,
            &format!(
                "SELECT n.id, o.val, n.val FROM items n JOIN items AS OF '{t1}' o ON n.id = o.id WHERE n.val <> o.val ORDER BY n.id LIMIT 3"
            )
        ),
        "1|1|111\n2|2|112\n3|3|113"
    );

    // Join two different AS OF timestamps.
    assert_eq!(
        rows(
            &mut s,
            &format!(
                "SELECT count(*) FROM items AS OF '{t2}' a JOIN items AS OF '{t1}' b ON a.id = b.id WHERE a.val <> b.val"
            )
        ),
        "50"
    );
    assert_eq!(
        rows(
            &mut s,
            &format!(
                "SELECT a.val, b.val FROM items AS OF '{t2}' a JOIN items AS OF '{t1}' b ON a.id = b.id WHERE a.id = 1"
            )
        ),
        "11|1"
    );

    // Mixed UNION: now + then.
    assert_eq!(
        rows(
            &mut s,
            &format!(
                "SELECT sum(val) FROM items WHERE id = 1 UNION ALL SELECT sum(val) FROM items AS OF '{t1}' WHERE id = 1"
            )
        ),
        "111\n1"
    );

    // CTE shadowing a real table: `FROM items AS OF t1` MUST bypass CTE `items` and read the real table!
    assert_eq!(
        rows(
            &mut s,
            &format!(
                "WITH items AS (SELECT 999 AS id, 999 AS val)
                 SELECT count(*), min(val) FROM items AS OF '{t1}'"
            )
        ),
        "500|1"
    );
}

#[test]
fn schema_changes_dropped_tables_and_future_indexes() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE s_tbl (id INT PRIMARY KEY, keep_col INT NOT NULL, old_col TEXT NOT NULL, num INT NOT NULL);
         CREATE INDEX idx_old ON s_tbl (old_col);
         INSERT INTO s_tbl SELECT i, i % 10, 'g' || (i % 5), i FROM generate_series(1, 500) i;",
    );
    pause();
    let t1 = rows(&mut s, "SELECT now()");
    pause();

    // Drop old column & index, add new index and column, widen type.
    run(
        &mut s,
        "DROP INDEX idx_old;
         ALTER TABLE s_tbl DROP COLUMN old_col;
         ALTER TABLE s_tbl ADD COLUMN added_col INT DEFAULT 42;
         CREATE INDEX idx_keep_future ON s_tbl (keep_col);
         INSERT INTO s_tbl (id, keep_col, num) VALUES (501, 1, 9999);",
    );

    // Historical query sees old_col, uses historical idx_old, and must NOT use idx_keep_future!
    assert_eq!(
        rows(
            &mut s,
            &format!("SELECT count(*), sum(num) FROM s_tbl AS OF '{t1}' WHERE old_col = 'g1'")
        ),
        "100|24850"
    );
    assert_eq!(
        rows(
            &mut s,
            &format!("SELECT count(*) FROM s_tbl AS OF '{t1}' WHERE keep_col = 1")
        ),
        "50"
    );
    let plan = rows(
        &mut s,
        &format!("EXPLAIN SELECT count(*) FROM s_tbl AS OF '{t1}' WHERE keep_col = 1"),
    );
    assert!(
        !plan.contains("idx_keep_future"),
        "historical plan must not use an index created after AS OF:\n{plan}"
    );
    // Column that did not exist at t1 must error with 42703.
    assert_eq!(
        code(
            &mut s,
            &format!("SELECT count(added_col) FROM s_tbl AS OF '{t1}'")
        ),
        "42703"
    );

    // Drop the table completely; AS OF before the drop still works on fast paths!
    run(&mut s, "DROP TABLE s_tbl;");
    assert_eq!(
        rows(
            &mut s,
            &format!("SELECT count(*), sum(num) FROM s_tbl AS OF '{t1}'")
        ),
        "500|125250"
    );
    assert_eq!(
        rows(
            &mut s,
            &format!("SELECT count(*) FROM s_tbl AS OF '{t1}' WHERE old_col = 'g2'")
        ),
        "100"
    );

    // Re-create `s_tbl` with an incompatible schema and new data; AS OF before drop must still
    // see the old table's columns, types, indexes, and rows (never mixing caches with today).
    run(
        &mut s,
        "CREATE TABLE s_tbl (id INT PRIMARY KEY, num TEXT NOT NULL, keep_col INT NOT NULL);
         INSERT INTO s_tbl VALUES (1, 'not_an_int', 99), (2, 'still_text', 99);",
    );
    assert_eq!(rows(&mut s, "SELECT count(*) FROM s_tbl"), "2");
    assert_eq!(
        rows(
            &mut s,
            &format!("SELECT count(*), sum(num) FROM s_tbl AS OF '{t1}'")
        ),
        "500|125250"
    );
    assert_eq!(
        rows(
            &mut s,
            &format!("SELECT count(*) FROM s_tbl AS OF '{t1}' WHERE old_col = 'g2'")
        ),
        "100"
    );
    // Today's schema/cache remains unaffected after historical reads on the old table id.
    assert_eq!(
        rows(&mut s, "SELECT id, num FROM s_tbl ORDER BY id"),
        "1|not_an_int\n2|still_text"
    );
}

#[test]
fn uncommitted_tx_rows_never_visible_to_as_of_and_writes_with_as_of_work() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE tx_src (id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL);
         CREATE INDEX idx_tx_src_grp ON tx_src (grp);
         INSERT INTO tx_src SELECT i, i % 5, i FROM generate_series(1, 500) i;
         CREATE TABLE tx_dst (id INT PRIMARY KEY, val INT NOT NULL);",
    );
    pause();
    let before = rows(&mut s, "SELECT now()");
    pause();

    run(
        &mut s,
        "BEGIN;
         INSERT INTO tx_src VALUES (501, 1, 100000), (502, 1, 200000);
         UPDATE tx_src SET val = val + 9999 WHERE id <= 10;
         DELETE FROM tx_src WHERE id BETWEEN 20 AND 30;",
    );
    // Current tx sees uncommitted mutations:
    assert_eq!(rows(&mut s, "SELECT count(*) FROM tx_src"), "491");

    // Inline AS OF inside the same tx MUST NOT see uncommitted inserts/updates/deletes!
    assert_eq!(
        rows(
            &mut s,
            &format!("SELECT count(*), sum(val) FROM tx_src AS OF '{before}'")
        ),
        "500|125250"
    );
    assert_eq!(
        rows(
            &mut s,
            &format!("SELECT count(*) FROM tx_src AS OF '{before}' WHERE grp = 1")
        ),
        "100"
    );
    assert_eq!(
        rows(
            &mut s,
            &format!("SELECT min(id), max(id) FROM tx_src AS OF '{before}'")
        ),
        "1|500"
    );
    assert_eq!(
        rows(
            &mut s,
            &format!(
                "SELECT id, count(*) OVER () FROM tx_src AS OF '{before}' ORDER BY id DESC LIMIT 2"
            )
        ),
        "500|500\n499|500"
    );
    run(&mut s, "ROLLBACK;");

    // Writes reading from AS OF must work (writing to HEAD while reading historical commit).
    run(&mut s, "UPDATE tx_src SET val = 0 WHERE id <= 10;");
    run(
        &mut s,
        &format!("INSERT INTO tx_dst SELECT id, val FROM tx_src AS OF '{before}' WHERE id <= 5"),
    );
    assert_eq!(
        rows(&mut s, "SELECT count(*), sum(val) FROM tx_dst"),
        "5|15"
    );

    // DML CTE writing HEAD + main SELECT reading AS OF.
    assert_eq!(
        rows(
            &mut s,
            &format!(
                "WITH ins AS (INSERT INTO tx_dst VALUES (100, 100) RETURNING id)
                 SELECT count(*) FROM tx_src AS OF '{before}' WHERE grp = 1"
            )
        ),
        "100"
    );
    assert_eq!(rows(&mut s, "SELECT count(*) FROM tx_dst"), "6");

    // FOR UPDATE with AS OF must keep returning 0A000 (not 25006).
    assert_eq!(
        code(
            &mut s,
            &format!("SELECT id FROM tx_src AS OF '{before}' WHERE id = 1 FOR UPDATE")
        ),
        "0A000"
    );
}

#[test]
fn rls_subquery_policy_and_user_function_read_today_not_historical() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE acl (owner TEXT PRIMARY KEY, allowed BOOLEAN NOT NULL);
         INSERT INTO acl VALUES ('alice', true), ('bob', true);
         CREATE TABLE docs (id INT PRIMARY KEY, owner TEXT NOT NULL, val INT NOT NULL);
         INSERT INTO docs VALUES (1, 'alice', 10), (2, 'bob', 20);
         CREATE TABLE meta (k TEXT PRIMARY KEY, v INT NOT NULL);
         INSERT INTO meta VALUES ('ver', 1);
         CREATE FUNCTION current_meta_ver() RETURNS INT LANGUAGE sql AS $$ SELECT v FROM meta WHERE k = 'ver' $$;",
    );
    pause();
    let before = rows(&mut s, "SELECT now()");
    pause();

    // Today: revoke bob in acl, enable RLS using subquery on acl, and bump meta.ver to 2.
    run(
        &mut s,
        "UPDATE acl SET allowed = false WHERE owner = 'bob';
         UPDATE meta SET v = 2 WHERE k = 'ver';
         ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
         CREATE POLICY p_acl ON docs FOR SELECT TO reader
             USING (EXISTS (SELECT 1 FROM acl WHERE acl.owner = docs.owner AND acl.allowed));",
    );

    // Subquery RLS policy MUST evaluate against TODAY's `acl` (bob revoked -> only alice visible).
    run(&mut s, "BEGIN; SET LOCAL ROLE reader;");
    assert_eq!(
        rows(
            &mut s,
            &format!("SELECT count(*), sum(val) FROM docs AS OF '{before}'")
        ),
        "1|10"
    );
    run(&mut s, "COMMIT;");

    // User-defined function called in an inline AS OF query sees TODAY's `meta` (v = 2),
    // while `docs AS OF before` sees historical docs.
    assert_eq!(
        rows(
            &mut s,
            &format!("SELECT count(*), current_meta_ver() FROM docs AS OF '{before}'")
        ),
        "2|2"
    );

    // `now()` in an inline AS OF query stays at current time (unlike `SET kvist.as_of_commit`).
    let now_inline = rows(
        &mut s,
        &format!("SELECT now() > '{before}'::timestamptz FROM docs AS OF '{before}' LIMIT 1"),
    );
    assert_eq!(now_inline, "t");

    // Recursive PL/pgSQL function inside an inline `AS OF` query works without blowing the stack
    // and keeps reading today's state inside the function body.
    run(
        &mut s,
        "CREATE FUNCTION fact(n INT) RETURNS INT LANGUAGE plpgsql AS $$
         BEGIN
             IF n <= 1 THEN RETURN 1; END IF;
             RETURN n * fact(n - 1);
         END $$;",
    );
    assert_eq!(
        rows(
            &mut s,
            &format!("SELECT count(*), fact(5) FROM docs AS OF '{before}'")
        ),
        "2|120"
    );
}

#[test]
fn caches_stats_prepared_relative_times_and_pruned_history() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE c_tbl (id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL);
         CREATE INDEX idx_c_tbl_grp ON c_tbl (grp);
         INSERT INTO c_tbl SELECT i, i % 4, i FROM generate_series(1, 200) i;
         ANALYZE c_tbl;",
    );
    pause();
    let t1 = rows(&mut s, "SELECT now()");
    pause();

    // Add 800 more rows and re-ANALYZE so today's stats/reltuples say 1000 rows, not 200.
    run(
        &mut s,
        "INSERT INTO c_tbl SELECT i, i % 4, i FROM generate_series(201, 1000) i;
         ANALYZE c_tbl;",
    );

    // Warm today's schema_cache & stats_cache first.
    assert_eq!(rows(&mut s, "SELECT count(*) FROM c_tbl"), "1000");
    assert_eq!(
        rows(
            &mut s,
            "SELECT reltuples FROM pg_class WHERE relname = 'c_tbl'"
        ),
        "1000"
    );

    // AS OF must never use today's stats/reltuples/caches!
    assert_eq!(
        rows(&mut s, &format!("SELECT count(*) FROM c_tbl AS OF '{t1}'")),
        "200"
    );
    assert_eq!(
        rows(
            &mut s,
            &format!("SELECT reltuples FROM pg_class AS OF '{t1}' WHERE relname = 'c_tbl'")
        ),
        "200"
    );
    // Today still sees 1000 (caches not polluted by AS OF).
    assert_eq!(rows(&mut s, "SELECT count(*) FROM c_tbl"), "1000");

    // Prepared statement with AS OF literal + $1 parameter (and verify AS OF $1 syntax error unchanged).
    assert!(parse_one("SELECT count(*) FROM c_tbl AS OF $1").is_err());
    let prep_as_of = parse_one(&format!(
        "SELECT count(*), sum(val) FROM c_tbl AS OF '{t1}' WHERE grp = $1"
    ))
    .unwrap();
    let prep_now = parse_one("SELECT count(*), sum(val) FROM c_tbl WHERE grp = $1").unwrap();
    let r_old = s.execute_stmt(&prep_as_of, &[Value::Int64(1)]).unwrap();
    let r_now = s.execute_stmt(&prep_now, &[Value::Int64(1)]).unwrap();
    assert_eq!(r_old.rows[0][0], Value::Int64(50));
    assert_eq!(r_now.rows[0][0], Value::Int64(250));

    // Relative time evaluated once per statement: self-join with identical relative time must match 1-to-1.
    assert_eq!(
        rows(
            &mut s,
            "SELECT count(*) FROM c_tbl AS OF '-1ms' a JOIN c_tbl AS OF '-1ms' b ON a.id = b.id"
        ),
        "1000"
    );
    assert_eq!(
        rows(&mut s, "SELECT count(*) FROM c_tbl AS OF '-0s'"),
        "1000"
    );

    // Pruned / vacuumed history returns the exact same error as before.
    st.set_history_policy(kvist_store::HistoryPolicy::Window(
        std::time::Duration::from_millis(5),
    ));
    pause();
    run(&mut s, "INSERT INTO c_tbl VALUES (1001, 0, 0);");
    pause();
    st.vacuum().unwrap();
    let err = s
        .execute_sql(&format!("SELECT count(*) FROM c_tbl AS OF '{t1}'"))
        .unwrap_err();
    assert!(
        err.to_string().contains("pruned") || err.to_string().contains("history"),
        "expected history pruned error, got: {err}"
    );
}

#[test]
fn as_of_cache_invalidation_after_function_ddl() {
    for in_tx in [false, true] {
        // 1. Enabling row security inside a volatile function mid-statement.
        let st = store();
        let mut s = sess(&st);
        run(
            &mut s,
            "CREATE TABLE items_pol (id INT PRIMARY KEY, ok BOOL NOT NULL);
             INSERT INTO items_pol VALUES (1, true), (2, false);
             CREATE FUNCTION update_policy() RETURNS BIGINT LANGUAGE plpgsql SECURITY DEFINER AS $$
             BEGIN
                 ALTER TABLE items_pol ENABLE ROW LEVEL SECURITY;
                 CREATE POLICY p_ok ON items_pol FOR SELECT TO reader USING (ok);
                 RETURN 1;
             END $$;",
        );
        pause();
        let t1 = rows(&mut s, "SELECT now()");
        pause();

        let mut reader = sess(&st);
        run(&mut reader, "SET ROLE reader;");
        if in_tx {
            run(&mut reader, "BEGIN;");
        }
        assert_eq!(
            rows(
                &mut reader,
                &format!(
                    "SELECT count(*) FROM items_pol AS OF '{t1}' \
                     UNION ALL SELECT update_policy() \
                     UNION ALL SELECT count(*) FROM items_pol AS OF '{t1}'"
                ),
            ),
            "2\n1\n1",
            "in_tx={in_tx} enable policy"
        );
        if in_tx {
            run(&mut reader, "ROLLBACK;");
        }

        // 2. Replacing an existing policy inside a volatile function mid-statement.
        let st2 = store();
        let mut s2 = sess(&st2);
        run(
            &mut s2,
            "CREATE TABLE items_pol2 (id INT PRIMARY KEY, ok BOOL NOT NULL);
             INSERT INTO items_pol2 VALUES (1, true), (2, false);
             ALTER TABLE items_pol2 ENABLE ROW LEVEL SECURITY;
             CREATE POLICY p_all ON items_pol2 FOR SELECT TO reader USING (true);
             CREATE FUNCTION narrow_policy() RETURNS BIGINT LANGUAGE plpgsql SECURITY DEFINER AS $$
             BEGIN
                 DROP POLICY p_all ON items_pol2;
                 CREATE POLICY p_ok ON items_pol2 FOR SELECT TO reader USING (ok);
                 RETURN 1;
             END $$;",
        );
        pause();
        let t2 = rows(&mut s2, "SELECT now()");
        pause();

        let mut reader2 = sess(&st2);
        run(&mut reader2, "SET ROLE reader;");
        if in_tx {
            run(&mut reader2, "BEGIN;");
        }
        assert_eq!(
            rows(
                &mut reader2,
                &format!(
                    "SELECT count(*) FROM items_pol2 AS OF '{t2}' \
                     UNION ALL SELECT narrow_policy() \
                     UNION ALL SELECT count(*) FROM items_pol2 AS OF '{t2}'"
                ),
            ),
            "2\n1\n1",
            "in_tx={in_tx} narrow policy"
        );
        if in_tx {
            run(&mut reader2, "ROLLBACK;");
        }
    }
}

#[test]
fn as_of_execute_in_parts_preserves_historical_enum_order() {
    let st = store();
    let mut s = sess(&st);
    // Note: `'high' < 'low'` lexicographically, but `'high' > 'low'` in enum order.
    run(
        &mut s,
        "CREATE TYPE prio AS ENUM ('low', 'high');
         CREATE TABLE big_enum2 (id INT PRIMARY KEY, p prio NOT NULL, pad TEXT NOT NULL);
         INSERT INTO big_enum2
         SELECT i, CASE WHEN i % 2 = 0 THEN 'high'::prio ELSE 'low'::prio END, repeat('x', 2500)
         FROM generate_series(1, 2000) i;",
    );
    pause();
    let t1 = rows(&mut s, "SELECT now()");
    pause();

    // Drop the table and enum (and recreate enum with reversed order) after `t1`.
    run(
        &mut s,
        "DROP TABLE big_enum2;
         DROP TYPE prio;
         CREATE TYPE prio AS ENUM ('high', 'low');",
    );

    let sql = format!("SELECT id, p > 'low', pad FROM big_enum2 AS OF '{t1}' ORDER BY id");
    let stmt = parse_one(&sql).unwrap();
    assert!(s.can_stream(&stmt));
    let (first, rest) = s
        .execute_in_parts(&stmt, &[], Vec::new(), |_| Ok(()))
        .unwrap();
    let mut all_rows = first.rows;
    if let Some((mut stream, _wait)) = rest {
        loop {
            let part = s.next_rows(&mut stream).unwrap();
            if part.is_empty() {
                break;
            }
            all_rows.extend(part);
        }
    }
    assert_eq!(all_rows.len(), 2000);
    for (idx, row) in all_rows.iter().enumerate() {
        let id = (idx + 1) as i64;
        assert_eq!(row[0], Value::Int64(id));
        assert_eq!(
            row[1],
            Value::Bool(id % 2 == 0),
            "row id={id} must use historical enum order ('high' > 'low')"
        );
    }
}

#[test]
fn as_of_sequences_views_and_function_errors_stay_consistent() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (id SERIAL PRIMARY KEY, v INT NOT NULL);
         CREATE TABLE u (id INT PRIMARY KEY);
         INSERT INTO t (v) VALUES (10);
         INSERT INTO u VALUES (1);
         CREATE VIEW v_t AS SELECT id, v FROM t;
         CREATE SEQUENCE seq_a START 10;
         SELECT nextval('seq_a');",
    );
    pause();
    let t1 = rows(&mut s, "SELECT now()");
    pause();

    // Mutate table, replace view, advance seq_a, and create seq_b after `t1`.
    run(
        &mut s,
        "UPDATE t SET v = 20 WHERE id = 1;
         CREATE OR REPLACE VIEW v_t AS SELECT id, v * 10 AS v FROM t;
         SELECT nextval('seq_a');
         CREATE SEQUENCE seq_b START 100;
         SELECT nextval('seq_b');",
    );

    // Sequences: uniform AS OF and mixed AS OF agree (live sequence state & catalog).
    assert_eq!(
        rows(
            &mut s,
            &format!("SELECT pg_sequence_last_value('seq_a') FROM t AS OF '{t1}'")
        ),
        "11"
    );
    assert_eq!(
        rows(
            &mut s,
            &format!(
                "SELECT pg_sequence_last_value('seq_a') FROM t AS OF '{t1}' JOIN u ON u.id = t.id"
            )
        ),
        "11"
    );
    assert_eq!(
        rows(
            &mut s,
            &format!("SELECT nextval('seq_b') FROM t AS OF '{t1}'")
        ),
        "101"
    );
    assert_eq!(
        rows(
            &mut s,
            &format!("SELECT nextval('seq_b') FROM t AS OF '{t1}' JOIN u ON u.id = t.id")
        ),
        "102"
    );
    assert_eq!(
        rows(
            &mut s,
            &format!("SELECT last_value FROM seq_a AS OF '{t1}'")
        ),
        "11"
    );
    assert_eq!(
        rows(
            &mut s,
            &format!("SELECT pg_get_serial_sequence('t', 'id') FROM t AS OF '{t1}'")
        ),
        rows(
            &mut s,
            &format!(
                "SELECT pg_get_serial_sequence('t', 'id') FROM t AS OF '{t1}' JOIN u ON u.id = t.id"
            )
        )
    );

    // Views: uniform AS OF and mixed AS OF agree (historical view definition, today's base table).
    assert_eq!(
        rows(&mut s, &format!("SELECT id, v FROM v_t AS OF '{t1}'")),
        "1|20"
    );
    assert_eq!(
        rows(
            &mut s,
            &format!("SELECT v_t.id, v_t.v FROM v_t AS OF '{t1}' JOIN u ON u.id = v_t.id")
        ),
        "1|20"
    );

    // Raising an error inside a user function during inline AS OF leaves session snapshot clean.
    run(
        &mut s,
        "CREATE FUNCTION fail_fn() RETURNS INT LANGUAGE plpgsql AS $$
         BEGIN
             RAISE EXCEPTION 'boom';
         END $$;",
    );
    assert!(
        s.execute_sql(&format!("SELECT count(*), fail_fn() FROM t AS OF '{t1}'"))
            .is_err()
    );
    assert_eq!(rows(&mut s, "SELECT v FROM t"), "20");
    assert_eq!(rows(&mut s, &format!("SELECT v FROM t AS OF '{t1}'")), "10");
}

#[test]
fn as_of_ordered_join_and_exists_limit_respect_historical_snapshot() {
    let st = store();
    let mut s = sess(&st);
    // Rows 1..=99 are inactive at t1 so the unordered first try gets 0 hits, and rows 100..=2000
    // have > UNORDERED_MAX_FEW_KEYS active matches, guaranteeing `stream_first_with_key_filter`.
    run(
        &mut s,
        "CREATE TABLE big_a (id INT PRIMARY KEY, k INT NOT NULL, label TEXT NOT NULL);
         CREATE TABLE big_b (id INT PRIMARY KEY, k INT NOT NULL, active BOOL NOT NULL);
         CREATE INDEX idx_big_b_k ON big_b (k);
         INSERT INTO big_a SELECT g, g, 'old_' || g FROM generate_series(1, 3000) g;
         INSERT INTO big_b SELECT g, g, (g >= 100) FROM generate_series(1, 1000) g;",
    );
    pause();
    let t1 = rows(&mut s, "SELECT now()");
    let c1 = rows(&mut s, "SELECT kvist_current_commit()");
    pause();

    // Mutate after t1 so today's labels and active flags differ from t1.
    run(
        &mut s,
        "UPDATE big_a SET label = 'new_' || id WHERE id <= 250;
         UPDATE big_b SET active = false WHERE k <= 120;",
    );

    let join_sql = format!(
        "SELECT a.id, a.label FROM big_a AS OF '{t1}' a \
         JOIN big_b AS OF '{t1}' b ON b.k = a.k \
         WHERE b.active LIMIT 5"
    );
    let exists_sql = format!(
        "SELECT a.id, a.label FROM big_a AS OF '{t1}' a \
         WHERE EXISTS (SELECT 1 FROM big_b AS OF '{t1}' b WHERE b.k = a.k AND b.active) \
         LIMIT 5"
    );
    let expected = "100|old_100\n101|old_101\n102|old_102\n103|old_103\n104|old_104";

    // 1. Autocommit: must return historical `old_*` labels and rows active at t1.
    assert_eq!(rows(&mut s, &join_sql), expected, "autocommit JOIN LIMIT");
    assert_eq!(
        rows(&mut s, &exists_sql),
        expected,
        "autocommit EXISTS LIMIT"
    );

    // 2. Open transaction with uncommitted changes: must NOT see uncommitted rows.
    run(&mut s, "BEGIN;");
    run(
        &mut s,
        "UPDATE big_a SET label = 'uncommitted_' || id WHERE id <= 200;
         INSERT INTO big_a VALUES (9999, 9999, 'uncommitted_9999');
         INSERT INTO big_b VALUES (9999, 9999, true);",
    );
    assert_eq!(
        rows(&mut s, &join_sql),
        expected,
        "open tx uncommitted JOIN LIMIT"
    );
    assert_eq!(
        rows(&mut s, &exists_sql),
        expected,
        "open tx uncommitted EXISTS LIMIT"
    );
    run(&mut s, "ROLLBACK;");

    // 3. Pinned session (`SET kvist.as_of_commit`) matches identically in autocommit and tx.
    let mut pinned = sess(&st);
    run(&mut pinned, &format!("SET kvist.as_of_commit = {c1};"));
    let plain_join = "SELECT a.id, a.label FROM big_a a \
                      JOIN big_b b ON b.k = a.k WHERE b.active LIMIT 5";
    let plain_exists = "SELECT a.id, a.label FROM big_a a \
                        WHERE EXISTS (SELECT 1 FROM big_b b WHERE b.k = a.k AND b.active) LIMIT 5";
    assert_eq!(rows(&mut pinned, plain_join), expected, "pinned JOIN LIMIT");
    assert_eq!(
        rows(&mut pinned, plain_exists),
        expected,
        "pinned EXISTS LIMIT"
    );
    run(&mut pinned, "BEGIN;");
    assert_eq!(
        rows(&mut pinned, plain_join),
        expected,
        "pinned tx JOIN LIMIT"
    );
    assert_eq!(
        rows(&mut pinned, plain_exists),
        expected,
        "pinned tx EXISTS LIMIT"
    );
    run(&mut pinned, "ROLLBACK;");
}
