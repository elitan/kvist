//! Integration tests for SQL-level `PREPARE`, `EXECUTE`, `DEALLOCATE`,
//! `DISCARD ALL` / `DISCARD PLANS`, `EXPLAIN EXECUTE`, and `pg_prepared_statements`.

mod common;

use common::{code, q, rows, run, sess, store};
use kvist_sql::Session;

fn tag(s: &mut Session, sql: &str) -> String {
    let res = s.execute_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    res.last().unwrap().command_tag.clone()
}

#[test]
fn prepare_execute_deallocate_all_preparable_statements() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE items (id INT PRIMARY KEY, name TEXT, qty INT)",
    );

    // Zero-arg SELECT + command tags
    assert_eq!(tag(&mut s, "PREPARE p_const AS SELECT 42"), "PREPARE");
    let res = s.execute_sql("EXECUTE p_const").unwrap();
    assert_eq!(res[0].command_tag, "SELECT 1");
    assert_eq!(res[0].rows[0][0].to_pg_text(), "42");

    // INSERT with inferred parameter types
    assert_eq!(
        tag(
            &mut s,
            "PREPARE p_ins AS INSERT INTO items (id, name, qty) VALUES ($1, $2, $3)"
        ),
        "PREPARE"
    );
    assert_eq!(tag(&mut s, "EXECUTE p_ins(1, 'apple', 10)"), "INSERT 0 1");
    assert_eq!(
        tag(&mut s, "EXECUTE p_ins(1 + 1, upper('banana'), 5 * 4)"),
        "INSERT 0 1"
    );
    assert_eq!(tag(&mut s, "EXECUTE p_ins(3, NULL, NULL)"), "INSERT 0 1");

    // INSERT ... RETURNING
    run(
        &mut s,
        "PREPARE p_ins_ret (int, text) AS INSERT INTO items (id, name, qty) VALUES ($1, $2, 1) RETURNING id, name",
    );
    let ins_ret = s.execute_sql("EXECUTE p_ins_ret(4, 'date')").unwrap();
    assert_eq!(ins_ret[0].command_tag, "INSERT 0 1");
    assert_eq!(ins_ret[0].rows[0][0].to_pg_text(), "4");
    assert_eq!(ins_ret[0].rows[0][1].to_pg_text(), "date");

    // SELECT with explicit and inferred types, expressions, NULL
    run(
        &mut s,
        "PREPARE p_sel (int) AS SELECT id, name, qty FROM items WHERE id = $1",
    );
    assert_eq!(rows(&mut s, "EXECUTE p_sel(2)"), "2|BANANA|20");
    assert_eq!(rows(&mut s, "EXECUTE p_sel(3)"), "3|~|~");
    assert_eq!(rows(&mut s, "EXECUTE p_sel(NULL)"), "");

    // UPDATE with inferred types + command tag
    run(
        &mut s,
        "PREPARE p_upd AS UPDATE items SET name = $2, qty = $3 WHERE id = $1",
    );
    assert_eq!(tag(&mut s, "EXECUTE p_upd(1, 'apricot', 12)"), "UPDATE 1");
    assert_eq!(rows(&mut s, "EXECUTE p_sel(1)"), "1|apricot|12");

    // DELETE + command tag
    run(
        &mut s,
        "PREPARE p_del (int) AS DELETE FROM items WHERE id = $1",
    );
    assert_eq!(tag(&mut s, "EXECUTE p_del(4)"), "DELETE 1");
    assert_eq!(tag(&mut s, "EXECUTE p_del(999)"), "DELETE 0");

    // VALUES with untyped and explicit parameters
    run(&mut s, "PREPARE p_vals AS VALUES ($1, $2), ($3, $4)");
    let vals = s
        .execute_sql("EXECUTE p_vals(1 + 1, upper('a'), 3, NULL)")
        .unwrap();
    assert_eq!(vals[0].command_tag, "SELECT 2");
    assert_eq!(
        rows(&mut s, "EXECUTE p_vals(1 + 1, upper('a'), 3, NULL)"),
        "2|A\n3|~"
    );

    // MERGE
    run(
        &mut s,
        "PREPARE p_merge (int, text, int) AS
         MERGE INTO items AS t
         USING (VALUES ($1, $2, $3)) AS src(id, name, qty)
         ON t.id = src.id
         WHEN MATCHED THEN UPDATE SET name = src.name, qty = src.qty
         WHEN NOT MATCHED THEN INSERT (id, name, qty) VALUES (src.id, src.name, src.qty)",
    );
    assert_eq!(tag(&mut s, "EXECUTE p_merge(1, 'avocado', 99)"), "MERGE 1");
    assert_eq!(
        tag(&mut s, "EXECUTE p_merge(5, 'elderberry', 7)"),
        "MERGE 1"
    );
    assert_eq!(rows(&mut s, "EXECUTE p_sel(1)"), "1|avocado|99");
    assert_eq!(rows(&mut s, "EXECUTE p_sel(5)"), "5|elderberry|7");

    // WITH ... SELECT
    run(
        &mut s,
        "PREPARE p_cte (int) AS
         WITH big AS (SELECT id, qty FROM items WHERE qty >= $1)
         SELECT count(*) FROM big",
    );
    assert_eq!(q(&mut s, "EXECUTE p_cte(20)"), "2");

    // DEALLOCATE variants & tags
    assert_eq!(tag(&mut s, "DEALLOCATE p_const"), "DEALLOCATE");
    assert_eq!(code(&mut s, "EXECUTE p_const"), "26000");
    assert_eq!(tag(&mut s, "DEALLOCATE PREPARE p_ins"), "DEALLOCATE");
    assert_eq!(code(&mut s, "EXECUTE p_ins(10, 'x', 1)"), "26000");
    assert_eq!(tag(&mut s, "DEALLOCATE ALL"), "DEALLOCATE ALL");
    assert_eq!(code(&mut s, "EXECUTE p_sel(1)"), "26000");
}

#[test]
fn identifier_case_folding_and_quoting() {
    let st = store();
    let mut s = sess(&st);

    // Unquoted names fold to lowercase
    run(&mut s, "PREPARE MyStmt (int) AS SELECT $1 * 10");
    assert_eq!(q(&mut s, "EXECUTE mystmt(3)"), "30");
    assert_eq!(q(&mut s, "EXECUTE MYSTMT(4)"), "40");
    assert_eq!(code(&mut s, "PREPARE mystmt AS SELECT 1"), "42P05");

    // Quoted name preserves case and is distinct from lowercase
    run(&mut s, r#"PREPARE "MyStmt" (int) AS SELECT $1 * 100"#);
    assert_eq!(q(&mut s, r#"EXECUTE "MyStmt"(3)"#), "300");
    assert_eq!(q(&mut s, "EXECUTE MyStmt(3)"), "30");

    // Quoted "ALL" is a literal statement name, not DEALLOCATE ALL
    run(&mut s, r#"PREPARE "ALL" AS SELECT 777"#);
    assert_eq!(q(&mut s, r#"EXECUTE "ALL""#), "777");
    assert_eq!(tag(&mut s, r#"DEALLOCATE PREPARE "ALL""#), "DEALLOCATE");
    assert_eq!(code(&mut s, r#"EXECUTE "ALL""#), "26000");
    // Other statements survived DEALLOCATE "ALL"
    assert_eq!(q(&mut s, r#"EXECUTE "MyStmt"(2)"#), "200");
    assert_eq!(q(&mut s, "EXECUTE mystmt(2)"), "20");

    run(&mut s, r#"DEALLOCATE "MyStmt""#);
    assert_eq!(code(&mut s, r#"EXECUTE "MyStmt"(2)"#), "26000");
    assert_eq!(q(&mut s, "EXECUTE mystmt(2)"), "20");
    run(&mut s, "DEALLOCATE MYSTMT");
    assert_eq!(code(&mut s, "EXECUTE mystmt(2)"), "26000");
}

#[test]
fn param_types_explicit_inferred_and_user_defined() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TYPE mood AS ENUM ('happy', 'sad');
         CREATE DOMAIN pos_int AS INT CHECK (VALUE > 0);",
    );

    // Partial explicit + inferred types + unknown
    run(
        &mut s,
        "PREPARE p_mix (int, unknown) AS SELECT $1 + 1, $2 || '!'",
    );
    assert_eq!(rows(&mut s, "EXECUTE p_mix(41, 'hi')"), "42|hi!");

    // Explicit unused trailing parameter still counts toward arg count
    run(&mut s, "PREPARE p_unused (int, text) AS SELECT $1");
    assert_eq!(q(&mut s, "EXECUTE p_unused(7, 'ignored')"), "7");
    assert_eq!(code(&mut s, "EXECUTE p_unused(7)"), "42601");

    // Untyped string literal parsed into int, invalid string rejected with 22P02
    run(&mut s, "PREPARE p_int (int) AS SELECT $1 + 1");
    assert_eq!(q(&mut s, "EXECUTE p_int('41')"), "42");
    assert_eq!(code(&mut s, "EXECUTE p_int('not_an_int')"), "22P02");
    // Explicitly typed text or bool cannot be implicitly coerced to int (42804)
    assert_eq!(code(&mut s, "EXECUTE p_int('41'::text)"), "42804");
    assert_eq!(code(&mut s, "EXECUTE p_int(true)"), "42804");
    assert_eq!(code(&mut s, "EXECUTE p_int(NULL::bool)"), "42804");
    assert_eq!(rows(&mut s, "EXECUTE p_int(NULL)"), "~");
    // Out-of-range int4
    assert_eq!(code(&mut s, "EXECUTE p_int(10000000000)"), "22003");

    // Numeric precision/scale & varchar(n) length enforcement
    run(&mut s, "PREPARE p_num (numeric(5, 2)) AS SELECT $1");
    assert_eq!(rows(&mut s, "EXECUTE p_num(12.345)"), "12.35");
    run(&mut s, "PREPARE p_vc (varchar(3)) AS SELECT $1");
    assert_eq!(rows(&mut s, "EXECUTE p_vc('abc  ')"), "abc");
    assert_eq!(code(&mut s, "EXECUTE p_vc('abcd')"), "22001");

    // Array param
    run(&mut s, "PREPARE p_arr (int[]) AS SELECT $1[2]");
    assert_eq!(q(&mut s, "EXECUTE p_arr(ARRAY[10, 20, 30])"), "20");
    assert_eq!(q(&mut s, "EXECUTE p_arr('{5,6}')"), "6");

    // Enum & domain params
    run(&mut s, "PREPARE p_enum (mood) AS SELECT $1");
    assert_eq!(rows(&mut s, "EXECUTE p_enum('happy')"), "happy");
    assert_eq!(code(&mut s, "EXECUTE p_enum('angry')"), "22P02");

    run(&mut s, "PREPARE p_dom (pos_int) AS SELECT $1");
    assert_eq!(q(&mut s, "EXECUTE p_dom(5)"), "5");
    assert_eq!(code(&mut s, "EXECUTE p_dom(0)"), "23514");

    // Nonexistent / serial declared types fail with 42704
    assert_eq!(
        code(&mut s, "PREPARE p_bad_ty (no_such_type) AS SELECT $1"),
        "42704"
    );
    assert_eq!(
        code(&mut s, "PREPARE p_serial (serial) AS SELECT $1"),
        "42704"
    );
    // Operator mismatch caught at PREPARE time
    assert_eq!(
        code(&mut s, "PREPARE p_bad_op (bool) AS SELECT $1 + 1"),
        "42883"
    );
}

#[test]
fn error_codes_and_validation() {
    let st = store();
    let mut s = sess(&st);

    // Duplicate PREPARE -> 42P05
    run(&mut s, "PREPARE dup (int) AS SELECT $1");
    assert_eq!(code(&mut s, "PREPARE dup AS SELECT 1"), "42P05");

    // Unknown EXECUTE / DEALLOCATE -> 26000
    assert_eq!(code(&mut s, "EXECUTE missing_stmt"), "26000");
    assert_eq!(code(&mut s, "EXECUTE missing_stmt(1)"), "26000");
    assert_eq!(code(&mut s, "DEALLOCATE missing_stmt"), "26000");
    assert_eq!(code(&mut s, "DEALLOCATE PREPARE missing_stmt"), "26000");

    // Wrong arg count -> 42601
    assert_eq!(code(&mut s, "EXECUTE dup"), "42601");
    assert_eq!(code(&mut s, "EXECUTE dup(1, 2)"), "42601");
    run(&mut s, "PREPARE zero AS SELECT 1");
    assert_eq!(code(&mut s, "EXECUTE zero(1)"), "42601");

    // Unpreparable statements -> 42601
    for bad in [
        "PREPARE u1 AS CREATE TABLE t (a INT)",
        "PREPARE u2 AS DROP TABLE t",
        "PREPARE u3 AS BEGIN",
        "PREPARE u4 AS DEALLOCATE ALL",
        "PREPARE u5 AS PREPARE nested AS SELECT 1",
        "PREPARE u6 AS EXECUTE zero",
        "PREPARE u7 () AS SELECT 1",
        "EXECUTE dup()",
    ] {
        assert_eq!(code(&mut s, bad), "42601", "{bad}");
    }

    // $1 outside PREPARE in simple script still fails with 42P02
    assert_eq!(code(&mut s, "SELECT $1"), "42P02");
    assert_eq!(code(&mut s, "EXECUTE dup($1)"), "42P02");
    assert_eq!(
        code(&mut s, "PREPARE ok_then_bad AS SELECT $1; SELECT $2"),
        "42P02"
    );
    // Because parse failed for the script, ok_then_bad was not created
    assert_eq!(code(&mut s, "EXECUTE ok_then_bad(1)"), "26000");

    // Disallowed constructs in EXECUTE parameter expressions
    assert_eq!(code(&mut s, "EXECUTE dup((SELECT 1))"), "0A000");
    assert_eq!(code(&mut s, "EXECUTE dup(count(*))"), "42803");
    assert_eq!(code(&mut s, "EXECUTE dup(row_number() OVER ())"), "42P20");
    assert_eq!(code(&mut s, "EXECUTE dup(unknown_col)"), "42703");
}

#[test]
fn transaction_semantics_and_discard() {
    let st = store();
    let mut s = sess(&st);
    run(&mut s, "CREATE TABLE log (v INT)");

    // PREPARE survives ROLLBACK
    run(
        &mut s,
        "BEGIN; PREPARE p_survive (int) AS SELECT $1 + 100; ROLLBACK;",
    );
    assert_eq!(q(&mut s, "EXECUTE p_survive(5)"), "105");

    // DEALLOCATE survives ROLLBACK TO SAVEPOINT and ROLLBACK
    run(&mut s, "PREPARE p_drop AS SELECT 1");
    run(
        &mut s,
        "BEGIN; SAVEPOINT sp; DEALLOCATE p_drop; ROLLBACK TO SAVEPOINT sp; ROLLBACK;",
    );
    assert_eq!(code(&mut s, "EXECUTE p_drop"), "26000");

    // Aborted transaction blocks PREPARE, EXECUTE, DEALLOCATE, DEALLOCATE ALL with 25P02
    run(&mut s, "BEGIN");
    assert_eq!(code(&mut s, "SELECT 1 / 0"), "22012");
    assert_eq!(code(&mut s, "PREPARE p_aborted AS SELECT 1"), "25P02");
    assert_eq!(code(&mut s, "EXECUTE p_survive(1)"), "25P02");
    assert_eq!(code(&mut s, "DEALLOCATE p_survive"), "25P02");
    assert_eq!(code(&mut s, "DEALLOCATE ALL"), "25P02");
    run(&mut s, "ROLLBACK");
    // Original prepared statement still works after ROLLBACK
    assert_eq!(q(&mut s, "EXECUTE p_survive(7)"), "107");
    assert_eq!(code(&mut s, "EXECUTE p_aborted"), "26000");

    // Read-only transaction: PREPARE/DEALLOCATE/read-EXECUTE allowed, write-EXECUTE rejected (25006)
    run(
        &mut s,
        "PREPARE p_write (int) AS INSERT INTO log VALUES ($1)",
    );
    run(&mut s, "BEGIN READ ONLY");
    run(&mut s, "PREPARE p_ro AS SELECT 99");
    assert_eq!(q(&mut s, "EXECUTE p_ro"), "99");
    assert_eq!(tag(&mut s, "DEALLOCATE p_ro"), "DEALLOCATE");
    assert_eq!(code(&mut s, "EXECUTE p_write(1)"), "25006");
    run(&mut s, "ROLLBACK");
    assert_eq!(q(&mut s, "SELECT count(*) FROM log"), "0");

    // DISCARD PLANS keeps prepared statements usable (both in and out of tx)
    assert_eq!(tag(&mut s, "DISCARD PLANS"), "DISCARD PLANS");
    assert_eq!(q(&mut s, "EXECUTE p_survive(8)"), "108");
    run(&mut s, "BEGIN; DISCARD PLANS; COMMIT;");
    assert_eq!(q(&mut s, "EXECUTE p_survive(9)"), "109");

    // DISCARD ALL clears all prepared statements (and is rejected inside tx with 25001)
    assert_eq!(code(&mut s, "BEGIN; DISCARD ALL"), "25001");
    run(&mut s, "ROLLBACK");
    assert_eq!(tag(&mut s, "DISCARD ALL"), "DISCARD ALL");
    assert_eq!(code(&mut s, "EXECUTE p_survive(1)"), "26000");
    assert_eq!(code(&mut s, "EXECUTE p_write(1)"), "26000");

    // Per-session isolation
    run(&mut s, "PREPARE p_local AS SELECT 123");
    let mut s2 = sess(&st);
    assert_eq!(code(&mut s2, "EXECUTE p_local"), "26000");
    assert_eq!(
        q(&mut s2, "SELECT count(*) FROM pg_prepared_statements"),
        "0"
    );
}

#[test]
fn pg_prepared_statements_and_explain_execute() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE users (id INT PRIMARY KEY, email TEXT);
         INSERT INTO users VALUES (1, 'a@example.com'), (2, 'b@example.com');",
    );

    assert_eq!(
        q(&mut s, "SELECT count(*) FROM pg_prepared_statements"),
        "0"
    );

    run(
        &mut s,
        "PREPARE find_user (int) AS SELECT id, email FROM users WHERE id = $1;
         PREPARE add_user AS INSERT INTO users VALUES ($1, $2);
         PREPARE no_args AS SELECT 42 AS answer;",
    );

    assert_eq!(
        rows(
            &mut s,
            "SELECT name, parameter_types, result_types, from_sql, generic_plans, custom_plans
             FROM pg_prepared_statements
             ORDER BY name"
        ),
        "add_user|{integer,text}|~|t|0|0\n\
         find_user|{integer}|{integer,text}|t|0|0\n\
         no_args|{}|{integer}|t|0|0"
    );

    // Original SQL text and prepare_time are populated
    assert_eq!(
        rows(
            &mut s,
            "SELECT statement, prepare_time IS NOT NULL
             FROM pg_catalog.pg_prepared_statements
             WHERE name = 'find_user'"
        ),
        "PREPARE find_user (int) AS SELECT id, email FROM users WHERE id = $1|t"
    );

    // Executing increments custom_plans
    assert_eq!(rows(&mut s, "EXECUTE find_user(1)"), "1|a@example.com");
    assert_eq!(rows(&mut s, "EXECUTE find_user(2)"), "2|b@example.com");
    assert_eq!(
        q(
            &mut s,
            "SELECT custom_plans FROM pg_prepared_statements WHERE name = 'find_user'"
        ),
        "2"
    );

    // EXPLAIN EXECUTE and EXPLAIN (ANALYZE) EXECUTE
    let plan = rows(&mut s, "EXPLAIN EXECUTE find_user(1)");
    assert!(!plan.is_empty(), "EXPLAIN EXECUTE returned empty plan");
    assert!(
        plan.contains("users"),
        "expected plan to reference table users: {plan}"
    );

    let analyzed = rows(&mut s, "EXPLAIN (ANALYZE) EXECUTE find_user(2)");
    assert!(
        analyzed.contains("Execution Time:") && analyzed.contains("rows=1"),
        "expected Execution Time and rows=1 in EXPLAIN (ANALYZE) EXECUTE: {analyzed}"
    );

    // EXPLAIN EXECUTE on missing statement -> 26000
    assert_eq!(code(&mut s, "EXPLAIN EXECUTE no_such_plan"), "26000");

    // DEALLOCATE removes entry from pg_prepared_statements
    run(&mut s, "DEALLOCATE find_user");
    assert_eq!(
        rows(
            &mut s,
            "SELECT name FROM pg_prepared_statements ORDER BY name"
        ),
        "add_user\nno_args"
    );
    run(&mut s, "DEALLOCATE ALL");
    assert_eq!(
        q(&mut s, "SELECT count(*) FROM pg_prepared_statements"),
        "0"
    );
}

#[test]
fn review_regressions_gaps_srfs_explain_functions_and_wire_utility() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE SCHEMA s1;
         CREATE TYPE s1.status AS ENUM ('open', 'closed');
         CREATE DOMAIN s1.pos AS INT CHECK (VALUE > 0);
         CREATE TABLE docs (id INT PRIMARY KEY, body TEXT);
         INSERT INTO docs VALUES (1, 'hello');",
    );

    // 1. Parameter numbering gap -> 42P18
    assert_eq!(code(&mut s, "PREPARE p_gap AS SELECT $2 + 1"), "42P18");
    // Explicit declaration covers gap cleanly
    run(&mut s, "PREPARE p_gap_decl (text, int) AS SELECT $2 + 1");
    assert_eq!(q(&mut s, "EXECUTE p_gap_decl('x', 41)"), "42");

    // 2. SRF and GROUPING rejected in EXECUTE parameter expressions
    run(&mut s, "PREPARE p_one (int) AS SELECT $1");
    assert_eq!(
        code(&mut s, "EXECUTE p_one(generate_series(1, 2))"),
        "0A000"
    );
    assert_eq!(code(&mut s, "EXECUTE p_one(grouping(1))"), "42803");

    // 3. Domain/enum canonicalization survives search_path changes
    run(
        &mut s,
        "SET search_path = s1, public;
         PREPARE p_s1_enum (status) AS SELECT $1;
         PREPARE p_s1_dom (pos) AS SELECT $1;
         SET search_path = public;",
    );
    assert_eq!(rows(&mut s, "EXECUTE p_s1_enum('open')"), "open");
    assert_eq!(code(&mut s, "EXECUTE p_s1_enum('bogus')"), "22P02");
    assert_eq!(q(&mut s, "EXECUTE p_s1_dom(5)"), "5");
    assert_eq!(code(&mut s, "EXECUTE p_s1_dom(0)"), "23514");

    // 4. EXPLAIN EXECUTE validates dropped table after PREPARE
    run(
        &mut s,
        "CREATE TABLE ephem (id INT);
         PREPARE p_ephem (int) AS SELECT id FROM ephem WHERE id = $1;
         DROP TABLE ephem;",
    );
    assert_eq!(code(&mut s, "EXPLAIN EXECUTE p_ephem(1)"), "42P01");

    // 5. Failed EXECUTE does not increment custom_plans
    run(&mut s, "PREPARE p_div (int) AS SELECT 10 / $1");
    assert_eq!(code(&mut s, "EXECUTE p_div(0)"), "22012");
    assert_eq!(
        q(
            &mut s,
            "SELECT custom_plans FROM pg_prepared_statements WHERE name = 'p_div'"
        ),
        "0"
    );
    assert_eq!(q(&mut s, "EXECUTE p_div(2)"), "5");
    assert_eq!(
        q(
            &mut s,
            "SELECT custom_plans FROM pg_prepared_statements WHERE name = 'p_div'"
        ),
        "1"
    );

    // 6. Wire-registered utility statement (e.g. `EXECUTE self`) cannot recurse or run via SQL EXECUTE
    let recursive = kvist_sql::parse_one("EXECUTE self_loop").unwrap();
    s.register_wire_prepared(
        "self_loop".into(),
        "EXECUTE self_loop".into(),
        recursive,
        Vec::new(),
        &[],
    );
    assert_eq!(code(&mut s, "EXECUTE self_loop"), "0A000");
    assert_eq!(code(&mut s, "EXPLAIN EXECUTE self_loop"), "0A000");

    // 7. PREPARE / EXECUTE INTO / DEALLOCATE inside PL/pgSQL functions propagate to session
    run(
        &mut s,
        "CREATE FUNCTION prep_and_run() RETURNS INT LANGUAGE plpgsql AS $$
         DECLARE v INT;
         BEGIN
             PREPARE fn_plan (int) AS SELECT id * $1 FROM docs WHERE id = 1;
             EXECUTE 'EXECUTE fn_plan(7)' INTO v;
             RETURN v;
         END $$;",
    );
    assert_eq!(q(&mut s, "SELECT prep_and_run()"), "7");
    // Prepared statement created inside the function persists in the session!
    assert_eq!(q(&mut s, "EXECUTE fn_plan(9)"), "9");

    run(
        &mut s,
        "CREATE FUNCTION drop_fn_plan() RETURNS VOID LANGUAGE plpgsql AS $$
         BEGIN
             DEALLOCATE fn_plan;
         END $$;",
    );
    run(&mut s, "SELECT drop_fn_plan()");
    assert_eq!(code(&mut s, "EXECUTE fn_plan(9)"), "26000");

    // 8. PL/pgSQL dynamic EXECUTE of a non-returning prepared statement with INTO fails with 42601
    run(
        &mut s,
        "PREPARE ins_doc (int, text) AS INSERT INTO docs VALUES ($1, $2);
         CREATE FUNCTION bad_into() RETURNS INT LANGUAGE plpgsql AS $$
         DECLARE v INT;
         BEGIN
             EXECUTE 'EXECUTE ins_doc(99, ''nope'')' INTO v;
             RETURN v;
         END $$;",
    );
    assert_eq!(code(&mut s, "SELECT bad_into()"), "42601");
}
