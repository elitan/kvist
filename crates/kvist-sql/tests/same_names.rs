//! Tables of the same name in different schemas, in one statement. The expected results are those of
//! PostgreSQL 18.

mod common;

use common::{code, q, run, sess, store, store_views};
use kvist_sql::catalog::{TableSchema, table_catalog_key};
use kvist_sql::{DataType, Session, Value, parse_one};

const TABLES: &str = "CREATE SCHEMA sales; CREATE SCHEMA archive;
    CREATE TABLE sales.orders (id int PRIMARY KEY, customer int, total int, state text);
    CREATE TABLE archive.orders (id int PRIMARY KEY, customer int, total int, state text);
    CREATE TABLE orders (id int PRIMARY KEY, customer int, total int, state text);
    INSERT INTO sales.orders VALUES (1, 7, 10, 'new'), (2, 3, 20, 'new'), (3, 7, 30, 'new'),
        (4, 4, 40, 'new'), (9, 3, 90, 'new');
    INSERT INTO archive.orders VALUES (1, 7, 11, 'a'), (2, 7, 22, 'a'), (3, 4, 30, 'a'),
        (5, 3, 55, 'a'), (9, 9, 99, 'a');
    INSERT INTO orders VALUES (1, 7, 100, 'p'), (2, 7, 200, 'p'), (3, 4, 300, 'p');";

fn orders() -> Session {
    let mut s = sess(&store());
    run(&mut s, TABLES);
    s
}

#[test]
fn delete_only_deletes_the_rows_that_exist_in_the_other_table() {
    let mut s = orders();
    run(
        &mut s,
        "DELETE FROM sales.orders WHERE EXISTS (SELECT 1 FROM archive.orders
         WHERE archive.orders.id = sales.orders.id AND archive.orders.customer = 7)",
    );
    assert_eq!(
        q(&mut s, "SELECT id FROM sales.orders ORDER BY id"),
        "3;4;9"
    );
}

const JOIN: &str = "FROM sales.orders JOIN archive.orders ON sales.orders.id = archive.orders.id";

/// The golden tests have many more, with the results of PostgreSQL.
#[test]
fn no_name_is_taken_for_the_table_of_another_schema() {
    let mut s = orders();
    for (sql, want) in [
        (
            "DELETE FROM sales.orders WHERE archive.orders.id = 1",
            "42P01",
        ),
        (
            "UPDATE sales.orders SET total = public.orders.total",
            "42P01",
        ),
        ("SELECT archive.orders.* FROM sales.orders", "42P01"),
        (
            "SELECT id FROM sales.orders GROUP BY archive.orders.id",
            "42P01",
        ),
        (
            "SELECT orders.id FROM sales.orders, archive.orders",
            "42P09",
        ),
        (
            "DELETE FROM sales.orders WHERE other.sales.orders.id = 1",
            "0A000",
        ),
        (
            "DELETE FROM sales.orders WHERE a.b.sales.orders.id = 1",
            "42601",
        ),
        (
            "CREATE INDEX i ON sales.orders ((archive.orders.id + 1))",
            "42P01",
        ),
        (
            "ALTER TABLE sales.orders ADD CHECK (archive.orders.id > 0)",
            "42P01",
        ),
    ] {
        assert_eq!(code(&mut s, sql), want, "{sql}");
    }
    let database = s.database().to_string();
    let sql = format!("DELETE FROM sales.orders WHERE {database}.sales.orders.id = 1");
    run(&mut s, &sql);
    assert_eq!(q(&mut s, "SELECT count(*) FROM sales.orders"), "4");
}

#[test]
fn a_prepared_statement_with_parameters_reads_the_right_table() {
    let mut s = orders();
    let sql = format!(
        "SELECT sales.orders.id, archive.orders.state {JOIN} WHERE archive.orders.customer = $1"
    );
    let stmt = parse_one(&sql).unwrap();
    assert_eq!(
        s.parameter_types(&stmt, &[]).unwrap(),
        [Some(DataType::Int4)]
    );
    for (customer, want) in [(7, 2), (9, 1), (3, 0)] {
        let rows = s
            .execute_stmt(&stmt, &[Value::Int64(customer)])
            .unwrap()
            .rows;
        assert_eq!(rows.len(), want, "{customer}");
    }
    // Which table this is depends on the search path of each run.
    run(&mut s, "SET search_path = sales");
    let sql = "SELECT count(*) FROM orders WHERE EXISTS (SELECT 1 FROM archive.orders
        WHERE archive.orders.id = $1 AND archive.orders.id = sales.orders.id)";
    let stmt = parse_one(sql).unwrap();
    let res = s.execute_stmt(&stmt, &[Value::Int64(4)]).unwrap();
    assert_eq!(res.rows, [[Value::Int64(0)]]);
    run(&mut s, "SET search_path = public");
    let err = s.execute_stmt(&stmt, &[Value::Int64(4)]).unwrap_err();
    assert_eq!(err.sqlstate(), "42P01");
}

#[test]
fn copy_reads_the_right_table() {
    let mut s = orders();
    let sql = format!(
        "COPY (SELECT sales.orders.total, archive.orders.total {JOIN} ORDER BY sales.orders.id) TO STDOUT"
    );
    let mut out = s.begin_copy_out(&parse_one(&sql).unwrap()).unwrap();
    let mut rows = Vec::new();
    while let Some(part) = s.copy_out_rows(&mut out).unwrap() {
        rows.extend(part);
    }
    let want = [(10, 11), (20, 22), (30, 30), (90, 99)];
    let want = want.map(|(new, old)| [Value::Int64(new), Value::Int64(old)]);
    assert_eq!(rows, want);
}

#[test]
fn for_update_of_a_name_locks_all_tables_that_have_it() {
    let st = store();
    let mut s = sess(&st);
    run(&mut s, TABLES);
    run(&mut s, "BEGIN");
    q(
        &mut s,
        &format!("SELECT sales.orders.id {JOIN} WHERE sales.orders.id = 1 FOR UPDATE OF orders"),
    );
    let mut other = sess(&st);
    for table in ["sales.orders", "archive.orders"] {
        let sql = |id| format!("SELECT id FROM {table} WHERE id = {id} FOR UPDATE NOWAIT");
        assert_eq!(code(&mut other, &sql(1)), "55P03", "{table}");
        assert_eq!(q(&mut other, &sql(2)), "2", "{table}");
    }
}

/// Two tables of the same name get aliases that nobody may see.
#[test]
fn errors_and_plans_show_the_names_that_were_written() {
    let mut s = orders();
    for sql in [
        format!("SELECT sales.orders.nope {JOIN}"),
        format!("SELECT sales.orders.nope, $1 {JOIN}"),
        format!("SELECT sales.orders.id, archive.orders.id {JOIN} GROUP BY sales.orders.id"),
        format!("SELECT total {JOIN}"),
        format!("SELECT id / 0 {JOIN}"),
        format!("SELECT sales.orders.id::uuid {JOIN}"),
        format!("SELECT 1 {JOIN} JOIN archive.orders ON true"),
    ] {
        let err = s.execute_sql(&sql).unwrap_err();
        assert!(!format!("{err:?}").contains("\\0"), "{sql}: {err:?}");
    }
    let copy = parse_one(&format!("COPY (SELECT sales.orders.nope {JOIN}) TO STDOUT")).unwrap();
    let Err(err) = s.begin_copy_out(&copy) else {
        panic!("this column does not exist");
    };
    assert_eq!(err.sqlstate(), "42703");
    assert!(!format!("{err:?}").contains("\\0"), "{err:?}");
    let plan = q(
        &mut s,
        &format!("EXPLAIN SELECT * {JOIN} WHERE archive.orders.id = 1"),
    );
    assert!(plan.contains("orders") && !plan.contains('\0'), "{plan}");
    let res = s.execute_sql(&format!("SELECT * {JOIN}")).unwrap();
    let names: Vec<_> = res[0].columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names[..4], names[4..]);
}

/// Older versions stored the names in views and constraints as they were written.
#[test]
fn stored_names_of_older_versions_still_work() {
    let st = store();
    let mut s = sess(&st);
    run(&mut s, TABLES);
    let both = format!("SELECT sales.orders.total, archive.orders.total AS old {JOIN}");
    store_views(
        &st,
        &[
            (
                "one",
                "SELECT public.orders.id FROM orders WHERE public.orders.customer = 7",
            ),
            ("both", &both),
            (
                "unsure",
                "SELECT orders.id FROM orders WHERE EXISTS (SELECT 1 FROM archive.orders WHERE archive.orders.id = 5)",
            ),
        ],
    );
    assert_eq!(q(&mut s, "SELECT * FROM one ORDER BY id"), "1;2");
    assert_eq!(
        q(&mut s, "SELECT * FROM both ORDER BY old"),
        "10|11;20|22;30|30;90|99"
    );
    // It is not certain that they are two tables, so this is an error and never a wrong row.
    assert_eq!(code(&mut s, "SELECT * FROM unsure"), "42P01");

    run(&mut s, "CREATE TABLE c (id int, CHECK (id > 0))");
    let key = table_catalog_key("c");
    let raw = st.get("main", &key).unwrap().unwrap();
    let mut table: TableSchema = serde_json::from_slice(&raw).unwrap();
    let kvist_sql::ast::Expr::Binary { left, .. } = &mut table.check_constraints[0] else {
        panic!("{:?}", table.check_constraints);
    };
    **left = kvist_sql::ast::Expr::CompoundIdent(vec!["public".into(), "c".into(), "id".into()]);
    st.put("main", key, serde_json::to_vec(&table).unwrap())
        .unwrap();
    let mut s = sess(&st);
    run(&mut s, "INSERT INTO c VALUES (1)");
    assert_eq!(code(&mut s, "INSERT INTO c VALUES (0)"), "23514");
}

#[test]
fn unqualified_table_is_not_guessed_to_match_a_schema() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE SCHEMA s1; CREATE SCHEMA s2; CREATE SCHEMA s3;
         CREATE TABLE s1.a (id int PRIMARY KEY);
         CREATE TABLE s1.o (id int PRIMARY KEY, k int);
         CREATE TABLE s2.o (id int PRIMARY KEY, k int);
         CREATE TABLE s3.o (id int PRIMARY KEY, k int);
         INSERT INTO s1.a VALUES (1), (2), (3), (4);
         INSERT INTO s1.o VALUES (1, 10), (2, 20), (3, 10), (4, 30);
         INSERT INTO s2.o VALUES (1, 10), (2, 30), (3, 20), (5, 10);
         INSERT INTO s3.o VALUES (1, 20), (2, 10), (4, 10), (6, 30);",
    );
    // In `s2.o, o JOIN s1.a ON s2.o.id = s1.a.id`, `o` is `s3.o`, so `ON` cannot see the inner
    // `s2.o` before the comma and must correlate with the outer `s2.o` (keeps id = 5).
    run(&mut s, "SET search_path = s3, s1, s2");
    assert_eq!(
        code(
            &mut s,
            "SELECT s2.o.id, s3.o.id, s1.a.id FROM s2.o, o JOIN s1.a ON s2.o.id = s1.a.id",
        ),
        "42P01",
    );
    run(
        &mut s,
        "DELETE FROM s2.o WHERE EXISTS (SELECT 1 FROM s2.o, o JOIN s1.a ON s2.o.id = s1.a.id)",
    );
    assert_eq!(q(&mut s, "SELECT id FROM s2.o ORDER BY id"), "5");

    // Outer aggregate in `HAVING` when the inner table is unqualified (`o` is `s1.o`, not `s2.o`).
    run(&mut s, "INSERT INTO s2.o VALUES (1, 10), (2, 30), (3, 20)");
    run(&mut s, "SET search_path = s1, s2, s3");
    assert_eq!(
        q(
            &mut s,
            "SELECT s2.o.k FROM s2.o GROUP BY s2.o.k
             HAVING EXISTS (SELECT 1 FROM o WHERE o.id = count(s2.o.id)) ORDER BY 1",
        ),
        "10;20;30",
    );
    // When `o` resolves to `s2.o`, the aggregate belongs to the inner `WHERE` and must fail.
    run(&mut s, "SET search_path = s2, s1, s3");
    assert_eq!(
        code(
            &mut s,
            "SELECT s2.o.k FROM s2.o GROUP BY s2.o.k
             HAVING EXISTS (SELECT 1 FROM o WHERE o.id = count(s2.o.id))",
        ),
        "42803",
    );
    assert_eq!(
        code(&mut s, "SELECT 1 FROM o WHERE count(s2.o.id) > 0"),
        "42803"
    );
}

#[test]
fn parenthesized_and_comma_joins_isolate_their_on_scope() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE SCHEMA s1; CREATE SCHEMA s2; CREATE SCHEMA s3;
         CREATE TABLE s1.a (id int PRIMARY KEY);
         CREATE TABLE s2.b (id int PRIMARY KEY);
         CREATE TABLE s1.o (id int PRIMARY KEY);
         CREATE TABLE s2.o (id int PRIMARY KEY);
         CREATE TABLE s3.o (id int PRIMARY KEY);
         INSERT INTO s1.a VALUES (1), (2), (3), (4);
         INSERT INTO s2.b VALUES (1), (2), (3), (5);
         INSERT INTO s1.o VALUES (1), (2), (3), (4);
         INSERT INTO s2.o VALUES (1), (2), (3), (5);
         INSERT INTO s3.o VALUES (1), (2), (4), (6);",
    );
    // `o.id` inside `(s1.a JOIN s2.b ON ...)` refers to outer `s2.o`, not sibling `s3.o`.
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM s2.o
             WHERE EXISTS (SELECT 1 FROM s3.o, (s1.a JOIN s2.b ON o.id = s2.b.id))
             ORDER BY id",
        ),
        "1;2;3;5",
    );
    // `o.id` inside `(s3.o JOIN s1.a ON ...)` sees only `s3.o`, not sibling `s1.o`.
    assert_eq!(
        q(
            &mut s,
            "SELECT s1.o.id, s3.o.id
             FROM s1.o JOIN (s3.o JOIN s1.a ON o.id = s1.a.id) ON s1.o.id = s1.a.id
             ORDER BY 1, 2",
        ),
        "1|1;2|2;4|4",
    );
    // Comma-separated join binds tighter than comma: `o.id` sees only `s2.o`, not `s3.o`.
    assert_eq!(
        q(
            &mut s,
            "SELECT s3.o.id, s2.o.id, s1.a.id
             FROM s3.o, s2.o JOIN s1.a ON o.id = s1.a.id
             ORDER BY 1, 2, 3",
        ),
        "1|1|1;1|2|2;1|3|3;2|1|1;2|2|2;2|3|3;4|1|1;4|2|2;4|3|3;6|1|1;6|2|2;6|3|3",
    );
    // Duplicate table names across the group boundary are still rejected, and sibling tables
    // before the group are not visible inside its `ON`.
    assert_eq!(
        code(&mut s, "SELECT 1 FROM s1.o, (s1.o JOIN s1.a ON true)"),
        "42712"
    );
    assert_eq!(
        code(&mut s, "SELECT 1 FROM s1.o AS o, (s2.o JOIN s1.a ON true)"),
        "42712"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT s1.o.id, s2.o.id FROM s1.o JOIN (s2.o JOIN s1.a ON s1.o.id = s1.a.id) ON true"
        ),
        "42P01",
    );
}

#[test]
fn table_ddl_accepts_database_qualified_own_columns() {
    let mut s = sess(&store());
    run(&mut s, "CREATE SCHEMA extra");
    let db = s.database().to_string();
    run(
        &mut s,
        &format!("CREATE TABLE extra.chk4 (id int CHECK ({db}.extra.chk4.id > 0))"),
    );
    run(
        &mut s,
        &format!("ALTER TABLE extra.chk4 ADD CHECK ({db}.extra.chk4.id < 10)"),
    );
    run(
        &mut s,
        &format!(
            "CREATE INDEX chk4_idx ON extra.chk4 (({db}.extra.chk4.id + 1))
             WHERE {db}.extra.chk4.id > 0"
        ),
    );
    run(&mut s, "INSERT INTO extra.chk4 VALUES (1)");
    assert_eq!(code(&mut s, "INSERT INTO extra.chk4 VALUES (0)"), "23514");
    assert_eq!(code(&mut s, "INSERT INTO extra.chk4 VALUES (10)"), "23514");
    assert_eq!(
        code(
            &mut s,
            "CREATE TABLE extra.chk_other (id int CHECK (other_db.extra.chk_other.id > 0))",
        ),
        "0A000",
    );
    assert_eq!(
        code(
            &mut s,
            "CREATE TABLE extra.chk_five (id int CHECK (a.b.extra.chk_five.id > 0))",
        ),
        "42601",
    );
}

#[test]
fn whole_row_works_with_pg_catalog_table_in_from() {
    let mut s = orders();
    run(&mut s, "CREATE TABLE public.users (id int PRIMARY KEY)");
    assert_eq!(
        q(
            &mut s,
            "SELECT orders::text
             FROM sales.orders, pg_catalog.pg_class
             WHERE pg_catalog.pg_class.relname = 'users'
               AND pg_catalog.pg_class.relkind = 'r'
               AND EXISTS (SELECT 1 FROM archive.orders WHERE archive.orders.id = sales.orders.id)
             ORDER BY sales.orders.id LIMIT 2",
        ),
        "(1,7,10,new);(2,3,20,new)",
    );
    // A bare name that matches a column of `pg_class` still resolves to that column, not a row.
    run(
        &mut s,
        "CREATE TABLE sales.relname (id int); CREATE TABLE archive.relname (id int);
         INSERT INTO sales.relname VALUES (1); INSERT INTO archive.relname VALUES (1);",
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT relname
             FROM sales.relname, pg_catalog.pg_class
             WHERE pg_catalog.pg_class.relname = 'users'
               AND pg_catalog.pg_class.relkind = 'r'
               AND EXISTS (SELECT 1 FROM archive.relname WHERE archive.relname.id = sales.relname.id)",
        ),
        "users",
    );
}

#[test]
fn cte_in_subquery_does_not_hide_schema_qualified_optional_outer_row() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE SCHEMA sales; CREATE SCHEMA extra;
         CREATE TABLE sales.t1 (a int, b int);
         CREATE TABLE extra.other (id int PRIMARY KEY);
         INSERT INTO sales.t1 VALUES (1, 2);
         INSERT INTO extra.other VALUES (1);
         SET search_path = sales;",
    );
    let res = s
        .execute_sql(
            "SELECT (WITH t1 AS (SELECT 1 AS a) SELECT to_jsonb(sales.t1.*) FROM t1 LIMIT 1)
             FROM extra.other LEFT JOIN t1 ON t1.a = 77 LIMIT 1",
        )
        .unwrap();
    assert_eq!(res[0].rows, [[Value::Null]]);
    assert_eq!(
        q(
            &mut s,
            "SELECT (WITH t1 AS (SELECT 1 AS a) SELECT to_jsonb(t1.*) FROM t1 LIMIT 1)
             FROM extra.other LEFT JOIN t1 ON t1.a = 77 LIMIT 1",
        ),
        "{\"a\": 1}",
    );
}

#[test]
fn lateral_and_functions_in_join_groups_keep_preceding_tables_visible() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE SCHEMA s1; CREATE SCHEMA s2; CREATE SCHEMA s3;
         CREATE TABLE s1.a (id int PRIMARY KEY);
         CREATE TABLE s1.o (id int PRIMARY KEY, v int);
         CREATE TABLE s2.o (id int PRIMARY KEY, v int);
         CREATE TABLE s3.o (id int PRIMARY KEY, v int);
         INSERT INTO s1.a VALUES (1), (2);
         INSERT INTO s1.o VALUES (1, 10), (2, 20);
         INSERT INTO s2.o VALUES (1, 100), (2, 200);
         INSERT INTO s3.o VALUES (1, 1000), (2, 2000);",
    );
    // LATERAL and functions inside a group see both preceding tables and tables in the group, so
    // an unqualified `o` is ambiguous (42P09), while `ON` inside the group sees only the group.
    assert_eq!(
        code(
            &mut s,
            "SELECT s1.o.id, s2.o.id, z.q
             FROM s1.o, (s2.o JOIN LATERAL (SELECT o.v AS q) z ON true)",
        ),
        "42P09",
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT s1.o.id, s2.o.id, u
             FROM s1.o, (s2.o JOIN unnest(ARRAY[o.v]) u ON true)",
        ),
        "42P09",
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT s1.o.id, s2.o.id, g
             FROM s1.o, (s2.o JOIN generate_series(1, o.id) g ON true)",
        ),
        "42P09",
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT s1.o.id, s2.o.id, z.q
             FROM s1.o, (s2.o JOIN LATERAL (SELECT s2.o.v AS q) z ON o.id = s2.o.id)
             ORDER BY 1, 2",
        ),
        "1|1|100;1|2|200;2|1|100;2|2|200",
    );
    // Unqualified table before the comma: ambiguous inside parenthesized LATERAL, and works in a
    // comma join when `ON` references an explicit schema-qualified table after the comma.
    run(&mut s, "SET search_path = s1, s2, s3");
    assert_eq!(
        code(
            &mut s,
            "SELECT s1.o.id, s2.o.id, z.q
             FROM o, (s2.o JOIN LATERAL (SELECT o.v AS q) z ON true)",
        ),
        "42P09",
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT s1.o.id, s2.o.id, z.q
             FROM o, s2.o JOIN LATERAL (SELECT s1.o.v AS q) z ON s2.o.id = 1
             ORDER BY 1, 2",
        ),
        "1|1|10;2|1|20",
    );
    // Two-level nested groups: LATERAL sees all enclosing levels (42P09), while `ON` sees only
    // its own group.
    assert_eq!(
        code(
            &mut s,
            "SELECT s1.o.id, s2.o.id, s3.o.id, z.q
             FROM s1.o, (s2.o JOIN (s3.o JOIN LATERAL (SELECT o.v AS q) z ON true) ON true)",
        ),
        "42P09",
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT s1.o.id, s2.o.id, s3.o.id
             FROM s1.o, (s2.o JOIN (s3.o JOIN s1.a ON o.id = s1.a.id) ON s2.o.id = s1.a.id)
             ORDER BY 1, 2, 3",
        ),
        "1|1|1;1|2|2;2|1|1;2|2|2",
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT s1.o.id
             FROM s1.o, (s2.o JOIN (s3.o JOIN s1.a ON s1.o.id = s1.a.id) ON true)",
        ),
        "42P01",
    );
}
