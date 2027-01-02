//! PostgreSQL row-value comparisons against multi-column scalar subqueries (issue #513).

mod common;

use common::*;
use kvist_sql::Session;

fn setup_comments() -> Session {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE comments (id INT PRIMARY KEY, created_at TIMESTAMPTZ);
         INSERT INTO comments VALUES
           (1, '2026-01-01 10:00:00+00'),
           (2, '2026-01-02 10:00:00+00'),
           (3, '2026-01-02 10:00:00+00'),
           (4, '2026-01-03 10:00:00+00');
         CREATE TABLE empty_comments (id INT, created_at TIMESTAMPTZ);",
    );
    s
}

#[test]
fn issue_513_repro_and_all_operators_both_directions() {
    let mut s = setup_comments();

    // Exact issue #513 repro queries
    run(
        &mut s,
        "CREATE TABLE c2 (id INT, created_at TIMESTAMPTZ);
         INSERT INTO c2 VALUES
           (1, '2026-01-01 10:00:00+00'),
           (2, '2026-01-02 10:00:00+00');",
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM c2 WHERE (created_at, id) < (SELECT c.created_at, c.id FROM c2 AS c WHERE c.id = 2)"
        ),
        "1"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM c2 WHERE ROW(created_at, id) < (SELECT c.created_at, c.id FROM c2 AS c WHERE c.id = 2)"
        ),
        "1"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM c2 WHERE (created_at, id) = (SELECT c.created_at, c.id FROM c2 AS c WHERE c.id = 2)"
        ),
        "2"
    );

    // All 8 operators with tie on created_at between id=2 and id=3:
    // Pivot is id=3 ('2026-01-02 10:00:00+00', 3).
    // Row < pivot: 1, 2. Row = pivot: 3. Row > pivot: 4.
    for (op, expected) in [
        ("=", "3"),
        ("<>", "1;2;4"),
        ("!=", "1;2;4"),
        ("<", "1;2"),
        ("<=", "1;2;3"),
        (">", "4"),
        (">=", "3;4"),
        ("IS DISTINCT FROM", "1;2;4"),
        ("IS NOT DISTINCT FROM", "3"),
    ] {
        let sql = format!(
            "SELECT id FROM comments
             WHERE (created_at, id) {op} (SELECT c.created_at, c.id FROM comments AS c WHERE c.id = 3)
             ORDER BY id"
        );
        assert_eq!(q(&mut s, &sql), expected, "tuple op subquery: {op}");

        let sql = format!(
            "SELECT id FROM comments
             WHERE ROW(created_at, id) {op} (SELECT c.created_at, c.id FROM comments AS c WHERE c.id = 3)
             ORDER BY id"
        );
        assert_eq!(q(&mut s, &sql), expected, "ROW op subquery: {op}");
    }

    // Reversed direction: (SELECT ...) op (a, b) and (SELECT ...) op ROW(a, b)
    for (op, expected) in [
        ("=", "3"),
        ("<>", "1;2;4"),
        ("!=", "1;2;4"),
        ("<", "4"),
        ("<=", "3;4"),
        (">", "1;2"),
        (">=", "1;2;3"),
        ("IS DISTINCT FROM", "1;2;4"),
        ("IS NOT DISTINCT FROM", "3"),
    ] {
        let sql = format!(
            "SELECT id FROM comments
             WHERE (SELECT c.created_at, c.id FROM comments AS c WHERE c.id = 3) {op} (created_at, id)
             ORDER BY id"
        );
        assert_eq!(q(&mut s, &sql), expected, "subquery op tuple: {op}");

        let sql = format!(
            "SELECT id FROM comments
             WHERE (SELECT c.created_at, c.id FROM comments AS c WHERE c.id = 3) {op} ROW(created_at, id)
             ORDER BY id"
        );
        assert_eq!(q(&mut s, &sql), expected, "subquery op ROW: {op}");
    }

    // OPERATOR(...) syntax
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM comments
             WHERE (created_at, id) OPERATOR(pg_catalog.<) (SELECT c.created_at, c.id FROM comments AS c WHERE c.id = 3)
             ORDER BY id"
        ),
        "1;2"
    );
}

#[test]
fn single_col_nested_rows_regclass_and_subquery_vs_subquery_pg18() {
    let mut s = setup_comments();

    // PostgreSQL 18 rejects multi-column subquery vs multi-column subquery with 42601
    for op in [
        "=",
        "<>",
        "<",
        "<=",
        ">",
        ">=",
        "IS DISTINCT FROM",
        "IS NOT DISTINCT FROM",
    ] {
        let sql = format!(
            "SELECT (SELECT created_at, id FROM comments WHERE id = 1) {op} (SELECT created_at, id FROM comments WHERE id = 2)"
        );
        assert_eq!(code(&mut s, &sql), "42601", "subquery vs subquery {op}");
    }
    assert_eq!(
        code(
            &mut s,
            "SELECT (SELECT 1, 2) BETWEEN (SELECT 1, 1) AND (SELECT 2, 2)"
        ),
        "42601"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT (SELECT 1, 2) BETWEEN SYMMETRIC (SELECT 1, 1) AND (SELECT 2, 2)"
        ),
        "42601"
    );

    // 1-column (SELECT x) op (SELECT y) keeps full scalar semantics, including regclass
    assert_eq!(
        q(
            &mut s,
            "SELECT (SELECT id FROM comments WHERE id = 1) < (SELECT id FROM comments WHERE id = 2)"
        ),
        "t"
    );
    run(&mut s, "CREATE TABLE rt (id INT);");
    assert_eq!(
        q(&mut s, "SELECT (SELECT 'rt'::regclass) = (SELECT 'rt')"),
        "t"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT (SELECT 'rt'::regclass) = (SELECT 'rt'::text)"
        ),
        "t"
    );

    // 1-column ROW(a) op (SELECT x ...) and reversed
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM comments WHERE ROW(id) < (SELECT c.id FROM comments c WHERE c.id = 3) ORDER BY id"
        ),
        "1;2"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM comments WHERE (SELECT c.id FROM comments c WHERE c.id = 3) > ROW(id) ORDER BY id"
        ),
        "1;2"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM comments WHERE ROW(id) IS NOT DISTINCT FROM (SELECT c.id FROM comments c WHERE c.id = 3)"
        ),
        "3"
    );

    // Whole-row t.* in ROW(t.*) compared against multi-column subquery
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM comments WHERE ROW(comments.*) < (SELECT c.id, c.created_at FROM comments c WHERE c.id = 3) ORDER BY id"
        ),
        "1;2"
    );

    // Nested row values
    assert_eq!(
        q(&mut s, "SELECT (ROW(1, 2), 3) < (SELECT ROW(1, 2), 4)"),
        "t"
    );
    assert_eq!(
        q(&mut s, "SELECT (ROW(1, 2), 3) < (SELECT ROW(1, 3), 0)"),
        "t"
    );
    assert_eq!(
        q(&mut s, "SELECT (ROW(1, 2), 3) = (SELECT ROW(1, 2), 3)"),
        "t"
    );
    assert_eq!(
        q(&mut s, "SELECT (ROW(1, 2), 3) = (SELECT ROW(1, 2), 4)"),
        "f"
    );

    // BETWEEN and IN with subqueries
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM comments
             WHERE (created_at, id) BETWEEN
               (SELECT created_at, id FROM comments WHERE id = 2)
               AND (SELECT created_at, id FROM comments WHERE id = 3)
             ORDER BY id"
        ),
        "2;3"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM comments
             WHERE (created_at, id) IN (
               (SELECT created_at, id FROM comments WHERE id = 1),
               (SELECT created_at, id FROM comments WHERE id = 4)
             )
             ORDER BY id"
        ),
        "1;4"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM comments
             WHERE (created_at, id) < (VALUES ('2026-01-02 10:00:00+00'::timestamptz, 3))
             ORDER BY id"
        ),
        "1;2"
    );
}

#[test]
fn zero_rows_and_null_semantics() {
    let mut s = setup_comments();

    // 0-row subquery produces a row of NULLs: =, <>, <, <=, >, >= all yield NULL
    for op in ["=", "<>", "<", "<=", ">", ">="] {
        let sql = format!("SELECT (1, 2) {op} (SELECT id, id FROM empty_comments)");
        assert_eq!(q(&mut s, &sql), "NULL", "0-row {op}");

        let sql_rev = format!("SELECT (SELECT id, id FROM empty_comments) {op} (1, 2)");
        assert_eq!(q(&mut s, &sql_rev), "NULL", "0-row reversed {op}");
    }

    // NOT / IS NULL / COALESCE around 0-row comparison
    assert_eq!(
        q(
            &mut s,
            "SELECT ((1, 2) < (SELECT id, id FROM empty_comments)) IS NULL,
                    NOT ((1, 2) = (SELECT id, id FROM empty_comments)),
                    COALESCE((1, 2) < (SELECT id, id FROM empty_comments), false)"
        ),
        "t|NULL|f"
    );

    // 0-row subquery with IS [NOT] DISTINCT FROM (PG 17/18 semantics):
    // (1, 2) IS DISTINCT FROM (NULL, NULL) => TRUE
    // (NULL, NULL) IS DISTINCT FROM (NULL, NULL) => FALSE
    // (NULL, 2) IS DISTINCT FROM (NULL, NULL) => TRUE
    assert_eq!(
        q(
            &mut s,
            "SELECT (1, 2) IS DISTINCT FROM (SELECT id, id FROM empty_comments)"
        ),
        "t"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT (1, 2) IS NOT DISTINCT FROM (SELECT id, id FROM empty_comments)"
        ),
        "f"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT (NULL::int, NULL::int) IS DISTINCT FROM (SELECT id, id FROM empty_comments)"
        ),
        "f"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT (NULL::int, NULL::int) IS NOT DISTINCT FROM (SELECT id, id FROM empty_comments)"
        ),
        "t"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT (NULL::int, 2) IS DISTINCT FROM (SELECT id, id FROM empty_comments)"
        ),
        "t"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT (NULL::int, 2) IS NOT DISTINCT FROM (SELECT id, id FROM empty_comments)"
        ),
        "f"
    );
    // Reversed
    assert_eq!(
        q(
            &mut s,
            "SELECT (SELECT id, id FROM empty_comments) IS DISTINCT FROM (NULL::int, NULL::int)"
        ),
        "f"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT (SELECT id, id FROM empty_comments) IS NOT DISTINCT FROM (NULL::int, NULL::int)"
        ),
        "t"
    );

    // NULL elements inside tuples: exact PostgreSQL 3-valued lexicographic logic
    let cases = [
        ("SELECT (1, NULL::int) < (SELECT 2, 0)", "t"),
        ("SELECT (1, NULL::int) < (SELECT 1, 0)", "NULL"),
        ("SELECT (NULL::int, 1) < (SELECT 2, 0)", "NULL"),
        ("SELECT (1, NULL::int) <= (SELECT 2, 0)", "t"),
        ("SELECT (1, NULL::int) <= (SELECT 1, 0)", "NULL"),
        ("SELECT (1, NULL::int) > (SELECT 0, 99)", "t"),
        ("SELECT (1, NULL::int) > (SELECT 1, 99)", "NULL"),
        ("SELECT (1, NULL::int) >= (SELECT 0, 99)", "t"),
        ("SELECT (1, NULL::int) >= (SELECT 1, 99)", "NULL"),
        ("SELECT (1, NULL::int) = (SELECT 2, 0)", "f"),
        ("SELECT (1, NULL::int) = (SELECT 1, 0)", "NULL"),
        ("SELECT (NULL::int, 1) = (SELECT 1, 2)", "f"),
        ("SELECT (NULL::int, 1) = (SELECT 1, 1)", "NULL"),
        ("SELECT (1, NULL::int) <> (SELECT 2, 0)", "t"),
        ("SELECT (1, NULL::int) <> (SELECT 1, 0)", "NULL"),
        ("SELECT (NULL::int, 1) <> (SELECT 1, 2)", "t"),
        ("SELECT (NULL::int, 1) <> (SELECT 1, 1)", "NULL"),
        (
            "SELECT (1, NULL::int) IS DISTINCT FROM (SELECT 1, NULL::int)",
            "f",
        ),
        (
            "SELECT (1, NULL::int) IS NOT DISTINCT FROM (SELECT 1, NULL::int)",
            "t",
        ),
        ("SELECT (1, NULL::int) IS DISTINCT FROM (SELECT 1, 0)", "t"),
        (
            "SELECT (1, NULL::int) IS NOT DISTINCT FROM (SELECT 1, 0)",
            "f",
        ),
        // Subquery containing NULLs
        ("SELECT (1, 0) < (SELECT 2, NULL::int)", "t"),
        ("SELECT (1, 0) < (SELECT 1, NULL::int)", "NULL"),
        ("SELECT (1, 0) = (SELECT 2, NULL::int)", "f"),
        ("SELECT (1, 0) = (SELECT 1, NULL::int)", "NULL"),
    ];
    for (sql, expected) in cases {
        assert_eq!(q(&mut s, sql), expected, "{sql}");
    }
}

#[test]
fn errors_cardinality_arity_and_type_mismatch() {
    let mut s = setup_comments();

    // > 1 row returned => SQLSTATE 21000
    for sql in [
        "SELECT id FROM comments WHERE (created_at, id) < (SELECT created_at, id FROM comments)",
        "SELECT id FROM comments WHERE (SELECT created_at, id FROM comments) < (created_at, id)",
        "SELECT id FROM comments WHERE (created_at, id) = (SELECT created_at, id FROM comments)",
        "SELECT id FROM comments WHERE (created_at, id) IS DISTINCT FROM (SELECT created_at, id FROM comments)",
        "SELECT (1, 2) = (SELECT 1, 2 UNION ALL SELECT 1, 2)",
    ] {
        assert_eq!(code(&mut s, sql), "21000", "expected 21000: {sql}");
    }

    // Empty outer table does NOT trigger runtime 21000 (subquery not needed)
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM empty_comments WHERE (created_at, id) < (SELECT created_at, id FROM comments)"
        ),
        ""
    );

    // Column count / arity mismatch => SQLSTATE 42601 (even if subquery has >1 rows or 0 rows!)
    for sql in [
        "SELECT id FROM comments WHERE (created_at, id) < (SELECT id FROM comments WHERE id = 2)",
        "SELECT id FROM comments WHERE (created_at, id) < (SELECT created_at, id, id FROM comments WHERE id = 2)",
        "SELECT id FROM comments WHERE (SELECT id FROM comments WHERE id = 2) < (created_at, id)",
        "SELECT id FROM comments WHERE (SELECT created_at, id, id FROM comments WHERE id = 2) < (created_at, id)",
        "SELECT (1, 2) IS DISTINCT FROM (SELECT 1)",
        "SELECT (1, 2) IS NOT DISTINCT FROM (SELECT 1, 2, 3)",
        "SELECT ROW(1) = (SELECT 1, 2)",
        "SELECT (SELECT 1, 2) = (SELECT 1)",
        "SELECT (SELECT 1) = (SELECT 1, 2)",
        // Arity error takes precedence over >1 row (21000)
        "SELECT id FROM comments WHERE (created_at, id) < (SELECT id FROM comments)",
        // Arity error still reported when subquery returns 0 rows
        "SELECT (1, 2) = (SELECT id FROM empty_comments)",
    ] {
        assert_eq!(code(&mut s, sql), "42601", "expected 42601: {sql}");
    }

    // Incompatible column types => SQLSTATE 42883
    for sql in [
        "SELECT (1, 'hello'::text) < (SELECT 1, true)",
        "SELECT (1, true) = (SELECT 1, 2)",
        "SELECT (1, 'hello'::text) IS DISTINCT FROM (SELECT 1, true)",
        "SELECT (created_at, id) < (SELECT 'not-a-ts'::text, 2) FROM comments",
    ] {
        assert_eq!(code(&mut s, sql), "42883", "expected 42883: {sql}");
    }

    // Subquery in CHECK constraint still rejected (0A000)
    assert_eq!(
        code(
            &mut s,
            "CREATE TABLE bad_chk (a INT, b INT, CHECK ((a, b) < (SELECT 1, 2)))"
        ),
        "0A000"
    );
}

#[test]
fn correlated_subqueries_and_all_query_positions() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE scores (grp INT, ts INT, id INT PRIMARY KEY);
         INSERT INTO scores VALUES
           (1, 10, 1),
           (1, 20, 2),
           (1, 20, 3),
           (2, 5, 4),
           (2, 15, 5),
           (3, 1, 6);
         CREATE TABLE thresholds (grp INT PRIMARY KEY, min_ts INT, min_id INT);
         INSERT INTO thresholds VALUES (1, 20, 2), (2, 15, 5);",
    );

    // Correlated WHERE: compare against per-group threshold (grp=3 has 0 rows -> NULL -> excluded)
    assert_eq!(
        q(
            &mut s,
            "SELECT s.id FROM scores s
             WHERE (s.ts, s.id) >= (SELECT t.min_ts, t.min_id FROM thresholds t WHERE t.grp = s.grp)
             ORDER BY s.id"
        ),
        "2;3;5"
    );

    // Correlated SELECT target list (includes 0-row grp=3 -> NULL for =, TRUE for IS DISTINCT FROM)
    assert_eq!(
        q(
            &mut s,
            "SELECT s.id,
                    (s.ts, s.id) = (SELECT t.min_ts, t.min_id FROM thresholds t WHERE t.grp = s.grp),
                    (s.ts, s.id) IS DISTINCT FROM (SELECT t.min_ts, t.min_id FROM thresholds t WHERE t.grp = s.grp)
             FROM scores s
             ORDER BY s.id"
        ),
        "1|f|t;2|t|f;3|f|t;4|f|t;5|t|f;6|NULL|t"
    );

    // Correlated HAVING
    assert_eq!(
        q(
            &mut s,
            "SELECT s.grp FROM scores s
             GROUP BY s.grp
             HAVING (max(s.ts), max(s.id)) > (SELECT t.min_ts, t.min_id FROM thresholds t WHERE t.grp = s.grp)
             ORDER BY s.grp"
        ),
        "1"
    );

    // JOIN ON
    assert_eq!(
        q(
            &mut s,
            "SELECT s.id, t.grp
             FROM scores s
             JOIN thresholds t
               ON t.grp = s.grp
              AND (s.ts, s.id) <= (SELECT t2.min_ts, t2.min_id FROM thresholds t2 WHERE t2.grp = t.grp)
             ORDER BY s.id"
        ),
        "1|1;2|1;4|2;5|2"
    );

    // CASE WHEN
    assert_eq!(
        q(
            &mut s,
            "SELECT s.id,
                    CASE
                      WHEN (s.ts, s.id) < (SELECT t.min_ts, t.min_id FROM thresholds t WHERE t.grp = s.grp) THEN 'below'
                      WHEN (s.ts, s.id) = (SELECT t.min_ts, t.min_id FROM thresholds t WHERE t.grp = s.grp) THEN 'at'
                      WHEN (s.ts, s.id) > (SELECT t.min_ts, t.min_id FROM thresholds t WHERE t.grp = s.grp) THEN 'above'
                      ELSE 'none'
                    END
             FROM scores s
             ORDER BY s.id"
        ),
        "1|below;2|at;3|above;4|below;5|at;6|none"
    );

    // ORDER BY
    assert_eq!(
        q(
            &mut s,
            "SELECT s.id
             FROM scores s
             ORDER BY (s.ts, s.id) = (SELECT t.min_ts, t.min_id FROM thresholds t WHERE t.grp = 1) DESC NULLS LAST,
                      s.id ASC"
        ),
        "2;1;3;4;5;6"
    );

    // CTEs and VIEWs (also verifies view binding & deparsing!)
    assert_eq!(
        q(
            &mut s,
            "WITH pivot AS (SELECT ts, id FROM scores WHERE id = 2)
             SELECT id FROM scores WHERE (ts, id) > (SELECT ts, id FROM pivot) ORDER BY id"
        ),
        "3"
    );
    run(
        &mut s,
        "CREATE VIEW before_pivot AS
         SELECT id FROM scores
         WHERE (ts, id) < (SELECT s2.ts, s2.id FROM scores s2 WHERE s2.id = 2)",
    );
    assert_eq!(
        q(&mut s, "SELECT id FROM before_pivot ORDER BY id"),
        "1;4;5;6"
    );
    let def = q(&mut s, "SELECT pg_get_viewdef('before_pivot')");
    assert!(def.contains('<'), "viewdef should deparse cleanly: {def}");

    // EXPLAIN works without crashing
    run(
        &mut s,
        "EXPLAIN SELECT id FROM scores WHERE (ts, id) < (SELECT ts, id FROM scores WHERE id = 2)",
    );
}

#[test]
fn type_coercion_enums_and_prepared_params() {
    let mut s = setup_comments();

    // Cross-type numeric & temporal coercion: int4 vs int8, numeric vs int, timestamptz vs text literal
    assert_eq!(
        q(
            &mut s,
            "SELECT (1::int4, 2.5::numeric) = (SELECT 1::int8, 2.50::numeric)"
        ),
        "t"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT (1::int4, 2::int4) < (SELECT 1::int8, 2.5::numeric)"
        ),
        "t"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT ('2026-01-01 10:00:00+00', 1) < (SELECT created_at, id FROM comments WHERE id = 2)"
        ),
        "t"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT (created_at, id) = (SELECT '2026-01-02 10:00:00+00', 2) FROM comments WHERE id = 2"
        ),
        "t"
    );

    // Enum declaration order (NOT alphabetical order!) in row-vs-subquery comparisons
    run(
        &mut s,
        "CREATE TYPE priority AS ENUM ('low', 'medium', 'high');
         CREATE TABLE tasks (id INT PRIMARY KEY, p priority);
         INSERT INTO tasks VALUES (1, 'low'), (2, 'medium'), (3, 'high');",
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM tasks WHERE (p, id) < (SELECT p, id FROM tasks WHERE id = 2) ORDER BY id"
        ),
        "1"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM tasks WHERE (p, id) > (SELECT p, id FROM tasks WHERE id = 2) ORDER BY id"
        ),
        "3"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM tasks WHERE (p, id) = (SELECT 'medium', 2) ORDER BY id"
        ),
        "2"
    );
    // Untyped enum literals in ROW(...) validated & ranked against subquery's enum column
    assert_eq!(
        q(
            &mut s,
            "SELECT ('medium', 3) < (SELECT p, id FROM tasks WHERE id = 3)"
        ),
        "t"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT ('high', 3) > (SELECT p, id FROM tasks WHERE id = 2)"
        ),
        "t"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT ('bogus', 3) = (SELECT p, id FROM tasks WHERE id = 3)"
        ),
        "22P02"
    );
    // Wildcard subqueries with extra expressions, JOINs, and subquery-local CTEs
    assert_eq!(
        q(
            &mut s,
            "SELECT (3, 'medium'::priority, 1) < (SELECT t.*, 2 FROM tasks t WHERE id = 3)"
        ),
        "t"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT (3, 'medium'::priority) < (SELECT t.* FROM tasks t JOIN tasks t2 ON t2.id = t.id WHERE t.id = 3)"
        ),
        "t"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT (3, 'medium'::priority) < (WITH c AS (SELECT * FROM tasks) SELECT * FROM c WHERE id = 3)"
        ),
        "t"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT (3, 'medium'::priority) > (WITH c AS (SELECT * FROM tasks) SELECT * FROM c WHERE id = 3)"
        ),
        "f"
    );
    // Reversed direction with untyped literal
    assert_eq!(
        q(
            &mut s,
            "SELECT (SELECT p, id FROM tasks WHERE id = 3) > ('medium', 3)"
        ),
        "t"
    );
    assert_eq!(
        code(&mut s, "SELECT (1, 'high'::priority) = (SELECT 1, 'bogus')"),
        "22P02"
    );
    // Bug A: duplicate column names / unnamed ?column? in derived tables and CTEs
    assert_eq!(
        q(
            &mut s,
            "SELECT (1, 2, 'high'::priority) = (SELECT * FROM (SELECT 1, 2, p FROM tasks WHERE id = 3) sub)"
        ),
        "t"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT (1, 1, 'high'::priority) = (SELECT * FROM (SELECT 1, 2, p FROM tasks WHERE id = 3) sub)"
        ),
        "f"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT (1, 2, 'medium'::priority) < (SELECT * FROM (SELECT 1, 2, p FROM tasks WHERE id = 3) sub)"
        ),
        "t"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT (1, 2, 'high'::priority) = (SELECT * FROM (SELECT 1 AS x, 2 AS x, p FROM tasks WHERE id = 3) sub)"
        ),
        "t"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT (1, 2, 'medium'::priority) < (WITH c AS (SELECT 1, 2, p FROM tasks WHERE id = 3) SELECT * FROM c)"
        ),
        "t"
    );
    // Bug B: (t).* composite-star projection
    assert_eq!(
        q(
            &mut s,
            "SELECT (3, 'medium'::priority) < (SELECT (t).* FROM tasks t WHERE id = 3)"
        ),
        "t"
    );
    // Bug C: USING & NATURAL JOIN (both top-level and parenthesized)
    assert_eq!(
        q(
            &mut s,
            "SELECT (3, 'medium'::priority, 'medium'::priority) < (SELECT * FROM tasks t JOIN tasks t2 USING (id) WHERE id = 3)"
        ),
        "t"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT (3, 'medium'::priority) < (SELECT * FROM (tasks t1 NATURAL JOIN tasks t2) WHERE id = 3)"
        ),
        "t"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT (3, 'medium'::priority, 'medium'::priority) < (SELECT * FROM (tasks t1 JOIN tasks t2 USING (id)) WHERE id = 3)"
        ),
        "t"
    );
    // Mixed untyped timestamp literal + enum column in the same row comparison
    assert_eq!(
        q(
            &mut s,
            "SELECT ('2026-01-01 10:00:00+00', 'medium'::priority) < (SELECT c.created_at, t.p FROM comments c JOIN tasks t ON t.id = c.id WHERE c.id = 3)"
        ),
        "t"
    );
    // Arrays of composite types containing enums (both directions, < and =)
    run(
        &mut s,
        "CREATE TYPE prio_item AS (p priority);
         CREATE TABLE prio_bags (id INT PRIMARY KEY, items prio_item[]);
         INSERT INTO prio_bags VALUES (1, ARRAY[ROW('high'::priority)::prio_item]);",
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT (1, ARRAY[ROW('medium'::priority)::prio_item]) < (SELECT id, items FROM prio_bags WHERE id = 1)"
        ),
        "t"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT (SELECT id, items FROM prio_bags WHERE id = 1) > (1, ARRAY[ROW('medium'::priority)::prio_item])"
        ),
        "t"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT (1, ARRAY[ROW('high'::priority)::prio_item]) = (SELECT id, items FROM prio_bags WHERE id = 1)"
        ),
        "t"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT (1, ARRAY[ROW('high'::priority)::prio_item]) < (SELECT id, items FROM prio_bags WHERE id = 1)"
        ),
        "f"
    );

    // Prepared statements with parameters in subquery WHERE, row constructor, and subquery SELECT
    run(
        &mut s,
        "PREPARE page_before AS
           SELECT id FROM comments
           WHERE (created_at, id) < (SELECT c.created_at, c.id FROM comments c WHERE c.id = $1)
           ORDER BY created_at DESC, id DESC
           LIMIT $2;",
    );
    assert_eq!(q(&mut s, "EXECUTE page_before(4, 2)"), "3;2");
    assert_eq!(q(&mut s, "EXECUTE page_before(3, 5)"), "2;1");

    run(
        &mut s,
        "PREPARE row_params AS
           SELECT ($1, $2) < (SELECT c.created_at, c.id FROM comments c WHERE c.id = 2);",
    );
    assert_eq!(
        q(&mut s, "EXECUTE row_params('2026-01-01 10:00:00+00', 99)"),
        "t"
    );
    assert_eq!(
        q(&mut s, "EXECUTE row_params('2026-01-02 10:00:00+00', 2)"),
        "f"
    );

    run(
        &mut s,
        "PREPARE subquery_select_params AS
           SELECT id FROM comments
           WHERE (created_at, id) < (SELECT $1, $2)
           ORDER BY id;",
    );
    assert_eq!(
        q(
            &mut s,
            "EXECUTE subquery_select_params('2026-01-02 10:00:00+00', 3)"
        ),
        "1;2"
    );
}

#[test]
fn keyset_pagination_with_indexes_and_large_table_safety() {
    let mut s = sess(&store());
    // Exceed parallel_filter::MIN_ROWS (200 in test builds) and add composite/secondary indexes
    // to verify index / parallel-filter / top-k fast paths are completely safe.
    run(
        &mut s,
        "CREATE TABLE feed (
           id INT PRIMARY KEY,
           bucket INT NOT NULL,
           created_at TIMESTAMPTZ NOT NULL
         );
         CREATE INDEX feed_created_id ON feed (created_at, id);
         CREATE INDEX feed_bucket ON feed (bucket);
         INSERT INTO feed
         SELECT g, g % 5, '2026-01-01 00:00:00+00'::timestamptz + ((g / 3) || ' minutes')::interval
         FROM generate_series(1, 500) g;",
    );

    // Keyset pagination: 5 rows strictly before cursor id=250 in (created_at DESC, id DESC)
    assert_eq!(
        q(
            &mut s,
            "SELECT id
             FROM feed
             WHERE (created_at, id) < (SELECT f.created_at, f.id FROM feed f WHERE f.id = 250)
             ORDER BY created_at DESC, id DESC
             LIMIT 5"
        ),
        "249;248;247;246;245"
    );

    // Combined with indexed predicate on bucket (tests subqueries_can_wait + index scan + residual filter)
    assert_eq!(
        q(
            &mut s,
            "SELECT id
             FROM feed
             WHERE bucket = 0
               AND (created_at, id) < (SELECT f.created_at, f.id FROM feed f WHERE f.id = 25)
             ORDER BY id"
        ),
        "5;10;15;20"
    );

    // Cheap predicate rejects all rows -> subquery returning >1 row must not fail
    assert_eq!(
        q(
            &mut s,
            "SELECT id
             FROM feed
             WHERE bucket = 999
               AND (created_at, id) < (SELECT f.created_at, f.id FROM feed f)"
        ),
        ""
    );
}
