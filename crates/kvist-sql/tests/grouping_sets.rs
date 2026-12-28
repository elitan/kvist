//! PostgreSQL `GROUP BY ROLLUP`, `CUBE`, `GROUPING SETS`, `GROUP BY [ALL | DISTINCT]`,
//! and `GROUPING(...)` bitmask integration tests.

mod common;

use common::{code, rows, run, sess, store};
use kvist_sql::{DataType, Session};

fn emp_session() -> Session {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE emp (
            id INT PRIMARY KEY,
            region TEXT,
            dept TEXT,
            role TEXT,
            salary INT NOT NULL
        );
        INSERT INTO emp VALUES
            (1, 'us', 'eng', 'ic', 100),
            (2, 'us', 'eng', 'ic', 120),
            (3, 'us', 'eng', 'mgr', 200),
            (4, 'us', 'sales', 'ic', 80),
            (5, 'eu', 'eng', 'ic', 110),
            (6, 'eu', 'sales', 'mgr', 150);",
    );
    s
}

#[test]
fn rollup_basic_and_grouping_bitmask() {
    let mut s = emp_session();
    let res = s
        .execute_sql(
            "SELECT dept, role, GROUPING(dept), GROUPING(role), GROUPING(dept, role) AS gmask,
                    COUNT(*) AS cnt, SUM(salary) AS total
             FROM emp
             GROUP BY ROLLUP (dept, role)
             ORDER BY GROUPING(dept), dept, GROUPING(role), role",
        )
        .unwrap();

    // Verify column metadata: default name `grouping` and type `INT4`.
    assert_eq!(res[0].columns[2].name, "grouping");
    assert_eq!(res[0].columns[2].data_type, DataType::Int4);
    assert_eq!(res[0].columns[4].name, "gmask");
    assert_eq!(res[0].columns[4].data_type, DataType::Int4);

    assert_eq!(
        rows(
            &mut s,
            "SELECT dept, role, GROUPING(dept), GROUPING(role), GROUPING(dept, role),
                    COUNT(*), SUM(salary)
             FROM emp
             GROUP BY ROLLUP (dept, role)
             ORDER BY GROUPING(dept), dept, GROUPING(role), role",
        ),
        "\
eng|ic|0|0|0|3|330
eng|mgr|0|0|0|1|200
eng|~|0|1|1|4|530
sales|ic|0|0|0|1|80
sales|mgr|0|0|0|1|150
sales|~|0|1|1|2|230
~|~|1|1|3|6|760"
    );
}

#[test]
fn rollup_composite_and_combined_with_plain_column() {
    let mut s = emp_session();

    // Composite tuple `(dept, role)` counts as one rollup step: (region, dept, role), (region), ().
    assert_eq!(
        rows(
            &mut s,
            "SELECT region, dept, role, GROUPING(region, dept, role), COUNT(*)
             FROM emp
             GROUP BY ROLLUP (region, (dept, role))
             ORDER BY GROUPING(region, dept, role), region, dept, role",
        ),
        "\
eu|eng|ic|0|1
eu|sales|mgr|0|1
us|eng|ic|0|2
us|eng|mgr|0|1
us|sales|ic|0|1
eu|~|~|3|2
us|~|~|3|4
~|~|~|7|6"
    );

    // Cartesian product: `GROUP BY region, ROLLUP (dept, role)` -> (region, dept, role), (region, dept), (region).
    assert_eq!(
        rows(
            &mut s,
            "SELECT region, dept, role, GROUPING(region, dept, role), SUM(salary)
             FROM emp
             GROUP BY region, ROLLUP (dept, role)
             ORDER BY region, GROUPING(dept, role), dept, role",
        ),
        "\
eu|eng|ic|0|110
eu|sales|mgr|0|150
eu|eng|~|1|110
eu|sales|~|1|150
eu|~|~|3|260
us|eng|ic|0|220
us|eng|mgr|0|200
us|sales|ic|0|80
us|eng|~|1|420
us|sales|~|1|80
us|~|~|3|500"
    );
}

#[test]
fn cube_two_and_three_dimensions_and_composite() {
    let mut s = emp_session();

    assert_eq!(
        rows(
            &mut s,
            "SELECT dept, role, GROUPING(dept, role), COUNT(*), SUM(salary)
             FROM emp
             GROUP BY CUBE (dept, role)
             ORDER BY GROUPING(dept, role), dept, role",
        ),
        "\
eng|ic|0|3|330
eng|mgr|0|1|200
sales|ic|0|1|80
sales|mgr|0|1|150
eng|~|1|4|530
sales|~|1|2|230
~|ic|2|4|410
~|mgr|2|2|350
~|~|3|6|760"
    );

    // 3-dimensional CUBE: 2^3 = 8 grouping sets -> masks 0..=7 all appear.
    assert_eq!(
        rows(
            &mut s,
            "SELECT DISTINCT GROUPING(region, dept, role) AS m
             FROM emp
             GROUP BY CUBE (region, dept, role)
             ORDER BY m",
        ),
        "0\n1\n2\n3\n4\n5\n6\n7"
    );

    // Composite tuple inside CUBE: CUBE((region, dept), role) -> masks 0, 1, 6, 7.
    assert_eq!(
        rows(
            &mut s,
            "SELECT DISTINCT GROUPING(region, dept, role) AS m
             FROM emp
             GROUP BY CUBE ((region, dept), role)
             ORDER BY m",
        ),
        "0\n1\n6\n7"
    );
}

#[test]
fn grouping_sets_empty_and_nested_and_cartesian() {
    let mut s = emp_session();

    // Explicit GROUPING SETS
    assert_eq!(
        rows(
            &mut s,
            "SELECT dept, role, GROUPING(dept, role), COUNT(*)
             FROM emp
             GROUP BY GROUPING SETS ((dept), (role), ())
             ORDER BY GROUPING(dept, role), dept, role",
        ),
        "\
eng|~|1|4
sales|~|1|2
~|ic|2|4
~|mgr|2|2
~|~|3|6"
    );

    // Empty grouping set `GROUP BY ()`
    assert_eq!(
        rows(&mut s, "SELECT COUNT(*), SUM(salary) FROM emp GROUP BY ()"),
        "6|760"
    );

    // Nested GROUPING SETS with ROLLUP and CUBE
    assert_eq!(
        rows(
            &mut s,
            "SELECT region, dept, role, GROUPING(region, dept, role), COUNT(*)
             FROM emp
             GROUP BY GROUPING SETS (ROLLUP(dept, role), CUBE(region))
             ORDER BY GROUPING(region, dept, role), region, dept, role",
        ),
        "\
eu|~|~|3|2
us|~|~|3|4
~|eng|ic|4|3
~|eng|mgr|4|1
~|sales|ic|4|1
~|sales|mgr|4|1
~|eng|~|5|4
~|sales|~|5|2
~|~|~|7|6
~|~|~|7|6"
    );

    // Cartesian product of two GROUPING SETS clauses
    assert_eq!(
        rows(
            &mut s,
            "SELECT region, dept, role, GROUPING(region, dept, role), COUNT(*)
             FROM emp
             GROUP BY GROUPING SETS ((region), ()), GROUPING SETS ((dept), (role))
             ORDER BY GROUPING(region, dept, role), region, dept, role",
        ),
        "\
eu|eng|~|1|1
eu|sales|~|1|1
us|eng|~|1|3
us|sales|~|1|1
eu|~|ic|2|1
eu|~|mgr|2|1
us|~|ic|2|3
us|~|mgr|2|1
~|eng|~|5|4
~|sales|~|5|2
~|~|ic|6|4
~|~|mgr|6|2"
    );
}

#[test]
fn group_by_all_vs_distinct() {
    let mut s = emp_session();

    // ALL (default): ROLLUP(dept), ROLLUP(dept) -> 4 grouping sets: (dept), (dept), (dept), ().
    // 2 depts * 3 + 1 grand total = 7 rows.
    assert_eq!(
        rows(
            &mut s,
            "SELECT dept, GROUPING(dept), COUNT(*)
             FROM emp
             GROUP BY ALL ROLLUP(dept), ROLLUP(dept)
             ORDER BY GROUPING(dept), dept",
        ),
        "\
eng|0|4
eng|0|4
eng|0|4
sales|0|2
sales|0|2
sales|0|2
~|1|6"
    );

    // Default omits ALL and matches ALL.
    assert_eq!(
        rows(
            &mut s,
            "SELECT COUNT(*) FROM (
                SELECT dept FROM emp GROUP BY ROLLUP(dept), ROLLUP(dept)
             ) sub",
        ),
        "7"
    );

    // DISTINCT: ROLLUP(dept), ROLLUP(dept) -> 2 grouping sets: (dept), () -> 3 rows.
    assert_eq!(
        rows(
            &mut s,
            "SELECT dept, GROUPING(dept), COUNT(*)
             FROM emp
             GROUP BY DISTINCT ROLLUP(dept), ROLLUP(dept)
             ORDER BY GROUPING(dept), dept",
        ),
        "\
eng|0|4
sales|0|2
~|1|6"
    );

    // PG 14+ doc example: GROUP BY DISTINCT ROLLUP(region, dept), ROLLUP(region, role)
    // Deduplicates to 5 grouping sets: (region,dept,role), (region,dept), (region,role), (region), ().
    assert_eq!(
        rows(
            &mut s,
            "SELECT GROUPING(region, dept, role) AS m, COUNT(*)
             FROM emp
             GROUP BY DISTINCT ROLLUP(region, dept), ROLLUP(region, role)
             ORDER BY m, region, dept, role",
        ),
        "\
0|1
0|1
0|2
0|1
0|1
1|1
1|1
1|3
1|1
2|1
2|1
2|3
2|1
3|2
3|4
7|6"
    );

    // Order-independent & intra-set duplicate deduplication under GROUP BY DISTINCT:
    // (dept, role), (role, dept), (dept, dept), (dept) -> 2 distinct sets: {dept, role}, {dept}.
    assert_eq!(
        rows(
            &mut s,
            "SELECT dept, role, GROUPING(dept, role), COUNT(*)
             FROM emp
             GROUP BY DISTINCT GROUPING SETS ((dept, role), (role, dept), (dept, dept), (dept))
             ORDER BY GROUPING(dept, role), dept, role",
        ),
        "\
eng|ic|0|3
eng|mgr|0|1
sales|ic|0|1
sales|mgr|0|1
eng|~|1|4
sales|~|1|2"
    );

    // Duplicate empty sets: ALL -> 2 rows, DISTINCT -> 1 row.
    assert_eq!(
        rows(
            &mut s,
            "SELECT COUNT(*) FROM emp GROUP BY ALL GROUPING SETS ((), ())",
        ),
        "6\n6"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT COUNT(*) FROM emp GROUP BY DISTINCT GROUPING SETS ((), ())",
        ),
        "6"
    );
}

#[test]
fn distinguishes_real_nulls_from_rolled_up_nulls() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE items (dept TEXT, role TEXT, amount INT);
         INSERT INTO items VALUES
            ('eng', 'ic', 10),
            ('eng', NULL, 20),
            (NULL, 'ic', 30),
            (NULL, NULL, 40);",
    );

    assert_eq!(
        rows(
            &mut s,
            "SELECT CASE WHEN GROUPING(dept) = 1 THEN '<ALL>' ELSE COALESCE(dept, '<NULL>') END AS d,
                    CASE WHEN GROUPING(role) = 1 THEN '<ALL>' ELSE COALESCE(role, '<NULL>') END AS r,
                    GROUPING(dept, role) AS g,
                    COUNT(*), SUM(amount)
             FROM items
             GROUP BY CUBE (dept, role)
             ORDER BY g, d, r",
        ),
        "\
<NULL>|<NULL>|0|1|40
<NULL>|ic|0|1|30
eng|<NULL>|0|1|20
eng|ic|0|1|10
<NULL>|<ALL>|1|2|70
eng|<ALL>|1|2|30
<ALL>|<NULL>|2|2|60
<ALL>|ic|2|2|40
<ALL>|<ALL>|3|4|100"
    );

    // Duplicate arguments in GROUPING(dept, dept) -> 0 when active, 3 when rolled up.
    assert_eq!(
        rows(
            &mut s,
            "SELECT dept, GROUPING(dept, dept), COUNT(*)
             FROM items
             GROUP BY ROLLUP (dept)
             ORDER BY GROUPING(dept), dept NULLS FIRST",
        ),
        "\
~|0|2
eng|0|2
~|3|4"
    );
}

#[test]
fn empty_table_semantics() {
    let st = store();
    let mut s = sess(&st);
    run(&mut s, "CREATE TABLE empty (a INT, b TEXT, v INT);");

    // GROUP BY () -> 1 row
    assert_eq!(
        rows(&mut s, "SELECT COUNT(*), SUM(v) FROM empty GROUP BY ()"),
        "0|~"
    );

    // Constant projection with GROUP BY () on empty table -> 1 row (must not hit streaming bypass!)
    assert_eq!(rows(&mut s, "SELECT 1 FROM empty GROUP BY ()"), "1");

    // ROLLUP(a) includes () -> 1 row (NULL, 1, 0)
    assert_eq!(
        rows(
            &mut s,
            "SELECT a, GROUPING(a), COUNT(*), SUM(v) FROM empty GROUP BY ROLLUP (a)",
        ),
        "~|1|0|~"
    );

    // CUBE(a, b) includes () -> 1 row (NULL, NULL, 3, 0)
    assert_eq!(
        rows(
            &mut s,
            "SELECT a, b, GROUPING(a, b), COUNT(*) FROM empty GROUP BY CUBE (a, b)",
        ),
        "~|~|3|0"
    );

    // GROUPING SETS ((a), (b)) has no empty set -> 0 rows
    assert_eq!(
        rows(
            &mut s,
            "SELECT a, b, COUNT(*) FROM empty GROUP BY GROUPING SETS ((a), (b))",
        ),
        ""
    );

    // GROUP BY a, ROLLUP(b) expands to [(a, b), (a)], no empty set -> 0 rows
    assert_eq!(
        rows(
            &mut s,
            "SELECT a, b, COUNT(*) FROM empty GROUP BY a, ROLLUP (b)",
        ),
        ""
    );

    // GROUPING SETS ((), ()) -> 2 rows; DISTINCT -> 1 row
    assert_eq!(
        rows(
            &mut s,
            "SELECT COUNT(*) FROM empty GROUP BY GROUPING SETS ((), ())",
        ),
        "0\n0"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT COUNT(*) FROM empty GROUP BY DISTINCT GROUPING SETS ((), ())",
        ),
        "0"
    );

    // HAVING filters out the empty-set row
    assert_eq!(
        rows(
            &mut s,
            "SELECT COUNT(*) FROM empty GROUP BY () HAVING COUNT(*) > 0",
        ),
        ""
    );
}

#[test]
fn having_order_limit_offset_distinct_filters_and_windows() {
    let mut s = emp_session();

    // HAVING GROUPING(dept) = 0 with ORDER BY, LIMIT, OFFSET
    assert_eq!(
        rows(
            &mut s,
            "SELECT dept, role, GROUPING(dept, role), SUM(salary)
             FROM emp
             GROUP BY ROLLUP (dept, role)
             HAVING GROUPING(dept) = 0 AND SUM(salary) >= 150
             ORDER BY GROUPING(dept, role), dept, role
             LIMIT 3 OFFSET 1",
        ),
        "\
eng|mgr|0|200
sales|mgr|0|150
eng|~|1|530"
    );

    // FILTER (WHERE ...), COUNT(DISTINCT ...), STRING_AGG with ORDER BY, ARRAY_AGG
    assert_eq!(
        rows(
            &mut s,
            "SELECT dept, GROUPING(dept),
                    COUNT(*) FILTER (WHERE salary >= 120) AS high_cnt,
                    COUNT(DISTINCT role) AS roles,
                    STRING_AGG(DISTINCT role, ',' ORDER BY role) AS role_list,
                    ARRAY_AGG(salary ORDER BY salary) AS salaries
             FROM emp
             GROUP BY ROLLUP (dept)
             ORDER BY GROUPING(dept), dept",
        ),
        "\
eng|0|2|2|ic,mgr|{100,110,120,200}
sales|0|1|2|ic,mgr|{80,150}
~|1|3|2|ic,mgr|{80,100,110,120,150,200}"
    );

    // Window functions over ROLLUP results, including PARTITION BY GROUPING(...)
    assert_eq!(
        rows(
            &mut s,
            "SELECT dept, role, GROUPING(dept, role) AS g, SUM(salary) AS s,
                    SUM(SUM(salary)) OVER (PARTITION BY GROUPING(dept, role)) AS level_sum,
                    ROW_NUMBER() OVER (PARTITION BY GROUPING(dept, role) ORDER BY dept, role) AS rn
             FROM emp
             GROUP BY ROLLUP (dept, role)
             ORDER BY g, rn",
        ),
        "\
eng|ic|0|330|760|1
eng|mgr|0|200|760|2
sales|ic|0|80|760|3
sales|mgr|0|150|760|4
eng|~|1|530|760|1
sales|~|1|230|760|2
~|~|3|760|760|1"
    );

    // SELECT DISTINCT deduplicates duplicate grouping-set outputs
    assert_eq!(
        rows(
            &mut s,
            "SELECT DISTINCT dept, COUNT(*)
             FROM emp
             GROUP BY GROUPING SETS ((dept), (dept))
             ORDER BY dept",
        ),
        "eng|4\nsales|2"
    );
}

#[test]
fn expression_grouping_sets_pk_dependency_and_plain_grouping_func() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE nums (id INT PRIMARY KEY, label TEXT NOT NULL, a INT, b INT);
         INSERT INTO nums VALUES
            (1, 'one', 1, 10),
            (2, 'two', 1, 20),
            (3, 'three', 2, 10);",
    );

    // Non-column expression grouping: `a + b`
    assert_eq!(
        rows(
            &mut s,
            "SELECT a + b, GROUPING(a + b), COUNT(*)
             FROM nums
             GROUP BY ROLLUP (a + b)
             ORDER BY GROUPING(a + b), 1",
        ),
        "\
11|0|1
12|0|1
21|0|1
~|1|3"
    );

    // Both `a` and `a + 1` as separate grouping sets: PG nulls whichever is not in the current set!
    assert_eq!(
        rows(
            &mut s,
            "SELECT a, a + 1, GROUPING(a), GROUPING(a + 1), COUNT(*)
             FROM nums
             GROUP BY GROUPING SETS ((a), (a + 1), ())
             ORDER BY GROUPING(a, a + 1), a, 2",
        ),
        "\
1|~|0|1|2
2|~|0|1|1
~|2|1|0|2
~|3|1|0|1
~|~|1|1|3"
    );

    // PK functional dependency (PG 18 intersection rule):
    // `GROUP BY ROLLUP (id)` omits `id` in `()`, so non-PK column `label` MUST fail with 42803!
    assert_eq!(
        code(
            &mut s,
            "SELECT id, label, COUNT(*) FROM nums GROUP BY ROLLUP (id)",
        ),
        "42803"
    );
    // When PK `id` IS present in EVERY grouping set (`GROUP BY id, ROLLUP (a)`), `label` is allowed!
    assert_eq!(
        rows(
            &mut s,
            "SELECT id, label, a, GROUPING(a), COUNT(*)
             FROM nums
             GROUP BY id, ROLLUP (a)
             ORDER BY id, GROUPING(a)",
        ),
        "\
1|one|1|0|1
1|one|~|1|1
2|two|1|0|1
2|two|~|1|1
3|three|2|0|1
3|three|~|1|1"
    );
    // Even when `label` is functionally dependent on PK `id`, `GROUPING(label)` MUST fail with 42803!
    assert_eq!(
        code(
            &mut s,
            "SELECT id, label, GROUPING(label) FROM nums GROUP BY id, ROLLUP (a)",
        ),
        "42803"
    );

    // Composite PK split across disjoint grouping sets MUST fail with 42803!
    run(
        &mut s,
        "CREATE TABLE comp (k1 INT, k2 INT, extra INT, label TEXT, PRIMARY KEY (k1, k2));
         INSERT INTO comp VALUES (1, 1, 10, 'a'), (1, 2, 20, 'b');",
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT k1, k2, label FROM comp GROUP BY GROUPING SETS ((k1), (k2))",
        ),
        "42803"
    );
    // Composite PK present in intersection of all sets allows `label`.
    assert_eq!(
        rows(
            &mut s,
            "SELECT k1, k2, label, extra, GROUPING(extra), COUNT(*)
             FROM comp
             GROUP BY k1, k2, ROLLUP (extra)
             ORDER BY k1, k2, GROUPING(extra)",
        ),
        "\
1|1|a|10|0|1
1|1|a|~|1|1
1|2|b|20|0|1
1|2|b|~|1|1"
    );

    // Ordered-set aggregate direct argument over an active non-column grouping expression
    assert_eq!(
        rows(
            &mut s,
            "SELECT a / 10.0, GROUPING(a / 10.0),
                    percentile_cont(a / 10.0) WITHIN GROUP (ORDER BY b)
             FROM nums
             GROUP BY ROLLUP (a / 10.0)
             ORDER BY GROUPING(a / 10.0), 1",
        ),
        "\
0.10000000000000000000|0|11
0.20000000000000000000|0|10
~|1|~"
    );

    // Double-parenthesized `((a, b))` and `(ROW(a, b))` are single row-valued expressions, NOT tuples!
    assert_eq!(
        code(&mut s, "SELECT a, b FROM nums GROUP BY ((a, b))"),
        "42803"
    );
    assert_eq!(
        code(&mut s, "SELECT a, b FROM nums GROUP BY (ROW(a, b))"),
        "42803"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT GROUPING((a, b)), COUNT(*)
             FROM nums
             GROUP BY ((a, b))
             ORDER BY COUNT(*) DESC",
        ),
        "0|1\n0|1\n0|1"
    );

    // Plain `GROUP BY a` with `GROUPING(a)` returns 0 for every group.
    assert_eq!(
        rows(
            &mut s,
            "SELECT a, GROUPING(a), COUNT(*) FROM nums GROUP BY a ORDER BY a",
        ),
        "1|0|2\n2|0|1"
    );

    // Top-level composite tuple `GROUP BY (a, b)` behaves like `GROUP BY a, b`.
    assert_eq!(
        rows(
            &mut s,
            "SELECT a, b, GROUPING(a, b), COUNT(*) FROM nums GROUP BY (a, b) ORDER BY a, b",
        ),
        "1|10|0|1\n1|20|0|1\n2|10|0|1"
    );

    // `SELECT *` with ROLLUP over all columns
    run(
        &mut s,
        "CREATE TABLE pair (x INT, y INT);
         INSERT INTO pair VALUES (1, 10), (1, 20);",
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT * FROM pair GROUP BY ROLLUP (x, y) ORDER BY x NULLS LAST, y NULLS LAST",
        ),
        "1|10\n1|20\n1|~\n~|~"
    );
}

#[test]
fn ordinals_aliases_derived_tables_and_views() {
    let mut s = emp_session();

    // Column ordinals inside ROLLUP and GROUPING SETS
    assert_eq!(
        rows(
            &mut s,
            "SELECT dept, role, GROUPING(dept, role), COUNT(*)
             FROM emp
             GROUP BY ROLLUP (1, 2)
             ORDER BY GROUPING(dept, role), 1, 2",
        ),
        "\
eng|ic|0|3
eng|mgr|0|1
sales|ic|0|1
sales|mgr|0|1
eng|~|1|4
sales|~|1|2
~|~|3|6"
    );

    assert_eq!(
        rows(
            &mut s,
            "SELECT dept, role, COUNT(*)
             FROM emp
             GROUP BY GROUPING SETS ((1), (2), ())
             ORDER BY GROUPING(dept, role), 1, 2",
        ),
        "\
eng|~|4
sales|~|2
~|ic|4
~|mgr|2
~|~|6"
    );

    // Output alias in ROLLUP
    assert_eq!(
        rows(
            &mut s,
            "SELECT lower(dept) AS d, GROUPING(lower(dept)), COUNT(*)
             FROM emp
             GROUP BY ROLLUP (d)
             ORDER BY GROUPING(lower(dept)), d",
        ),
        "eng|0|4\nsales|0|2\n~|1|6"
    );

    // Derived table predicate pushdown MUST NOT push `WHERE dept IS NULL` before ROLLUP!
    assert_eq!(
        rows(
            &mut s,
            "SELECT dept, total FROM (
                SELECT dept, SUM(salary) AS total FROM emp GROUP BY ROLLUP (dept)
             ) sub
             WHERE dept IS NULL",
        ),
        "~|760"
    );

    // View creation, execution, and pg_get_viewdef round-trip
    run(
        &mut s,
        "CREATE VIEW dept_rollup AS
         SELECT dept, role, GROUPING(dept, role) AS g, COUNT(*) AS n
         FROM emp
         GROUP BY DISTINCT ROLLUP (dept, role), ROLLUP (dept)",
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT dept, role, g, n FROM dept_rollup ORDER BY g, dept, role"
        ),
        "\
eng|ic|0|3
eng|mgr|0|1
sales|ic|0|1
sales|mgr|0|1
eng|~|1|4
sales|~|1|2
~|~|3|6"
    );
    let viewdef = rows(&mut s, "SELECT pg_get_viewdef('dept_rollup')");
    assert!(viewdef.contains("GROUP BY DISTINCT"), "{viewdef}");
    assert!(viewdef.contains("ROLLUP("), "{viewdef}");
    assert!(viewdef.contains("GROUPING("), "{viewdef}");
}

#[test]
fn error_cases_and_cardinality_cap() {
    let mut s = emp_session();

    // GROUPING() argument not in GROUP BY -> 42803
    assert_eq!(
        code(&mut s, "SELECT dept, GROUPING(role) FROM emp GROUP BY dept"),
        "42803"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT dept, GROUPING(region) FROM emp GROUP BY ROLLUP (dept)",
        ),
        "42803"
    );
    assert_eq!(
        code(&mut s, "SELECT GROUPING(dept) FROM emp GROUP BY ()"),
        "42803"
    );
    // GROUPING() with no GROUP BY -> 42803
    assert_eq!(code(&mut s, "SELECT GROUPING(dept) FROM emp"), "42803");
    // GROUPING(1) is literal 1, NOT ordinal 1 -> 42803
    assert_eq!(
        code(&mut s, "SELECT dept, GROUPING(1) FROM emp GROUP BY 1"),
        "42803"
    );
    // GROUPING() in WHERE / GROUP BY / inside aggregate -> 42803
    assert_eq!(
        code(
            &mut s,
            "SELECT dept FROM emp WHERE GROUPING(dept) = 0 GROUP BY dept",
        ),
        "42803"
    );
    assert_eq!(
        code(&mut s, "SELECT dept FROM emp GROUP BY GROUPING(dept)"),
        "42803"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT SUM(GROUPING(dept)) FROM emp GROUP BY ROLLUP (dept)",
        ),
        "42803"
    );
    // Ungrouped column in SELECT with ROLLUP -> 42803
    assert_eq!(
        code(&mut s, "SELECT dept, role FROM emp GROUP BY ROLLUP (dept)",),
        "42803"
    );
    // Aggregate inside ROLLUP -> 42803
    assert_eq!(
        code(
            &mut s,
            "SELECT COUNT(*) FROM emp GROUP BY ROLLUP (COUNT(*))"
        ),
        "42803"
    );
    // Ordinal out of range inside ROLLUP -> 42P10
    assert_eq!(
        code(&mut s, "SELECT dept FROM emp GROUP BY ROLLUP (99)"),
        "42P10"
    );
    // GROUPING() with 0 args -> syntax error 42601
    assert_eq!(
        code(&mut s, "SELECT GROUPING() FROM emp GROUP BY ()"),
        "42601"
    );
    // GROUPING() with > 31 args -> 54023
    let args32 = vec!["dept"; 32].join(", ");
    assert_eq!(
        code(
            &mut s,
            &format!("SELECT GROUPING({args32}) FROM emp GROUP BY ROLLUP (dept)"),
        ),
        "54023"
    );
    // GROUPING() with 31 args -> valid!
    let args31 = vec!["dept"; 31].join(", ");
    assert_eq!(
        rows(
            &mut s,
            &format!(
                "SELECT GROUPING({args31}) FROM emp GROUP BY ROLLUP (dept) ORDER BY 1 LIMIT 2"
            ),
        ),
        "0\n0"
    );
    // Empty ROLLUP / CUBE / GROUPING SETS / ROLLUP(()) -> syntax error 42601
    assert_eq!(
        code(&mut s, "SELECT COUNT(*) FROM emp GROUP BY ROLLUP ()"),
        "42601"
    );
    assert_eq!(
        code(&mut s, "SELECT COUNT(*) FROM emp GROUP BY CUBE ()"),
        "42601"
    );
    assert_eq!(
        code(&mut s, "SELECT COUNT(*) FROM emp GROUP BY GROUPING SETS ()"),
        "42601"
    );
    assert_eq!(
        code(&mut s, "SELECT COUNT(*) FROM emp GROUP BY ROLLUP (())"),
        "42601"
    );

    // Cardinality DoS cap (> 4096 grouping sets -> 54000 program_limit_exceeded)
    let cols13 = (1..=13)
        .map(|i| format!("id + {i}"))
        .collect::<Vec<_>>()
        .join(", ");
    assert_eq!(
        code(
            &mut s,
            &format!("SELECT COUNT(*) FROM emp GROUP BY CUBE ({cols13})"),
        ),
        "54000"
    );
    let cols30 = (1..=30)
        .map(|i| format!("id + {i}"))
        .collect::<Vec<_>>()
        .join(", ");
    assert_eq!(
        code(
            &mut s,
            &format!("SELECT COUNT(*) FROM emp GROUP BY CUBE ({cols30})"),
        ),
        "54000"
    );
    // Cartesian product exceeding 4096 (2^7 * 2^7 = 16384 > 4096) -> 54000
    let c7a = (1..=7)
        .map(|i| format!("id + {i}"))
        .collect::<Vec<_>>()
        .join(", ");
    let c7b = (8..=14)
        .map(|i| format!("id + {i}"))
        .collect::<Vec<_>>()
        .join(", ");
    assert_eq!(
        code(
            &mut s,
            &format!("SELECT COUNT(*) FROM emp GROUP BY CUBE ({c7a}), CUBE ({c7b})"),
        ),
        "54000"
    );
}

#[test]
fn constant_grouping_exprs_and_outer_subquery_grouping() {
    let mut s = emp_session();

    // Finding 1: constant / column-free grouping expressions must NOT rewrite constants in SELECT/HAVING
    assert_eq!(
        rows(
            &mut s,
            "SELECT 1, GROUPING(1), COUNT(*)
             FROM emp
             GROUP BY ROLLUP (1)
             HAVING GROUPING(1) = 1",
        ),
        "1|1|6"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT 1, CASE WHEN GROUPING(1) = 1 THEN 'total' ELSE 'detail' END
             FROM emp
             GROUP BY ROLLUP (1)
             ORDER BY GROUPING(1)",
        ),
        "1|detail\n1|total"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT 'foo', GROUPING('foo'), COUNT(*)
             FROM emp
             GROUP BY ROLLUP ('foo')
             ORDER BY GROUPING('foo')",
        ),
        "foo|0|6\nfoo|1|6"
    );

    // Finding 4: outer GROUPING(...) in correlated subquery works in SELECT and fails in WHERE
    assert_eq!(
        rows(
            &mut s,
            "SELECT dept, (SELECT GROUPING(emp.dept)) AS og, COUNT(*)
             FROM emp
             GROUP BY ROLLUP (dept)
             ORDER BY og, dept",
        ),
        "eng|0|4\nsales|0|2\n~|1|6"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT dept, (SELECT GROUPING(emp.role))
             FROM emp
             GROUP BY ROLLUP (dept)",
        ),
        "42803"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT dept FROM emp
             WHERE EXISTS (SELECT 1 FROM emp e2 WHERE GROUPING(emp.dept) = 0)
             GROUP BY dept",
        ),
        "42803"
    );
    // Must ALSO fail with 42803 on an empty table!
    run(&mut s, "CREATE TABLE emp_empty (dept TEXT);");
    assert_eq!(
        code(
            &mut s,
            "SELECT dept FROM emp_empty
             WHERE EXISTS (SELECT 1 FROM emp_empty e2 WHERE GROUPING(emp_empty.dept) = 0)
             GROUP BY dept",
        ),
        "42803"
    );
}
