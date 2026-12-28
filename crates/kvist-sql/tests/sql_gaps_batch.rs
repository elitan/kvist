//! Integration tests for:
//! 1. `ALTER TABLE ... { DISABLE | ENABLE [ALWAYS | REPLICA] } TRIGGER { <name> | ALL | USER }`
//! 2. `[NOT] SIMILAR TO <pattern> [ESCAPE <char>]`
//! 3. `NATURAL [INNER | LEFT [OUTER] | RIGHT [OUTER] | FULL [OUTER]] JOIN`
//! 4. `mode() WITHIN GROUP (ORDER BY <expr> [ASC | DESC] [NULLS FIRST | LAST])`

mod common;

use common::{code, rows, run, sess, store};
use kvist_sql::Value;

// ============================================================================
// 1. ALTER TABLE ... DISABLE / ENABLE TRIGGER
// ============================================================================

#[test]
fn alter_table_disable_enable_trigger_dml_and_pg_trigger() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE items (id INT PRIMARY KEY, val TEXT);
         CREATE TABLE audit (tag TEXT, op TEXT);

         CREATE FUNCTION log_a() RETURNS TRIGGER LANGUAGE plpgsql AS $$
         BEGIN
             INSERT INTO audit VALUES ('a', TG_OP);
             RETURN NULL;
         END $$;

         CREATE FUNCTION log_b() RETURNS TRIGGER LANGUAGE plpgsql AS $$
         BEGIN
             INSERT INTO audit VALUES ('b', TG_OP);
             RETURN NULL;
         END $$;

         CREATE TRIGGER trig_a AFTER INSERT OR UPDATE OR DELETE ON items
             FOR EACH ROW EXECUTE FUNCTION log_a();
         CREATE TRIGGER trig_b AFTER INSERT OR UPDATE OR DELETE ON items
             FOR EACH ROW EXECUTE FUNCTION log_b();
         CREATE TRIGGER trig_trunc AFTER TRUNCATE ON items
             FOR EACH STATEMENT EXECUTE FUNCTION log_a();",
    );

    // Initially all triggers are enabled ('O')
    assert_eq!(
        rows(
            &mut s,
            "SELECT tgname, tgenabled FROM pg_catalog.pg_trigger ORDER BY tgname"
        ),
        "trig_a|O\ntrig_b|O\ntrig_trunc|O"
    );

    // Both fire on INSERT
    run(&mut s, "INSERT INTO items VALUES (1, 'one')");
    assert_eq!(
        rows(&mut s, "SELECT tag, op FROM audit ORDER BY tag"),
        "a|INSERT\nb|INSERT"
    );
    run(&mut s, "DELETE FROM audit");

    // Disable only trig_a: trig_b still fires on INSERT, UPDATE, DELETE, MERGE
    let res = s
        .execute_sql("ALTER TABLE items DISABLE TRIGGER trig_a")
        .unwrap();
    assert_eq!(res[0].command_tag, "ALTER TABLE");
    assert_eq!(
        rows(
            &mut s,
            "SELECT tgname, tgenabled FROM pg_catalog.pg_trigger ORDER BY tgname"
        ),
        "trig_a|D\ntrig_b|O\ntrig_trunc|O"
    );

    run(&mut s, "INSERT INTO items VALUES (2, 'two')");
    run(&mut s, "UPDATE items SET val = 'TWO' WHERE id = 2");
    run(&mut s, "DELETE FROM items WHERE id = 2");
    run(
        &mut s,
        "MERGE INTO items t USING (VALUES (1, 'ONE'), (3, 'three')) AS src(id, val)
         ON t.id = src.id
         WHEN MATCHED THEN UPDATE SET val = src.val
         WHEN NOT MATCHED THEN INSERT VALUES (src.id, src.val)",
    );
    assert_eq!(
        rows(&mut s, "SELECT tag, op FROM audit"),
        "b|INSERT\nb|UPDATE\nb|DELETE\nb|UPDATE\nb|INSERT"
    );
    run(&mut s, "DELETE FROM audit");

    // Disable ALL triggers (including TRUNCATE)
    run(&mut s, "ALTER TABLE items DISABLE TRIGGER ALL");
    assert_eq!(
        rows(
            &mut s,
            "SELECT tgname, tgenabled FROM pg_catalog.pg_trigger ORDER BY tgname"
        ),
        "trig_a|D\ntrig_b|D\ntrig_trunc|D"
    );
    run(&mut s, "INSERT INTO items VALUES (4, 'four')");
    run(&mut s, "UPDATE items SET val = 'FOUR' WHERE id = 4");
    run(&mut s, "DELETE FROM items WHERE id = 4");
    run(
        &mut s,
        "MERGE INTO items t USING (VALUES (1, 'merged')) AS src(id, val)
         ON t.id = src.id
         WHEN MATCHED THEN UPDATE SET val = src.val",
    );
    run(&mut s, "TRUNCATE TABLE items");
    assert_eq!(rows(&mut s, "SELECT count(*) FROM audit"), "0");

    // Re-enable USER triggers, then verify TRUNCATE fires again
    run(&mut s, "ALTER TABLE items ENABLE TRIGGER USER");
    assert_eq!(
        rows(
            &mut s,
            "SELECT tgname, tgenabled FROM pg_catalog.pg_trigger ORDER BY tgname"
        ),
        "trig_a|O\ntrig_b|O\ntrig_trunc|O"
    );
    run(&mut s, "TRUNCATE TABLE items");
    assert_eq!(rows(&mut s, "SELECT tag, op FROM audit"), "a|TRUNCATE");
    run(&mut s, "DELETE FROM audit");

    // DISABLE TRIGGER USER, then ENABLE ALWAYS / ENABLE REPLICA for named triggers
    run(&mut s, "ALTER TABLE items DISABLE TRIGGER USER");
    run(&mut s, "ALTER TABLE items ENABLE ALWAYS TRIGGER trig_a");
    run(&mut s, "ALTER TABLE items ENABLE REPLICA TRIGGER trig_b");
    assert_eq!(
        rows(
            &mut s,
            "SELECT tgname, tgenabled FROM pg_catalog.pg_trigger ORDER BY tgname"
        ),
        "trig_a|O\ntrig_b|O\ntrig_trunc|D"
    );
    run(&mut s, "INSERT INTO items VALUES (10, 'ten')");
    assert_eq!(
        rows(&mut s, "SELECT tag, op FROM audit ORDER BY tag"),
        "a|INSERT\nb|INSERT"
    );
}

#[test]
fn alter_table_trigger_edge_cases_transactions_and_views() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE empty_t (id INT PRIMARY KEY);
         CREATE TABLE t (id INT PRIMARY KEY, n INT);
         CREATE TABLE log (n INT);
         CREATE FUNCTION rec() RETURNS TRIGGER LANGUAGE plpgsql AS $$
         BEGIN
             INSERT INTO log VALUES (NEW.n);
             RETURN NEW;
         END $$;
         CREATE TRIGGER t1 BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION rec();
         CREATE TRIGGER \"all\" BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION rec();",
    );

    // No-op ALL / USER on table with zero triggers
    run(&mut s, "ALTER TABLE empty_t DISABLE TRIGGER ALL");
    run(&mut s, "ALTER TABLE empty_t ENABLE TRIGGER USER");

    // Missing named trigger -> 42704
    assert_eq!(
        code(&mut s, "ALTER TABLE t DISABLE TRIGGER nonexistent"),
        "42704"
    );
    assert_eq!(
        code(&mut s, "ALTER TABLE t ENABLE TRIGGER nonexistent"),
        "42704"
    );
    assert_eq!(
        code(&mut s, "ALTER TABLE t ENABLE ALWAYS TRIGGER ALL"),
        "42601"
    );
    assert_eq!(
        code(&mut s, "ALTER TABLE t ENABLE REPLICA TRIGGER USER"),
        "42601"
    );

    // Quoted trigger literally named "all" targets only "all", not t1
    run(&mut s, "ALTER TABLE t DISABLE TRIGGER \"all\"");
    assert_eq!(
        rows(
            &mut s,
            "SELECT tgname, tgenabled FROM pg_catalog.pg_trigger ORDER BY tgname"
        ),
        "all|D\nt1|O"
    );

    // Multiple actions in one ALTER TABLE
    run(
        &mut s,
        "ALTER TABLE t DISABLE TRIGGER t1, ENABLE TRIGGER \"all\"",
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT tgname, tgenabled FROM pg_catalog.pg_trigger ORDER BY tgname"
        ),
        "all|O\nt1|D"
    );

    // Rollback restores trigger enabled state
    run(&mut s, "BEGIN");
    run(&mut s, "ALTER TABLE t DISABLE TRIGGER ALL");
    assert_eq!(
        rows(
            &mut s,
            "SELECT tgname, tgenabled FROM pg_catalog.pg_trigger ORDER BY tgname"
        ),
        "all|D\nt1|D"
    );
    run(&mut s, "INSERT INTO t VALUES (1, 100)");
    assert_eq!(rows(&mut s, "SELECT count(*) FROM log"), "0");
    run(&mut s, "ROLLBACK");
    assert_eq!(
        rows(
            &mut s,
            "SELECT tgname, tgenabled FROM pg_catalog.pg_trigger ORDER BY tgname"
        ),
        "all|O\nt1|D"
    );
    run(&mut s, "INSERT INTO t VALUES (1, 42)");
    assert_eq!(rows(&mut s, "SELECT n FROM log"), "42");

    // View INSTEAD OF trigger disable / enable
    run(
        &mut s,
        "CREATE VIEW v AS SELECT id, n FROM t;
         CREATE FUNCTION ins_v() RETURNS TRIGGER LANGUAGE plpgsql AS $$
         BEGIN
             INSERT INTO t VALUES (NEW.id, NEW.n);
             RETURN NEW;
         END $$;
         CREATE TRIGGER v_ins INSTEAD OF INSERT ON v FOR EACH ROW EXECUTE FUNCTION ins_v();",
    );
    run(&mut s, "INSERT INTO v VALUES (2, 84)");
    assert_eq!(rows(&mut s, "SELECT count(*) FROM t"), "2");

    run(&mut s, "ALTER TABLE v DISABLE TRIGGER v_ins");
    assert_eq!(
        rows(
            &mut s,
            "SELECT tgenabled FROM pg_catalog.pg_trigger WHERE tgname = 'v_ins'"
        ),
        "D"
    );
    assert_eq!(code(&mut s, "INSERT INTO v VALUES (3, 99)"), "55000");

    run(&mut s, "ALTER TABLE v ENABLE TRIGGER v_ins");
    run(&mut s, "INSERT INTO v VALUES (3, 99)");
    assert_eq!(rows(&mut s, "SELECT count(*) FROM t"), "3");
}

// ============================================================================
// 2. SIMILAR TO / NOT SIMILAR TO [ESCAPE <char>]
// ============================================================================

#[test]
fn similar_to_patterns_escaping_nulls_and_errors() {
    let mut s = sess(&store());

    // Anchoring, wildcards, alternation, grouping, quantifiers, character classes
    for (sql, expected) in [
        ("SELECT 'abc' SIMILAR TO 'abc'", "t"),
        ("SELECT 'abc' SIMILAR TO 'a'", "f"),
        ("SELECT 'abc' SIMILAR TO '%(b|d)%'", "t"),
        ("SELECT 'abc' SIMILAR TO '(b|c)%'", "f"),
        ("SELECT 'abc' SIMILAR TO 'a_c'", "t"),
        ("SELECT 'a\nb' SIMILAR TO 'a_b'", "t"),
        ("SELECT 'a\nb' SIMILAR TO 'a%b'", "t"),
        ("SELECT 'ababa' SIMILAR TO '(a|b)+'", "t"),
        ("SELECT '' SIMILAR TO 'a*'", "t"),
        ("SELECT '' SIMILAR TO 'a+'", "f"),
        ("SELECT 'ab' SIMILAR TO 'a?b'", "t"),
        ("SELECT 'b' SIMILAR TO 'a?b'", "t"),
        ("SELECT 'aaa' SIMILAR TO 'a{3}'", "t"),
        ("SELECT 'aa' SIMILAR TO 'a{3}'", "f"),
        ("SELECT 'aaa' SIMILAR TO 'a{2,4}'", "t"),
        ("SELECT 'aaaaa' SIMILAR TO 'a{2,4}'", "f"),
        ("SELECT 'aaaa' SIMILAR TO 'a{2,}'", "t"),
        ("SELECT 'ab' SIMILAR TO 'a*?b'", "t"),
        ("SELECT 'abc123' SIMILAR TO '[a-z]+[0-9]{3}'", "t"),
        ("SELECT 'abc123' SIMILAR TO '[[:alpha:]]+[[:digit:]]+'", "t"),
        ("SELECT 'x' SIMILAR TO '[^a-c]'", "t"),
        ("SELECT 'a' SIMILAR TO '[^a-c]'", "f"),
        ("SELECT ']' SIMILAR TO '[]a]'", "t"),
        ("SELECT ']' SIMILAR TO '[^]a]'", "f"),
        ("SELECT 'x' SIMILAR TO '[^]a]'", "t"),
        // Hyphens and `--` inside character classes (must not be parsed as regex set difference)
        ("SELECT '-' SIMILAR TO '[--0]'", "t"),
        ("SELECT '.' SIMILAR TO '[--0]'", "t"),
        ("SELECT '-' SIMILAR TO '[---]'", "t"),
        ("SELECT ',' SIMILAR TO '[+--]'", "t"),
        ("SELECT '-' SIMILAR TO '[a-]'", "t"),
        ("SELECT '-' SIMILAR TO '[-a]'", "t"),
        // Inside [...], % and _ are literal
        ("SELECT '%' SIMILAR TO '[%]'", "t"),
        ("SELECT 'a' SIMILAR TO '[%]'", "f"),
        ("SELECT '_' SIMILAR TO '[_]'", "t"),
        ("SELECT 'a' SIMILAR TO '[_]'", "f"),
        // Regex metacharacters ., ^, $, {x}, ] are literals in SIMILAR TO
        ("SELECT 'a.b' SIMILAR TO 'a.b'", "t"),
        ("SELECT 'axb' SIMILAR TO 'a.b'", "f"),
        ("SELECT '^a$' SIMILAR TO '^a$'", "t"),
        ("SELECT 'a{b}' SIMILAR TO 'a{b}'", "t"),
        ("SELECT 'a]b' SIMILAR TO 'a]b'", "t"),
        // Default backslash escape
        (r"SELECT '100%' SIMILAR TO '100\%'", "t"),
        (r"SELECT '100x' SIMILAR TO '100\%'", "f"),
        (r"SELECT 'a_b' SIMILAR TO 'a\_b'", "t"),
        (r"SELECT 'axb' SIMILAR TO 'a\_b'", "f"),
        (r"SELECT 'a|b' SIMILAR TO 'a\|b'", "t"),
        (r"SELECT 'a' SIMILAR TO 'a\|b'", "f"),
        (r"SELECT 'a(b)*' SIMILAR TO 'a\(b\)\*'", "t"),
        (r"SELECT 'a\b' SIMILAR TO 'a\\b'", "t"),
        (r"SELECT 'd' SIMILAR TO '\d'", "t"),
        (r"SELECT '1' SIMILAR TO '\d'", "f"),
        // Custom ESCAPE and empty ESCAPE
        ("SELECT '100%' SIMILAR TO '100#%' ESCAPE '#'", "t"),
        ("SELECT '100x' SIMILAR TO '100#%' ESCAPE '#'", "f"),
        (r"SELECT 'a\b' SIMILAR TO 'a\b' ESCAPE '#'", "t"),
        ("SELECT 'a#b' SIMILAR TO 'a##b' ESCAPE '#'", "t"),
        (r"SELECT 'a\b' SIMILAR TO 'a\b' ESCAPE ''", "t"),
        // NOT SIMILAR TO
        ("SELECT 'abc' NOT SIMILAR TO 'a%'", "f"),
        ("SELECT 'xyz' NOT SIMILAR TO 'a%'", "t"),
        ("SELECT '100x' NOT SIMILAR TO '100#%' ESCAPE '#'", "t"),
        // Precedence with ||, AND, NOT, =
        ("SELECT 'a' || 'b' SIMILAR TO 'a' || '_'", "t"),
        (
            "SELECT 'abc' SIMILAR TO 'a%' AND 'xyz' NOT SIMILAR TO 'a%'",
            "t",
        ),
        ("SELECT NOT 'xyz' SIMILAR TO 'a%'", "t"),
        ("SELECT ('abc' SIMILAR TO 'a%') = true", "t"),
        // SIMILAR as column alias when not followed by TO
        ("SELECT 1 AS similar", "1"),
        ("SELECT 1 similar", "1"),
    ] {
        assert_eq!(rows(&mut s, sql), expected, "{sql}");
    }

    // NULL handling
    for sql in [
        "SELECT NULL::text SIMILAR TO 'a%'",
        "SELECT 'abc' SIMILAR TO NULL",
        "SELECT 'abc' SIMILAR TO 'a%' ESCAPE NULL",
        "SELECT NULL::text NOT SIMILAR TO 'a%'",
        "SELECT 'abc' NOT SIMILAR TO NULL",
        "SELECT NULL::text SIMILAR TO '['",
    ] {
        assert_eq!(
            s.execute_sql(sql).unwrap()[0].rows,
            vec![vec![Value::Null]],
            "{sql}"
        );
    }

    // Error SQLSTATEs
    assert_eq!(code(&mut s, r"SELECT 'a' SIMILAR TO 'a\'"), "22025");
    assert_eq!(
        code(&mut s, "SELECT 'a' SIMILAR TO 'a#' ESCAPE '#'"),
        "22025"
    );
    assert_eq!(
        code(&mut s, "SELECT 'a' SIMILAR TO 'a' ESCAPE '##'"),
        "22019"
    );
    assert_eq!(code(&mut s, "SELECT 'a' SIMILAR TO '[a'"), "2201B");
    assert_eq!(code(&mut s, "SELECT 'a' SIMILAR TO '(a'"), "2201B");
    assert_eq!(code(&mut s, "SELECT 'ab' SIMILAR TO 'a)(b'"), "2201B");
    assert_eq!(
        code(&mut s, "SELECT 'zzz x zzz' SIMILAR TO 'a)|x|('"),
        "2201B"
    );
    assert_eq!(code(&mut s, "SELECT 'a' SIMILAR TO '[a--b]'"), "2201B");
    assert_eq!(code(&mut s, "SELECT 'a' SIMILAR TO '*a'"), "2201B");
    assert_eq!(code(&mut s, "SELECT 'a' SIMILAR TO 'a**'"), "2201B");
    assert_eq!(code(&mut s, "SELECT 'a' SIMILAR TO '%*'"), "2201B");
    assert_eq!(code(&mut s, "SELECT 'a' SIMILAR TO 'a{256}'"), "2201B");
    assert_eq!(code(&mut s, "SELECT 'a' SIMILAR TO 'a{3,1}'"), "2201B");
    assert_eq!(code(&mut s, "SELECT 123 SIMILAR TO '1%'"), "42883");
}

#[test]
fn similar_to_table_scan_parallel_filter_and_view_deparse() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE users (id INT PRIMARY KEY, name TEXT);
         INSERT INTO users SELECT i, CASE WHEN i % 100 = 0 THEN 'alpha_' || i ELSE 'beta_' || i END
         FROM generate_series(1, 1500) AS i;",
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT count(*) FROM users WHERE name SIMILAR TO 'alpha_[0-9]{3,4}'"
        ),
        "15"
    );
    assert_eq!(
        rows(
            &mut s,
            r"SELECT count(*) FROM users WHERE name SIMILAR TO 'alpha\_[0-9]+' AND name NOT SIMILAR TO '%000'"
        ),
        "14"
    );

    // View deparse round-trip
    run(
        &mut s,
        "CREATE VIEW alpha_users AS
         SELECT id, name FROM users WHERE name SIMILAR TO 'alpha!_[0-9]+' ESCAPE '!'",
    );
    let def = rows(&mut s, "SELECT pg_get_viewdef('alpha_users'::regclass)");
    assert!(def.contains("SIMILAR TO"), "unexpected viewdef: {def}");
    assert!(def.contains("ESCAPE"), "unexpected viewdef: {def}");
    assert_eq!(rows(&mut s, "SELECT count(*) FROM alpha_users"), "15");
}

// ============================================================================
// 3. NATURAL JOIN
// ============================================================================

#[test]
fn natural_join_variants_dedup_chaining_and_zero_common_cols() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE a (id INT PRIMARY KEY, k TEXT, aval INT);
         CREATE TABLE b (k TEXT, id INT, bval INT);
         CREATE TABLE c (id INT, cval INT);
         CREATE TABLE disjoint (x INT);

         INSERT INTO a VALUES (1, 'p', 10), (2, 'q', 20), (3, 'r', 30);
         INSERT INTO b VALUES ('p', 1, 100), ('x', 2, 200), ('s', 4, 400);
         INSERT INTO c VALUES (1, 1000), (2, 2000), (4, 4000);
         INSERT INTO disjoint VALUES (7), (8);",
    );

    // INNER / bare NATURAL JOIN: common columns (id, k) in left-table order!
    let res = s
        .execute_sql("SELECT * FROM a NATURAL JOIN b ORDER BY id")
        .unwrap();
    let cols: Vec<&str> = res[0].columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(cols, vec!["id", "k", "aval", "bval"]);
    assert_eq!(
        rows(&mut s, "SELECT * FROM a NATURAL INNER JOIN b ORDER BY id"),
        "1|p|10|100"
    );

    // Projection NOT mentioning common columns (verifies UsedNames does not prune them!)
    assert_eq!(
        rows(&mut s, "SELECT a.aval, b.bval FROM a NATURAL JOIN b"),
        "10|100"
    );

    // Self-join (formerly in docs/sql.md Not supported)
    assert_eq!(
        rows(&mut s, "SELECT * FROM a NATURAL JOIN a AS a2 ORDER BY id"),
        "1|p|10\n2|q|20\n3|r|30"
    );

    // NATURAL LEFT [OUTER] JOIN
    assert_eq!(
        rows(&mut s, "SELECT * FROM a NATURAL LEFT JOIN b ORDER BY id"),
        "1|p|10|100\n2|q|20|~\n3|r|30|~"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT * FROM a NATURAL LEFT OUTER JOIN b ORDER BY id"
        ),
        "1|p|10|100\n2|q|20|~\n3|r|30|~"
    );

    // NATURAL RIGHT [OUTER] JOIN
    assert_eq!(
        rows(
            &mut s,
            "SELECT * FROM a NATURAL RIGHT OUTER JOIN b ORDER BY id"
        ),
        "1|p|10|100\n2|x|~|200\n4|s|~|400"
    );

    // NATURAL FULL [OUTER] JOIN (merged id and k use COALESCE)
    assert_eq!(
        rows(
            &mut s,
            "SELECT * FROM a NATURAL FULL OUTER JOIN b ORDER BY id, k"
        ),
        "1|p|10|100\n2|q|20|~\n2|x|~|200\n3|r|30|~\n4|s|~|400"
    );

    // Multi-table chaining: a NATURAL LEFT JOIN b NATURAL JOIN c
    let res = s
        .execute_sql("SELECT * FROM a NATURAL LEFT JOIN b NATURAL JOIN c ORDER BY id")
        .unwrap();
    let cols: Vec<&str> = res[0].columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(cols, vec!["id", "k", "aval", "bval", "cval"]);
    assert_eq!(
        rows(
            &mut s,
            "SELECT * FROM a NATURAL LEFT JOIN b NATURAL JOIN c ORDER BY id"
        ),
        "1|p|10|100|1000\n2|q|20|~|2000"
    );

    // Right-nested NATURAL JOIN and comma join with NATURAL JOIN on the right
    let res = s
        .execute_sql("SELECT * FROM a NATURAL JOIN (b NATURAL JOIN c) ORDER BY id")
        .unwrap();
    let cols: Vec<&str> = res[0].columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(cols, vec!["id", "k", "aval", "bval", "cval"]);
    assert_eq!(
        rows(
            &mut s,
            "SELECT * FROM a NATURAL JOIN (b NATURAL JOIN c) ORDER BY id"
        ),
        "1|p|10|100|1000"
    );

    let res = s
        .execute_sql("SELECT * FROM disjoint, a NATURAL JOIN b ORDER BY disjoint.x, id")
        .unwrap();
    let cols: Vec<&str> = res[0].columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(cols, vec!["x", "id", "k", "aval", "bval"]);
    assert_eq!(
        rows(
            &mut s,
            "SELECT * FROM disjoint, a NATURAL JOIN b ORDER BY disjoint.x, id"
        ),
        "7|1|p|10|100\n8|1|p|10|100"
    );

    // Zero common columns: Cartesian product for INNER, ON true for LEFT/RIGHT/FULL
    assert_eq!(
        rows(
            &mut s,
            "SELECT c.id, disjoint.x FROM c NATURAL JOIN disjoint ORDER BY c.id, disjoint.x"
        ),
        "1|7\n1|8\n2|7\n2|8\n4|7\n4|8"
    );
    run(&mut s, "CREATE TABLE empty_disjoint (y INT)");
    assert_eq!(
        rows(
            &mut s,
            "SELECT * FROM disjoint NATURAL LEFT JOIN empty_disjoint ORDER BY x"
        ),
        "7|~\n8|~"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT * FROM empty_disjoint NATURAL RIGHT JOIN disjoint ORDER BY x"
        ),
        "~|7\n~|8"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT * FROM disjoint NATURAL FULL JOIN empty_disjoint ORDER BY x"
        ),
        "7|~\n8|~"
    );

    // Syntax & semantic errors
    assert_eq!(
        code(&mut s, "SELECT * FROM a NATURAL CROSS JOIN b"),
        "42601"
    );
    assert_eq!(
        code(&mut s, "SELECT * FROM a NATURAL JOIN b ON a.id = b.id"),
        "42601"
    );
    assert_eq!(
        code(&mut s, "SELECT * FROM a NATURAL JOIN b USING (id)"),
        "42601"
    );
    // Ambiguous common column on left side (a JOIN b ON ... leaves two unmerged `id` cols)
    assert_eq!(
        code(
            &mut s,
            "SELECT * FROM (a JOIN b ON a.id = b.id) NATURAL JOIN c"
        ),
        "42702"
    );
    // Incomparable types on common column
    run(&mut s, "CREATE TABLE bad_t (id BOOLEAN, z INT)");
    assert_eq!(code(&mut s, "SELECT * FROM c NATURAL JOIN bad_t"), "42883");
}

#[test]
fn natural_join_views_and_dml() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE t1 (id INT PRIMARY KEY, v1 TEXT);
         CREATE TABLE t2 (id INT PRIMARY KEY, v2 TEXT);
         CREATE TABLE t3 (other INT PRIMARY KEY);
         INSERT INTO t1 VALUES (1, 'a'), (2, 'b');
         INSERT INTO t2 VALUES (1, 'x');
         INSERT INTO t3 VALUES (9);",
    );

    // View with common columns binds USING at creation time (later ADD COLUMN does not alter it)
    run(
        &mut s,
        "CREATE VIEW v_nat AS SELECT * FROM t1 NATURAL LEFT JOIN t2",
    );
    assert_eq!(
        rows(&mut s, "SELECT * FROM v_nat ORDER BY id"),
        "1|a|x\n2|b|~"
    );
    run(&mut s, "ALTER TABLE t1 ADD COLUMN extra INT");
    run(&mut s, "ALTER TABLE t2 ADD COLUMN extra INT");
    assert_eq!(
        rows(&mut s, "SELECT * FROM v_nat ORDER BY id"),
        "1|a|x\n2|b|~"
    );

    // View with zero common columns deparses validly (CROSS JOIN / LEFT JOIN ON true)
    run(
        &mut s,
        "CREATE VIEW v_nat_cross AS SELECT * FROM t2 NATURAL JOIN t3;
         CREATE VIEW v_nat_left AS SELECT * FROM t2 NATURAL LEFT JOIN t3;",
    );
    assert_eq!(
        rows(&mut s, "SELECT id, v2, other FROM v_nat_cross"),
        "1|x|9"
    );
    assert_eq!(
        rows(&mut s, "SELECT id, v2, other FROM v_nat_left"),
        "1|x|9"
    );

    // UPDATE ... FROM with NATURAL JOIN
    run(
        &mut s,
        "UPDATE t1 SET v1 = t2.v2 FROM t2 NATURAL JOIN t3 WHERE t1.id = t2.id",
    );
    assert_eq!(
        rows(&mut s, "SELECT id, v1 FROM t1 ORDER BY id"),
        "1|x\n2|b"
    );

    // DELETE ... USING with NATURAL JOIN
    run(
        &mut s,
        "DELETE FROM t1 USING t2 NATURAL JOIN t3 WHERE t1.id = t2.id",
    );
    assert_eq!(rows(&mut s, "SELECT id FROM t1"), "2");
}

// ============================================================================
// 4. mode() WITHIN GROUP (ORDER BY ...)
// ============================================================================

#[test]
fn mode_ordered_set_aggregate_ties_nulls_filter_enums_and_errors() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TYPE prio AS ENUM ('low', 'med', 'high');
         CREATE TABLE scores (grp TEXT, val INT, label TEXT, p prio);
         INSERT INTO scores VALUES
             ('g1', 10, 'b', 'low'),
             ('g1', 20, 'a', 'med'),
             ('g1', 20, 'a', 'med'),
             ('g1', 10, 'b', 'high'),
             ('g1', NULL, NULL, NULL),
             ('g1', NULL, NULL, NULL),
             ('g1', NULL, NULL, NULL),
             ('g2', 5, 'x', 'high'),
             ('g2', 5, 'x', 'high'),
             ('g2', 3, 'y', 'low'),
             ('g3', NULL, NULL, NULL);",
    );

    // Tie-breaking respects ORDER BY ASC vs DESC (10 and 20 both appear twice in g1; NULLs ignored)
    assert_eq!(
        rows(
            &mut s,
            "SELECT grp,
                    mode() WITHIN GROUP (ORDER BY val ASC),
                    mode() WITHIN GROUP (ORDER BY val DESC)
             FROM scores
             GROUP BY grp
             ORDER BY grp"
        ),
        "g1|10|20\ng2|5|5\ng3|~|~"
    );

    // NULLS FIRST / NULLS LAST do not affect tie-breaking or break non-NULL runs
    assert_eq!(
        rows(
            &mut s,
            "SELECT mode() WITHIN GROUP (ORDER BY val ASC NULLS FIRST),
                    mode() WITHIN GROUP (ORDER BY val DESC NULLS LAST)
             FROM scores WHERE grp = 'g1'"
        ),
        "10|20"
    );

    // Enum tie-breaking uses enum declaration order ('low' < 'med' < 'high')
    assert_eq!(
        rows(
            &mut s,
            "SELECT mode() WITHIN GROUP (ORDER BY p ASC),
                    mode() WITHIN GROUP (ORDER BY p DESC)
             FROM scores WHERE grp = 'g2' OR val = 10"
        ),
        "high|high"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT mode() WITHIN GROUP (ORDER BY p ASC),
                    mode() WITHIN GROUP (ORDER BY p DESC)
             FROM (VALUES ('high'::prio), ('low'::prio)) t(p)"
        ),
        "low|high"
    );

    // Enum result of mode() retains enum declaration order in ORDER BY and HAVING
    run(
        &mut s,
        "CREATE TYPE word_order AS ENUM ('zebra', 'apple');
         CREATE TABLE w (g TEXT, w word_order);
         INSERT INTO w VALUES ('a', 'apple'), ('z', 'zebra');",
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT g, mode() WITHIN GROUP (ORDER BY w) AS m
             FROM w GROUP BY g ORDER BY m ASC"
        ),
        "z|zebra\na|apple"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT g FROM w GROUP BY g HAVING mode() WITHIN GROUP (ORDER BY w) < 'apple'::word_order"
        ),
        "z"
    );

    // NUMERIC scale equality (1.0 == 1.00) and Float8 NaN grouping
    assert_eq!(
        rows(
            &mut s,
            "SELECT mode() WITHIN GROUP (ORDER BY v ASC)
             FROM (VALUES (2::numeric), (1.0::numeric), (1.00::numeric)) t(v)"
        ),
        "1.0"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT mode() WITHIN GROUP (ORDER BY v ASC)
             FROM (VALUES ('NaN'::float8), ('NaN'::float8), (1.0::float8)) t(v)"
        ),
        "NaN"
    );

    // Interaction with GROUP BY ROLLUP
    assert_eq!(
        rows(
            &mut s,
            "SELECT grp, mode() WITHIN GROUP (ORDER BY val ASC)
             FROM scores WHERE grp IN ('g1', 'g2')
             GROUP BY ROLLUP (grp)
             ORDER BY grp NULLS LAST"
        ),
        "g1|10\ng2|5\n~|5"
    );

    // FILTER (WHERE ...)
    assert_eq!(
        rows(
            &mut s,
            "SELECT mode() WITHIN GROUP (ORDER BY val) FILTER (WHERE val > 10),
                    mode() WITHIN GROUP (ORDER BY val) FILTER (WHERE val > 999)
             FROM scores"
        ),
        "20|~"
    );

    // Empty table -> 1 row with NULL (without GROUP BY)
    run(&mut s, "CREATE TABLE empty_nums (n INT)");
    assert_eq!(
        s.execute_sql("SELECT mode() WITHIN GROUP (ORDER BY n) FROM empty_nums")
            .unwrap()[0]
            .rows,
        vec![vec![Value::Null]]
    );

    // HAVING + expression in ORDER BY
    assert_eq!(
        rows(
            &mut s,
            "SELECT grp FROM scores
             GROUP BY grp
             HAVING mode() WITHIN GROUP (ORDER BY upper(label) DESC) = 'X'"
        ),
        "g2"
    );

    // View deparse round-trip
    run(
        &mut s,
        "CREATE VIEW v_mode AS
         SELECT grp, mode() WITHIN GROUP (ORDER BY val DESC) AS top_val
         FROM scores GROUP BY grp",
    );
    let def = rows(&mut s, "SELECT pg_get_viewdef('v_mode'::regclass)");
    assert!(
        def.contains("mode() WITHIN GROUP (ORDER BY"),
        "unexpected viewdef: {def}"
    );
    assert_eq!(
        rows(&mut s, "SELECT grp, top_val FROM v_mode ORDER BY grp"),
        "g1|20\ng2|5\ng3|~"
    );

    // Error SQLSTATEs
    assert_eq!(
        code(
            &mut s,
            "SELECT mode(val) WITHIN GROUP (ORDER BY val) FROM scores"
        ),
        "42883"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT mode() WITHIN GROUP (ORDER BY val, label) FROM scores"
        ),
        "42883"
    );
    assert_eq!(code(&mut s, "SELECT mode(val) FROM scores"), "42883");
    assert_eq!(code(&mut s, "SELECT mode() FROM scores"), "42809");
    assert_eq!(
        code(
            &mut s,
            "SELECT mode() WITHIN GROUP (ORDER BY val) OVER () FROM scores"
        ),
        "0A000"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT mode(DISTINCT val) WITHIN GROUP (ORDER BY val) FROM scores"
        ),
        "42601"
    );
    assert_eq!(
        code(&mut s, "SELECT mode() WITHIN GROUP (ORDER BY NULL)"),
        "42804"
    );
}
