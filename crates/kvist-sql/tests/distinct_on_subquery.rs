//! Expression equivalence for `DISTINCT ON`, `SELECT DISTINCT`, `GROUP BY`, `HAVING`, and
//! `ORDER BY` when expressions contain scalar subqueries, `EXISTS`, `IN (SELECT ...)`, casts,
//! aliases, or ordinals (issue #512).

mod common;

use common::*;

const EVENTS_ONE: &str = "
    CREATE TABLE events (id INT, ext_id TEXT, title TEXT);
    INSERT INTO events VALUES (1, 'a', 'hello');
";

const EVENTS_MULTI: &str = "
    CREATE TABLE events (id INT, ext_id TEXT, title TEXT, score INT);
    INSERT INTO events VALUES
        (1, 'a', 't1', 10),
        (2, 'a', 't2', 30),
        (3, NULL, 'a', 20),
        (4, NULL, 'b', 5),
        (5, 'b', 't5', 50),
        (6, NULL, NULL, 100),
        (7, NULL, NULL, 40);

    CREATE TABLE lookup (id INT, grp TEXT, weight INT);
    INSERT INTO lookup VALUES
        (1, 'g1', 100),
        (2, 'g1', 200),
        (3, 'g2', 50),
        (4, 'g2', 300),
        (5, 'g1', 150);
";

#[test]
fn issue_512_repro_queries() {
    let st = store();
    let mut s = sess(&st);
    run(&mut s, EVENTS_ONE);

    for (sql, want) in [
        // 1. Matching expression containing a scalar subquery
        (
            "SELECT DISTINCT ON (COALESCE(ext_id, (SELECT title))) id
             FROM events
             ORDER BY COALESCE(ext_id, (SELECT title)), id",
            "1",
        ),
        // 2. Bare scalar subquery
        (
            "SELECT DISTINCT ON ((SELECT ext_id)) id
             FROM events
             ORDER BY (SELECT ext_id), id",
            "1",
        ),
        // 3. ORDER BY referencing a SELECT-list alias for the same expression
        (
            "SELECT DISTINCT ON (COALESCE(ext_id, (SELECT title)))
                COALESCE(ext_id, (SELECT title)) AS dedupe_key,
                id
             FROM events
             ORDER BY dedupe_key, id",
            "a|1",
        ),
    ] {
        assert_eq!(rows(&mut s, sql), want, "{sql}");
    }
}

#[test]
fn distinct_on_scalar_subquery_deduplication_and_ordering() {
    let st = store();
    let mut s = sess(&st);
    run(&mut s, EVENTS_MULTI);

    // Groups of COALESCE(ext_id, (SELECT title)):
    //   'a'  -> ids 1 (score 10), 2 (score 30), 3 (score 20)
    //   'b'  -> ids 4 (score 5), 5 (score 50)
    //   NULL -> ids 6 (score 100), 7 (score 40)
    assert_eq!(
        rows(
            &mut s,
            "SELECT DISTINCT ON (COALESCE(ext_id, (SELECT title)))
                COALESCE(ext_id, (SELECT title)) AS dedupe_key,
                id,
                score
             FROM events
             ORDER BY dedupe_key ASC NULLS LAST, score DESC, id ASC",
        ),
        "a|2|30\nb|5|50\n~|6|100"
    );

    // Same expression in ORDER BY (not alias), DESC NULLS FIRST, lowest score first
    assert_eq!(
        rows(
            &mut s,
            "SELECT DISTINCT ON (COALESCE(ext_id, (SELECT title))) id, score
             FROM events
             ORDER BY COALESCE(ext_id, (SELECT title)) DESC NULLS FIRST, score ASC, id ASC",
        ),
        "7|40\n4|5\n1|10"
    );

    // Bare scalar subquery picks first row per distinct ext_id
    assert_eq!(
        rows(
            &mut s,
            "SELECT DISTINCT ON ((SELECT ext_id)) id, ext_id
             FROM events
             ORDER BY (SELECT ext_id) ASC NULLS FIRST, id DESC",
        ),
        "7|~\n2|a\n5|b"
    );

    // LIMIT + OFFSET apply after DISTINCT ON deduplication
    assert_eq!(
        rows(
            &mut s,
            "SELECT DISTINCT ON (COALESCE(ext_id, (SELECT title))) id
             FROM events
             ORDER BY COALESCE(ext_id, (SELECT title)) ASC NULLS LAST, score DESC
             LIMIT 2 OFFSET 1",
        ),
        "5\n6"
    );
}

#[test]
fn distinct_on_aliases_ordinals_stars_and_permutations() {
    let st = store();
    let mut s = sess(&st);
    run(&mut s, EVENTS_MULTI);

    // ORDER BY ordinal matching DISTINCT ON expression with scalar subquery
    assert_eq!(
        rows(
            &mut s,
            "SELECT DISTINCT ON (COALESCE(ext_id, (SELECT title)))
                COALESCE(ext_id, (SELECT title)) AS dedupe_key,
                id
             FROM events
             ORDER BY 1 ASC NULLS LAST, score DESC",
        ),
        "a|2\nb|5\n~|6"
    );

    // DISTINCT ON ordinal matching ORDER BY expression with scalar subquery
    assert_eq!(
        rows(
            &mut s,
            "SELECT DISTINCT ON (1)
                COALESCE(ext_id, (SELECT title)) AS dedupe_key,
                id
             FROM events
             ORDER BY COALESCE(ext_id, (SELECT title)) ASC NULLS LAST, score DESC",
        ),
        "a|2\nb|5\n~|6"
    );

    // Two projection items with the same underlying subquery expression under different aliases
    assert_eq!(
        rows(
            &mut s,
            "SELECT DISTINCT ON (COALESCE(ext_id, (SELECT title)))
                COALESCE(ext_id, (SELECT title)) AS k1,
                COALESCE(ext_id, (SELECT title)) AS k2,
                id
             FROM events
             ORDER BY k2 ASC NULLS LAST, score DESC",
        ),
        "a|a|2\nb|b|5\n~|~|6"
    );

    // Alias behind `*` referenced in ORDER BY
    assert_eq!(
        rows(
            &mut s,
            "SELECT DISTINCT ON (COALESCE(ext_id, (SELECT title)))
                *,
                COALESCE(ext_id, (SELECT title)) AS dedupe_key
             FROM events
             ORDER BY dedupe_key ASC NULLS LAST, score DESC",
        ),
        "2|a|t2|30|a\n5|b|t5|50|b\n6|~|~|100|~"
    );

    // Alias behind `*` referenced in DISTINCT ON
    assert_eq!(
        rows(
            &mut s,
            "SELECT DISTINCT ON (dedupe_key)
                *,
                COALESCE(ext_id, (SELECT title)) AS dedupe_key
             FROM events
             ORDER BY COALESCE(ext_id, (SELECT title)) ASC NULLS LAST, score DESC",
        ),
        "2|a|t2|30|a\n5|b|t5|50|b\n6|~|~|100|~"
    );

    // Multi-expression DISTINCT ON with permuted ORDER BY and ASC/DESC/NULLS modifiers
    assert_eq!(
        rows(
            &mut s,
            "SELECT DISTINCT ON ((SELECT ext_id), COALESCE(ext_id, (SELECT title)))
                id,
                ext_id,
                title
             FROM events
             ORDER BY
                COALESCE(ext_id, (SELECT title)) DESC NULLS LAST,
                (SELECT ext_id) ASC NULLS FIRST,
                score DESC",
        ),
        "4|~|b\n5|b|t5\n3|~|a\n2|a|t2\n6|~|~"
    );

    // Duplicate expression in DISTINCT ON deduplicates before matching ORDER BY
    assert_eq!(
        rows(
            &mut s,
            "SELECT DISTINCT ON ((SELECT ext_id), (SELECT ext_id)) id
             FROM events
             ORDER BY (SELECT ext_id) ASC NULLS LAST, id ASC",
        ),
        "1\n5\n3"
    );

    // Partial ORDER BY covering a prefix of DISTINCT ON is allowed (matches PostgreSQL)
    let partial = rows(
        &mut s,
        "SELECT DISTINCT ON ((SELECT ext_id), (SELECT title)) ext_id, title
         FROM events
         WHERE id IN (1, 2, 5)
         ORDER BY (SELECT ext_id)",
    );
    assert_eq!(partial.lines().count(), 3);
}

#[test]
fn distinct_on_correlated_exists_in_case_casts_and_formatting() {
    let st = store();
    let mut s = sess(&st);
    run(&mut s, EVENTS_MULTI);

    // Correlated scalar subquery against another table:
    //   g1 -> ids 1 (score 10), 2 (score 30), 5 (score 50)
    //   g2 -> ids 3 (score 20), 4 (score 5)
    //   NULL -> ids 6 (score 100), 7 (score 40)
    assert_eq!(
        rows(
            &mut s,
            "SELECT DISTINCT ON ((SELECT l.grp FROM lookup l WHERE l.id = events.id))
                id,
                (SELECT l.grp FROM lookup l WHERE l.id = events.id) AS grp
             FROM events
             ORDER BY (SELECT l.grp FROM lookup l WHERE l.id = events.id) ASC NULLS LAST, score DESC",
        ),
        "5|g1\n3|g2\n6|~"
    );

    // EXISTS(...) in DISTINCT ON and ORDER BY
    assert_eq!(
        rows(
            &mut s,
            "SELECT DISTINCT ON (EXISTS (SELECT 1 FROM lookup l WHERE l.id = events.id))
                id,
                EXISTS (SELECT 1 FROM lookup l WHERE l.id = events.id) AS has_lookup
             FROM events
             ORDER BY EXISTS (SELECT 1 FROM lookup l WHERE l.id = events.id) DESC, score DESC",
        ),
        "5|t\n6|f"
    );

    // NOT EXISTS(...) vs NOT (EXISTS(...))
    assert_eq!(
        rows(
            &mut s,
            "SELECT DISTINCT ON (NOT EXISTS (SELECT 1 FROM lookup l WHERE l.id = events.id))
                id
             FROM events
             ORDER BY NOT (EXISTS (SELECT 1 FROM lookup l WHERE l.id = events.id)) ASC, score DESC",
        ),
        "5\n6"
    );

    // IN (SELECT ...) and NOT IN vs NOT (... IN ...)
    assert_eq!(
        rows(
            &mut s,
            "SELECT DISTINCT ON (events.id IN (SELECT l.id FROM lookup l WHERE l.grp = 'g1'))
                id
             FROM events
             ORDER BY id IN (SELECT l.id FROM lookup l WHERE l.grp = 'g1') DESC, score DESC",
        ),
        "5\n6"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT DISTINCT ON (id NOT IN (SELECT l.id FROM lookup l WHERE l.grp = 'g1'))
                id
             FROM events
             ORDER BY NOT (id IN (SELECT l.id FROM lookup l WHERE l.grp = 'g1')) ASC, score DESC",
        ),
        "5\n6"
    );

    // = ANY (SELECT ...)
    assert_eq!(
        rows(
            &mut s,
            "SELECT DISTINCT ON (id = ANY (SELECT l.id FROM lookup l WHERE l.grp = 'g2'))
                id
             FROM events
             ORDER BY id = ANY (SELECT l.id FROM lookup l WHERE l.grp = 'g2') DESC, id ASC",
        ),
        "3\n1"
    );

    // CASE WHEN (SELECT ...) ... END
    assert_eq!(
        rows(
            &mut s,
            "SELECT DISTINCT ON (
                CASE WHEN (SELECT l.weight FROM lookup l WHERE l.id = events.id) >= 150
                     THEN 'heavy'
                     ELSE 'light'
                END
             ) id
             FROM events
             ORDER BY
                CASE WHEN (SELECT l.weight FROM lookup l WHERE l.id = events.id) >= 150
                     THEN 'heavy'
                     ELSE 'light'
                END ASC,
                id ASC",
        ),
        "2\n1"
    );

    // Cast syntax differences (CAST(... AS TEXT) vs ::text), extra parens, whitespace, case, and
    // qualified vs unqualified single-table column references
    assert_eq!(
        rows(
            &mut s,
            "SELECT DISTINCT ON (CAST((COALESCE(events.ext_id, ((SELECT events.title)))) AS TEXT))
                id
             FROM events
             ORDER BY
                coalesce(EXT_ID, (select TITLE))::text ASC NULLS LAST,
                score DESC",
        ),
        "2\n5\n6"
    );

    // Scalar subquery containing a CTE and a UNION
    assert_eq!(
        rows(
            &mut s,
            "SELECT DISTINCT ON ((
                WITH m AS (SELECT l.grp FROM lookup l WHERE l.id = events.id)
                SELECT grp FROM m
                UNION
                SELECT 'fallback' WHERE NOT EXISTS (SELECT 1 FROM m)
             )) id
             FROM events
             ORDER BY (
                WITH m AS (SELECT l.grp FROM lookup l WHERE l.id = events.id)
                SELECT grp FROM m
                UNION
                SELECT 'fallback' WHERE NOT EXISTS (SELECT 1 FROM m)
             ) ASC, score DESC",
        ),
        "6\n5\n3"
    );
}

#[test]
fn distinct_on_mismatched_subqueries_must_fail_42p10() {
    let st = store();
    let mut s = sess(&st);
    run(&mut s, EVENTS_MULTI);

    for sql in [
        // Different column inside bare scalar subquery
        "SELECT DISTINCT ON ((SELECT ext_id)) id
         FROM events
         ORDER BY (SELECT title), id",
        // Different column inside nested scalar subquery
        "SELECT DISTINCT ON (COALESCE(ext_id, (SELECT title))) id
         FROM events
         ORDER BY COALESCE(ext_id, (SELECT ext_id)), id",
        // Inner unqualified `id` refers to lookup.id, NOT events.id
        "SELECT DISTINCT ON ((SELECT l.grp FROM lookup l WHERE l.id = events.id)) id
         FROM events
         ORDER BY (SELECT l.grp FROM lookup l WHERE l.id = id), id",
        // EXISTS vs NOT EXISTS
        "SELECT DISTINCT ON (EXISTS (SELECT 1 FROM lookup l WHERE l.id = events.id)) id
         FROM events
         ORDER BY NOT EXISTS (SELECT 1 FROM lookup l WHERE l.id = events.id), id",
        // Non-matching leading ORDER BY before matching subquery
        "SELECT DISTINCT ON ((SELECT ext_id)) id
         FROM events
         ORDER BY id, (SELECT ext_id)",
        // Repeated first DISTINCT ON key in ORDER BY must NOT mask missing second DISTINCT ON key
        "SELECT DISTINCT ON ((SELECT ext_id), title) id
         FROM events
         ORDER BY (SELECT ext_id), (SELECT ext_id), id",
        // Non-DISTINCT ON key sandwiched between DISTINCT ON keys
        "SELECT DISTINCT ON ((SELECT ext_id), title) id
         FROM events
         ORDER BY (SELECT ext_id), id, title",
        // Join with different table qualifiers must not match
        "SELECT DISTINCT ON (e.id) e.id
         FROM events e JOIN lookup l ON e.id = l.id
         ORDER BY l.id, e.score",
    ] {
        assert_eq!(code(&mut s, sql), "42P10", "expected 42P10 for: {sql}");
    }
}

#[test]
fn distinct_and_group_by_with_scalar_subqueries() {
    let st = store();
    let mut s = sess(&st);
    run(&mut s, EVENTS_MULTI);

    // SELECT DISTINCT ... ORDER BY with matching scalar subquery
    assert_eq!(
        rows(
            &mut s,
            "SELECT DISTINCT COALESCE(ext_id, (SELECT title))
             FROM events
             ORDER BY COALESCE(ext_id, (SELECT title)) ASC NULLS LAST",
        ),
        "a\nb\n~"
    );
    // SELECT DISTINCT ... ORDER BY with NON-matching scalar subquery must still fail 42P10
    assert_eq!(
        code(
            &mut s,
            "SELECT DISTINCT (SELECT ext_id) FROM events ORDER BY (SELECT title)",
        ),
        "42P10"
    );

    // GROUP BY + SELECT + HAVING + ORDER BY with scalar subquery expression
    assert_eq!(
        rows(
            &mut s,
            "SELECT COALESCE(ext_id, (SELECT title)) AS k, count(*)
             FROM events
             GROUP BY COALESCE(ext_id, (SELECT title))
             HAVING COALESCE(ext_id, (SELECT title)) IS NOT NULL
             ORDER BY COALESCE(ext_id, (SELECT title))",
        ),
        "a|3\nb|2"
    );

    // GROUP BY with correlated subquery + HAVING + ORDER BY
    assert_eq!(
        rows(
            &mut s,
            "SELECT (SELECT l.grp FROM lookup l WHERE l.id = events.id) AS g, count(*)
             FROM events
             GROUP BY (SELECT l.grp FROM lookup l WHERE l.id = events.id)
             HAVING (SELECT l.grp FROM lookup l WHERE l.id = events.id) IS NOT NULL
             ORDER BY (SELECT l.grp FROM lookup l WHERE l.id = events.id)",
        ),
        "g1|3\ng2|2"
    );

    // GROUP BY mismatch with scalar subquery must fail with 42803
    assert_eq!(
        code(
            &mut s,
            "SELECT COALESCE(ext_id, (SELECT title)), count(*)
             FROM events
             GROUP BY COALESCE(ext_id, (SELECT ext_id))",
        ),
        "42803"
    );

    // GROUP BY ROLLUP + GROUPING(...) with scalar subquery inside expression
    assert_eq!(
        rows(
            &mut s,
            "SELECT
                COALESCE(ext_id, (SELECT title)) AS k,
                GROUPING(COALESCE(ext_id, (SELECT title))) AS is_total,
                count(*)
             FROM events
             GROUP BY ROLLUP (COALESCE(ext_id, (SELECT title)))
             ORDER BY is_total ASC, k ASC NULLS LAST",
        ),
        "a|0|3\nb|0|2\n~|0|2\n~|1|7"
    );

    // GROUP BY ROLLUP + GROUPING(...) with bare scalar subquery (rolled-up row must be NULL)
    assert_eq!(
        rows(
            &mut s,
            "SELECT
                (SELECT COALESCE(title, 'missing')) AS k,
                GROUPING((SELECT COALESCE(title, 'missing'))) AS is_total,
                count(*)
             FROM events
             WHERE id IN (1, 6, 7)
             GROUP BY ROLLUP ((SELECT COALESCE(title, 'missing')))
             ORDER BY is_total ASC, k ASC NULLS LAST",
        ),
        "missing|0|2\nt1|0|1\n~|1|3"
    );

    // DISTINCT ON combined with GROUP BY and scalar subquery
    assert_eq!(
        rows(
            &mut s,
            "SELECT DISTINCT ON (COALESCE(ext_id, (SELECT title)))
                COALESCE(ext_id, (SELECT title)) AS dedupe_key,
                count(*) AS cnt
             FROM events
             GROUP BY COALESCE(ext_id, (SELECT title))
             ORDER BY dedupe_key ASC NULLS LAST, cnt DESC",
        ),
        "a|3\nb|2\n~|2"
    );
}
