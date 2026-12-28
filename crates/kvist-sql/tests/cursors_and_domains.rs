//! Integration tests for PL/pgSQL `CURSOR` support and `CREATE / ALTER / DROP DOMAIN`.

mod common;

use common::{code, rows as q, run, sess, store};
use kvist_sql::Session;
use kvist_sql::diff::{DiffBaseMode, DiffOptions, branch_diff, branch_diff_sql};
use kvist_store::{KvistStore, StoreConfig};

fn session(sql: &str) -> (KvistStore, Session) {
    let st = store();
    let mut s = sess(&st);
    if !sql.is_empty() {
        run(&mut s, sql);
    }
    (st, s)
}

// =============================================================================
// Part 1: PL/pgSQL Cursors
// =============================================================================

#[test]
fn calcom_avatar_migration_cursor_pattern() {
    let (_st, mut s) = session(
        r#"
        CREATE TABLE "users" (
            "id" INT PRIMARY KEY,
            "avatar" TEXT
        );
        CREATE TABLE "avatars" (
            "userId" INT PRIMARY KEY,
            "data" TEXT NOT NULL
        );
        INSERT INTO "users" ("id", "avatar") VALUES
            (1, 'https://cdn.example/1.png'),
            (2, NULL),
            (3, ''),
            (4, 'https://cdn.example/4.png');
        "#,
    );

    run(
        &mut s,
        r#"
        DO $$
        DECLARE
          cur CURSOR FOR SELECT "id", "avatar" FROM "users" WHERE "avatar" IS NOT NULL AND "avatar" != '' ORDER BY "id";
          rec RECORD;
        BEGIN
          OPEN cur;
          LOOP
            FETCH cur INTO rec;
            EXIT WHEN NOT FOUND;
            INSERT INTO "avatars" ("userId", "data") VALUES (rec.id, rec.avatar);
          END LOOP;
          CLOSE cur;
        END $$;
        "#,
    );

    assert_eq!(
        q(
            &mut s,
            r#"SELECT "userId", "data" FROM "avatars" ORDER BY "userId""#
        ),
        "1|https://cdn.example/1.png\n4|https://cdn.example/4.png"
    );
}

#[test]
fn parameterized_bound_cursors_and_multi_target_fetch() {
    let (_st, mut s) = session(
        "CREATE TABLE items (id INT PRIMARY KEY, tag TEXT, val INT);
         CREATE TABLE out_log (step INT PRIMARY KEY, summary TEXT);
         INSERT INTO items VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30), (4, 'b', 40);",
    );

    run(
        &mut s,
        r#"
        DO $$
        DECLARE
          c CURSOR (p_tag TEXT, min_val INT) FOR
            SELECT id, val FROM items WHERE tag = p_tag AND val >= min_val ORDER BY id;
          v_id INT;
          v_val INT;
          step INT := 0;
        BEGIN
          -- Positional arguments
          OPEN c('a', 15);
          LOOP
            FETCH c INTO v_id, v_val;
            EXIT WHEN NOT FOUND;
            step := step + 1;
            INSERT INTO out_log VALUES (step, format('pos:%s=%s', v_id, v_val));
          END LOOP;
          CLOSE c;

          -- Reopen with named arguments in reversed order
          OPEN c(min_val := 20, p_tag := 'b');
          LOOP
            FETCH NEXT FROM c INTO v_id, v_val;
            EXIT WHEN NOT FOUND;
            step := step + 1;
            INSERT INTO out_log VALUES (step, format('named:%s=%s', v_id, v_val));
          END LOOP;
          CLOSE c;
        END $$;
        "#,
    );

    assert_eq!(
        q(&mut s, "SELECT step, summary FROM out_log ORDER BY step"),
        "1|pos:3=30\n2|named:2=20\n3|named:4=40"
    );
}

#[test]
fn unbound_refcursor_static_and_dynamic_execute() {
    let (_st, mut s) = session(
        "CREATE TABLE nums (n INT PRIMARY KEY, label TEXT);
         INSERT INTO nums VALUES (1, 'one'), (2, 'two'), (3, 'three'), (4, 'four');
         CREATE FUNCTION sum_via_refcursor(threshold INT) RETURNS TEXT LANGUAGE plpgsql AS $$
         DECLARE
           rc REFCURSOR;
           r RECORD;
           static_sum INT := 0;
           dyn_labels TEXT := '';
         BEGIN
           OPEN rc FOR SELECT n FROM nums WHERE n <= threshold ORDER BY n;
           LOOP
             FETCH FROM rc INTO r;
             EXIT WHEN NOT FOUND;
             static_sum := static_sum + r.n;
           END LOOP;
           CLOSE rc;

           OPEN rc FOR EXECUTE 'SELECT label FROM nums WHERE n > $1 ORDER BY n' USING threshold;
           LOOP
             FETCH IN rc INTO r;
             EXIT WHEN NOT FOUND;
             IF dyn_labels <> '' THEN
               dyn_labels := dyn_labels || ',';
             END IF;
             dyn_labels := dyn_labels || r.label;
           END LOOP;
           CLOSE rc;

           RETURN static_sum::text || ':' || dyn_labels;
         END $$;",
    );

    assert_eq!(q(&mut s, "SELECT sum_via_refcursor(2)"), "3:three,four");
}

#[test]
fn fetch_and_move_directions_and_no_scroll() {
    let (_st, mut s) = session(
        "CREATE TABLE seq_t (n INT PRIMARY KEY);
         INSERT INTO seq_t VALUES (10), (20), (30), (40), (50);
         CREATE FUNCTION test_scroll() RETURNS TEXT LANGUAGE plpgsql AS $$
         DECLARE
           cur SCROLL CURSOR FOR SELECT n FROM seq_t ORDER BY n;
           v INT;
           moved INT;
           res TEXT := '';
         BEGIN
           OPEN cur;
           FETCH FIRST FROM cur INTO v;          res := res || v;
           FETCH LAST FROM cur INTO v;           res := res || ',' || v;
           FETCH PRIOR FROM cur INTO v;          res := res || ',' || v;
           FETCH ABSOLUTE 2 FROM cur INTO v;     res := res || ',' || v;
           FETCH RELATIVE 2 FROM cur INTO v;     res := res || ',' || v;
           FETCH RELATIVE -1 FROM cur INTO v;    res := res || ',' || v;
           FETCH ABSOLUTE -1 FROM cur INTO v;    res := res || ',' || v;
           -- Move before first, then forward 2 (skips 10, 20), then fetch next -> 30
           MOVE ABSOLUTE 0 FROM cur;
           MOVE FORWARD 2 FROM cur;
           GET DIAGNOSTICS moved = ROW_COUNT;
           FETCH NEXT FROM cur INTO v;           res := res || ',m' || moved || ':' || v;
           -- Move backward 1 (to 20), then fetch prior -> 10
           MOVE BACKWARD 1 FROM cur;
           FETCH BACKWARD FROM cur INTO v;       res := res || ',' || v;
           -- Move all remaining rows (20, 30, 40, 50 = 4 rows)
           MOVE ALL FROM cur;
           GET DIAGNOSTICS moved = ROW_COUNT;
           res := res || ',all=' || moved || ',f=' || FOUND::text;
           -- Fetching at EOF sets FOUND = false and target = NULL
           FETCH FORWARD FROM cur INTO v;
           res := res || ',eof=' || COALESCE(v::text, 'NULL') || ',f=' || FOUND::text;
           CLOSE cur;
           RETURN res;
         END $$;",
    );

    assert_eq!(
        q(&mut s, "SELECT test_scroll()"),
        "10,50,40,20,40,30,50,m2:30,10,all=4,f=true,eof=NULL,f=false"
    );

    // NO SCROLL rejects backward / random access with SQLSTATE 55000
    assert_eq!(
        code(
            &mut s,
            r#"DO $$
            DECLARE
              cur NO SCROLL CURSOR FOR SELECT n FROM seq_t ORDER BY n;
              v INT;
            BEGIN
              OPEN cur;
              FETCH NEXT FROM cur INTO v;
              FETCH PRIOR FROM cur INTO v;
            END $$"#
        ),
        "55000"
    );
    assert_eq!(
        code(
            &mut s,
            r#"DO $$
            DECLARE
              cur NO SCROLL CURSOR FOR SELECT n FROM seq_t ORDER BY n;
              v INT;
            BEGIN
              OPEN cur;
              FETCH FIRST FROM cur INTO v;
            END $$"#
        ),
        "55000"
    );
}

#[test]
fn for_cursor_loop_auto_open_close_and_exception_cleanup() {
    let (_st, mut s) = session(
        "CREATE TABLE kv (k INT PRIMARY KEY, v TEXT);
         INSERT INTO kv VALUES (1, 'a'), (2, 'b'), (3, 'c');
         CREATE FUNCTION test_for_cursor() RETURNS TEXT LANGUAGE plpgsql AS $$
         DECLARE
           cur CURSOR (lo INT) FOR SELECT k, v FROM kv WHERE k >= lo ORDER BY k;
           acc TEXT := '';
         BEGIN
           -- Undeclared loop record variable, early EXIT still closes cursor
           FOR r IN cur(1) LOOP
             acc := acc || r.v;
             EXIT WHEN r.k = 2;
           END LOOP;

           -- Cursor was closed by FOR loop, so reopening works cleanly
           FOR r IN cur(2) LOOP
             acc := acc || ':' || r.v;
           END LOOP;

           -- Exception inside FOR loop also closes cursor cleanly
           BEGIN
             FOR r IN cur(1) LOOP
               RAISE EXCEPTION 'boom';
             END LOOP;
           EXCEPTION WHEN OTHERS THEN
             acc := acc || '!caught';
           END;

           -- Still reopenable after caught exception
           OPEN cur(3);
           CLOSE cur;

           -- Empty cursor sets FOUND = false
           FOR r IN cur(99) LOOP
             acc := acc || 'never';
           END LOOP;
           acc := acc || ',found=' || FOUND::text;
           RETURN acc;
         END $$;",
    );

    assert_eq!(
        q(&mut s, "SELECT test_for_cursor()"),
        "ab:b:c!caught,found=false"
    );
}

#[test]
fn cursor_error_codes_closed_and_already_open() {
    let (_st, mut s) = session("");

    // Fetching a closed bound cursor -> 24000
    assert_eq!(
        code(
            &mut s,
            r#"DO $$
            DECLARE
              cur CURSOR FOR SELECT 1;
              v INT;
            BEGIN
              FETCH cur INTO v;
            END $$"#
        ),
        "24000"
    );

    // Fetching after CLOSE -> 24000
    assert_eq!(
        code(
            &mut s,
            r#"DO $$
            DECLARE
              cur CURSOR FOR SELECT 1;
              v INT;
            BEGIN
              OPEN cur;
              CLOSE cur;
              FETCH cur INTO v;
            END $$"#
        ),
        "24000"
    );

    // Fetching an unopened REFCURSOR -> 24000
    assert_eq!(
        code(
            &mut s,
            r#"DO $$
            DECLARE
              cur REFCURSOR;
              v INT;
            BEGIN
              FETCH cur INTO v;
            END $$"#
        ),
        "24000"
    );

    // MOVE on closed cursor -> 24000
    assert_eq!(
        code(
            &mut s,
            r#"DO $$
            DECLARE
              cur CURSOR FOR SELECT 1;
            BEGIN
              MOVE NEXT FROM cur;
            END $$"#
        ),
        "24000"
    );

    // CLOSE on already-closed cursor -> 24000
    assert_eq!(
        code(
            &mut s,
            r#"DO $$
            DECLARE
              cur CURSOR FOR SELECT 1;
            BEGIN
              OPEN cur;
              CLOSE cur;
              CLOSE cur;
            END $$"#
        ),
        "24000"
    );

    // Reopening an already-open cursor -> 42P03
    assert_eq!(
        code(
            &mut s,
            r#"DO $$
            DECLARE
              cur CURSOR FOR SELECT 1;
            BEGIN
              OPEN cur;
              OPEN cur;
            END $$"#
        ),
        "42P03"
    );

    // FOR loop over already-open cursor -> 42P03
    assert_eq!(
        code(
            &mut s,
            r#"DO $$
            DECLARE
              cur CURSOR FOR SELECT 1;
            BEGIN
              OPEN cur;
              FOR r IN cur LOOP
                NULL;
              END LOOP;
            END $$"#
        ),
        "42P03"
    );
}

#[test]
fn cursor_loop_respects_statement_timeout() {
    let (_st, mut s) = session("SET statement_timeout = '50ms';");
    assert_eq!(
        code(
            &mut s,
            r#"DO $$
            DECLARE
              cur SCROLL CURSOR FOR SELECT 1 AS x;
              v INT;
            BEGIN
              OPEN cur;
              LOOP
                FETCH FIRST FROM cur INTO v;
              END LOOP;
            END $$"#
        ),
        "57014"
    );
}

// =============================================================================
// Part 2: CREATE / ALTER / DROP DOMAIN
// =============================================================================

#[test]
fn postgrest_email_domain_and_enforcement() {
    let (_st, mut s) = session(
        r#"
        CREATE SCHEMA api;
        CREATE DOMAIN api.email_addr AS text CHECK (VALUE LIKE '%@%');
        CREATE TABLE api.contacts (
            id INT PRIMARY KEY,
            email api.email_addr
        );
        "#,
    );

    // Valid INSERT & NULL (nullable domain)
    run(
        &mut s,
        "INSERT INTO api.contacts VALUES (1, 'alice@example.com'), (2, NULL);",
    );
    assert_eq!(
        q(&mut s, "SELECT id, email FROM api.contacts ORDER BY id"),
        "1|alice@example.com\n2|~"
    );

    // Invalid INSERT -> 23514 (check_violation)
    assert_eq!(
        code(
            &mut s,
            "INSERT INTO api.contacts VALUES (3, 'not-an-email')"
        ),
        "23514"
    );

    // Invalid UPDATE -> 23514
    assert_eq!(
        code(
            &mut s,
            "UPDATE api.contacts SET email = 'missing-at-sign' WHERE id = 1"
        ),
        "23514"
    );

    // Valid UPDATE
    run(
        &mut s,
        "UPDATE api.contacts SET email = 'bob@example.com' WHERE id = 2;",
    );
    assert_eq!(
        q(&mut s, "SELECT id, email FROM api.contacts ORDER BY id"),
        "1|alice@example.com\n2|bob@example.com"
    );

    // Explicit casts
    assert_eq!(
        q(&mut s, "SELECT 'ok@example.com'::api.email_addr"),
        "ok@example.com"
    );
    assert_eq!(q(&mut s, "SELECT NULL::api.email_addr"), "~");
    assert_eq!(code(&mut s, "SELECT 'bad'::api.email_addr"), "23514");
}

#[test]
fn domain_not_null_default_and_modifiers() {
    let (_st, mut s) = session(
        r#"
        CREATE DOMAIN non_empty_code AS varchar(8) NOT NULL DEFAULT 'DEF1'
            CONSTRAINT code_min_len CHECK (length(VALUE) >= 2);
        CREATE TABLE products (
            id INT PRIMARY KEY,
            code non_empty_code,
            override_code non_empty_code DEFAULT 'OVR1'
        );
        "#,
    );

    // Omitted column picks up domain DEFAULT; column DEFAULT overrides domain DEFAULT
    run(&mut s, "INSERT INTO products (id) VALUES (1);");
    assert_eq!(
        q(&mut s, "SELECT id, code, override_code FROM products"),
        "1|DEF1|OVR1"
    );

    // Explicit NULL violates domain NOT NULL -> 23502
    assert_eq!(
        code(&mut s, "INSERT INTO products (id, code) VALUES (2, NULL)"),
        "23502"
    );
    assert_eq!(
        code(&mut s, "UPDATE products SET code = NULL WHERE id = 1"),
        "23502"
    );
    assert_eq!(code(&mut s, "SELECT NULL::non_empty_code"), "23502");

    // Violates domain CHECK -> 23514
    assert_eq!(
        code(&mut s, "INSERT INTO products (id, code) VALUES (2, 'A')"),
        "23514"
    );
    assert_eq!(code(&mut s, "SELECT 'A'::non_empty_code"), "23514");

    // Violates underlying varchar(8) length -> 22001
    assert_eq!(
        code(
            &mut s,
            "INSERT INTO products (id, code) VALUES (2, '123456789')"
        ),
        "22001"
    );

    // UPDATE ... SET col = DEFAULT uses domain default
    run(
        &mut s,
        "UPDATE products SET code = 'XY99' WHERE id = 1;
         UPDATE products SET code = DEFAULT WHERE id = 1;",
    );
    assert_eq!(q(&mut s, "SELECT code FROM products WHERE id = 1"), "DEF1");
}

#[test]
fn domain_nested_arrays_like_alter_table_and_functions() {
    let (_st, mut s) = session(
        r#"
        CREATE DOMAIN pos_int AS INT CHECK (VALUE > 0);
        CREATE DOMAIN small_pos_int AS pos_int CHECK (VALUE < 100);
        CREATE TABLE scores (
            id INT PRIMARY KEY,
            score small_pos_int,
            tags pos_int[]
        );
        "#,
    );

    // Nested domain checks both parent and child constraints
    run(&mut s, "INSERT INTO scores VALUES (1, 50, ARRAY[1, 2, 3]);");
    assert_eq!(
        code(&mut s, "INSERT INTO scores VALUES (2, 0, ARRAY[1])"),
        "23514"
    );
    assert_eq!(
        code(&mut s, "INSERT INTO scores VALUES (2, 100, ARRAY[1])"),
        "23514"
    );
    assert_eq!(code(&mut s, "SELECT (-1)::small_pos_int"), "23514");
    assert_eq!(code(&mut s, "SELECT 150::small_pos_int"), "23514");
    assert_eq!(q(&mut s, "SELECT '42'::small_pos_int + 8"), "50");

    // Domain arrays validate every element
    assert_eq!(
        code(&mut s, "INSERT INTO scores VALUES (2, 10, ARRAY[1, -5])"),
        "23514"
    );
    assert_eq!(code(&mut s, "SELECT ARRAY[1, 0]::pos_int[]"), "23514");

    // CREATE TABLE (LIKE ...) preserves domain type and enforcement
    run(&mut s, "CREATE TABLE scores_copy (LIKE scores);");
    run(&mut s, "INSERT INTO scores_copy VALUES (1, 25, ARRAY[5]);");
    assert_eq!(
        code(&mut s, "INSERT INTO scores_copy VALUES (2, -3, ARRAY[5])"),
        "23514"
    );

    // ALTER TABLE ADD COLUMN with domain
    run(
        &mut s,
        "CREATE DOMAIN rating AS INT NOT NULL DEFAULT 5 CHECK (VALUE BETWEEN 1 AND 5);
         ALTER TABLE scores ADD COLUMN rate rating;",
    );
    assert_eq!(q(&mut s, "SELECT id, rate FROM scores"), "1|5");
    assert_eq!(
        code(&mut s, "UPDATE scores SET rate = 6 WHERE id = 1"),
        "23514"
    );

    // ALTER TABLE ADD COLUMN with NOT NULL domain and NO default fails on non-empty table
    run(&mut s, "CREATE DOMAIN req_int AS INT NOT NULL;");
    assert_eq!(
        code(&mut s, "ALTER TABLE scores ADD COLUMN req req_int"),
        "23502"
    );

    // ALTER TABLE ALTER COLUMN TYPE validates existing rows against domain
    run(
        &mut s,
        "CREATE TABLE raw_nums (id INT PRIMARY KEY, n INT);
         INSERT INTO raw_nums VALUES (1, 10), (2, -5);",
    );
    assert_eq!(
        code(&mut s, "ALTER TABLE raw_nums ALTER COLUMN n TYPE pos_int"),
        "23514"
    );
    run(&mut s, "DELETE FROM raw_nums WHERE id = 2;");
    run(&mut s, "ALTER TABLE raw_nums ALTER COLUMN n TYPE pos_int;");
    assert_eq!(code(&mut s, "INSERT INTO raw_nums VALUES (3, 0)"), "23514");

    // Functions with domain parameter and return type enforce domain constraints
    run(
        &mut s,
        r#"
        CREATE FUNCTION double_pos(x pos_int) RETURNS small_pos_int LANGUAGE sql AS $$
            SELECT x * 2
        $$;
        "#,
    );
    assert_eq!(q(&mut s, "SELECT double_pos(20)"), "40");
    // Input violates pos_int
    assert_eq!(code(&mut s, "SELECT double_pos(-3)"), "23514");
    // Output (60 * 2 = 120) violates small_pos_int
    assert_eq!(code(&mut s, "SELECT double_pos(60)"), "23514");
}

#[test]
fn alter_domain_full_lifecycle() {
    let (_st, mut s) = session(
        r#"
        CREATE SCHEMA alt;
        CREATE DOMAIN tag_code AS TEXT;
        CREATE TABLE items (id INT PRIMARY KEY, tag tag_code);
        INSERT INTO items VALUES (1, 'ok'), (2, NULL);
        "#,
    );

    // SET DEFAULT / DROP DEFAULT reflected dynamically on INSERT
    run(&mut s, "ALTER DOMAIN tag_code SET DEFAULT 'default_tag';");
    run(&mut s, "INSERT INTO items (id) VALUES (3);");
    assert_eq!(
        q(&mut s, "SELECT id, tag FROM items WHERE id = 3"),
        "3|default_tag"
    );
    run(&mut s, "ALTER DOMAIN tag_code DROP DEFAULT;");
    run(&mut s, "INSERT INTO items (id) VALUES (4);");
    assert_eq!(q(&mut s, "SELECT id, tag FROM items WHERE id = 4"), "4|~");

    // SET NOT NULL fails while NULL rows exist -> 23502
    assert_eq!(code(&mut s, "ALTER DOMAIN tag_code SET NOT NULL"), "23502");
    run(&mut s, "UPDATE items SET tag = 'filled' WHERE tag IS NULL;");
    run(&mut s, "ALTER DOMAIN tag_code SET NOT NULL;");
    assert_eq!(code(&mut s, "INSERT INTO items VALUES (5, NULL)"), "23502");
    run(&mut s, "ALTER DOMAIN tag_code DROP NOT NULL;");
    run(&mut s, "INSERT INTO items VALUES (5, NULL);");

    // ADD CONSTRAINT CHECK fails when existing rows violate
    assert_eq!(
        code(
            &mut s,
            "ALTER DOMAIN tag_code ADD CONSTRAINT min_len CHECK (length(VALUE) >= 3)"
        ),
        "23514"
    );

    // ADD CONSTRAINT ... NOT VALID succeeds, enforces on new writes, then VALIDATE checks existing
    run(
        &mut s,
        "ALTER DOMAIN tag_code ADD CONSTRAINT min_len CHECK (length(VALUE) >= 3) NOT VALID;",
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT conname, convalidated FROM pg_constraint WHERE conname = 'min_len'"
        ),
        "min_len|f"
    );
    // New writes are checked even while NOT VALID
    assert_eq!(code(&mut s, "INSERT INTO items VALUES (6, 'x')"), "23514");
    // VALIDATE fails until row 1 ('ok') is fixed
    assert_eq!(
        code(&mut s, "ALTER DOMAIN tag_code VALIDATE CONSTRAINT min_len"),
        "23514"
    );
    run(&mut s, "UPDATE items SET tag = 'okay' WHERE id = 1;");
    run(&mut s, "ALTER DOMAIN tag_code VALIDATE CONSTRAINT min_len;");
    assert_eq!(
        q(
            &mut s,
            "SELECT conname, convalidated FROM pg_constraint WHERE conname = 'min_len'"
        ),
        "min_len|t"
    );

    // RENAME CONSTRAINT & DROP CONSTRAINT [IF EXISTS]
    run(
        &mut s,
        "ALTER DOMAIN tag_code RENAME CONSTRAINT min_len TO tag_min_len;",
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT conname FROM pg_constraint WHERE conname = 'tag_min_len'"
        ),
        "tag_min_len"
    );
    run(
        &mut s,
        "ALTER DOMAIN tag_code DROP CONSTRAINT IF EXISTS nonexistent;",
    );
    run(&mut s, "ALTER DOMAIN tag_code DROP CONSTRAINT tag_min_len;");
    // Now 'x' is allowed again
    run(&mut s, "INSERT INTO items VALUES (6, 'x');");

    // RENAME TO & SET SCHEMA update existing table columns & catalogs
    run(&mut s, "ALTER DOMAIN tag_code RENAME TO label_code;");
    run(&mut s, "ALTER DOMAIN label_code SET SCHEMA alt;");
    run(
        &mut s,
        "ALTER DOMAIN alt.label_code ADD CONSTRAINT no_space CHECK (VALUE NOT LIKE '% %');",
    );
    assert_eq!(
        code(&mut s, "INSERT INTO items VALUES (7, 'bad space')"),
        "23514"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT domain_schema, domain_name FROM information_schema.domains WHERE domain_name = 'label_code'"
        ),
        "alt|label_code"
    );
}

#[test]
fn drop_domain_restrict_cascade_and_if_exists() {
    let (_st, mut s) = session(
        r#"
        CREATE DOMAIN d1 AS INT CHECK (VALUE > 0);
        CREATE DOMAIN d2 AS d1 CHECK (VALUE < 10);
        CREATE TABLE t (id INT PRIMARY KEY, x d1, y d2);
        "#,
    );

    // Missing domain
    assert_eq!(code(&mut s, "DROP DOMAIN nope"), "42704");
    run(&mut s, "DROP DOMAIN IF EXISTS nope;");

    // RESTRICT fails when table / child domain depends on it -> 2BP01
    assert_eq!(code(&mut s, "DROP DOMAIN d1"), "2BP01");
    assert_eq!(code(&mut s, "DROP DOMAIN d2 RESTRICT"), "2BP01");

    // CASCADE drops child domain and dependent table columns
    run(&mut s, "DROP DOMAIN d1 CASCADE;");
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM information_schema.domains WHERE domain_name IN ('d1', 'd2')"
        ),
        "0"
    );
    // Only id remains on t
    run(&mut s, "INSERT INTO t VALUES (1);");
    assert_eq!(q(&mut s, "SELECT * FROM t"), "1");
}

#[test]
fn domain_catalog_pg_type_basetype_constraint_and_info_schema() {
    let (_st, mut s) = session(
        r#"
        CREATE SCHEMA api;
        CREATE DOMAIN api.email_addr AS text NOT NULL DEFAULT 'a@b.com'
            CONSTRAINT email_at CHECK (VALUE LIKE '%@%');
        CREATE DOMAIN api.strict_email AS api.email_addr
            CONSTRAINT email_dot CHECK (VALUE LIKE '%.%');
        CREATE TABLE api.users (id INT PRIMARY KEY, email api.strict_email);
        "#,
    );

    // pg_type reports typtype='d', typbasetype, typnotnull, typdefault
    assert_eq!(
        q(
            &mut s,
            "SELECT t.typname, t.typtype, t.typbasetype, t.typnotnull, t.typdefault,
                    pg_basetype(t.oid), format_type(t.oid, t.typtypmod)
             FROM pg_type t
             JOIN pg_namespace n ON n.oid = t.typnamespace
             WHERE n.nspname = 'api' AND t.typname = 'email_addr'"
        ),
        "email_addr|d|25|t|'a@b.com'|25|api.email_addr"
    );

    // Nested domain: typbasetype points to parent domain OID, pg_basetype walks all the way to text (25)!
    assert_eq!(
        q(
            &mut s,
            "SELECT s.typtype,
                    s.typbasetype = e.oid AS points_to_parent,
                    pg_basetype(s.oid) AS root_base_oid,
                    'api.strict_email'::regtype::oid = s.oid AS regtype_matches
             FROM pg_type s
             JOIN pg_type e ON e.typname = 'email_addr'
             WHERE s.typname = 'strict_email'"
        ),
        "d|t|25|t"
    );

    // pg_attribute.atttypid points to domain OID, pg_basetype(atttypid) = 25 (PostgREST pattern!)
    assert_eq!(
        q(
            &mut s,
            "SELECT a.attname, t.typname, t.typtype, pg_basetype(a.atttypid)
             FROM pg_attribute a
             JOIN pg_class c ON c.oid = a.attrelid
             JOIN pg_type t ON t.oid = a.atttypid
             WHERE c.relname = 'users' AND a.attname = 'email'"
        ),
        "email|strict_email|d|25"
    );

    // pg_constraint exposes domain checks via contypid + pg_get_constraintdef
    assert_eq!(
        q(
            &mut s,
            "SELECT c.conname, c.contype, c.conrelid, t.typname, pg_get_constraintdef(c.oid)
             FROM pg_constraint c
             JOIN pg_type t ON t.oid = c.contypid
             ORDER BY c.conname"
        ),
        "email_at|c|0|email_addr|CHECK ((value LIKE '%@%'))\nemail_dot|c|0|strict_email|CHECK ((value LIKE '%.%'))"
    );

    // information_schema.domains & domain_constraints
    assert_eq!(
        q(
            &mut s,
            "SELECT domain_schema, domain_name, data_type, domain_default, udt_name
             FROM information_schema.domains
             ORDER BY domain_name"
        ),
        "api|email_addr|text|'a@b.com'|text\napi|strict_email|text|~|text"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT constraint_schema, constraint_name, domain_name
             FROM information_schema.domain_constraints
             ORDER BY constraint_name"
        ),
        "api|email_at|email_addr\napi|email_dot|strict_email"
    );
}

#[test]
fn domain_persistence_across_restart_and_branch_isolation() {
    let dir = std::env::temp_dir().join(format!(
        "kvist_domain_persist_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("kvist.db");

    // 1. Create domain + table on disk and verify branch isolation + branch_diff
    {
        let st = KvistStore::open(&db_path, StoreConfig::default()).unwrap();
        let mut main = Session::new(st.clone(), "main");
        run(
            &mut main,
            r#"
            CREATE SCHEMA api;
            CREATE DOMAIN api.email_addr AS text CHECK (VALUE LIKE '%@%');
            CREATE TABLE api.users (id INT PRIMARY KEY, email api.email_addr);
            INSERT INTO api.users VALUES (1, 'main@example.com');
            "#,
        );

        // Create branch `dev` and tighten domain ONLY on `dev`
        st.create_branch("dev", "main").unwrap();
        let mut dev = Session::new(st.clone(), "dev");
        run(
            &mut dev,
            "ALTER DOMAIN api.email_addr ADD CONSTRAINT corp_only CHECK (VALUE LIKE '%@example.com');
             CREATE DOMAIN api.port_num AS INT CHECK (VALUE BETWEEN 1 AND 65535);",
        );

        // `dev` enforces corp_only and has port_num; `main` does NOT!
        assert_eq!(
            code(
                &mut dev,
                "INSERT INTO api.users VALUES (2, 'user@other.org')"
            ),
            "23514"
        );
        run(
            &mut main,
            "INSERT INTO api.users VALUES (2, 'user@other.org');",
        );
        assert_eq!(
            q(
                &mut main,
                "SELECT count(*) FROM information_schema.domains WHERE domain_name = 'port_num'"
            ),
            "0"
        );
        assert_eq!(
            q(
                &mut dev,
                "SELECT count(*) FROM information_schema.domains WHERE domain_name = 'port_num'"
            ),
            "1"
        );

        // Verify branch_diff & branch_diff_sql handle domains cleanly
        let diff = branch_diff(&st, "main", "dev", DiffOptions::default()).unwrap();
        assert!(!diff.schema.is_empty());
        let sql_diff = branch_diff_sql(&st, "main", "dev", DiffBaseMode::TwoWay).unwrap();
        assert!(sql_diff.sql.contains("CREATE DOMAIN"), "{}", sql_diff.sql);
    }

    // 2. Reopen store from disk and verify domain + constraints + catalog survived restart
    {
        let st = KvistStore::open(&db_path, StoreConfig::default()).unwrap();
        let mut main = Session::new(st.clone(), "main");
        assert_eq!(
            q(&mut main, "SELECT id, email FROM api.users ORDER BY id"),
            "1|main@example.com\n2|user@other.org"
        );
        assert_eq!(
            code(&mut main, "INSERT INTO api.users VALUES (3, 'invalid')"),
            "23514"
        );
        assert_eq!(
            q(
                &mut main,
                "SELECT typname, typtype, typbasetype FROM pg_type WHERE typname = 'email_addr'"
            ),
            "email_addr|d|25"
        );

        let mut dev = Session::new(st, "dev");
        assert_eq!(
            code(
                &mut dev,
                "INSERT INTO api.users VALUES (3, 'user@other.org')"
            ),
            "23514"
        );
        assert_eq!(q(&mut dev, "SELECT 8080::api.port_num"), "8080");
        assert_eq!(code(&mut dev, "SELECT 70000::api.port_num"), "23514");
    }

    let _ = std::fs::remove_dir_all(&dir);
}

// =============================================================================
// Regression Tests for Review Findings
// =============================================================================

#[test]
fn domain_recursive_check_returns_54001_instead_of_stack_overflow() {
    let (_st, mut s) = session(
        "CREATE DOMAIN self_rec AS INT;
         ALTER DOMAIN self_rec ADD CONSTRAINT self_chk CHECK (VALUE::self_rec > 0);",
    );
    assert_eq!(code(&mut s, "SELECT 1::self_rec"), "54001");
}

#[test]
fn domain_cast_in_indexed_pk_lookup_not_bypassed() {
    let (_st, mut s) = session(
        "CREATE DOMAIN pos_id AS INT CHECK (VALUE > 0);
         CREATE TABLE lookup_t (id INT PRIMARY KEY, v INT);
         CREATE INDEX lookup_v_idx ON lookup_t (v);
         INSERT INTO lookup_t VALUES (1, 10), (2, 20);",
    );
    // PK lookup must still enforce domain CHECK
    assert_eq!(
        code(&mut s, "SELECT * FROM lookup_t WHERE id = (-1)::pos_id"),
        "23514"
    );
    // Secondary index lookup must still enforce domain CHECK
    assert_eq!(
        code(&mut s, "SELECT * FROM lookup_t WHERE v = 0::pos_id"),
        "23514"
    );
    // Valid cast still returns the row
    assert_eq!(
        q(&mut s, "SELECT id, v FROM lookup_t WHERE id = 1::pos_id"),
        "1|10"
    );
}

#[test]
fn domain_diff_sql_is_executable_for_modified_nested_array_and_not_valid() {
    let st = store();
    let mut main = sess(&st);
    run(
        &mut main,
        r#"
        CREATE SCHEMA api;
        CREATE DOMAIN api.email_addr AS text CHECK (VALUE LIKE '%@%');
        CREATE DOMAIN api.int_arr AS int[];
        CREATE TABLE api.users (
            id INT PRIMARY KEY,
            email api.email_addr,
            nums api.int_arr
        );
        INSERT INTO api.users VALUES (1, 'ok@example.com', ARRAY[1, 2]);
        "#,
    );

    st.create_branch("dev", "main").unwrap();
    st.create_branch("apply_target", "main").unwrap();

    let mut dev = Session::new(st.clone(), "dev");
    run(
        &mut dev,
        r#"
        ALTER DOMAIN api.email_addr SET DEFAULT 'anon@example.com';
        ALTER DOMAIN api.email_addr SET NOT NULL;
        ALTER DOMAIN api.email_addr ADD CONSTRAINT corp_only CHECK (VALUE LIKE '%@example.com') NOT VALID;
        CREATE DOMAIN api.z_parent AS int CHECK (VALUE > 0);
        CREATE DOMAIN api.a_child AS api.z_parent CHECK (VALUE < 100);
        CREATE DOMAIN api.sub_arr AS api.int_arr;
        CREATE TABLE api.extra (id INT PRIMARY KEY, arr api.sub_arr, c api.a_child);
        "#,
    );

    let diff_sql = branch_diff_sql(&st, "main", "dev", DiffBaseMode::TwoWay).unwrap();
    assert!(diff_sql.sql.contains("ALTER DOMAIN"), "{}", diff_sql.sql);
    assert!(
        !diff_sql.sql.contains("DROP DOMAIN api.email_addr"),
        "modified referenced domain must use ALTER DOMAIN, not DROP: {}",
        diff_sql.sql
    );
    assert!(
        !diff_sql.sql.contains("int_arr[]"),
        "array-backed domain must not get double []: {}",
        diff_sql.sql
    );

    // Actually execute every generated diff statement on a fresh clone of `main`!
    let mut target = Session::new(st.clone(), "apply_target");
    run(&mut target, &diff_sql.sql);

    // Verify applied schema behaves identically to `dev`
    assert_eq!(
        code(
            &mut target,
            "INSERT INTO api.users (id, email) VALUES (2, 'bad@other.org')"
        ),
        "23514"
    );
    assert_eq!(
        code(
            &mut target,
            "INSERT INTO api.users (id, email) VALUES (2, NULL)"
        ),
        "23502"
    );
    run(&mut target, "INSERT INTO api.users (id) VALUES (2);");
    assert_eq!(
        q(&mut target, "SELECT email FROM api.users WHERE id = 2"),
        "anon@example.com"
    );
    run(
        &mut target,
        "INSERT INTO api.extra VALUES (1, ARRAY[1, 2], 50);",
    );
    assert_eq!(
        code(
            &mut target,
            "INSERT INTO api.extra VALUES (2, ARRAY[1], 200)"
        ),
        "23514"
    );

    // Also verify VALIDATE CONSTRAINT diff is non-empty and executable
    st.create_branch("dev_valid", "dev").unwrap();
    let mut dev_valid = Session::new(st.clone(), "dev_valid");
    run(
        &mut dev_valid,
        "ALTER DOMAIN api.email_addr VALIDATE CONSTRAINT corp_only;",
    );
    let val_diff = branch_diff_sql(&st, "dev", "dev_valid", DiffBaseMode::TwoWay).unwrap();
    assert!(
        val_diff.sql.contains("VALIDATE CONSTRAINT"),
        "{}",
        val_diff.sql
    );
    run(&mut target, &val_diff.sql);
}

#[test]
fn domain_over_array_of_domain_and_2d_arrays() {
    let (_st, mut s) = session(
        r#"
        CREATE DOMAIN pos_int AS INT DEFAULT 7 CHECK (VALUE > 0);
        CREATE DOMAIN pos_int_arr AS pos_int[];
        CREATE TABLE arr_t (
            id INT PRIMARY KEY,
            a pos_int_arr,
            b pos_int[]
        );
        "#,
    );

    // Valid 1D and 2D arrays
    run(
        &mut s,
        "INSERT INTO arr_t VALUES (1, ARRAY[1, 2], ARRAY[3, 4]);",
    );
    assert_eq!(q(&mut s, "SELECT ARRAY[1, 2]::pos_int_arr"), "{1,2}");
    // Element violation inside domain-over-array-of-domain
    assert_eq!(code(&mut s, "SELECT ARRAY[1, -5]::pos_int_arr"), "23514");
    // 2D array element violation
    assert_eq!(
        code(&mut s, "SELECT ARRAY[ARRAY[1, 2], ARRAY[3, -4]]::pos_int[]"),
        "23514"
    );
    // pg_basetype on array domain returns _int4 (1007), NOT int4 (23)
    assert_eq!(
        q(&mut s, "SELECT pg_basetype('pos_int_arr'::regtype)"),
        "1007"
    );
    // Scalar default (7) is NOT inherited across array boundary for pos_int_arr or pos_int[]
    run(&mut s, "INSERT INTO arr_t (id) VALUES (2);");
    assert_eq!(
        q(&mut s, "SELECT id, a, b FROM arr_t WHERE id = 2"),
        "2|~|~"
    );
}

#[test]
fn domain_generated_column_enforces_check_and_not_null() {
    let (_st, mut s) = session(
        r#"
        CREATE DOMAIN pos_total AS INT NOT NULL CHECK (VALUE > 0);
        CREATE TABLE orders_gen (
            id INT PRIMARY KEY,
            qty INT NOT NULL,
            price INT NOT NULL,
            total pos_total GENERATED ALWAYS AS (qty * price) STORED
        );
        "#,
    );

    // Valid generated value succeeds (NOT NULL must not falsely trigger before computation)
    run(
        &mut s,
        "INSERT INTO orders_gen (id, qty, price) VALUES (1, 3, 10);",
    );
    assert_eq!(q(&mut s, "SELECT id, total FROM orders_gen"), "1|30");

    // Generated value <= 0 violates domain CHECK -> 23514
    assert_eq!(
        code(
            &mut s,
            "INSERT INTO orders_gen (id, qty, price) VALUES (2, -1, 10)"
        ),
        "23514"
    );
}

#[test]
fn domain_check_calling_user_defined_function() {
    let (_st, mut s) = session(
        r#"
        CREATE FUNCTION is_slug(s TEXT) RETURNS BOOL LANGUAGE sql IMMUTABLE AS $$
            SELECT length(s) > 0 AND s = lower(s)
        $$;
        CREATE DOMAIN slug AS TEXT CHECK (is_slug(VALUE));
        CREATE TABLE posts (id INT PRIMARY KEY, slug slug);
        "#,
    );

    run(&mut s, "INSERT INTO posts VALUES (1, 'hello-world');");
    assert_eq!(
        code(&mut s, "INSERT INTO posts VALUES (2, 'Hello-World')"),
        "23514"
    );
    assert_eq!(q(&mut s, "SELECT 'good'::slug"), "good");
    assert_eq!(code(&mut s, "SELECT 'BAD'::slug"), "23514");
}

#[test]
fn domain_search_path_shadowing_and_qualified_views() {
    let (_st, mut s) = session(
        r#"
        CREATE SCHEMA s1;
        CREATE DOMAIN public.code_t AS INT CHECK (VALUE > 0);
        CREATE DOMAIN s1.code_t AS INT CHECK (VALUE < 0);
        SET search_path = s1, public;
        CREATE VIEW v_code AS SELECT (-5)::code_t AS c;
        "#,
    );

    // s1.code_t shadows public.code_t when search_path = s1, public
    assert_eq!(q(&mut s, "SELECT (-1)::code_t"), "-1");
    assert_eq!(code(&mut s, "SELECT 1::code_t"), "23514");
    assert_eq!(
        q(
            &mut s,
            "SELECT 'code_t'::regtype::oid = t.oid FROM pg_type t JOIN pg_namespace n ON n.oid = t.typnamespace WHERE n.nspname = 's1' AND t.typname = 'code_t'"
        ),
        "t"
    );

    // Changing search_path back to public does NOT break the persisted view (its cast was qualified to s1.code_t)
    run(&mut s, "SET search_path = public;");
    assert_eq!(q(&mut s, "SELECT c FROM s1.v_code"), "-5");
    assert_eq!(q(&mut s, "SELECT 1::code_t"), "1");
    assert_eq!(code(&mut s, "SELECT (-1)::code_t"), "23514");
}

#[test]
fn domain_cross_object_dependencies_enum_multi_drop_and_views() {
    let (_st, mut s) = session(
        r#"
        CREATE TYPE mood AS ENUM ('happy', 'sad');
        CREATE DOMAIN strict_mood AS mood NOT NULL;
        "#,
    );

    // Cannot DROP TYPE mood while domain strict_mood depends on it -> 2BP01
    assert_eq!(code(&mut s, "DROP TYPE mood"), "2BP01");
    // Renaming enum updates domain's base_type_name so enum validation still works
    run(&mut s, "ALTER TYPE mood RENAME TO feeling;");
    assert_eq!(q(&mut s, "SELECT 'happy'::strict_mood"), "happy");
    assert_eq!(code(&mut s, "SELECT 'angry'::strict_mood"), "22P02");
    assert_eq!(code(&mut s, "SELECT NULL::strict_mood"), "23502");
    // DROP TYPE feeling CASCADE also drops strict_mood
    run(&mut s, "DROP TYPE feeling CASCADE;");
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM information_schema.domains WHERE domain_name = 'strict_mood'"
        ),
        "0"
    );

    // Multi-target DROP DOMAIN parent, child works with RESTRICT (drops child first) and CASCADE
    run(
        &mut s,
        "CREATE DOMAIN p1 AS INT;
         CREATE DOMAIN c1 AS p1;
         CREATE DOMAIN p2 AS INT;
         CREATE DOMAIN c2 AS p2;
         CREATE VIEW v_p2 AS SELECT 1::p2 AS x;",
    );
    run(&mut s, "DROP DOMAIN p1, c1 RESTRICT;");
    // View dependency blocks DROP DOMAIN p2 without CASCADE
    assert_eq!(code(&mut s, "DROP DOMAIN p2, c2 RESTRICT"), "2BP01");
    run(&mut s, "DROP DOMAIN p2, c2 CASCADE;");
}

#[test]
fn plpgsql_for_table_move_expr_fetch_zero_and_subxact_reopen() {
    let (_st, mut s) = session(
        r#"
        CREATE TABLE t_cur (id INT PRIMARY KEY, name TEXT);
        INSERT INTO t_cur VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd');
        CREATE FUNCTION test_cursor_edge_cases() RETURNS TEXT LANGUAGE plpgsql AS $$
        DECLARE
          cur SCROLL CURSOR FOR SELECT id, name FROM t_cur ORDER BY id;
          r RECORD;
          step INT := 2;
          out_txt TEXT := '';
        BEGIN
          -- FOR rec IN SHOW ... LOOP still works (not misclassified as cursor)
          FOR r IN SHOW standard_conforming_strings LOOP
            out_txt := out_txt || r.standard_conforming_strings;
          END LOOP;
          out_txt := out_txt || '|';

          -- MOVE <var_expr> FROM cur and FETCH FORWARD 0 re-fetching current row
          OPEN cur;
          MOVE step FROM cur;
          FETCH FORWARD 0 FROM cur INTO r;
          out_txt := out_txt || r.id || ':' || r.name || '|';

          -- Subtransaction rollback after CLOSE + re-OPEN with same portal name closes reopened cursor
          BEGIN
            CLOSE cur;
            OPEN cur;
            RAISE EXCEPTION 'abort_reopen';
          EXCEPTION WHEN OTHERS THEN
            NULL;
          END;

          -- Cursor opened inside aborted subtransaction must be closed now
          BEGIN
            FETCH NEXT FROM cur INTO r;
            out_txt := out_txt || 'still_open';
          EXCEPTION WHEN invalid_cursor_state THEN
            out_txt := out_txt || 'closed_on_rollback';
          END;
          RETURN out_txt;
        END $$;
        "#,
    );

    assert_eq!(
        q(&mut s, "SELECT test_cursor_edge_cases()"),
        "on|2:b|closed_on_rollback"
    );
}

#[test]
fn domain_plpgsql_null_assignment_and_out_params_and_returns_table() {
    let (_st, mut s) = session(
        r#"
        CREATE DOMAIN req_pos AS INT NOT NULL CHECK (VALUE > 0);
        CREATE FUNCTION out_fn(x INT, OUT y req_pos) LANGUAGE plpgsql AS $$
        BEGIN
          y := x;
        END $$;
        CREATE FUNCTION tbl_fn(x INT) RETURNS TABLE (val req_pos) LANGUAGE sql AS $$
          SELECT x
        $$;
        "#,
    );

    // Valid values pass
    assert_eq!(q(&mut s, "SELECT out_fn(5)"), "5");
    assert_eq!(q(&mut s, "SELECT val FROM tbl_fn(7)"), "7");

    // PL/pgSQL variable assignment of NULL to NOT NULL domain raises 23502
    assert_eq!(
        code(
            &mut s,
            r#"DO $$
            DECLARE x req_pos := 1;
            BEGIN
              x := NULL;
            END $$"#
        ),
        "23502"
    );

    // OUT parameter & RETURNS TABLE enforce domain constraints
    assert_eq!(code(&mut s, "SELECT out_fn(-2)"), "23514");
    assert_eq!(code(&mut s, "SELECT out_fn(NULL)"), "23502");
    assert_eq!(code(&mut s, "SELECT val FROM tbl_fn(-3)"), "23514");
    assert_eq!(code(&mut s, "SELECT val FROM tbl_fn(NULL)"), "23502");
}

#[test]
fn domain_column_uses_v3_table_format_for_fail_closed_downgrade() {
    let (st, mut s) = session(
        "CREATE DOMAIN pos_num AS INT CHECK (VALUE > 0);
         CREATE TABLE v3_dom (id INT PRIMARY KEY, n pos_num);",
    );

    let key = kvist_sql::catalog::table_catalog_key_in_schema("public", "v3_dom");
    let raw_json = |st: &KvistStore| -> serde_json::Value {
        let raw = st.get("main", &key).unwrap().unwrap();
        serde_json::from_slice(&raw).unwrap()
    };

    // 1. Domain table uses v3 (`"stored_columns"`, no `"columns"`, `"min_version": 3`) so both
    //    v0.3.2 and v0.3.3 fail closed instead of silently skipping domain constraints.
    let json = raw_json(&st);
    assert!(
        json.get("columns").is_none(),
        "tables with domain columns must omit v1 `columns` so v0.3.2 fails closed"
    );
    assert!(json.get("stored_columns").is_some());
    assert_eq!(json.get("min_version"), Some(&serde_json::json!(3)));

    // 2. Adding a catalog-stored missing default and then clearing it via TRUNCATE keeps v3.
    run(&mut s, "INSERT INTO v3_dom VALUES (1, 10);");
    run(
        &mut s,
        "ALTER TABLE v3_dom ADD COLUMN tag TEXT DEFAULT 'ok';",
    );
    let with_missing = raw_json(&st);
    assert!(with_missing.get("columns").is_none());
    assert!(with_missing.get("stored_columns").is_some());
    assert_eq!(with_missing.get("min_version"), Some(&serde_json::json!(3)));

    run(&mut s, "TRUNCATE v3_dom;");
    let after_truncate = raw_json(&st);
    assert!(after_truncate.get("columns").is_none());
    assert!(after_truncate.get("stored_columns").is_some());
    assert_eq!(
        after_truncate.get("min_version"),
        Some(&serde_json::json!(3))
    );

    // 3. Toggling RLS on a domain table keeps v3.
    run(&mut s, "ALTER TABLE v3_dom ENABLE ROW LEVEL SECURITY;");
    assert_eq!(
        raw_json(&st).get("min_version"),
        Some(&serde_json::json!(3))
    );
    run(&mut s, "ALTER TABLE v3_dom DISABLE ROW LEVEL SECURITY;");
    assert_eq!(
        raw_json(&st).get("min_version"),
        Some(&serde_json::json!(3))
    );

    // 4. Dropping the domain column while RLS is enabled downgrades v3 -> v2, and disabling RLS
    //    afterwards restores v1 (`"columns"`, no `"min_version"`).
    run(&mut s, "ALTER TABLE v3_dom ENABLE ROW LEVEL SECURITY;");
    run(&mut s, "ALTER TABLE v3_dom DROP COLUMN n;");
    let rls_only = raw_json(&st);
    assert!(rls_only.get("columns").is_none());
    assert!(rls_only.get("stored_columns").is_some());
    assert_eq!(rls_only.get("min_version"), Some(&serde_json::json!(2)));

    run(&mut s, "ALTER TABLE v3_dom DISABLE ROW LEVEL SECURITY;");
    let v1_after_drop = raw_json(&st);
    assert!(v1_after_drop.get("columns").is_some());
    assert!(v1_after_drop.get("stored_columns").is_none());
    assert!(v1_after_drop.get("min_version").is_none());

    // 5. ALTER TABLE ADD COLUMN (domain) upgrades v1 -> v3, and ALTER COLUMN TYPE back to INT
    //    downgrades v3 -> v1 (or v3 -> v2 if RLS is enabled).
    run(&mut s, "ALTER TABLE v3_dom ADD COLUMN m pos_num;");
    let re_added = raw_json(&st);
    assert!(re_added.get("columns").is_none());
    assert!(re_added.get("stored_columns").is_some());
    assert_eq!(re_added.get("min_version"), Some(&serde_json::json!(3)));

    run(&mut s, "ALTER TABLE v3_dom ENABLE ROW LEVEL SECURITY;");
    run(&mut s, "ALTER TABLE v3_dom ALTER COLUMN m TYPE INT;");
    let retyped_with_rls = raw_json(&st);
    assert!(retyped_with_rls.get("columns").is_none());
    assert!(retyped_with_rls.get("stored_columns").is_some());
    assert_eq!(
        retyped_with_rls.get("min_version"),
        Some(&serde_json::json!(2))
    );

    run(&mut s, "ALTER TABLE v3_dom DISABLE ROW LEVEL SECURITY;");
    run(&mut s, "ALTER TABLE v3_dom ALTER COLUMN m TYPE pos_num;");
    assert_eq!(
        raw_json(&st).get("min_version"),
        Some(&serde_json::json!(3))
    );
    run(&mut s, "ALTER TABLE v3_dom ALTER COLUMN m TYPE INT;");
    let retyped_plain = raw_json(&st);
    assert!(retyped_plain.get("columns").is_some());
    assert!(retyped_plain.get("stored_columns").is_none());
    assert!(retyped_plain.get("min_version").is_none());

    // 6. Two domain columns: dropping only one keeps v3; dropping the last restores v1.
    run(
        &mut s,
        "CREATE TABLE v3_two (id INT PRIMARY KEY, a pos_num, b pos_num);",
    );
    let two_key = kvist_sql::catalog::table_catalog_key_in_schema("public", "v3_two");
    let table_json = |st: &KvistStore, name: &str| -> serde_json::Value {
        let k = kvist_sql::catalog::table_catalog_key_in_schema("public", name);
        serde_json::from_slice(&st.get("main", &k).unwrap().unwrap()).unwrap()
    };
    assert_eq!(
        table_json(&st, "v3_two").get("min_version"),
        Some(&serde_json::json!(3))
    );
    run(&mut s, "ALTER TABLE v3_two DROP COLUMN a;");
    let one_left =
        serde_json::from_slice::<serde_json::Value>(&st.get("main", &two_key).unwrap().unwrap())
            .unwrap();
    assert!(one_left.get("columns").is_none());
    assert!(one_left.get("stored_columns").is_some());
    assert_eq!(one_left.get("min_version"), Some(&serde_json::json!(3)));
    run(&mut s, "ALTER TABLE v3_two DROP COLUMN b;");
    let none_left = table_json(&st, "v3_two");
    assert!(none_left.get("columns").is_some());
    assert!(none_left.get("stored_columns").is_none());
    assert!(none_left.get("min_version").is_none());

    // 7. Array domain column (`pos_num[]`), domain-over-domain, CTAS (WITH DATA / WITH NO DATA /
    //    cast), materialized view, and CREATE TABLE (LIKE ...) all emit v3 (`"stored_columns"` +
    //    `"min_version": 3`).
    run(&mut s, "ALTER TABLE v3_dom ALTER COLUMN m TYPE pos_num;");
    run(&mut s, "INSERT INTO v3_dom (id, m) VALUES (1, 42);");
    run(
        &mut s,
        "CREATE DOMAIN child_num AS pos_num CHECK (VALUE < 100);
         CREATE TABLE v3_arr (id INT PRIMARY KEY, vals pos_num[]);
         CREATE TABLE v3_child (id INT PRIMARY KEY, c child_num);
         CREATE TABLE v3_like (LIKE v3_dom);
         CREATE TABLE v3_ctas AS SELECT id, m FROM v3_dom;
         CREATE TABLE v3_ctas_nodata AS SELECT id, m FROM v3_dom WITH NO DATA;
         CREATE TABLE v3_ctas_cast AS SELECT 1::pos_num AS m;
         CREATE MATERIALIZED VIEW v3_mv AS SELECT id, m FROM v3_dom;",
    );
    for tbl in [
        "v3_arr",
        "v3_child",
        "v3_like",
        "v3_ctas",
        "v3_ctas_nodata",
        "v3_ctas_cast",
        "v3_mv",
    ] {
        let j = table_json(&st, tbl);
        assert!(
            j.get("columns").is_none(),
            "{tbl} must omit v1 `columns` so v0.3.2 fails closed"
        );
        assert!(
            j.get("stored_columns").is_some(),
            "{tbl} must serialize `stored_columns`"
        );
        assert_eq!(
            j.get("min_version"),
            Some(&serde_json::json!(3)),
            "{tbl} must require catalog format v3"
        );
    }

    // 8. DROP DOMAIN CASCADE drops dependent domain columns and restores v1 on every surviving
    //    table (while dropping the dependent materialized view).
    run(&mut s, "DROP DOMAIN pos_num CASCADE;");
    for tbl in [
        "v3_dom",
        "v3_arr",
        "v3_child",
        "v3_like",
        "v3_ctas",
        "v3_ctas_nodata",
        "v3_ctas_cast",
    ] {
        let j = table_json(&st, tbl);
        assert!(
            j.get("columns").is_some(),
            "{tbl} should restore v1 `columns` after DROP DOMAIN CASCADE"
        );
        assert!(j.get("stored_columns").is_none());
        assert!(j.get("min_version").is_none());
    }
}
