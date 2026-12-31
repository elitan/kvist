//! Edge-case correctness tests for the PL/pgSQL simple expression fast path.

mod common;

use common::{code, q, run, sess, store};

/// Arithmetic loops, IF/WHILE, string building, JSONB access, arrays, RAISE, and RETURN.
#[test]
fn simple_expressions_cover_common_workloads() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE FUNCTION f_work(n int) RETURNS text LANGUAGE plpgsql AS $$
         DECLARE
             acc bigint := 0;
             i int := 0;
             evens int := 0;
             buf text := '';
             j jsonb := '{\"a\":{\"b\":\"héllo\"},\"k\":7}'::jsonb;
             arr int[] := ARRAY[10, 20, 30, 40];
             arr_sum int := 0;
         BEGIN
             FOR k IN 1..n LOOP
                 acc := acc + k;
                 arr_sum := arr_sum + arr[(k % 4) + 1];
             END LOOP;
             WHILE i < n LOOP
                 IF i % 2 = 0 THEN
                     evens := evens + 1;
                 END IF;
                 i := i + 1;
             END LOOP;
             FOR k IN 1..5 LOOP
                 buf := buf || 'é';
             END LOOP;
             buf := buf || buf;
             RAISE NOTICE 'acc=% top=%', acc, j->'a'->>'b';
             RETURN format('%s|%s|%s|%s|%s', acc, evens, arr_sum, length(buf), j->'a'->>'b');
         END; $$;",
    );
    assert_eq!(q(&mut s, "SELECT f_work(100)"), "5050|50|2500|10|héllo");
    let notices = s.take_notices();
    assert_eq!(notices.len(), 1);
    assert_eq!(notices[0].message, "acc=5050 top=héllo");
}

/// Overflow and division errors keep exact SQLSTATE, message, EXCEPTION handling, and intact vars.
#[test]
fn overflow_and_division_errors_in_simple_exprs() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE FUNCTION f_int4_overflow_in_if() RETURNS text LANGUAGE plpgsql AS $$
         DECLARE a int := 2147483647;
         BEGIN
             IF a + 1 > 0 THEN RETURN 'no'; END IF;
             RETURN 'also no';
         EXCEPTION WHEN numeric_value_out_of_range THEN
             RETURN SQLSTATE || ':' || a::text;
         END; $$;

         CREATE FUNCTION f_int2_overflow() RETURNS text LANGUAGE plpgsql AS $$
         DECLARE a smallint := 32767;
         BEGIN
             RETURN (a + 1::smallint)::text;
         EXCEPTION WHEN numeric_value_out_of_range THEN
             RETURN SQLSTATE || ':' || SQLERRM;
         END; $$;

         CREATE FUNCTION f_int4_min_div() RETURNS text LANGUAGE plpgsql AS $$
         DECLARE a int := -2147483648; b int := -1;
         BEGIN
             RETURN (a / b)::text;
         EXCEPTION WHEN numeric_value_out_of_range THEN
             RETURN SQLSTATE || ':' || a::text || ':' || b::text;
         END; $$;

         CREATE FUNCTION f_div_zero_restores_vars() RETURNS text LANGUAGE plpgsql AS $$
         DECLARE a int := 42; b int := 0; s text := 'keep';
         BEGIN
             a := a / b;
             RETURN 'unreachable';
         EXCEPTION WHEN division_by_zero THEN
             RETURN SQLSTATE || ':' || a::text || ':' || s;
         END; $$;

         CREATE FUNCTION f_expr_div_zero_restores_vars() RETURNS text LANGUAGE plpgsql AS $$
         DECLARE a int := 42; b int := 0; s text := 'keep';
         BEGIN
             a := (a + 1) / b;
             RETURN 'unreachable';
         EXCEPTION WHEN division_by_zero THEN
             RETURN SQLSTATE || ':' || a::text || ':' || s;
         END; $$;",
    );
    assert_eq!(
        q(&mut s, "SELECT f_int4_overflow_in_if()"),
        "22003:2147483647"
    );
    let int2_err = q(&mut s, "SELECT f_int2_overflow()");
    assert!(int2_err.starts_with("22003:"), "got {int2_err}");
    assert!(int2_err.contains("smallint out of range"), "got {int2_err}");
    assert_eq!(q(&mut s, "SELECT f_int4_min_div()"), "22003:-2147483648:-1");
    assert_eq!(
        q(&mut s, "SELECT f_div_zero_restores_vars()"),
        "22012:42:keep"
    );
    assert_eq!(
        q(&mut s, "SELECT f_expr_div_zero_restores_vars()"),
        "22012:42:keep"
    );
}

/// Volatile functions, user functions, and subqueries keep fresh snapshots in READ COMMITTED.
#[test]
fn non_simple_exprs_keep_fresh_snapshot_in_read_committed() {
    let st = store();
    let mut s1 = sess(&st);
    let mut s2 = sess(&st);
    run(
        &mut s1,
        "CREATE TABLE items (id int primary key, v int);
         INSERT INTO items VALUES (1, 10);
         CREATE FUNCTION get_sum() RETURNS int LANGUAGE plpgsql AS $$
         BEGIN RETURN (SELECT sum(v) FROM items); END; $$;
         CREATE FUNCTION add_row(p_id int, p_v int) RETURNS int LANGUAGE plpgsql AS $$
         BEGIN
             INSERT INTO items VALUES (p_id, p_v);
             RETURN p_v;
         END; $$;
         CREATE FUNCTION call_helper_and_subquery() RETURNS text LANGUAGE plpgsql AS $$
         DECLARE a int; b int;
         BEGIN
             a := (SELECT sum(v) FROM items);
             b := get_sum() + add_row(2, 20);
             RETURN a::text || '|' || b::text || '|' || (SELECT sum(v) FROM items)::text;
         END; $$;",
    );
    // Commit from s2 before calling in s1's READ COMMITTED transaction.
    run(&mut s1, "BEGIN");
    assert_eq!(q(&mut s1, "SELECT sum(v) FROM items"), "10");
    run(&mut s2, "INSERT INTO items VALUES (3, 5)");
    assert_eq!(q(&mut s1, "SELECT call_helper_and_subquery()"), "15|35|35");
    run(&mut s1, "COMMIT");
}

/// now() stays pinned in a transaction while clock_timestamp() stays volatile.
#[test]
fn now_and_clock_timestamp_semantics() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE FUNCTION check_clocks() RETURNS text LANGUAGE plpgsql AS $$
         DECLARE
             t1 timestamptz; t2 timestamptz;
             c1 timestamptz; c2 timestamptz;
             r1 double precision; r2 double precision;
         BEGIN
             t1 := now();
             c1 := clock_timestamp();
             r1 := random();
             t2 := now();
             c2 := clock_timestamp();
             r2 := random();
             RETURN (t1 = t2)::text || '|' || (c2 >= c1)::text || '|' || (r1 <> r2)::text;
         END; $$;",
    );
    assert_eq!(q(&mut s, "SELECT check_clocks()"), "true|true|true");
}

/// Settings changed inside a function (timezone, search_path, pg_trgm, custom) take effect.
#[test]
fn settings_changed_inside_function() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE EXTENSION pg_trgm;
         CREATE SCHEMA s1;
         CREATE SCHEMA s2;
         CREATE FUNCTION s1.tag() RETURNS text LANGUAGE sql AS $$ SELECT 'from_s1' $$;
         CREATE FUNCTION s2.tag() RETURNS text LANGUAGE sql AS $$ SELECT 'from_s2' $$;

         CREATE FUNCTION check_tz() RETURNS text LANGUAGE plpgsql AS $$
         DECLARE
             base timestamptz := '2025-06-15 12:00:00+00'::timestamptz;
             h_utc int; h_ny int; h_after_rb int;
         BEGIN
             SET LOCAL timezone = 'UTC';
             h_utc := extract(hour FROM base)::int;
             SET LOCAL timezone = 'America/New_York';
             h_ny := extract(hour FROM base)::int;
             BEGIN
                 SET LOCAL timezone = 'Asia/Tokyo';
                 RAISE EXCEPTION 'boom';
             EXCEPTION WHEN OTHERS THEN
                 NULL;
             END;
             h_after_rb := extract(hour FROM base)::int;
             RETURN h_utc::text || '|' || h_ny::text || '|' || h_after_rb::text;
         END; $$;

         CREATE FUNCTION check_search_path() RETURNS text LANGUAGE plpgsql AS $$
         DECLARE a text; b text; sc text;
         BEGIN
             SET LOCAL search_path = s1;
             a := tag();
             SET LOCAL search_path = s2;
             b := tag();
             sc := current_setting('standard_conforming_strings');
             RETURN a || '|' || b || '|' || current_schema || '|' || sc;
         END; $$;

         CREATE FUNCTION check_trgm() RETURNS text LANGUAGE plpgsql AS $$
         DECLARE lo boolean; hi boolean;
         BEGIN
             SET LOCAL pg_trgm.similarity_threshold = 0.1;
             lo := 'abcd' % 'abce';
             SET LOCAL pg_trgm.similarity_threshold = 0.99;
             hi := 'abcd' % 'abce';
             RETURN lo::text || '|' || hi::text;
         END; $$;",
    );
    assert_eq!(q(&mut s, "SELECT check_tz()"), "12|8|8");
    assert_eq!(
        q(&mut s, "SELECT check_search_path()"),
        "from_s1|from_s2|s2|on"
    );
    assert_eq!(q(&mut s, "SELECT check_trgm()"), "true|false");
}

/// Casts to domains, enums, and varchar(n) plus ALTER/DROP between calls (no stale prepared form).
#[test]
fn domains_enums_varchar_and_ddl_between_calls() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE DOMAIN pos_int AS int CHECK (VALUE > 0);
         CREATE TYPE mood AS ENUM ('ok', 'great');

         CREATE FUNCTION cast_domain(x int) RETURNS int LANGUAGE plpgsql AS $$
         BEGIN RETURN x::pos_int; END; $$;

         CREATE FUNCTION cast_enum(x text) RETURNS text LANGUAGE plpgsql AS $$
         BEGIN RETURN (x::mood)::text; END; $$;

         CREATE FUNCTION check_varchar(x text) RETURNS text LANGUAGE plpgsql AS $$
         DECLARE v varchar(3);
         BEGIN
             v := x;
             RETURN v || '|' || (x::varchar(2));
         END; $$;",
    );
    assert_eq!(q(&mut s, "SELECT cast_domain(5)"), "5");
    assert_eq!(code(&mut s, "SELECT cast_domain(0)"), "23514");
    // Alter domain constraint between calls.
    run(
        &mut s,
        "ALTER DOMAIN pos_int ADD CONSTRAINT gt10 CHECK (VALUE > 10)",
    );
    assert_eq!(code(&mut s, "SELECT cast_domain(5)"), "23514");
    assert_eq!(q(&mut s, "SELECT cast_domain(11)"), "11");

    // Enum cast and ALTER TYPE ADD VALUE between calls.
    assert_eq!(q(&mut s, "SELECT cast_enum('ok')"), "ok");
    assert_eq!(code(&mut s, "SELECT cast_enum('epic')"), "22P02");
    run(&mut s, "ALTER TYPE mood ADD VALUE 'epic'");
    assert_eq!(q(&mut s, "SELECT cast_enum('epic')"), "epic");

    // varchar(n) assignment vs explicit cast, UTF-8, trailing spaces, and overflow.
    assert_eq!(q(&mut s, "SELECT check_varchar('åäö   ')"), "åäö|åä");
    assert_eq!(code(&mut s, "SELECT check_varchar('abcd')"), "22001");
}

/// Type/table/function changes between two calls never reuse a stale prepared expression.
#[test]
fn ddl_changes_between_calls_invalidate_dynamic_prepared_expr() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE t_dyn (id int primary key, qty int, total bigint);
         CREATE TABLE t_dyn2 (id int primary key, qty numeric(10,2), total numeric(10,2));

         CREATE FUNCTION trg_mul() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             NEW.total := NEW.qty + 1;
             RETURN NEW;
         END; $$;
         CREATE TRIGGER tr1 BEFORE INSERT ON t_dyn FOR EACH ROW EXECUTE FUNCTION trg_mul();
         CREATE TRIGGER tr2 BEFORE INSERT ON t_dyn2 FOR EACH ROW EXECUTE FUNCTION trg_mul();

         CREATE FUNCTION pct_type_add(x bigint) RETURNS bigint LANGUAGE plpgsql AS $$
         DECLARE v t_dyn.qty%TYPE;
         BEGIN
             v := x;
             RETURN v + 1;
         END; $$;",
    );
    // Call 1 on t_dyn (int4): normal and int4 overflow.
    run(&mut s, "INSERT INTO t_dyn VALUES (1, 10, 0)");
    assert_eq!(q(&mut s, "SELECT total FROM t_dyn WHERE id = 1"), "11");
    assert_eq!(
        code(&mut s, "INSERT INTO t_dyn VALUES (2, 2147483647, 0)"),
        "22003"
    );
    assert_eq!(code(&mut s, "SELECT pct_type_add(2147483647)"), "22003");

    // Same trigger attached to t_dyn2 (numeric) uses numeric, not int4.
    run(&mut s, "INSERT INTO t_dyn2 VALUES (1, 1.25, 0)");
    assert_eq!(q(&mut s, "SELECT total FROM t_dyn2 WHERE id = 1"), "2.25");

    // ALTER COLUMN qty TYPE bigint: int4 narrowing must NOT stay cached!
    run(&mut s, "ALTER TABLE t_dyn ALTER COLUMN qty TYPE bigint");
    run(&mut s, "INSERT INTO t_dyn VALUES (2, 2147483647, 0)");
    assert_eq!(
        q(&mut s, "SELECT total FROM t_dyn WHERE id = 2"),
        "2147483648"
    );
    assert_eq!(q(&mut s, "SELECT pct_type_add(2147483647)"), "2147483648");

    // DROP COLUMN qty: trigger must fail with 42703, not read stale index!
    run(&mut s, "ALTER TABLE t_dyn DROP COLUMN qty");
    assert_eq!(code(&mut s, "INSERT INTO t_dyn VALUES (3, 0)"), "42703");
}

/// Replacing or dropping a called user function between two calls takes effect immediately.
#[test]
fn function_replaced_or_dropped_between_calls() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE FUNCTION helper(x int) RETURNS int LANGUAGE plpgsql AS $$
         BEGIN RETURN x + 1; END; $$;
         CREATE FUNCTION caller(x int) RETURNS int LANGUAGE plpgsql AS $$
         BEGIN RETURN helper(x) * 2; END; $$;",
    );
    assert_eq!(q(&mut s, "SELECT caller(5)"), "12");
    run(
        &mut s,
        "CREATE OR REPLACE FUNCTION helper(x int) RETURNS int LANGUAGE plpgsql AS $$
         BEGIN RETURN x + 10; END; $$;",
    );
    assert_eq!(q(&mut s, "SELECT caller(5)"), "30");
    run(&mut s, "DROP FUNCTION helper(int)");
    assert_eq!(code(&mut s, "SELECT caller(5)"), "42883");
}

/// NULL records, unassigned records, record shape changes, CASE operand type changes,
/// variable_conflict, recursion, SECURITY DEFINER, and statement_timeout in tight loops.
#[test]
fn null_records_case_conflict_recursion_security_and_timeout() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE rec_tbl (a int, b text);
         INSERT INTO rec_tbl VALUES (5, 'hi');

         CREATE FUNCTION check_null_records() RETURNS text LANGUAGE plpgsql AS $$
         DECLARE
             u record;
             r rec_tbl%ROWTYPE := NULL;
             msg text := '';
         BEGIN
             BEGIN
                 msg := (u.a + 1)::text;
             EXCEPTION WHEN object_not_in_prerequisite_state THEN
                 msg := SQLSTATE;
             END;
             RETURN msg || '|' || (u IS NULL)::text || '|' || coalesce((r.a + 1)::text, 'null');
         END; $$;

         CREATE FUNCTION check_case_types(use_int boolean) RETURNS text LANGUAGE plpgsql AS $$
         DECLARE out_txt text;
         BEGIN
             IF use_int THEN
                 CASE 2
                     WHEN 1 THEN out_txt := 'one';
                     WHEN 2 THEN out_txt := 'two';
                     ELSE out_txt := 'other';
                 END CASE;
             ELSE
                 CASE 'b'::text
                     WHEN 'a' THEN out_txt := 'A';
                     WHEN 'b' THEN out_txt := 'B';
                     ELSE out_txt := 'Z';
                 END CASE;
             END IF;
             RETURN out_txt;
         END; $$;

         CREATE FUNCTION conflict_use_var(a int) RETURNS int LANGUAGE plpgsql AS $$
         #variable_conflict use_variable
         DECLARE res int;
         BEGIN
             SELECT a + 10 INTO res FROM rec_tbl LIMIT 1;
             RETURN res;
         END; $$;

         CREATE FUNCTION conflict_use_col(a int) RETURNS int LANGUAGE plpgsql AS $$
         #variable_conflict use_column
         DECLARE res int;
         BEGIN
             SELECT a + 10 INTO res FROM rec_tbl LIMIT 1;
             RETURN res;
         END; $$;

         CREATE FUNCTION fib(n int) RETURNS int LANGUAGE plpgsql AS $$
         BEGIN
             IF n <= 1 THEN RETURN n; END IF;
             RETURN fib(n - 1) + fib(n - 2);
         END; $$;

         CREATE FUNCTION sec_def(x int) RETURNS text LANGUAGE plpgsql SECURITY DEFINER AS $$
         BEGIN
             RETURN (x + 1)::text || ':' || current_user;
         END; $$;

         CREATE FUNCTION tight_loop() RETURNS bigint LANGUAGE plpgsql AS $$
         DECLARE s bigint := 0;
         BEGIN
             FOR i IN 1..10000000 LOOP
                 s := s + i;
             END LOOP;
             RETURN s;
         END; $$;",
    );
    assert_eq!(q(&mut s, "SELECT check_null_records()"), "55000|true|null");
    assert_eq!(q(&mut s, "SELECT check_case_types(true)"), "two");
    assert_eq!(q(&mut s, "SELECT check_case_types(false)"), "B");
    assert_eq!(q(&mut s, "SELECT conflict_use_var(100)"), "110");
    assert_eq!(q(&mut s, "SELECT conflict_use_col(100)"), "15");
    assert_eq!(q(&mut s, "SELECT fib(10)"), "55");
    assert_eq!(q(&mut s, "SELECT sec_def(41)"), "42:postgres");

    // Tight loop must honor statement_timeout cleanly.
    run(&mut s, "SET statement_timeout = '20ms'");
    assert_eq!(code(&mut s, "SELECT tight_loop()"), "57014");
    run(&mut s, "RESET statement_timeout");
}

/// Loops containing non-simple expressions (`clock_timestamp()`, `random()`, `current_setting()`)
/// flush pending steps on every iteration via `with_params`; `check_interrupt` must still run on
/// every `CHECK_EVERY` boundary so `statement_timeout` stops promptly.
#[test]
fn statement_timeout_in_non_simple_expr_loops() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE FUNCTION loop_clock_ts() RETURNS int LANGUAGE plpgsql AS $$
         DECLARE t timestamptz; i int := 0;
         BEGIN
             LOOP
                 t := clock_timestamp();
                 i := i + 1;
             END LOOP;
             RETURN i;
         END; $$;
         CREATE FUNCTION loop_random() RETURNS int LANGUAGE plpgsql AS $$
         DECLARE r double precision; i int := 0;
         BEGIN
             LOOP
                 r := random();
                 i := i + 1;
             END LOOP;
             RETURN i;
         END; $$;
         CREATE FUNCTION loop_setting() RETURNS int LANGUAGE plpgsql AS $$
         DECLARE v text; i int := 0;
         BEGIN
             LOOP
                 v := current_setting('timezone');
                 i := i + 1;
             END LOOP;
             RETURN i;
         END; $$;",
    );
    run(&mut s, "SET statement_timeout = '30ms'");
    for query in [
        "SELECT loop_clock_ts()",
        "SELECT loop_random()",
        "SELECT loop_setting()",
    ] {
        let t0 = std::time::Instant::now();
        assert_eq!(code(&mut s, query), "57014", "{query} must time out");
        assert!(
            t0.elapsed() < std::time::Duration::from_secs(2),
            "{query} took too long to time out: {:?}",
            t0.elapsed()
        );
    }
    run(&mut s, "RESET statement_timeout");
}

/// BEFORE/AFTER row triggers with NEW/OLD fields and text append edge cases (NOT NULL, self-append).
#[test]
fn trigger_old_new_and_text_append_edges() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE orders (id int primary key, qty int, price int, total int, updated_at timestamptz);
         CREATE TABLE audit (row_id int, op text, diff int);

         CREATE FUNCTION trg_bef() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             NEW.total := NEW.qty * NEW.price;
             NEW.updated_at := now();
             RETURN NEW;
         END; $$;
         CREATE TRIGGER t_bef BEFORE INSERT OR UPDATE ON orders FOR EACH ROW EXECUTE FUNCTION trg_bef();

         CREATE FUNCTION trg_aft() RETURNS trigger LANGUAGE plpgsql AS $$
         DECLARE diff int;
         BEGIN
             IF TG_OP = 'INSERT' THEN
                 diff := NEW.total;
             ELSE
                 diff := NEW.total - OLD.total;
             END IF;
             INSERT INTO audit VALUES (NEW.id, TG_OP, diff);
             RETURN NULL;
         END; $$;
         CREATE TRIGGER t_aft AFTER INSERT OR UPDATE ON orders FOR EACH ROW EXECUTE FUNCTION trg_aft();

         CREATE FUNCTION text_not_null_concat() RETURNS text LANGUAGE plpgsql AS $$
         DECLARE s text NOT NULL := 'abc'; n text := NULL;
         BEGIN
             s := s || n;
             RETURN s;
         EXCEPTION WHEN null_value_not_allowed THEN
             RETURN SQLSTATE || ':' || s;
         END; $$;",
    );
    run(&mut s, "INSERT INTO orders VALUES (1, 3, 10, 0, NULL)");
    run(&mut s, "UPDATE orders SET qty = 5 WHERE id = 1");
    assert_eq!(
        q(
            &mut s,
            "SELECT total, updated_at IS NOT NULL FROM orders WHERE id = 1"
        ),
        "50|t"
    );
    assert_eq!(
        q(&mut s, "SELECT row_id, op, diff FROM audit ORDER BY op"),
        "1|INSERT|30;1|UPDATE|20"
    );
    assert_eq!(q(&mut s, "SELECT text_not_null_concat()"), "22004:abc");
}

/// `NeedsOffload` raised during a simple expression (e.g. `array_fill` blocking check)
/// propagates unchanged and is never swallowed by `EXCEPTION WHEN OTHERS`.
#[test]
fn needs_offload_propagates_unchanged_from_simple_expr() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE FUNCTION big_fill() RETURNS int LANGUAGE plpgsql AS $$
         DECLARE a int[];
         BEGIN
             a := array_fill(1, ARRAY[2000]);
             RETURN array_length(a, 1);
         EXCEPTION WHEN OTHERS THEN
             RETURN -1;
         END; $$;",
    );
    // Outside inline guard, succeeds normally.
    assert_eq!(q(&mut s, "SELECT big_fill()"), "2000");
    // Inside inline guard, `array_fill` triggers NeedsOffload and must not be caught by WHEN OTHERS.
    let _guard = kvist_store::enter_inline_guard();
    let err = s
        .execute_sql("SELECT big_fill()")
        .expect_err("expected NeedsOffload");
    assert!(err.is_needs_offload(), "expected NeedsOffload, got {err:?}");
}

/// Question 1: Kvist rejects user functions with built-in names (including schema-qualified
/// `s.now()`), while non-builtin user functions always follow live `search_path`.
#[test]
fn builtin_name_overloads_and_search_path_shadowing() {
    let mut s = sess(&store());
    run(&mut s, "CREATE SCHEMA s1; CREATE SCHEMA s2;");
    // Kvist forbids creating any user function whose name is a built-in (0A000).
    assert_eq!(
        code(
            &mut s,
            "CREATE FUNCTION lower(int) RETURNS text LANGUAGE sql AS $$ SELECT $1::text $$"
        ),
        "0A000"
    );
    assert_eq!(
        code(
            &mut s,
            "CREATE FUNCTION round(text) RETURNS text LANGUAGE sql AS $$ SELECT $1 $$"
        ),
        "0A000"
    );
    assert_eq!(
        code(
            &mut s,
            "CREATE FUNCTION s1.now() RETURNS text LANGUAGE sql AS $$ SELECT 'custom' $$"
        ),
        "0A000"
    );
    // Non-builtin user functions in schemas before pg_catalog always follow live search_path.
    run(
        &mut s,
        "CREATE FUNCTION s1.my_fn(x int) RETURNS text LANGUAGE sql AS $$ SELECT 's1:' || $1::text $$;
         CREATE FUNCTION s2.my_fn(x int) RETURNS text LANGUAGE sql AS $$ SELECT 's2:' || $1::text $$;
         CREATE FUNCTION call_my_fn(x int) RETURNS text LANGUAGE plpgsql AS $$
         BEGIN RETURN my_fn(x); END; $$;",
    );
    run(&mut s, "SET search_path = s1, pg_catalog");
    assert_eq!(q(&mut s, "SELECT public.call_my_fn(7)"), "s1:7");
    run(&mut s, "SET search_path = s2, pg_catalog");
    assert_eq!(q(&mut s, "SELECT public.call_my_fn(7)"), "s2:7");
}

/// Question 2: CREATE OR REPLACE FUNCTION, DROP TYPE / CREATE TYPE (composite & domain), and
/// ALTER TABLE .. ALTER COLUMN TYPE between two calls in one session never reuse stale types.
#[test]
fn ddl_replace_function_and_drop_recreate_types_between_calls() {
    let mut s = sess(&store());
    // 1. CREATE OR REPLACE FUNCTION with same signature, different expression/type behavior.
    run(
        &mut s,
        "CREATE FUNCTION f_rep(x int) RETURNS bigint LANGUAGE plpgsql AS $$
         BEGIN RETURN x + 1; END; $$;",
    );
    assert_eq!(q(&mut s, "SELECT f_rep(2147483646)"), "2147483647");
    assert_eq!(code(&mut s, "SELECT f_rep(2147483647)"), "22003");
    run(
        &mut s,
        "CREATE OR REPLACE FUNCTION f_rep(x int) RETURNS bigint LANGUAGE plpgsql AS $$
         BEGIN RETURN x::bigint + 1; END; $$;",
    );
    assert_eq!(q(&mut s, "SELECT f_rep(2147483647)"), "2147483648");

    // 2. DROP TYPE / CREATE TYPE for a composite used as a local variable.
    run(
        &mut s,
        "CREATE TYPE c_swap AS (a int4);
         CREATE FUNCTION f_comp_swap(x bigint) RETURNS bigint LANGUAGE plpgsql AS $$
         DECLARE r c_swap;
         BEGIN r.a := x; RETURN r.a + 1; END; $$;",
    );
    assert_eq!(q(&mut s, "SELECT f_comp_swap(10)"), "11");
    assert_eq!(code(&mut s, "SELECT f_comp_swap(2147483647)"), "22003");
    run(
        &mut s,
        "DROP TYPE c_swap; CREATE TYPE c_swap AS (a bigint);",
    );
    assert_eq!(q(&mut s, "SELECT f_comp_swap(2147483647)"), "2147483648");

    // 3. DROP DOMAIN / CREATE DOMAIN changing base type between calls in one session.
    run(
        &mut s,
        "CREATE DOMAIN d_swap AS text;
         CREATE FUNCTION f_dom_swap(v text) RETURNS text LANGUAGE plpgsql AS $$
         DECLARE d d_swap := v::d_swap;
         BEGIN RETURN (d < '2')::text || '|' || (d = '010')::text; END; $$;",
    );
    // As text, '10' < '2' is true and '10' = '010' is false.
    assert_eq!(q(&mut s, "SELECT f_dom_swap('10')"), "true|false");
    run(&mut s, "DROP DOMAIN d_swap; CREATE DOMAIN d_swap AS int4;");
    // As int4, 10 < 2 is false and 10 = 10 is true!
    assert_eq!(q(&mut s, "SELECT f_dom_swap('10')"), "false|true");

    // 4. ALTER TABLE .. ALTER COLUMN TYPE for %ROWTYPE local variable.
    run(
        &mut s,
        "CREATE TABLE t_row_swap (a int4);
         CREATE FUNCTION f_row_swap(x bigint) RETURNS bigint LANGUAGE plpgsql AS $$
         DECLARE r t_row_swap%ROWTYPE;
         BEGIN r.a := x; RETURN r.a + 1; END; $$;",
    );
    assert_eq!(q(&mut s, "SELECT f_row_swap(10)"), "11");
    assert_eq!(code(&mut s, "SELECT f_row_swap(2147483647)"), "22003");
    run(&mut s, "ALTER TABLE t_row_swap ALTER COLUMN a TYPE bigint");
    assert_eq!(q(&mut s, "SELECT f_row_swap(2147483647)"), "2147483648");
}

/// Finding 1: thread-local TimeZone stays synced across two functions in one SELECT,
/// across rows of a multi-row SELECT, across PERFORM inner_set_tz(), and after set_config().
#[test]
fn timezone_stays_synced_across_calls_rows_and_set_config() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE FUNCTION set_tz_tokyo() RETURNS int LANGUAGE plpgsql AS $$
         BEGIN
             SET LOCAL timezone = 'Asia/Tokyo';
             RETURN 1;
         END; $$;

         CREATE FUNCTION get_hour() RETURNS int LANGUAGE plpgsql AS $$
         DECLARE ts timestamptz := '2025-06-15 12:00:00+00'::timestamptz;
         BEGIN
             RETURN extract(hour FROM ts)::int;
         END; $$;

         CREATE FUNCTION tz_per_row(x int) RETURNS int LANGUAGE plpgsql AS $$
         DECLARE h int;
         BEGIN
             h := extract(hour FROM '2025-06-15 12:00:00+00'::timestamptz)::int;
             IF x = 1 THEN
                 SET LOCAL timezone = 'Asia/Tokyo';
             END IF;
             RETURN h;
         END; $$;

         CREATE FUNCTION inner_set_tz() RETURNS void LANGUAGE plpgsql AS $$
         BEGIN
             SET LOCAL timezone = 'Asia/Tokyo';
         END; $$;

         CREATE FUNCTION outer_reads_tz() RETURNS text LANGUAGE plpgsql AS $$
         DECLARE ts timestamptz := '2025-06-15 12:00:00+00'::timestamptz;
         BEGIN
             PERFORM inner_set_tz();
             RETURN extract(hour FROM ts)::int::text || '|' || to_char(ts, 'HH24');
         END; $$;

         CREATE FUNCTION f_set_config_tz() RETURNS text LANGUAGE plpgsql AS $$
         DECLARE
             x text;
             ts timestamptz := '2025-06-15 12:00:00+00'::timestamptz;
         BEGIN
             x := set_config('TimeZone', 'Asia/Tokyo', true);
             RETURN x || '|' || extract(hour FROM ts)::int::text;
         END; $$;

         CREATE FUNCTION f_opt_tz() RETURNS int LANGUAGE plpgsql SET timezone = 'Asia/Tokyo' AS $$
         DECLARE ts timestamptz := '2025-06-15 12:00:00+00'::timestamptz;
         BEGIN
             RETURN extract(hour FROM ts)::int;
         END; $$;",
    );
    // Two functions in one SELECT (autocommit -> reverted after statement).
    assert_eq!(q(&mut s, "SELECT set_tz_tokyo(), get_hour()"), "1|21");
    // Next statement sees original UTC again.
    assert_eq!(q(&mut s, "SELECT get_hour()"), "12");
    // Multi-row SELECT where row 1 changes timezone for row 2.
    assert_eq!(
        q(
            &mut s,
            "SELECT x, tz_per_row(x) FROM (VALUES (1), (2)) AS v(x) ORDER BY x"
        ),
        "1|12;2|21"
    );
    // Outer function calls PERFORM inner_set_tz() then evaluates simple extract/to_char.
    assert_eq!(q(&mut s, "SELECT outer_reads_tz()"), "21|21");
    // set_config('TimeZone', ...) inside an expression without an existing fork.
    assert_eq!(q(&mut s, "SELECT f_set_config_tz()"), "Asia/Tokyo|21");
    // Function-level SET timezone restores caller's timezone on exit.
    assert_eq!(q(&mut s, "SELECT f_opt_tz(), get_hour()"), "21|12");
}

/// Finding 2: AnyAll with pg_trgm / `%` operators stays off the simple path and honors
/// `pg_trgm.similarity_threshold` changed inside the function.
#[test]
fn any_all_trgm_operators_honor_session_thresholds() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE EXTENSION pg_trgm;
         CREATE FUNCTION check_trgm_any() RETURNS text LANGUAGE plpgsql AS $$
         DECLARE a bool; b bool; c bool; d bool;
         BEGIN
             SET LOCAL pg_trgm.similarity_threshold = 0.1;
             a := 'abcd' % ANY(ARRAY['abce', 'zzzz']);
             SET LOCAL pg_trgm.similarity_threshold = 0.99;
             b := 'abcd' % ANY(ARRAY['abce', 'zzzz']);
             SET LOCAL pg_trgm.word_similarity_threshold = 0.1;
             c := 'abc' <% ANY(ARRAY['xxabcyy', 'zzzz']);
             SET LOCAL pg_trgm.word_similarity_threshold = 0.99;
             d := 'abc' <% ANY(ARRAY['xxabcyy', 'zzzz']);
             RETURN a::text || '|' || b::text || '|' || c::text || '|' || d::text;
         END; $$;",
    );
    assert_eq!(
        q(&mut s, "SELECT check_trgm_any()"),
        "true|false|true|false"
    );
}

/// Finding 3: Enum casts in PL/pgSQL resolve by `search_path` (not `public` first) and validate
/// enum arrays and enum fields inside composites.
#[test]
fn enum_cast_resolves_by_search_path_and_checks_arrays_and_composites() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TYPE mood AS ENUM ('pub_a', 'pub_b');
         CREATE SCHEMA s2;
         CREATE TYPE s2.mood AS ENUM ('s2_x', 's2_y');
         CREATE TYPE person_mood AS (name text, m mood);

         CREATE FUNCTION f_enum_sp() RETURNS text LANGUAGE plpgsql AS $$
         BEGIN
             SET LOCAL search_path = s2;
             RETURN ('s2_x'::mood)::text;
         END; $$;

         CREATE FUNCTION f_enum_arr(x text[]) RETURNS text LANGUAGE plpgsql AS $$
         BEGIN
             RETURN (x::mood[])::text;
         END; $$;

         CREATE FUNCTION f_comp_enum(x text) RETURNS text LANGUAGE plpgsql AS $$
         BEGIN
             RETURN (x::person_mood)::text;
         END; $$;",
    );
    assert_eq!(q(&mut s, "SELECT f_enum_sp()"), "s2_x");
    assert_eq!(
        code(&mut s, "SELECT f_enum_arr(ARRAY['pub_a', 'bad'])"),
        "22P02"
    );
    assert_eq!(code(&mut s, "SELECT f_comp_enum('(alice,bad)')"), "22P02");
}

/// Per-session UDF inline guess: unknown functions try inline first, flip to direct offload
/// after being called, flip back to inline after a mentioning query does not call them, and
/// never penalize built-in-only queries or alter results/side effects.
#[test]
fn user_function_inline_guess_adapts_without_changing_results() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE small_kv (id int PRIMARY KEY, v int);
         INSERT INTO small_kv VALUES (1, 10), (2, 20);
         CREATE TABLE call_log (n int);
         CREATE FUNCTION f_small(x int) RETURNS int LANGUAGE plpgsql AS $$
         BEGIN
             RETURN x + 1;
         END; $$;
         CREATE FUNCTION f_write(x int) RETURNS int LANGUAGE plpgsql AS $$
         BEGIN
             INSERT INTO call_log VALUES (x);
             RETURN x * 10;
         END; $$;
         CREATE FUNCTION f_srf(n int) RETURNS SETOF int LANGUAGE plpgsql AS $$
         BEGIN
             RETURN NEXT n;
             RETURN NEXT n + 1;
         END; $$;",
    );

    let hit_stmt = kvist_sql::parse_sql("SELECT f_small(id) FROM small_kv WHERE id = 1")
        .unwrap()
        .pop()
        .unwrap();
    let miss_stmt = kvist_sql::parse_sql("SELECT f_small(id) FROM small_kv WHERE id = -1")
        .unwrap()
        .pop()
        .unwrap();
    let builtin_stmt =
        kvist_sql::parse_sql("SELECT lower('Row_' || id), abs(id - 50) FROM small_kv WHERE id = 1")
            .unwrap()
            .pop()
            .unwrap();
    let srf_stmt = kvist_sql::parse_sql("SELECT * FROM f_srf(5)")
        .unwrap()
        .pop()
        .unwrap();
    let write_hit = kvist_sql::parse_sql("SELECT f_write(id) FROM small_kv WHERE id = 1")
        .unwrap()
        .pop()
        .unwrap();
    let write_miss = kvist_sql::parse_sql("SELECT f_write(id) FROM small_kv WHERE id = -1")
        .unwrap()
        .pop()
        .unwrap();

    // Stateless AST check stays pure (no is_builtin() cost on Parse).
    assert!(kvist_sql::Session::stmt_can_try_inline(&hit_stmt));
    assert!(kvist_sql::Session::stmt_can_try_inline(&builtin_stmt));

    // 1. First call is unknown -> tries inline first.
    assert!(s.can_try_inline(&hit_stmt));
    assert!(s.can_try_inline(&miss_stmt));
    assert!(s.can_try_inline(&srf_stmt));

    // Simulate inline bail + offloaded execution of hit_stmt.
    let qr = s.execute_typed(&hit_stmt, &[], Vec::new()).unwrap();
    assert_eq!(qr.rows.len(), 1);
    assert_eq!(qr.rows[0][0].to_string(), "2");

    // 2. Now f_small is known to have been called -> offload directly, while built-ins stay inline.
    assert!(!s.can_try_inline(&hit_stmt));
    assert!(s.can_try_inline(&builtin_stmt));
    assert!(s.can_try_inline(&srf_stmt));

    // 3. A mentioning query that matches 0 rows offloads once, sees f_small was NOT called,
    //    and flips the guess back to inline.
    assert!(!s.can_try_inline(&miss_stmt));
    let qr = s.execute_typed(&miss_stmt, &[], Vec::new()).unwrap();
    assert!(qr.rows.is_empty());
    assert!(s.can_try_inline(&miss_stmt));
    assert!(s.can_try_inline(&hit_stmt));

    // 4. Alternating hit / miss flips cleanly back and forth with exact side effects.
    assert!(s.can_try_inline(&write_hit));
    let qr = s.execute_typed(&write_hit, &[], Vec::new()).unwrap();
    assert_eq!(qr.rows[0][0].to_string(), "10");
    assert!(!s.can_try_inline(&write_miss));
    let qr = s.execute_typed(&write_miss, &[], Vec::new()).unwrap();
    assert!(qr.rows.is_empty());
    assert!(s.can_try_inline(&write_miss));
    assert!(s.can_try_inline(&write_hit));
    let qr = s.execute_typed(&write_hit, &[], Vec::new()).unwrap();
    assert_eq!(qr.rows[0][0].to_string(), "10");
    assert!(!s.can_try_inline(&write_hit));
    assert_eq!(q(&mut s, "SELECT count(*) FROM call_log"), "2");

    // 5. SRF flips to offload after being called; built-ins stay inline.
    let qr = s.execute_typed(&srf_stmt, &[], Vec::new()).unwrap();
    assert_eq!(qr.rows.len(), 2);
    assert!(!s.can_try_inline(&srf_stmt));
    assert!(s.can_try_inline(&builtin_stmt));
}
