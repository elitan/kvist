//! Integration tests for 3-way executable schema diff (`branch_diff_sql` / `render_schema_diff_sql`).

mod common;

use common::{run, sess, store};
use kvist_sql::{DiffBaseMode, DiffOptions, Session, Value, branch_diff, branch_diff_sql};

/// Execute `diff.sql` on a fresh fork of `target_base` and assert that the resulting schema
/// matches `expected_branch` with ZERO schema differences.
#[track_caller]
fn assert_round_trip(
    st: &kvist_store::KvistStore,
    base: &str,
    feature: &str,
    mode: DiffBaseMode,
) -> kvist_sql::SchemaDiffSql {
    let sql_diff = branch_diff_sql(st, base, feature, mode).unwrap();
    let replay = format!("replay_{}", st.list_branches().len());
    st.create_branch(&replay, base).unwrap();
    let mut replay_sess = Session::new(st.clone(), &replay);
    if !sql_diff.sql.is_empty() {
        replay_sess.execute_sql(&sql_diff.sql).unwrap_or_else(|e| {
            panic!(
                "failed to apply generated SQL:\n{}\n\nerror: {e}",
                sql_diff.sql
            )
        });
    }
    let check = branch_diff(st, feature, &replay, DiffOptions::default()).unwrap();
    assert!(
        check.schema.is_empty(),
        "round-trip schema mismatch!\n--- generated SQL ---\n{}\n--- remaining diff ---\n{:#?}",
        sql_diff.sql,
        check.schema
    );
    sql_diff
}

#[test]
fn day2_drift_three_way_emits_only_feature_changes_and_applies_to_latest_main() {
    let st = store();
    let mut main = sess(&st);

    // v1 baseline on `main`
    run(
        &mut main,
        "CREATE TABLE users (
            id SERIAL PRIMARY KEY,
            email TEXT NOT NULL UNIQUE,
            name TEXT NOT NULL
        );
        INSERT INTO users (email, name) VALUES ('ada@kvist.dev', 'Ada');",
    );

    // Fork `feature` from v1
    st.create_branch("feature", "main").unwrap();

    // `main` advances with 3 independent migrations after `feature` forked
    run(
        &mut main,
        "CREATE TABLE audit_logs (
            id BIGSERIAL PRIMARY KEY,
            actor TEXT NOT NULL,
            action TEXT NOT NULL
        );",
    );
    run(&mut main, "ALTER TABLE users ADD COLUMN phone TEXT;");
    run(&mut main, "CREATE INDEX idx_users_phone ON users (phone);");

    // `feature` builds its own enum, column, table with FK, partial index, view, function, trigger
    let mut feat = Session::new(st.clone(), "feature");
    run(
        &mut feat,
        "CREATE TYPE plan_tier AS ENUM ('free', 'pro', 'enterprise');
         ALTER TABLE users ADD COLUMN tier plan_tier NOT NULL DEFAULT 'free';
         CREATE TABLE subscriptions (
             id SERIAL PRIMARY KEY,
             user_id INT NOT NULL REFERENCES users (id) ON DELETE CASCADE,
             tier plan_tier NOT NULL DEFAULT 'free',
             seats INT NOT NULL DEFAULT 1 CHECK (seats > 0),
             active BOOLEAN NOT NULL DEFAULT true
         );
         CREATE INDEX idx_subs_active_tier ON subscriptions (tier) WHERE active;
         CREATE VIEW active_subs AS
             SELECT s.id, u.email, s.tier, s.seats
             FROM subscriptions s
             JOIN users u ON u.id = s.user_id
             WHERE s.active;
         CREATE FUNCTION sub_seats_total(uid INT) RETURNS BIGINT LANGUAGE sql AS $$
             SELECT COALESCE(SUM(seats), 0) FROM subscriptions WHERE user_id = uid
         $$;
         CREATE FUNCTION touch_sub() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             RETURN NEW;
         END
         $$;
         CREATE TRIGGER trg_touch_sub BEFORE INSERT ON subscriptions
             FOR EACH ROW EXECUTE FUNCTION touch_sub();",
    );

    // 3-way diff emits ONLY `feature`'s changes — ZERO drops of `main`'s 3 migrations!
    let diff = branch_diff_sql(&st, "main", "feature", DiffBaseMode::ThreeWay).unwrap();
    assert!(diff.three_way, "expected 3-way merge_base diff");
    assert!(!diff.identical);
    assert!(!diff.statements.is_empty());
    assert!(
        !diff.sql.contains("audit_logs"),
        "3-way diff must NOT touch main's audit_logs:\n{}",
        diff.sql
    );
    assert!(
        !diff.sql.contains("phone"),
        "3-way diff must NOT drop main's users.phone:\n{}",
        diff.sql
    );
    assert!(
        !diff.sql.contains("idx_users_phone"),
        "3-way diff must NOT drop main's idx_users_phone:\n{}",
        diff.sql
    );

    // Apply `diff.sql` onto a fresh fork of today's drifted `main`!
    st.create_branch("rebased", "main").unwrap();
    let mut rebased = Session::new(st.clone(), "rebased");
    rebased.execute_sql(&diff.sql).unwrap_or_else(|e| {
        panic!(
            "failed applying 3-way SQL to latest main:\n{}\nerr: {e}",
            diff.sql
        )
    });

    // Verify BOTH main's migrations AND feature's migrations exist and work on `rebased`!
    run(
        &mut rebased,
        "INSERT INTO audit_logs (actor, action) VALUES ('ada', 'upgrade');
         UPDATE users SET phone = '+1-555-0100', tier = 'pro' WHERE email = 'ada@kvist.dev';
         INSERT INTO subscriptions (user_id, tier, seats) VALUES (1, 'pro', 5);",
    );
    let r = rebased
        .execute_sql("SELECT email, tier::text, seats FROM active_subs;")
        .unwrap();
    assert_eq!(
        r[0].rows,
        vec![vec![
            Value::Text("ada@kvist.dev".into()),
            Value::Text("pro".into()),
            Value::Int64(5),
        ]]
    );
    let total = rebased.execute_sql("SELECT sub_seats_total(1);").unwrap();
    assert_eq!(total[0].rows[0][0], Value::Int64(5));
    let logs = rebased
        .execute_sql("SELECT COUNT(*) FROM audit_logs;")
        .unwrap();
    assert_eq!(logs[0].rows[0][0], Value::Int64(1));

    // 2-way mode directly transforms `main` head -> `feature` head (dropping main's objects)
    let two_way = assert_round_trip(&st, "main", "feature", DiffBaseMode::TwoWay);
    assert!(!two_way.three_way);
    assert!(two_way.sql.contains("DROP TABLE audit_logs;"));
    assert!(two_way.sql.contains("DROP INDEX idx_users_phone;"));
    assert!(two_way.sql.contains("DROP COLUMN phone;"));
}

#[test]
fn round_trip_columns_constraints_and_indexes() {
    let st = store();
    let mut main = sess(&st);
    run(
        &mut main,
        "CREATE TABLE parents (id INT PRIMARY KEY, code TEXT NOT NULL UNIQUE);
         CREATE TABLE items (
             id INT PRIMARY KEY,
             parent_id INT REFERENCES parents (id),
             old_col INT DEFAULT 7,
             qty INT NOT NULL DEFAULT 1,
             note VARCHAR(20) DEFAULT 'hi',
             tag TEXT,
             renamed_me TEXT,
             CONSTRAINT qty_pos CHECK (qty > 0),
             CONSTRAINT tag_uniq UNIQUE (tag)
         );
         CREATE INDEX idx_items_old ON items (old_col);
         CREATE INDEX idx_items_note ON items (note);",
    );

    st.create_branch("feat", "main").unwrap();
    let mut feat = Session::new(st.clone(), "feat");
    run(
        &mut feat,
        "ALTER TABLE items DROP CONSTRAINT tag_uniq;
         ALTER TABLE items DROP CONSTRAINT qty_pos;
         DROP INDEX idx_items_old;
         ALTER TABLE items DROP COLUMN old_col;
         ALTER TABLE items RENAME COLUMN renamed_me TO label;
         ALTER TABLE items ALTER COLUMN qty TYPE BIGINT;
         ALTER TABLE items ALTER COLUMN qty DROP NOT NULL;
         ALTER TABLE items ALTER COLUMN qty SET DEFAULT 10;
         ALTER TABLE items ALTER COLUMN note DROP DEFAULT;
         ALTER TABLE items ALTER COLUMN note SET NOT NULL;
         ALTER TABLE items ADD COLUMN price NUMERIC(10, 2) NOT NULL DEFAULT 0.00;
         ALTER TABLE items ADD COLUMN active BOOLEAN NOT NULL DEFAULT true;
         ALTER TABLE items ADD CONSTRAINT price_nonneg CHECK (price >= 0);
         ALTER TABLE items ADD CONSTRAINT label_uniq UNIQUE (label);
         ALTER TABLE items ADD CONSTRAINT fk_parent_code FOREIGN KEY (parent_id) REFERENCES parents (id) ON DELETE SET NULL;
         DROP INDEX idx_items_note;
         CREATE UNIQUE INDEX idx_items_note_lower ON items (lower(note)) WHERE active;",
    );

    let diff = assert_round_trip(&st, "main", "feat", DiffBaseMode::ThreeWay);
    assert!(
        diff.sql
            .contains("ALTER TABLE items RENAME COLUMN renamed_me TO label;")
    );
    assert!(diff.sql.contains("ALTER TABLE items DROP COLUMN old_col;"));
    assert!(
        diff.sql
            .contains("ALTER TABLE items ALTER COLUMN qty TYPE bigint;")
    );
    assert!(
        diff.sql
            .contains("ALTER TABLE items ALTER COLUMN qty DROP NOT NULL;")
    );
    assert!(
        diff.sql
            .contains("ALTER TABLE items ALTER COLUMN qty SET DEFAULT 10;")
    );
    assert!(
        diff.sql
            .contains("ALTER TABLE items ALTER COLUMN note DROP DEFAULT;")
    );
    assert!(
        diff.sql
            .contains("ALTER TABLE items ALTER COLUMN note SET NOT NULL;")
    );
    assert!(diff.sql.contains("ADD CONSTRAINT price_nonneg CHECK"));
    assert!(
        diff.sql
            .contains("CREATE UNIQUE INDEX idx_items_note_lower ON items")
    );
    assert!(diff.sql.contains("WHERE active"));
}

#[test]
fn round_trip_enums_composites_sequences_views_functions_and_triggers() {
    let st = store();
    let mut main = sess(&st);
    run(
        &mut main,
        "CREATE TYPE mood AS ENUM ('sad', 'ok');
         CREATE TYPE legacy_state AS ENUM ('a', 'b');
         CREATE TYPE addr AS (city TEXT, zip TEXT);
         CREATE SEQUENCE old_seq START WITH 10 INCREMENT BY 2;
         CREATE TABLE t (
             id INT PRIMARY KEY,
             m mood,
             st legacy_state,
             a addr,
             n INT DEFAULT 0
         );
         CREATE VIEW v_base AS SELECT id, n FROM t;
         CREATE VIEW v_top AS SELECT id FROM v_base;
         CREATE FUNCTION fn_inc(x INT) RETURNS INT LANGUAGE sql AS 'SELECT x + 1';
         CREATE FUNCTION fn_drop_me(x TEXT) RETURNS TEXT LANGUAGE sql AS 'SELECT x';
         CREATE FUNCTION trg_fn() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$;
         CREATE TRIGGER tr_old BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION trg_fn();",
    );

    st.create_branch("feat", "main").unwrap();
    let mut feat = Session::new(st.clone(), "feat");
    run(
        &mut feat,
        // Enum ADD VALUE (append + BEFORE) and drop old enum after migrating column away from it
        "ALTER TYPE mood ADD VALUE 'happy';
         ALTER TYPE mood ADD VALUE 'meh' BEFORE 'ok';
         ALTER TABLE t ALTER COLUMN st TYPE TEXT;
         DROP TYPE legacy_state;
         -- Composite type (nested dependency!)
         CREATE TYPE geo_point AS (lat DOUBLE PRECISION, lng DOUBLE PRECISION);
         CREATE TYPE place AS (name TEXT, loc geo_point);
         CREATE TABLE places (
             id INT GENERATED ALWAYS AS IDENTITY (START WITH 100 INCREMENT BY 5) PRIMARY KEY,
             info place
         );
         -- Sequence modify & create
         ALTER SEQUENCE old_seq INCREMENT BY 5 MAXVALUE 1000 CYCLE;
         CREATE SEQUENCE invoice_seq AS BIGINT START WITH 5000 INCREMENT BY 10;
         -- Modify base view (drops column `n`, requiring dependent v_top drop+recreate!)
         DROP VIEW v_top;
         DROP VIEW v_base;
         CREATE VIEW v_base AS SELECT id, st FROM t;
         CREATE VIEW v_top AS SELECT id FROM v_base;
         CREATE VIEW v_places AS SELECT id FROM places;
         -- Functions & Procedures
         CREATE OR REPLACE FUNCTION fn_inc(x INT) RETURNS INT LANGUAGE sql AS 'SELECT x + 10';
         DROP FUNCTION fn_drop_me(text);
         CREATE PROCEDURE log_noop(msg TEXT) LANGUAGE plpgsql AS $$ BEGIN PERFORM msg; END $$;
         -- Triggers
         DROP TRIGGER tr_old ON t;
         CREATE TRIGGER tr_new AFTER UPDATE ON t FOR EACH ROW EXECUTE FUNCTION trg_fn();
         ALTER TABLE t DISABLE TRIGGER tr_new;",
    );

    let diff = assert_round_trip(&st, "main", "feat", DiffBaseMode::ThreeWay);
    assert!(
        diff.sql
            .contains("ALTER TYPE mood ADD VALUE 'meh' BEFORE 'ok';")
    );
    assert!(diff.sql.contains("ALTER TYPE mood ADD VALUE 'happy';"));
    assert!(diff.sql.contains("DROP TYPE legacy_state;"));
    assert!(diff.sql.contains("CREATE TYPE geo_point AS"));
    assert!(diff.sql.contains("CREATE TYPE place AS"));
    assert!(diff.sql.contains("GENERATED ALWAYS AS IDENTITY"));
    assert!(diff.sql.contains("CREATE OR REPLACE PROCEDURE log_noop"));
    assert!(diff.sql.contains("DROP FUNCTION fn_drop_me(text);"));
    assert!(diff.sql.contains("DISABLE TRIGGER tr_new;"));

    // Also test reverse (dropping nested composites, views, tables, sequences, procedures)!
    let reverse = assert_round_trip(&st, "feat", "main", DiffBaseMode::TwoWay);
    assert!(reverse.sql.contains("DROP PROCEDURE log_noop(text);"));
    assert!(reverse.sql.contains("DROP TABLE places;"));
    // `place` must be dropped before `geo_point` because `place` embeds `geo_point`!
    let pos_place = reverse.sql.find("DROP TYPE place;").unwrap();
    let pos_geo = reverse.sql.find("DROP TYPE geo_point;").unwrap();
    assert!(
        pos_place < pos_geo,
        "dependent composite must drop first:\n{}",
        reverse.sql
    );
}

#[test]
fn round_trip_quoted_identifiers_non_public_schemas_and_cyclic_fks() {
    let st = store();
    let mut main = sess(&st);
    run(&mut main, "CREATE TABLE keep (id INT PRIMARY KEY);");

    st.create_branch("feat", "main").unwrap();
    let mut feat = Session::new(st.clone(), "feat");
    run(
        &mut feat,
        r#"CREATE SCHEMA billing;
           CREATE SCHEMA "Mixed Schema";
           CREATE TYPE billing."Invoice Status" AS ENUM ('draft', 'it''s paid');
           CREATE TABLE billing."Order Items" (
               id SERIAL PRIMARY KEY,
               "select" TEXT NOT NULL,
               "weird""col" INT DEFAULT 1,
               status billing."Invoice Status" NOT NULL DEFAULT 'draft'
           );
           CREATE INDEX "idx Order Select" ON billing."Order Items" ("select");
           CREATE TABLE "Mixed Schema"."select" (
               id INT PRIMARY KEY,
               "order" INT NOT NULL
           );
           -- Cyclic foreign keys between two new tables!
           CREATE TABLE dept (id INT PRIMARY KEY, lead_emp_id INT);
           CREATE TABLE emp (id INT PRIMARY KEY, dept_id INT REFERENCES dept (id));
           ALTER TABLE dept ADD CONSTRAINT dept_lead_fk FOREIGN KEY (lead_emp_id) REFERENCES emp (id);"#,
    );

    let diff = assert_round_trip(&st, "main", "feat", DiffBaseMode::ThreeWay);
    assert!(diff.sql.contains("CREATE SCHEMA billing;"));
    assert!(diff.sql.contains(r#"CREATE SCHEMA "mixed schema";"#));
    assert!(diff.sql.contains(r#"billing."Order Items""#));
    assert!(diff.sql.contains(r#""weird""col""#));
    assert!(diff.sql.contains("'it''s paid'"));
    // One edge of the dept <-> emp cycle must be deferred as `ALTER TABLE ... ADD CONSTRAINT ... FOREIGN KEY`.
    assert!(
        diff.sql.contains("ADD CONSTRAINT ") && diff.sql.contains("FOREIGN KEY"),
        "expected deferred cyclic FK:\n{}",
        diff.sql
    );
}

#[test]
fn untouched_or_dml_only_feature_emits_empty_sql_even_when_main_drifts() {
    let st = store();
    let mut main = sess(&st);
    run(&mut main, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT);");
    st.create_branch("feat", "main").unwrap();

    // `main` adds a new table; `feat` only inserts a row (no schema changes)
    run(&mut main, "CREATE TABLE main_only (id INT PRIMARY KEY);");
    let mut feat = Session::new(st.clone(), "feat");
    run(&mut feat, "INSERT INTO t VALUES (1, 'hello');");

    let diff = branch_diff_sql(&st, "main", "feat", DiffBaseMode::ThreeWay).unwrap();
    assert!(diff.three_way);
    assert!(diff.identical);
    assert!(diff.statements.is_empty());
    assert!(diff.sql.is_empty());
}

#[test]
fn dropping_serial_table_does_not_emit_duplicate_drop_sequence() {
    let st = store();
    let mut main = sess(&st);
    run(
        &mut main,
        "CREATE TABLE ephemeral_tbl (id SERIAL PRIMARY KEY, name TEXT);",
    );
    st.create_branch("feat", "main").unwrap();
    let mut feat = Session::new(st.clone(), "feat");
    run(&mut feat, "DROP TABLE ephemeral_tbl;");

    let diff = assert_round_trip(&st, "main", "feat", DiffBaseMode::ThreeWay);
    assert_eq!(diff.statements, vec!["DROP TABLE ephemeral_tbl;"]);
}

#[test]
fn regression_quoted_function_types_identity_alter_and_renames() {
    let st = store();
    let mut main = sess(&st);
    run(
        &mut main,
        r#"CREATE SCHEMA billing;
           CREATE TYPE billing."Invoice Status" AS ENUM ('draft', 'sent');
           CREATE TYPE "MyStatus" AS ENUM ('a', 'b');
           CREATE TYPE addr AS (city TEXT, zip TEXT);
           CREATE FUNCTION f_drop(s billing."Invoice Status", m "MyStatus") RETURNS "MyStatus"
               LANGUAGE sql AS 'SELECT m';
           CREATE TABLE ident_tbl (
               id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
               nullable_col INT,
               drop_ident INT GENERATED BY DEFAULT AS IDENTITY NOT NULL
           );
           CREATE TABLE users (id INT PRIMARY KEY, name TEXT);
           CREATE SEQUENCE s_rename;
           CREATE SEQUENCE s_bounds;
           CREATE TABLE "t" (id INT PRIMARY KEY, v TEXT);"#,
    );

    st.create_branch("feat", "main").unwrap();
    let mut feat = Session::new(st.clone(), "feat");
    run(
        &mut feat,
        r#"-- Finding #1: quoted / mixed-case user-defined types in CREATE/DROP FUNCTION
           DROP FUNCTION f_drop(billing."Invoice Status", "MyStatus");
           CREATE FUNCTION f_new(s billing."Invoice Status") RETURNS "MyStatus"
               LANGUAGE sql AS $$ SELECT 'a'::"MyStatus" $$;
           -- Finding #2 & #3: ADD/DROP IDENTITY + rename identity column
           ALTER TABLE ident_tbl RENAME COLUMN id TO item_id;
           ALTER TABLE ident_tbl ALTER COLUMN nullable_col SET NOT NULL;
           ALTER TABLE ident_tbl ALTER COLUMN nullable_col ADD GENERATED ALWAYS AS IDENTITY (START WITH 50 INCREMENT BY 2);
           ALTER TABLE ident_tbl ALTER COLUMN drop_ident DROP IDENTITY;
           -- Finding #5: rename + create with old name for table and sequence
           ALTER TABLE users RENAME TO users_legacy;
           CREATE TABLE users (id INT PRIMARY KEY, email TEXT NOT NULL);
           ALTER SEQUENCE s_rename RENAME TO s_rename_old;
           CREATE SEQUENCE s_rename START WITH 10;
           -- Finding #7: pure composite rename
           ALTER TYPE addr RENAME TO address;
           -- Finding #11: raising MINVALUE requires RESTART
           ALTER SEQUENCE s_bounds MINVALUE 100 START WITH 100 RESTART WITH 100;
           -- Finding #13: quoted index name containing ` ON public.t USING `
           CREATE INDEX "x ON public.t USING btree" ON t (v);"#,
    );

    let diff = assert_round_trip(&st, "main", "feat", DiffBaseMode::ThreeWay);
    assert!(
        diff.sql
            .contains(r#"DROP FUNCTION f_drop(billing."Invoice Status", "MyStatus");"#),
        "{}",
        diff.sql
    );
    assert!(
        diff.sql
            .contains(r#"CREATE OR REPLACE FUNCTION f_new(s billing."Invoice Status")"#),
        "{}",
        diff.sql
    );
    assert!(diff.sql.contains("ALTER TYPE addr RENAME TO address;"));
    assert!(diff.sql.contains("RESTART WITH 100"));
    assert!(
        diff.sql
            .contains(r#"CREATE INDEX "x ON public.t USING btree" ON t USING btree (v);"#),
        "{}",
        diff.sql
    );
}

#[test]
fn regression_views_generated_columns_fk_retype_and_function_table_deps() {
    let st = store();
    let mut main = sess(&st);
    run(
        &mut main,
        "CREATE TABLE parent (id INT PRIMARY KEY);
         CREATE TABLE child (
             id INT PRIMARY KEY,
             parent_id INT REFERENCES parent (id),
             a INT NOT NULL DEFAULT 1,
             b INT NOT NULL DEFAULT 2,
             gen_drop INT GENERATED ALWAYS AS (a + b) STORED,
             gen_keep INT GENERATED ALWAYS AS (a * 2) STORED,
             gen_to_plain INT GENERATED ALWAYS AS (b * 3) STORED,
             name TEXT
         );
         CREATE VIEW v_unchanged AS SELECT id, parent_id FROM child;
         CREATE VIEW v_base AS SELECT id, a AS val FROM child;
         CREATE VIEW v_child AS SELECT id, val FROM v_base;
         CREATE TABLE drop_me (id INT PRIMARY KEY);
         CREATE FUNCTION fn_uses_drop_me(r drop_me) RETURNS INT LANGUAGE sql AS 'SELECT r.id';",
    );

    st.create_branch("feat", "main").unwrap();
    let mut feat = Session::new(st.clone(), "feat");
    run(
        &mut feat,
        "-- Finding #4: unchanged view on type-changed column + view column type change with same alias + dependent view
         DROP VIEW v_unchanged;
         DROP VIEW v_child;
         DROP VIEW v_base;
         -- Finding #12: simultaneously retyping parent PK and child FK column
         ALTER TABLE child DROP CONSTRAINT child_parent_id_fkey;
         ALTER TABLE parent ALTER COLUMN id TYPE BIGINT;
         ALTER TABLE child ALTER COLUMN parent_id TYPE BIGINT;
         ALTER TABLE child ADD CONSTRAINT child_parent_id_fkey FOREIGN KEY (parent_id) REFERENCES parent (id);
         CREATE VIEW v_unchanged AS SELECT id, parent_id FROM child;
         CREATE VIEW v_base AS SELECT id, name AS val FROM child;
         CREATE VIEW v_child AS SELECT id, val, id AS extra FROM v_base;
         -- Finding #9: generated column drops, DROP EXPRESSION, SET EXPRESSION referencing new col
         ALTER TABLE child ADD COLUMN c INT NOT NULL DEFAULT 5;
         ALTER TABLE child ALTER COLUMN gen_keep SET EXPRESSION AS (c * 10);
         ALTER TABLE child ALTER COLUMN gen_to_plain DROP EXPRESSION;
         ALTER TABLE child DROP COLUMN gen_drop;
         ALTER TABLE child DROP COLUMN a;
         ALTER TABLE child ADD COLUMN gen_new INT GENERATED ALWAYS AS (c + 1) STORED;
         -- Finding #8: drop function referencing dropped table, create function used in new table DEFAULT
         DROP FUNCTION fn_uses_drop_me(drop_me);
         DROP TABLE drop_me;
         CREATE FUNCTION default_tag() RETURNS TEXT LANGUAGE sql IMMUTABLE AS $$ SELECT 'v2' $$;
         CREATE TABLE tagged (
             id INT PRIMARY KEY,
             tag TEXT NOT NULL DEFAULT default_tag()
         );
         CREATE INDEX idx_tagged_fn ON tagged (default_tag());",
    );

    let diff = assert_round_trip(&st, "main", "feat", DiffBaseMode::ThreeWay);
    assert!(
        diff.sql
            .contains("ALTER COLUMN gen_to_plain DROP EXPRESSION;")
    );
    assert!(diff.sql.contains("ALTER COLUMN gen_keep SET EXPRESSION AS"));
}

#[test]
fn regression_enum_recreation_with_dropped_renamed_cols_views_and_triggers() {
    let st = store();
    let mut main = sess(&st);
    run(
        &mut main,
        "CREATE TYPE status AS ENUM ('draft', 'review', 'done');
         CREATE TABLE tasks (
             id INT PRIMARY KEY,
             st status DEFAULT 'draft',
             drop_st status
         );
         CREATE VIEW task_view AS SELECT id, st FROM tasks;
         CREATE FUNCTION trg_noop() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$;
         CREATE TRIGGER trg_st BEFORE UPDATE OF st ON tasks FOR EACH ROW EXECUTE FUNCTION trg_noop();",
    );

    st.create_branch("feat", "main").unwrap();
    let mut feat = Session::new(st.clone(), "feat");
    run(
        &mut feat,
        "DROP TRIGGER trg_st ON tasks;
         DROP VIEW task_view;
         ALTER TABLE tasks DROP COLUMN drop_st;
         ALTER TABLE tasks ALTER COLUMN st DROP DEFAULT;
         ALTER TABLE tasks ALTER COLUMN st TYPE TEXT;
         DROP TYPE status;
         CREATE TYPE status AS ENUM ('draft', 'done');
         ALTER TABLE tasks ALTER COLUMN st TYPE status USING st::status;
         ALTER TABLE tasks ALTER COLUMN st SET DEFAULT 'draft';
         ALTER TABLE tasks RENAME COLUMN st TO state;
         CREATE VIEW task_view AS SELECT id, state FROM tasks;
         CREATE TRIGGER trg_st BEFORE UPDATE OF state ON tasks FOR EACH ROW EXECUTE FUNCTION trg_noop();",
    );

    assert_round_trip(&st, "main", "feat", DiffBaseMode::ThreeWay);
}
