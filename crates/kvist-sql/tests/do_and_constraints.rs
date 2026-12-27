//! PostgreSQL `DO` anonymous code blocks and `ALTER TABLE ... ADD CONSTRAINT ... NOT VALID` /
//! `VALIDATE CONSTRAINT` / `RENAME CONSTRAINT`.

mod common;

use common::{code, q, rows, run, sess, store};
use kvist_sql::{DiffOptions, Session, TableSchema, branch_diff, schema_differs};

fn err_msg(s: &mut Session, sql: &str) -> (String, String) {
    let err = s.execute_sql(sql).expect_err(sql);
    (err.sqlstate().to_string(), err.to_string())
}

// ============================================================================
// 1. DO anonymous code blocks
// ============================================================================

#[test]
fn do_block_syntax_variants_and_command_tag() {
    let st = store();
    let mut s = sess(&st);
    run(&mut s, "CREATE TABLE log (id SERIAL PRIMARY KEY, msg TEXT)");

    // Default language (plpgsql) with $$
    let res = s
        .execute_sql("DO $$ BEGIN INSERT INTO log (msg) VALUES ('default'); END $$;")
        .unwrap();
    assert_eq!(res.len(), 1);
    assert_eq!(res[0].command_tag, "DO");
    assert!(res[0].columns.is_empty());
    assert!(res[0].rows.is_empty());

    // LANGUAGE before body (unquoted, mixed-case unquoted, single-quoted)
    run(
        &mut s,
        "DO LANGUAGE plpgsql $$ BEGIN INSERT INTO log (msg) VALUES ('lang_before'); END; $$;",
    );
    run(
        &mut s,
        "DO LANGUAGE PLPGSQL $$ BEGIN INSERT INTO log (msg) VALUES ('lang_upper'); END; $$;",
    );
    run(
        &mut s,
        "DO LANGUAGE 'plpgsql' $$ BEGIN INSERT INTO log (msg) VALUES ('lang_quoted'); END; $$;",
    );

    // LANGUAGE after body
    run(
        &mut s,
        "DO $$ BEGIN INSERT INTO log (msg) VALUES ('lang_after'); END; $$ LANGUAGE plpgsql;",
    );

    // Single-quoted body
    run(
        &mut s,
        "DO 'BEGIN INSERT INTO log (msg) VALUES (''single_quoted''); END;';",
    );

    // Tagged dollar quotes (including inner $$)
    run(
        &mut s,
        "DO $body$
         BEGIN
             INSERT INTO log (msg) VALUES ($$tagged_inner$$);
         END;
         $body$;",
    );

    assert_eq!(
        rows(&mut s, "SELECT msg FROM log ORDER BY id"),
        "default\nlang_before\nlang_upper\nlang_quoted\nlang_after\nsingle_quoted\ntagged_inner"
    );
}

#[test]
fn do_block_control_flow_ddl_execute_and_exceptions() {
    let st = store();
    let mut s = sess(&st);

    // Real-world migration pattern: conditional CREATE TYPE + CREATE TABLE + ALTER TABLE + loop
    run(
        &mut s,
        r#"
        DO $$
        DECLARE
            i INT := 1;
            total INT := 0;
        BEGIN
            IF NOT EXISTS (SELECT 1 FROM pg_type WHERE typname = 'order_status') THEN
                CREATE TYPE order_status AS ENUM ('pending', 'paid', 'shipped');
            END IF;

            CREATE TABLE items (id INT PRIMARY KEY, status order_status NOT NULL, qty INT);
            ALTER TABLE items ADD COLUMN note TEXT;

            WHILE i <= 3 LOOP
                INSERT INTO items (id, status, qty, note)
                VALUES (i, 'pending', i * 10, 'row_' || i::text);
                total := total + i * 10;
                i := i + 1;
            END LOOP;

            IF total = 60 THEN
                EXECUTE 'UPDATE items SET status = ''paid'' WHERE id = 2';
            ELSE
                RAISE EXCEPTION 'unexpected total %', total;
            END IF;

            PERFORM id FROM items WHERE status = 'paid';
            RAISE NOTICE 'migrated % rows, total=%', 3, total;
        END;
        $$;
        "#,
    );

    assert_eq!(
        rows(
            &mut s,
            "SELECT id, status, qty, note FROM items ORDER BY id"
        ),
        "1|pending|10|row_1\n2|paid|20|row_2\n3|pending|30|row_3"
    );

    // Idempotent duplicate_object guard (classic Drizzle/Supabase Auth/Discourse migration pattern)
    run(
        &mut s,
        r#"
        DO $$
        BEGIN
            CREATE TYPE order_status AS ENUM ('pending', 'paid', 'shipped');
        EXCEPTION WHEN duplicate_object THEN
            NULL;
        END;
        $$;
        "#,
    );

    // Subtransaction rollback inside DO undoes inner DDL/DML while keeping outer changes
    run(
        &mut s,
        r#"
        DO $$
        BEGIN
            INSERT INTO items (id, status, qty, note) VALUES (4, 'shipped', 40, 'outer_before');
            BEGIN
                INSERT INTO items (id, status, qty, note) VALUES (5, 'shipped', 50, 'inner_reverted');
                ALTER TABLE items ADD COLUMN phantom TEXT;
                RAISE EXCEPTION 'abort inner';
            EXCEPTION WHEN raise_exception THEN
                NULL;
            END;
            INSERT INTO items (id, status, qty, note) VALUES (6, 'shipped', 60, 'outer_after');
        END;
        $$;
        "#,
    );

    assert_eq!(
        rows(
            &mut s,
            "SELECT id, note FROM items WHERE id >= 4 ORDER BY id"
        ),
        "4|outer_before\n6|outer_after"
    );
    // The phantom column added before the exception was rolled back.
    assert_eq!(code(&mut s, "SELECT phantom FROM items"), "42703");
}

#[test]
fn do_block_transactions_commit_rollback_and_savepoints() {
    let st = store();
    let mut s = sess(&st);

    // Explicit transaction ROLLBACK undoes both DDL and DML performed inside DO
    run(
        &mut s,
        r#"
        BEGIN;
        DO $$
        BEGIN
            CREATE TYPE temp_kind AS ENUM ('a', 'b');
            CREATE TABLE rolled_back (id INT PRIMARY KEY, k temp_kind);
            INSERT INTO rolled_back VALUES (1, 'a');
        END;
        $$;
        ROLLBACK;
        "#,
    );
    assert_eq!(code(&mut s, "SELECT * FROM rolled_back"), "42P01");
    assert_eq!(
        rows(
            &mut s,
            "SELECT count(*) FROM pg_type WHERE typname = 'temp_kind'"
        ),
        "0"
    );

    // Explicit transaction COMMIT persists DDL and DML performed inside DO
    run(
        &mut s,
        r#"
        BEGIN;
        DO $$
        BEGIN
            CREATE TABLE persisted (id INT PRIMARY KEY, v TEXT);
            INSERT INTO persisted VALUES (1, 'one');
        END;
        $$;
        INSERT INTO persisted VALUES (2, 'two');
        COMMIT;
        "#,
    );
    assert_eq!(
        rows(&mut s, "SELECT id, v FROM persisted ORDER BY id"),
        "1|one\n2|two"
    );

    // SAVEPOINT rollback undoes failed or rolled-back DO block
    run(
        &mut s,
        r#"
        BEGIN;
        INSERT INTO persisted VALUES (3, 'before_sp');
        SAVEPOINT sp1;
        DO $$
        BEGIN
            INSERT INTO persisted VALUES (4, 'inside_sp');
        END;
        $$;
        ROLLBACK TO SAVEPOINT sp1;
        INSERT INTO persisted VALUES (5, 'after_sp');
        COMMIT;
        "#,
    );
    assert_eq!(
        rows(&mut s, "SELECT id, v FROM persisted ORDER BY id"),
        "1|one\n2|two\n3|before_sp\n5|after_sp"
    );

    // Unhandled exception inside autocommit DO leaves no partial writes
    assert_eq!(
        code(
            &mut s,
            r#"
            DO $$
            BEGIN
                INSERT INTO persisted VALUES (99, 'never');
                RAISE EXCEPTION 'boom';
            END;
            $$;
            "#
        ),
        "P0001"
    );
    assert_eq!(
        rows(&mut s, "SELECT count(*) FROM persisted WHERE id = 99"),
        "0"
    );

    // Read-only transaction allows read-only DO, rejects writes inside DO
    run(
        &mut s,
        "BEGIN READ ONLY; DO $$ BEGIN PERFORM count(*) FROM persisted; END $$; COMMIT;",
    );
    run(&mut s, "BEGIN READ ONLY");
    assert_eq!(
        code(
            &mut s,
            "DO $$ BEGIN INSERT INTO persisted VALUES (100, 'ro'); END $$;"
        ),
        "25006"
    );
    run(&mut s, "ROLLBACK");
}

#[test]
fn do_block_errors_and_unsupported_languages() {
    let st = store();
    let mut s = sess(&st);

    // Nonexistent languages return 42704 (undefined_object);
    // existing pg_language entries without an inline handler (`sql`, `internal`) return 0A000.
    let (sqlstate, msg) = err_msg(&mut s, "DO LANGUAGE plpython3u $$ pass $$;");
    assert_eq!(sqlstate, "42704");
    assert!(msg.contains("plpython3u"), "{msg}");

    let (sqlstate, msg) = err_msg(&mut s, "DO $$ pass $$ LANGUAGE nonexistent_lang;");
    assert_eq!(sqlstate, "42704");
    assert!(msg.contains("nonexistent_lang"), "{msg}");

    let (sqlstate, msg) = err_msg(&mut s, r#"DO LANGUAGE "PLPGSQL" $$ BEGIN NULL; END $$;"#);
    assert_eq!(sqlstate, "42704");
    assert!(msg.contains("PLPGSQL"), "{msg}");

    let (sqlstate, msg) = err_msg(&mut s, "DO $$ SELECT 1; $$ LANGUAGE sql;");
    assert_eq!(sqlstate, "0A000");
    assert!(msg.contains("sql"), "{msg}");

    let (sqlstate, msg) = err_msg(&mut s, "DO LANGUAGE internal $$ foo $$;");
    assert_eq!(sqlstate, "0A000");
    assert!(msg.contains("internal"), "{msg}");

    // Syntax errors
    assert_eq!(code(&mut s, "DO;"), "42601");
    assert_eq!(code(&mut s, "DO LANGUAGE plpgsql;"), "42601");
    assert_eq!(
        code(
            &mut s,
            "DO LANGUAGE plpgsql LANGUAGE plpgsql $$ BEGIN NULL; END $$;"
        ),
        "42601"
    );
    assert_eq!(
        code(&mut s, "DO $$ BEGIN NULL; END $$ $$ BEGIN NULL; END $$;"),
        "42601"
    );

    // Non-volatile functions cannot execute DO via dynamic SQL
    run(
        &mut s,
        "CREATE FUNCTION bad_imm() RETURNS INT LANGUAGE plpgsql IMMUTABLE AS $$
         BEGIN
             EXECUTE 'DO $b$ BEGIN NULL; END $b$';
             RETURN 1;
         END;
         $$;",
    );
    assert_eq!(code(&mut s, "SELECT bad_imm()"), "0A000");
}

// ============================================================================
// 2. ALTER TABLE ... ADD CONSTRAINT ... NOT VALID & VALIDATE CONSTRAINT (CHECK)
// ============================================================================

#[test]
fn check_constraint_not_valid_and_validate() {
    let st = store();
    let mut s = sess(&st);

    run(
        &mut s,
        "CREATE TABLE accounts (id INT PRIMARY KEY, balance INT NOT NULL);
         INSERT INTO accounts VALUES (1, 100), (2, -50), (3, 0);",
    );

    // Regular ADD CONSTRAINT fails on existing bad rows
    assert_eq!(
        code(
            &mut s,
            "ALTER TABLE accounts ADD CONSTRAINT balance_pos CHECK (balance > 0)"
        ),
        "23514"
    );

    // ADD CONSTRAINT ... NOT VALID succeeds despite violating legacy rows
    run(
        &mut s,
        "ALTER TABLE accounts ADD CONSTRAINT balance_pos CHECK (balance > 0) NOT VALID",
    );

    // pg_constraint exposes convalidated = false and pg_get_constraintdef shows NOT VALID
    assert_eq!(
        rows(
            &mut s,
            "SELECT c.conname, c.convalidated, pg_get_constraintdef(c.oid)
             FROM pg_constraint c JOIN pg_class r ON r.oid = c.conrelid
             WHERE r.relname = 'accounts' AND c.contype = 'c'"
        ),
        "balance_pos|f|CHECK ((balance > 0)) NOT VALID"
    );

    // New violating INSERT is rejected with 23514 naming the constraint
    let (sqlstate, msg) = err_msg(&mut s, "INSERT INTO accounts VALUES (4, -1)");
    assert_eq!(sqlstate, "23514");
    assert!(msg.contains("balance_pos"), "{msg}");

    // Violating UPDATE is rejected with 23514
    let (sqlstate, msg) = err_msg(&mut s, "UPDATE accounts SET balance = -10 WHERE id = 1");
    assert_eq!(sqlstate, "23514");
    assert!(msg.contains("balance_pos"), "{msg}");

    // Valid INSERT and UPDATE succeed
    run(&mut s, "INSERT INTO accounts VALUES (4, 25)");
    run(&mut s, "UPDATE accounts SET balance = 200 WHERE id = 1");

    // VALIDATE CONSTRAINT fails while bad rows remain, and leaves convalidated = false
    let (sqlstate, msg) = err_msg(
        &mut s,
        "ALTER TABLE accounts VALIDATE CONSTRAINT balance_pos",
    );
    assert_eq!(sqlstate, "23514");
    assert!(msg.contains("balance_pos"), "{msg}");
    assert_eq!(
        rows(
            &mut s,
            "SELECT convalidated FROM pg_constraint WHERE conname = 'balance_pos'"
        ),
        "f"
    );

    // Fix legacy rows, then VALIDATE CONSTRAINT succeeds
    run(&mut s, "UPDATE accounts SET balance = 1 WHERE balance <= 0");
    run(
        &mut s,
        "ALTER TABLE accounts VALIDATE CONSTRAINT balance_pos",
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT c.conname, c.convalidated, pg_get_constraintdef(c.oid)
             FROM pg_constraint c JOIN pg_class r ON r.oid = c.conrelid
             WHERE r.relname = 'accounts' AND c.contype = 'c'"
        ),
        "balance_pos|t|CHECK ((balance > 0))"
    );

    // Second VALIDATE CONSTRAINT is a no-op
    run(
        &mut s,
        "ALTER TABLE accounts VALIDATE CONSTRAINT balance_pos",
    );

    // NO INHERIT NOT VALID syntax is also accepted
    run(
        &mut s,
        "ALTER TABLE accounts ADD CONSTRAINT bal_cap CHECK (balance < 1000) NO INHERIT NOT VALID",
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT convalidated FROM pg_constraint WHERE conname = 'bal_cap'"
        ),
        "f"
    );
    run(&mut s, "ALTER TABLE accounts VALIDATE CONSTRAINT bal_cap");
    assert_eq!(
        rows(
            &mut s,
            "SELECT convalidated FROM pg_constraint WHERE conname = 'bal_cap'"
        ),
        "t"
    );
}

#[test]
fn check_validated_stays_aligned_on_drop_column_and_drop_constraint() {
    let st = store();
    let mut s = sess(&st);

    run(
        &mut s,
        "CREATE TABLE t (a INT, b INT, c INT);
         INSERT INTO t VALUES (1, -5, -10);
         ALTER TABLE t ADD CONSTRAINT ck_a CHECK (a > 0);
         ALTER TABLE t ADD CONSTRAINT ck_b CHECK (b > 0) NOT VALID;
         ALTER TABLE t ADD CONSTRAINT ck_c CHECK (c > 0) NOT VALID;",
    );

    // Drop column b -> removes ck_b, leaves ck_a (valid) and ck_c (not valid)
    run(&mut s, "ALTER TABLE t DROP COLUMN b");
    assert_eq!(
        rows(
            &mut s,
            "SELECT conname, convalidated FROM pg_constraint WHERE contype = 'c' ORDER BY conname"
        ),
        "ck_a|t\nck_c|f"
    );

    // Drop ck_a -> ck_c must still be NOT VALID
    run(&mut s, "ALTER TABLE t DROP CONSTRAINT ck_a");
    assert_eq!(
        rows(
            &mut s,
            "SELECT conname, convalidated FROM pg_constraint WHERE contype = 'c' ORDER BY conname"
        ),
        "ck_c|f"
    );
}

// ============================================================================
// 3. ALTER TABLE ... ADD CONSTRAINT ... NOT VALID & VALIDATE CONSTRAINT (FK)
// ============================================================================

#[test]
fn foreign_key_not_valid_and_validate() {
    let st = store();
    let mut s = sess(&st);

    run(
        &mut s,
        "CREATE TABLE orgs (id INT PRIMARY KEY, name TEXT);
         INSERT INTO orgs VALUES (1, 'acme');
         CREATE TABLE members (id INT PRIMARY KEY, org_id INT);
         INSERT INTO members VALUES (10, 1), (11, 999), (12, NULL);",
    );

    // Regular ADD CONSTRAINT fails because member 11 references missing org 999
    assert_eq!(
        code(
            &mut s,
            "ALTER TABLE members ADD CONSTRAINT fk_members_org
             FOREIGN KEY (org_id) REFERENCES orgs(id)"
        ),
        "23503"
    );

    // NOT VALID succeeds despite existing orphan row
    run(
        &mut s,
        "ALTER TABLE members ADD CONSTRAINT fk_members_org
         FOREIGN KEY (org_id) REFERENCES orgs(id) ON DELETE CASCADE NOT VALID",
    );

    assert_eq!(
        rows(
            &mut s,
            "SELECT c.conname, c.convalidated, pg_get_constraintdef(c.oid)
             FROM pg_constraint c JOIN pg_class r ON r.oid = c.conrelid
             WHERE r.relname = 'members' AND c.contype = 'f'"
        ),
        "fk_members_org|f|FOREIGN KEY (org_id) REFERENCES orgs(id) ON DELETE CASCADE NOT VALID"
    );

    // New orphan INSERT is rejected with 23503
    let (sqlstate, msg) = err_msg(&mut s, "INSERT INTO members VALUES (13, 888)");
    assert_eq!(sqlstate, "23503");
    assert!(msg.contains("fk_members_org"), "{msg}");

    // Orphan UPDATE is rejected with 23503
    let (sqlstate, msg) = err_msg(&mut s, "UPDATE members SET org_id = 777 WHERE id = 10");
    assert_eq!(sqlstate, "23503");
    assert!(msg.contains("fk_members_org"), "{msg}");

    // Valid INSERT (existing parent or NULL) succeeds
    run(&mut s, "INSERT INTO members VALUES (13, 1), (14, NULL)");

    // VALIDATE CONSTRAINT fails while orphan row 11 exists, leaving convalidated = false
    let (sqlstate, msg) = err_msg(
        &mut s,
        "ALTER TABLE members VALIDATE CONSTRAINT fk_members_org",
    );
    assert_eq!(sqlstate, "23503");
    assert!(msg.contains("fk_members_org"), "{msg}");
    assert_eq!(
        rows(
            &mut s,
            "SELECT convalidated FROM pg_constraint WHERE conname = 'fk_members_org'"
        ),
        "f"
    );

    // Fix orphan by inserting missing parent, then VALIDATE CONSTRAINT succeeds
    run(&mut s, "INSERT INTO orgs VALUES (999, 'legacy')");
    run(
        &mut s,
        "ALTER TABLE members VALIDATE CONSTRAINT fk_members_org",
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT c.conname, c.convalidated, pg_get_constraintdef(c.oid)
             FROM pg_constraint c JOIN pg_class r ON r.oid = c.conrelid
             WHERE r.relname = 'members' AND c.contype = 'f'"
        ),
        "fk_members_org|t|FOREIGN KEY (org_id) REFERENCES orgs(id) ON DELETE CASCADE"
    );

    // Second VALIDATE CONSTRAINT is a no-op
    run(
        &mut s,
        "ALTER TABLE members VALIDATE CONSTRAINT fk_members_org",
    );

    // Multi-action ADD NOT VALID + VALIDATE in one ALTER TABLE
    run(
        &mut s,
        "CREATE TABLE tags (id INT PRIMARY KEY, org_id INT);
         INSERT INTO tags VALUES (1, 1);
         ALTER TABLE tags
             ADD CONSTRAINT fk_tags_org FOREIGN KEY (org_id) REFERENCES orgs(id) NOT VALID,
             VALIDATE CONSTRAINT fk_tags_org;",
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT convalidated FROM pg_constraint WHERE conname = 'fk_tags_org'"
        ),
        "t"
    );
}

#[test]
fn not_valid_rejected_on_pk_unique_and_validate_errors() {
    let st = store();
    let mut s = sess(&st);

    run(&mut s, "CREATE TABLE t (id INT, code TEXT, val INT)");

    // PRIMARY KEY ... NOT VALID -> 0A000
    assert_eq!(
        code(
            &mut s,
            "ALTER TABLE t ADD CONSTRAINT pk_t PRIMARY KEY (id) NOT VALID"
        ),
        "0A000"
    );
    assert_eq!(
        code(
            &mut s,
            "CREATE TABLE t_pk (id INT, PRIMARY KEY (id) NOT VALID)"
        ),
        "0A000"
    );
    assert_eq!(
        code(
            &mut s,
            "CREATE TABLE t_pk_col (id INT PRIMARY KEY NOT VALID)"
        ),
        "0A000"
    );

    // UNIQUE ... NOT VALID -> 0A000
    assert_eq!(
        code(
            &mut s,
            "ALTER TABLE t ADD CONSTRAINT uq_t UNIQUE (code) NOT VALID"
        ),
        "0A000"
    );
    assert_eq!(
        code(
            &mut s,
            "CREATE TABLE t_uq (code TEXT, UNIQUE (code) NOT VALID)"
        ),
        "0A000"
    );
    assert_eq!(
        code(&mut s, "CREATE TABLE t_uq_col (code TEXT UNIQUE NOT VALID)"),
        "0A000"
    );

    // VALIDATE CONSTRAINT on non-existent constraint -> 42704
    assert_eq!(
        code(&mut s, "ALTER TABLE t VALIDATE CONSTRAINT does_not_exist"),
        "42704"
    );

    // VALIDATE CONSTRAINT on PK or UNIQUE -> 42809 (wrong_object_type)
    run(
        &mut s,
        "ALTER TABLE t ADD CONSTRAINT pk_t PRIMARY KEY (id);
         ALTER TABLE t ADD CONSTRAINT uq_t UNIQUE (code);",
    );
    assert_eq!(
        code(&mut s, "ALTER TABLE t VALIDATE CONSTRAINT pk_t"),
        "42809"
    );
    assert_eq!(
        code(&mut s, "ALTER TABLE t VALIDATE CONSTRAINT uq_t"),
        "42809"
    );
}

// ============================================================================
// 4. ALTER TABLE ... RENAME CONSTRAINT
// ============================================================================

#[test]
fn rename_constraint_all_kinds_and_errors() {
    let st = store();
    let mut s = sess(&st);

    run(
        &mut s,
        "CREATE TABLE parents (id INT PRIMARY KEY);
         INSERT INTO parents VALUES (1);
         CREATE TABLE child (
             id INT,
             code TEXT,
             parent_id INT,
             amount INT,
             CONSTRAINT pk_old PRIMARY KEY (id),
             CONSTRAINT uq_old UNIQUE (code),
             CONSTRAINT fk_old FOREIGN KEY (parent_id) REFERENCES parents(id),
             CONSTRAINT ck_old CHECK (amount > 0) NOT VALID
         );
         INSERT INTO child VALUES (1, 'a', 1, 10);",
    );

    // Rename all four constraint kinds
    run(
        &mut s,
        "ALTER TABLE child RENAME CONSTRAINT pk_old TO pk_new;
         ALTER TABLE child RENAME CONSTRAINT uq_old TO uq_new;
         ALTER TABLE child RENAME CONSTRAINT fk_old TO fk_new;
         ALTER TABLE child RENAME CONSTRAINT ck_old TO ck_new;",
    );

    // pg_constraint reflects all renamed names and preserves convalidated
    assert_eq!(
        rows(
            &mut s,
            "SELECT c.conname, c.contype, c.convalidated
             FROM pg_constraint c JOIN pg_class r ON r.oid = c.conrelid
             WHERE r.relname = 'child'
             ORDER BY c.contype"
        ),
        "ck_new|c|f\nfk_new|f|t\npk_new|p|t\nuq_new|u|t"
    );

    // Backing indexes for PK and UNIQUE also renamed in pg_class / pg_indexes
    assert_eq!(
        rows(
            &mut s,
            "SELECT indexname FROM pg_indexes WHERE tablename = 'child' ORDER BY indexname"
        ),
        "pk_new\nuq_new"
    );

    // Error messages report the renamed constraint names
    let (code_pk, msg_pk) = err_msg(&mut s, "INSERT INTO child VALUES (1, 'b', 1, 5)");
    assert_eq!(code_pk, "23505");
    assert!(msg_pk.contains("pk_new"), "{msg_pk}");

    let (code_uq, msg_uq) = err_msg(&mut s, "INSERT INTO child VALUES (2, 'a', 1, 5)");
    assert_eq!(code_uq, "23505");
    assert!(msg_uq.contains("uq_new"), "{msg_uq}");

    let (code_fk, msg_fk) = err_msg(&mut s, "INSERT INTO child VALUES (2, 'b', 999, 5)");
    assert_eq!(code_fk, "23503");
    assert!(msg_fk.contains("fk_new"), "{msg_fk}");

    let (code_ck, msg_ck) = err_msg(&mut s, "INSERT INTO child VALUES (2, 'b', 1, -1)");
    assert_eq!(code_ck, "23514");
    assert!(msg_ck.contains("ck_new"), "{msg_ck}");

    // VALIDATE CONSTRAINT works with renamed NOT VALID check constraint
    run(&mut s, "ALTER TABLE child VALIDATE CONSTRAINT ck_new");
    assert_eq!(
        rows(
            &mut s,
            "SELECT convalidated FROM pg_constraint WHERE conname = 'ck_new'"
        ),
        "t"
    );

    // Error cases: missing old name -> 42704, duplicate target name -> 42710
    assert_eq!(
        code(
            &mut s,
            "ALTER TABLE child RENAME CONSTRAINT ck_old TO ck_other"
        ),
        "42704"
    );
    assert_eq!(
        code(
            &mut s,
            "ALTER TABLE child RENAME CONSTRAINT ck_new TO fk_new"
        ),
        "42710"
    );
    assert_eq!(
        code(
            &mut s,
            "ALTER TABLE child RENAME CONSTRAINT ck_new TO ck_new"
        ),
        "42710"
    );

    // Renaming PK/UNIQUE to an existing table or index name in the same schema -> 42P07
    assert_eq!(
        code(
            &mut s,
            "ALTER TABLE child RENAME CONSTRAINT uq_new TO parents"
        ),
        "42P07"
    );

    // Subsequent DROP CONSTRAINT works with new names and fails with old names
    assert_eq!(
        code(&mut s, "ALTER TABLE child DROP CONSTRAINT ck_old"),
        "42704"
    );
    run(
        &mut s,
        "ALTER TABLE child DROP CONSTRAINT ck_new;
         ALTER TABLE child DROP CONSTRAINT fk_new;
         ALTER TABLE child DROP CONSTRAINT uq_new;
         ALTER TABLE child DROP CONSTRAINT pk_new;",
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT count(*) FROM pg_constraint c JOIN pg_class r ON r.oid = c.conrelid
             WHERE r.relname = 'child'"
        ),
        "0"
    );

    // Deferrable PK (with backing index in schema.indexes) also renames cleanly
    run(
        &mut s,
        "CREATE TABLE def_pk (id INT, CONSTRAINT dpk_old PRIMARY KEY (id) DEFERRABLE INITIALLY DEFERRED);
         ALTER TABLE def_pk RENAME CONSTRAINT dpk_old TO dpk_new;",
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT conname FROM pg_constraint c JOIN pg_class r ON r.oid = c.conrelid
             WHERE r.relname = 'def_pk'"
        ),
        "dpk_new"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT indexname FROM pg_indexes WHERE tablename = 'def_pk'"
        ),
        "dpk_new"
    );
    run(&mut s, "ALTER TABLE def_pk DROP CONSTRAINT dpk_new");
}

#[test]
fn constraints_rollback_diff_and_catalog_compat() {
    let st = store();
    let mut s = sess(&st);

    run(
        &mut s,
        "CREATE TABLE items (id INT PRIMARY KEY, qty INT);
         INSERT INTO items VALUES (1, -5);",
    );

    // Transaction rollback undoes NOT VALID, VALIDATE, and RENAME
    run(
        &mut s,
        "BEGIN;
         ALTER TABLE items ADD CONSTRAINT ck_qty CHECK (qty > 0) NOT VALID;
         ALTER TABLE items RENAME CONSTRAINT ck_qty TO ck_qty_v2;
         ROLLBACK;",
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT count(*) FROM pg_constraint c JOIN pg_class r ON r.oid = c.conrelid
             WHERE r.relname = 'items' AND c.contype = 'c'"
        ),
        "0"
    );

    // Branch diff reflects NOT VALID -> VALID and RENAME CONSTRAINT
    run(
        &mut s,
        "UPDATE items SET qty = 5;
         ALTER TABLE items ADD CONSTRAINT ck_qty CHECK (qty > 0) NOT VALID;",
    );
    st.create_branch("validated", "main").unwrap();
    let mut b = Session::new(st.clone(), "validated");
    run(&mut b, "ALTER TABLE items VALIDATE CONSTRAINT ck_qty");
    assert!(
        schema_differs(
            &st,
            st.branch_head("main").unwrap(),
            st.branch_head("validated").unwrap()
        )
        .unwrap()
    );
    let diff = branch_diff(&st, "main", "validated", DiffOptions::default()).unwrap();
    let rendered = format!("{diff:?}");
    assert!(rendered.contains("NOT VALID"), "{rendered}");

    // Renaming a constraint also shows up in branch_diff
    st.create_branch("renamed", "validated").unwrap();
    let mut r = Session::new(st.clone(), "renamed");
    run(
        &mut r,
        "ALTER TABLE items RENAME CONSTRAINT ck_qty TO ck_qty_positive",
    );
    assert!(
        schema_differs(
            &st,
            st.branch_head("validated").unwrap(),
            st.branch_head("renamed").unwrap()
        )
        .unwrap()
    );
    assert_eq!(
        q(
            &mut r,
            "SELECT conname FROM pg_constraint WHERE conname = 'ck_qty_positive'"
        ),
        "ck_qty_positive"
    );

    // Legacy serialized TableSchema without `validated` or `check_validated` deserializes as valid
    let legacy_json = r#"{
        "id": 42,
        "schema": "public",
        "name": "legacy",
        "columns": [
            {"name": "id", "data_type": "Int4", "nullable": false, "primary_key": true, "unique": false, "auto_increment": false},
            {"name": "parent_id", "data_type": "Int4", "nullable": true, "primary_key": false, "unique": false, "auto_increment": false}
        ],
        "primary_key": [0],
        "unique_constraints": [],
        "foreign_keys": [
            {"name": "fk_legacy", "columns": [1], "ref_schema": "public", "ref_table": "items", "ref_columns": ["id"]}
        ],
        "check_constraints": [
            {"Binary": {"left": {"Identifier": "id"}, "op": "Gt", "right": {"Literal": {"Int64": 0}}}}
        ],
        "check_names": ["ck_legacy"],
        "indexes": []
    }"#;
    let parsed: TableSchema = serde_json::from_str(legacy_json).unwrap();
    assert!(parsed.foreign_keys[0].validated);
    assert!(parsed.check_is_validated(0));
}

#[test]
fn alter_column_type_preserves_not_valid_check_and_fk() {
    let st = store();
    let mut s = sess(&st);

    // Table with a NOT VALID check constraint and a legacy violating row
    run(
        &mut s,
        "CREATE TABLE accounts (id INT PRIMARY KEY, balance INT NOT NULL, code INT);
         INSERT INTO accounts VALUES (1, -50, 1);
         ALTER TABLE accounts ADD CONSTRAINT balance_pos CHECK (balance > 0) NOT VALID;",
    );
    // Altering an unrelated column type (or the checked column's type) must not fail on legacy bad rows
    run(&mut s, "ALTER TABLE accounts ALTER COLUMN code TYPE TEXT");
    run(
        &mut s,
        "ALTER TABLE accounts ALTER COLUMN balance TYPE BIGINT",
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT convalidated FROM pg_constraint WHERE conname = 'balance_pos'"
        ),
        "f"
    );

    // Table with a NOT VALID FK and a legacy orphan row
    run(
        &mut s,
        "CREATE TABLE orgs (id INT PRIMARY KEY);
         INSERT INTO orgs VALUES (1);
         CREATE TABLE members (id INT PRIMARY KEY, org_id INT, code INT);
         INSERT INTO members VALUES (10, 999, 1);
         ALTER TABLE members ADD CONSTRAINT fk_org FOREIGN KEY (org_id) REFERENCES orgs(id) NOT VALID;",
    );
    // Altering child column or parent PK type must not fail on the legacy orphan row
    run(&mut s, "ALTER TABLE members ALTER COLUMN code TYPE TEXT");
    run(&mut s, "ALTER TABLE orgs ALTER COLUMN id TYPE BIGINT");
    assert_eq!(
        rows(
            &mut s,
            "SELECT convalidated FROM pg_constraint WHERE conname = 'fk_org'"
        ),
        "f"
    );
    // New orphan inserts are still rejected
    assert_eq!(
        code(&mut s, "INSERT INTO members VALUES (11, 888, 'x')"),
        "23503"
    );
}
