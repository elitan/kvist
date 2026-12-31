//! Integration tests for PostgreSQL Row-Level Security (RLS).

mod common;

use common::{code, rows, run, sess, store};
use kvist_sql::{Session, compute_schema_diff, render_schema_diff_sql};
use kvist_store::{KvistStore, StoreConfig};

fn affected(s: &mut Session, sql: &str) -> u64 {
    s.execute_sql(sql).unwrap().last().unwrap().rows_affected
}

#[test]
fn ddl_lifecycle_and_pg_catalog_views() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE SCHEMA auth;
         CREATE TABLE auth.schema_migrations (version TEXT PRIMARY KEY);
         ALTER TABLE auth.schema_migrations ENABLE ROW LEVEL SECURITY;
         INSERT INTO auth.schema_migrations VALUES ('20260101');",
    );
    // Superuser/owner bypasses ENABLE (without FORCE) — Supabase Auth migration pattern.
    assert_eq!(
        rows(&mut s, "SELECT version FROM auth.schema_migrations"),
        "20260101"
    );

    // IF EXISTS on missing table succeeds cleanly.
    run(
        &mut s,
        "ALTER TABLE IF EXISTS no_such_table ENABLE ROW LEVEL SECURITY;",
    );

    // ALTER TABLE ENABLE/DISABLE TRIGGER still works alongside ROW LEVEL SECURITY!
    run(
        &mut s,
        "CREATE TABLE docs (id INT PRIMARY KEY, tenant_id INT NOT NULL, title TEXT, secret INT DEFAULT 1);
         CREATE FUNCTION noop_trg() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$;
         CREATE TRIGGER trg_docs BEFORE INSERT ON docs FOR EACH ROW EXECUTE FUNCTION noop_trg();
         ALTER TABLE docs DISABLE TRIGGER trg_docs;
         ALTER TABLE docs ENABLE TRIGGER trg_docs;
         ALTER TABLE docs ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY;",
    );

    // pg_class exposes relrowsecurity and relforcerowsecurity.
    assert_eq!(
        rows(
            &mut s,
            "SELECT relname, relrowsecurity, relforcerowsecurity
             FROM pg_catalog.pg_class
             WHERE relname IN ('docs', 'schema_migrations')
             ORDER BY relname"
        ),
        "docs|t|t\nschema_migrations|t|f"
    );

    // CREATE POLICY with various clauses.
    run(
        &mut s,
        "CREATE POLICY p_tenant ON docs
             AS PERMISSIVE FOR ALL TO PUBLIC
             USING (tenant_id = current_setting('app.tenant')::int)
             WITH CHECK (tenant_id = current_setting('app.tenant')::int);
         CREATE POLICY p_restrict ON docs
             AS RESTRICTIVE FOR SELECT TO app_user, current_user
             USING (secret > 0);
         CREATE POLICY p_ins ON docs
             FOR INSERT TO app_user
             WITH CHECK (title IS NOT NULL);",
    );

    // Duplicate policy -> 42710.
    assert_eq!(
        code(&mut s, "CREATE POLICY p_tenant ON docs USING (true)"),
        "42710"
    );
    // Clause mismatches -> 42601.
    assert_eq!(
        code(
            &mut s,
            "CREATE POLICY bad_sel ON docs FOR SELECT WITH CHECK (true)"
        ),
        "42601"
    );
    assert_eq!(
        code(
            &mut s,
            "CREATE POLICY bad_del ON docs FOR DELETE WITH CHECK (true)"
        ),
        "42601"
    );
    assert_eq!(
        code(
            &mut s,
            "CREATE POLICY bad_ins ON docs FOR INSERT USING (true)"
        ),
        "42601"
    );
    // Non-boolean policy expression -> 42804.
    assert_eq!(
        code(&mut s, "CREATE POLICY bad_ty ON docs USING (tenant_id)"),
        "42804"
    );
    // Unknown column -> 42703.
    assert_eq!(
        code(
            &mut s,
            "CREATE POLICY bad_col ON docs USING (no_such_col = 1)"
        ),
        "42703"
    );

    // Introspect pg_policies.
    assert_eq!(
        rows(
            &mut s,
            "SELECT schemaname, tablename, policyname, permissive, cmd, roles
             FROM pg_catalog.pg_policies
             WHERE tablename = 'docs'
             ORDER BY policyname"
        ),
        "public|docs|p_ins|PERMISSIVE|INSERT|{app_user}\n\
         public|docs|p_restrict|RESTRICTIVE|SELECT|{app_user,postgres}\n\
         public|docs|p_tenant|PERMISSIVE|ALL|{public}"
    );

    // Introspect pg_policy.
    assert_eq!(
        rows(
            &mut s,
            "SELECT polname, polcmd, polpermissive
             FROM pg_catalog.pg_policy
             ORDER BY polname"
        ),
        "p_ins|a|t\np_restrict|r|f\np_tenant|*|t"
    );

    // ALTER POLICY RENAME + MODIFY.
    run(
        &mut s,
        "ALTER POLICY p_ins ON docs RENAME TO p_insert_only;
         ALTER POLICY p_insert_only ON docs TO PUBLIC WITH CHECK (title <> '');",
    );
    assert_eq!(
        code(
            &mut s,
            "ALTER POLICY p_insert_only ON docs RENAME TO p_tenant"
        ),
        "42710"
    );
    assert_eq!(
        code(&mut s, "ALTER POLICY missing_pol ON docs USING (true)"),
        "42704"
    );

    // DROP POLICY + IF EXISTS.
    assert_eq!(code(&mut s, "DROP POLICY missing_pol ON docs"), "42704");
    run(&mut s, "DROP POLICY IF EXISTS missing_pol ON docs;");
    run(&mut s, "DROP POLICY p_insert_only ON docs;");
    assert_eq!(
        rows(
            &mut s,
            "SELECT policyname FROM pg_catalog.pg_policies ORDER BY policyname"
        ),
        "p_restrict\np_tenant"
    );

    // Column dependency on DROP COLUMN (blocked without CASCADE, dropped with CASCADE).
    assert_eq!(code(&mut s, "ALTER TABLE docs DROP COLUMN secret"), "2BP01");
    run(&mut s, "ALTER TABLE docs DROP COLUMN secret CASCADE;");
    assert_eq!(
        rows(
            &mut s,
            "SELECT policyname FROM pg_catalog.pg_policies ORDER BY policyname"
        ),
        "p_tenant"
    );

    // RENAME COLUMN & RENAME TABLE preserve policies cleanly.
    run(
        &mut s,
        "ALTER TABLE docs RENAME COLUMN tenant_id TO org_id;
         ALTER TABLE docs RENAME TO documents;",
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT tablename, policyname FROM pg_catalog.pg_policies"
        ),
        "documents|p_tenant"
    );
    // Policy still works after column + table rename!
    run(
        &mut s,
        "BEGIN;
         SET LOCAL app.tenant = '7';
         INSERT INTO documents VALUES (1, 7, 'ok');
         COMMIT;",
    );
    assert_eq!(
        rows(
            &mut s,
            "BEGIN; SET LOCAL app.tenant = '7'; SELECT id, org_id, title FROM documents;"
        ),
        "1|7|ok"
    );
    run(&mut s, "COMMIT;");

    // DROP TABLE cleans up policies.
    run(&mut s, "DROP TABLE documents;");
    assert_eq!(
        rows(&mut s, "SELECT count(*) FROM pg_catalog.pg_policies"),
        "0"
    );
}

#[test]
fn default_deny_permissive_or_restrictive_and_roles() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE notes (
             id INT PRIMARY KEY,
             tenant_id INT NOT NULL,
             owner TEXT NOT NULL,
             archived BOOL NOT NULL DEFAULT false,
             body TEXT NOT NULL
         );
         INSERT INTO notes VALUES
             (1, 1, 'alice', false, 't1-alice-active'),
             (2, 1, 'bob',   false, 't1-bob-active'),
             (3, 1, 'alice', true,  't1-alice-archived'),
             (4, 2, 'alice', false, 't2-alice-active');
         ALTER TABLE notes ENABLE ROW LEVEL SECURITY;",
    );

    // 1. Default-deny when RLS is active (via SET LOCAL ROLE) and zero policies exist.
    run(&mut s, "BEGIN; SET LOCAL ROLE app_user;");
    assert_eq!(
        rows(&mut s, "SELECT current_user, current_role, session_user"),
        "app_user|app_user|postgres"
    );
    assert_eq!(rows(&mut s, "SHOW is_superuser"), "off");
    assert_eq!(rows(&mut s, "SELECT id FROM notes"), "");
    assert_eq!(
        code(
            &mut s,
            "INSERT INTO notes VALUES (99, 1, 'alice', false, 'denied')"
        ),
        "42501"
    );
    run(&mut s, "ROLLBACK;");

    // After ROLLBACK, role resets back to postgres (superuser).
    assert_eq!(
        rows(&mut s, "SELECT current_user, session_user"),
        "postgres|postgres"
    );
    assert_eq!(rows(&mut s, "SHOW is_superuser"), "on");
    assert_eq!(rows(&mut s, "SELECT count(*) FROM notes"), "4");

    // 2. Only RESTRICTIVE policy without any PERMISSIVE policy -> still default-deny!
    run(
        &mut s,
        "CREATE POLICY only_active ON notes AS RESTRICTIVE FOR ALL TO PUBLIC USING (NOT archived);",
    );
    run(&mut s, "BEGIN; SET LOCAL ROLE app_user;");
    assert_eq!(rows(&mut s, "SELECT id FROM notes"), "");
    run(&mut s, "ROLLBACK;");

    // 3. Two PERMISSIVE policies (ORed) + one RESTRICTIVE policy (ANDed):
    //    ((tenant_id = 1 AND owner = 'alice') OR (owner = 'bob')) AND (NOT archived)
    run(
        &mut s,
        "CREATE POLICY p_alice ON notes AS PERMISSIVE FOR SELECT TO app_user
             USING (tenant_id = current_setting('app.tenant')::int AND owner = 'alice');
         CREATE POLICY p_bob ON notes AS PERMISSIVE FOR SELECT TO app_user
             USING (owner = 'bob');",
    );
    run(
        &mut s,
        "BEGIN;
         SET LOCAL ROLE app_user;
         SET LOCAL app.tenant = '1';",
    );
    // Sees id 1 (t1 alice active) and id 2 (t1 bob active); hides id 3 (archived -> restrictive)
    // and id 4 (t2 alice -> neither permissive matches).
    assert_eq!(rows(&mut s, "SELECT id FROM notes ORDER BY id"), "1\n2");

    // Role isolation: another role `other_role` does NOT match `TO app_user` policies -> sees 0 rows.
    run(&mut s, "SET LOCAL ROLE other_role;");
    assert_eq!(rows(&mut s, "SELECT id FROM notes ORDER BY id"), "");
    run(&mut s, "COMMIT;");

    // NULL from current_setting(..., true) evaluates to deny, never allow!
    run(&mut s, "BEGIN; SET LOCAL ROLE app_user;");
    // app.tenant is unset; switch p_alice to missing_ok=true and drop p_bob.
    run(&mut s, "ROLLBACK;");
    run(
        &mut s,
        "DROP POLICY p_bob ON notes;
         ALTER POLICY p_alice ON notes USING (tenant_id = current_setting('app.missing_tenant', true)::int);",
    );
    run(&mut s, "BEGIN; SET LOCAL ROLE app_user;");
    assert_eq!(rows(&mut s, "SELECT id FROM notes"), "");
    run(&mut s, "COMMIT;");
}

#[test]
fn multi_tenant_dml_upsert_merge_copy_and_rollback() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE items (
             id INT PRIMARY KEY,
             tenant_id INT NOT NULL,
             name TEXT NOT NULL
         );
         CREATE INDEX idx_items_tenant ON items (tenant_id);
         INSERT INTO items VALUES
             (1, 1, 't1-a'),
             (2, 1, 't1-b'),
             (3, 2, 't2-a');
         ALTER TABLE items ENABLE ROW LEVEL SECURITY;
         CREATE POLICY tenant_iso ON items FOR ALL TO app_user
             USING (tenant_id = current_setting('app.tenant')::int)
             WITH CHECK (tenant_id = current_setting('app.tenant')::int);",
    );

    // SELECT / INSERT / UPDATE / DELETE as tenant 1.
    run(
        &mut s,
        "BEGIN;
         SET LOCAL ROLE app_user;
         SET LOCAL app.tenant = '1';",
    );
    assert_eq!(
        rows(&mut s, "SELECT id, name FROM items ORDER BY id"),
        "1|t1-a\n2|t1-b"
    );

    // Valid INSERT succeeds.
    run(&mut s, "INSERT INTO items VALUES (4, 1, 't1-c');");
    // Cross-tenant INSERT fails with 42501 and does not leave partial rows behind!
    run(&mut s, "SAVEPOINT sp1;");
    assert_eq!(
        code(
            &mut s,
            "INSERT INTO items VALUES (5, 1, 'ok'), (6, 2, 'bad')"
        ),
        "42501"
    );
    run(&mut s, "ROLLBACK TO SAVEPOINT sp1;");
    assert_eq!(rows(&mut s, "SELECT id FROM items ORDER BY id"), "1\n2\n4");

    // UPDATE on invisible row (tenant 2) affects 0 rows.
    assert_eq!(
        affected(&mut s, "UPDATE items SET name = 'hacked' WHERE id = 3"),
        0
    );

    // UPDATE moving own row to another tenant fails WITH CHECK (42501) and rolls back cleanly.
    run(&mut s, "SAVEPOINT sp2;");
    assert_eq!(
        code(&mut s, "UPDATE items SET tenant_id = 2 WHERE id = 1"),
        "42501"
    );
    run(&mut s, "ROLLBACK TO SAVEPOINT sp2;");
    assert_eq!(
        rows(&mut s, "SELECT tenant_id FROM items WHERE id = 1"),
        "1"
    );

    // Valid UPDATE succeeds.
    run(&mut s, "UPDATE items SET name = 't1-a-v2' WHERE id = 1;");

    // DELETE on invisible row affects 0 rows; DELETE on own row succeeds.
    assert_eq!(affected(&mut s, "DELETE FROM items WHERE id = 3"), 0);
    assert_eq!(affected(&mut s, "DELETE FROM items WHERE id = 2"), 1);

    // INSERT ... ON CONFLICT DO UPDATE:
    // - On own conflicting row (id=1, tenant=1) -> succeeds.
    run(
        &mut s,
        "INSERT INTO items VALUES (1, 1, 't1-a-upserted')
         ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name;",
    );
    assert_eq!(
        rows(&mut s, "SELECT name FROM items WHERE id = 1"),
        "t1-a-upserted"
    );
    // - On another tenant's conflicting row (id=3, tenant=2) -> fails 42501!
    run(&mut s, "SAVEPOINT sp3;");
    assert_eq!(
        code(
            &mut s,
            "INSERT INTO items VALUES (3, 1, 'hijack')
             ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name"
        ),
        "42501"
    );
    run(&mut s, "ROLLBACK TO SAVEPOINT sp3;");

    // MERGE INTO:
    // - Updates own row (id=1), inserts own new row (id=10); does NOT see or delete tenant 2 row (id=3).
    run(
        &mut s,
        "MERGE INTO items t
         USING (VALUES (1, 1, 't1-merged'), (10, 1, 't1-new')) AS src(id, tenant_id, name)
         ON t.id = src.id
         WHEN MATCHED THEN UPDATE SET name = src.name
         WHEN NOT MATCHED THEN INSERT VALUES (src.id, src.tenant_id, src.name);",
    );
    assert_eq!(
        rows(&mut s, "SELECT id, name FROM items ORDER BY id"),
        "1|t1-merged\n4|t1-c\n10|t1-new"
    );
    // - MERGE inserting a cross-tenant row fails 42501!
    run(&mut s, "SAVEPOINT sp4;");
    assert_eq!(
        code(
            &mut s,
            "MERGE INTO items t
             USING (VALUES (20, 2, 'bad-merge')) AS src(id, tenant_id, name)
             ON t.id = src.id
             WHEN NOT MATCHED THEN INSERT VALUES (src.id, src.tenant_id, src.name)"
        ),
        "42501"
    );
    run(&mut s, "ROLLBACK TO SAVEPOINT sp4;");

    // COPY FROM enforces INSERT WITH CHECK!
    run(&mut s, "SAVEPOINT sp5;");
    assert_eq!(
        s.exec_copy_from_text("items", None, '\t', "30\t1\tcopy-ok\n")
            .unwrap(),
        1
    );
    let err = s
        .exec_copy_from_text("items", None, '\t', "31\t2\tcopy-bad\n")
        .unwrap_err();
    assert_eq!(err.sqlstate(), "42501");
    run(&mut s, "ROLLBACK TO SAVEPOINT sp5;");

    // COPY tbl TO STDOUT rejects with 0A000 under active RLS.
    run(&mut s, "SAVEPOINT sp6;");
    let copy_to = kvist_sql::parse_one("COPY items TO STDOUT").unwrap();
    assert_eq!(
        s.begin_copy_out(&copy_to).err().unwrap().sqlstate(),
        "0A000"
    );
    run(&mut s, "ROLLBACK TO SAVEPOINT sp6;");
    // COPY (SELECT * FROM items) TO STDOUT works and filters via RLS!
    let copy_sel =
        kvist_sql::parse_one("COPY (SELECT id FROM items ORDER BY id) TO STDOUT").unwrap();
    let mut out = s.begin_copy_out(&copy_sel).unwrap();
    let exported = s.copy_out_rows(&mut out).unwrap().unwrap();
    assert_eq!(exported.len(), 3);

    run(&mut s, "COMMIT;");

    // Verify tenant 2's row (id=3) is completely untouched!
    assert_eq!(
        rows(&mut s, "SELECT id, tenant_id, name FROM items WHERE id = 3"),
        "3|2|t2-a"
    );
}

#[test]
fn explain_uses_index_scan_for_rls_current_setting_predicate() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE events (id INT PRIMARY KEY, tenant_id INT NOT NULL, payload TEXT);
         CREATE INDEX idx_events_tenant ON events (tenant_id);
         INSERT INTO events
             SELECT g, (g % 50) + 1, 'msg-' || g FROM generate_series(1, 500) g;
         ALTER TABLE events ENABLE ROW LEVEL SECURITY;
         CREATE POLICY p_tenant ON events FOR ALL TO app_user
             USING (tenant_id = current_setting('app.tenant')::int);",
    );

    run(
        &mut s,
        "BEGIN;
         SET LOCAL ROLE app_user;
         SET LOCAL app.tenant = '7';",
    );
    let plan = rows(&mut s, "EXPLAIN SELECT * FROM events");
    assert!(
        plan.contains("Index"),
        "expected EXPLAIN to use an index scan from RLS USING predicate, got:\n{plan}"
    );
    // Also verify exact row count for tenant 7 (500 / 50 = 10 rows).
    assert_eq!(rows(&mut s, "SELECT count(*) FROM events"), "10");
    run(&mut s, "COMMIT;");
}

#[test]
fn force_no_force_disable_and_row_security_guc_modes() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE secrets (id INT PRIMARY KEY, owner TEXT NOT NULL);
         INSERT INTO secrets VALUES (1, 'postgres'), (2, 'alice');
         ALTER TABLE secrets ENABLE ROW LEVEL SECURITY;
         CREATE POLICY own ON secrets FOR ALL TO PUBLIC USING (owner = current_user);",
    );

    // Default: postgres bypasses ENABLE (without FORCE).
    assert_eq!(rows(&mut s, "SHOW row_security"), "on");
    assert_eq!(rows(&mut s, "SELECT id FROM secrets ORDER BY id"), "1\n2");

    // SET row_security = force -> even postgres without FORCE enforces RLS!
    run(&mut s, "SET row_security = force;");
    assert_eq!(rows(&mut s, "SHOW row_security"), "force");
    assert_eq!(rows(&mut s, "SELECT id FROM secrets ORDER BY id"), "1");
    run(&mut s, "RESET row_security;");
    assert_eq!(rows(&mut s, "SHOW row_security"), "on");
    assert_eq!(rows(&mut s, "SELECT id FROM secrets ORDER BY id"), "1\n2");

    // FORCE ROW LEVEL SECURITY -> enforces on owner (postgres).
    run(&mut s, "ALTER TABLE secrets FORCE ROW LEVEL SECURITY;");
    assert_eq!(rows(&mut s, "SELECT id FROM secrets ORDER BY id"), "1");

    // Superuser can bypass FORCE with SET row_security = off.
    run(&mut s, "SET row_security = off;");
    assert_eq!(rows(&mut s, "SELECT id FROM secrets ORDER BY id"), "1\n2");
    run(&mut s, "SET row_security = on;");

    // Non-superuser with SET row_security = off -> SQLSTATE 42501!
    run(
        &mut s,
        "BEGIN; SET LOCAL ROLE alice; SET LOCAL row_security = off;",
    );
    assert_eq!(code(&mut s, "SELECT * FROM secrets"), "42501");
    run(&mut s, "ROLLBACK;");

    // Non-superuser with row_security = on sees only alice's row.
    run(&mut s, "BEGIN; SET LOCAL ROLE alice;");
    assert_eq!(rows(&mut s, "SELECT id FROM secrets ORDER BY id"), "2");
    run(&mut s, "COMMIT;");

    // NO FORCE -> postgres bypasses again, alice still enforced!
    run(&mut s, "ALTER TABLE secrets NO FORCE ROW LEVEL SECURITY;");
    assert_eq!(rows(&mut s, "SELECT id FROM secrets ORDER BY id"), "1\n2");
    run(&mut s, "BEGIN; SET LOCAL ROLE alice;");
    assert_eq!(rows(&mut s, "SELECT id FROM secrets ORDER BY id"), "2");
    run(&mut s, "COMMIT;");

    // DISABLE ROW LEVEL SECURITY -> everyone bypasses!
    run(&mut s, "ALTER TABLE secrets DISABLE ROW LEVEL SECURITY;");
    run(&mut s, "BEGIN; SET LOCAL ROLE alice;");
    assert_eq!(rows(&mut s, "SELECT id FROM secrets ORDER BY id"), "1\n2");
    run(&mut s, "COMMIT;");
}

#[test]
fn bypass_resistance_joins_views_ctes_subqueries_barrier_and_recursion() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE memberships (user_id INT, tenant_id INT);
         INSERT INTO memberships VALUES (100, 1);
         CREATE TABLE projects (id INT PRIMARY KEY, name TEXT);
         INSERT INTO projects VALUES (1, 'Alpha'), (2, 'Beta');
         CREATE TABLE tasks (
             id INT PRIMARY KEY,
             project_id INT NOT NULL,
             tenant_id INT NOT NULL,
             divisor INT NOT NULL
         );
         INSERT INTO tasks VALUES
             (1, 1, 1, 2),
             (2, 2, 2, 0);
         CREATE VIEW v_tasks AS SELECT * FROM tasks;
         ALTER TABLE tasks ENABLE ROW LEVEL SECURITY;
         CREATE POLICY p_member ON tasks FOR ALL TO app_user
             USING (tenant_id IN (
                 SELECT m.tenant_id FROM memberships m
                 WHERE m.user_id = current_setting('app.user_id')::int
             ));",
    );

    run(
        &mut s,
        "BEGIN;
         SET LOCAL ROLE app_user;
         SET LOCAL app.user_id = '100';",
    );

    // 1. Subquery policy works via direct SELECT, VIEW, CTE, EXISTS, IN.
    assert_eq!(rows(&mut s, "SELECT id FROM tasks"), "1");
    assert_eq!(rows(&mut s, "SELECT id FROM v_tasks"), "1");
    assert_eq!(
        rows(&mut s, "WITH c AS (SELECT * FROM tasks) SELECT id FROM c"),
        "1"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT p.id FROM projects p WHERE EXISTS (SELECT 1 FROM tasks t WHERE t.project_id = p.id)"
        ),
        "1"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT p.id FROM projects p WHERE p.id IN (SELECT t.project_id FROM tasks t)"
        ),
        "1"
    );

    // 2. LEFT JOIN filters right table BEFORE joining (project 2 stays with NULL task!).
    assert_eq!(
        rows(
            &mut s,
            "SELECT p.id, t.id FROM projects p LEFT JOIN tasks t ON p.id = t.project_id ORDER BY p.id"
        ),
        "1|1\n2|~"
    );

    // 3. Security barrier: division by zero on hidden row (id=2 has divisor=0) MUST NOT fire!
    assert_eq!(
        rows(&mut s, "SELECT id FROM tasks WHERE 10 / divisor = 5"),
        "1"
    );

    // 4. CTE shadowing attack MUST NOT hijack the policy's `memberships` subquery!
    assert_eq!(
        rows(
            &mut s,
            "WITH memberships AS (SELECT 100 AS user_id, 2 AS tenant_id)
             SELECT id FROM tasks ORDER BY id"
        ),
        "1"
    );
    run(&mut s, "COMMIT;");

    // 5. Infinite recursion detection -> SQLSTATE 42P17!
    run(
        &mut s,
        "CREATE TABLE rec (id INT PRIMARY KEY);
         INSERT INTO rec VALUES (1);
         ALTER TABLE rec ENABLE ROW LEVEL SECURITY;
         CREATE POLICY self_ref ON rec FOR SELECT TO app_user
             USING (EXISTS (SELECT 1 FROM rec r WHERE r.id = rec.id));",
    );
    run(&mut s, "BEGIN; SET LOCAL ROLE app_user;");
    assert_eq!(code(&mut s, "SELECT * FROM rec"), "42P17");
    run(&mut s, "ROLLBACK;");
}

#[test]
fn update_returning_and_select_policy_interaction() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE docs (id INT PRIMARY KEY, visible BOOL NOT NULL, editable BOOL NOT NULL, body TEXT);
         INSERT INTO docs VALUES
             (1, true,  true,  'both'),
             (2, true,  false, 'view-only'),
             (3, false, true,  'hidden-editable');
         ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
         CREATE POLICY p_sel ON docs FOR SELECT TO app_user USING (visible);
         CREATE POLICY p_upd ON docs FOR UPDATE TO app_user USING (editable) WITH CHECK (editable);",
    );

    run(&mut s, "BEGIN; SET LOCAL ROLE app_user;");
    // UPDATE with WHERE reads columns -> requires BOTH SELECT USING and UPDATE USING -> only id=1!
    assert_eq!(
        affected(
            &mut s,
            "UPDATE docs SET body = 'changed' WHERE id IN (1, 2, 3)"
        ),
        1
    );

    // UPDATE making visible=false with RETURNING fails 42501 (cannot RETURN a row failing SELECT USING)!
    run(&mut s, "SAVEPOINT sp;");
    assert_eq!(
        code(
            &mut s,
            "UPDATE docs SET visible = false WHERE id = 1 RETURNING id"
        ),
        "42501"
    );
    run(&mut s, "ROLLBACK TO SAVEPOINT sp;");

    // INSERT ... RETURNING checks SELECT USING on inserted row too!
    run(
        &mut s,
        "CREATE POLICY p_ins ON docs FOR INSERT TO app_user WITH CHECK (true);",
    );
    run(&mut s, "SAVEPOINT sp2;");
    assert_eq!(
        code(
            &mut s,
            "INSERT INTO docs VALUES (4, false, true, 'blind') RETURNING id"
        ),
        "42501"
    );
    run(&mut s, "ROLLBACK TO SAVEPOINT sp2;");
    // Without RETURNING, blind insert succeeds.
    run(&mut s, "INSERT INTO docs VALUES (4, false, true, 'blind');");
    run(&mut s, "COMMIT;");
}

#[test]
fn persistence_across_restart_branch_isolation_and_schema_diff() {
    let data_dir = std::env::temp_dir().join(format!(
        "kvist_rls_persist_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&data_dir).unwrap();

    // 1. Create table, enable RLS, create policy, insert rows, close store.
    {
        let st = KvistStore::open(&data_dir, StoreConfig::default()).unwrap();
        let mut s = Session::new(st.clone(), "main");
        run(
            &mut s,
            "CREATE TABLE accounts (id INT PRIMARY KEY, tenant_id INT NOT NULL);
             INSERT INTO accounts VALUES (1, 1), (2, 2);
             ALTER TABLE accounts ENABLE ROW LEVEL SECURITY;
             CREATE POLICY p_iso ON accounts FOR ALL TO app_user
                 USING (tenant_id = current_setting('app.tenant')::int);",
        );
        // Branch `dev` inherits RLS & policies from `main`.
        st.create_branch("dev", "main").unwrap();
        let mut dev = Session::new(st.clone(), "dev");
        run(
            &mut dev,
            "ALTER TABLE accounts FORCE ROW LEVEL SECURITY;
             CREATE POLICY p_extra ON accounts AS RESTRICTIVE FOR SELECT TO PUBLIC USING (id > 0);",
        );

        // Schema diff between main and dev captures FORCE ROW LEVEL SECURITY + p_extra!
        let main_snap = st.read_branch("main").unwrap();
        let dev_snap = st.read_branch("dev").unwrap();
        let diff = compute_schema_diff(&st, &main_snap, &dev_snap, &[]).unwrap();
        let sql = render_schema_diff_sql(&diff).join("\n");
        assert!(
            sql.contains("FORCE ROW LEVEL SECURITY"),
            "diff should emit FORCE ROW LEVEL SECURITY: {sql}"
        );
        assert!(
            sql.contains("CREATE POLICY p_extra"),
            "diff should emit CREATE POLICY p_extra: {sql}"
        );
    }

    // 2. Reopen store from disk and verify persistence + branch isolation!
    {
        let st = KvistStore::open(&data_dir, StoreConfig::default()).unwrap();
        let mut main = Session::new(st.clone(), "main");
        let mut dev = Session::new(st, "dev");

        // main still has relrowsecurity=true, relforcerowsecurity=false, 1 policy.
        assert_eq!(
            rows(
                &mut main,
                "SELECT relrowsecurity, relforcerowsecurity FROM pg_catalog.pg_class WHERE relname = 'accounts'"
            ),
            "t|f"
        );
        assert_eq!(
            rows(&mut main, "SELECT policyname FROM pg_catalog.pg_policies"),
            "p_iso"
        );
        run(
            &mut main,
            "BEGIN; SET LOCAL ROLE app_user; SET LOCAL app.tenant = '1';",
        );
        assert_eq!(rows(&mut main, "SELECT id FROM accounts"), "1");
        run(&mut main, "COMMIT;");

        // dev has relrowsecurity=true, relforcerowsecurity=true, 2 policies.
        assert_eq!(
            rows(
                &mut dev,
                "SELECT relrowsecurity, relforcerowsecurity FROM pg_catalog.pg_class WHERE relname = 'accounts'"
            ),
            "t|t"
        );
        assert_eq!(
            rows(
                &mut dev,
                "SELECT policyname FROM pg_catalog.pg_policies ORDER BY policyname"
            ),
            "p_extra\np_iso"
        );
    }
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn audit_regressions_fast_inserts_barriers_dml_hnsw_udf_merge_asof() {
    let mut s = sess(&store());

    // 1. Keyless-table INSERT and bulk (>16 rows) PK INSERT must enforce RLS WITH CHECK!
    run(
        &mut s,
        "CREATE TABLE logs (owner TEXT, msg TEXT);
         ALTER TABLE logs ENABLE ROW LEVEL SECURITY;
         CREATE POLICY p_logs ON logs FOR INSERT TO alice WITH CHECK (owner = 'alice');

         CREATE TABLE bulk_docs (id INT PRIMARY KEY, owner TEXT);
         ALTER TABLE bulk_docs ENABLE ROW LEVEL SECURITY;
         CREATE POLICY p_bulk ON bulk_docs FOR INSERT TO alice WITH CHECK (owner = 'alice');",
    );
    run(&mut s, "BEGIN; SET LOCAL ROLE alice;");
    run(&mut s, "SAVEPOINT sp_k;");
    assert_eq!(
        code(&mut s, "INSERT INTO logs VALUES ('bob', 'forged')"),
        "42501"
    );
    run(&mut s, "ROLLBACK TO SAVEPOINT sp_k;");
    run(&mut s, "INSERT INTO logs VALUES ('alice', 'ok');");

    run(&mut s, "SAVEPOINT sp_b;");
    assert_eq!(
        code(
            &mut s,
            "INSERT INTO bulk_docs SELECT g, 'bob' FROM generate_series(1, 20) g"
        ),
        "42501"
    );
    run(&mut s, "ROLLBACK TO SAVEPOINT sp_b;");
    run(
        &mut s,
        "INSERT INTO bulk_docs SELECT g, 'alice' FROM generate_series(1, 20) g;",
    );
    run(&mut s, "COMMIT;");

    // 2. Security barrier on SELECT count(*), UPDATE, DELETE when RLS evaluates to NULL or uses subquery!
    run(
        &mut s,
        "CREATE TABLE sec_barrier (id INT PRIMARY KEY, owner TEXT, pin INT);
         INSERT INTO sec_barrier VALUES (1, NULL, 0), (2, 'bob', 0), (3, 'alice', 1);
         ALTER TABLE sec_barrier ENABLE ROW LEVEL SECURITY;
         CREATE POLICY p_sec ON sec_barrier FOR ALL TO alice USING (owner = 'alice');",
    );
    run(&mut s, "BEGIN; SET LOCAL ROLE alice;");
    assert_eq!(
        rows(&mut s, "SELECT count(*) FROM sec_barrier WHERE 1 / pin = 1"),
        "1"
    );
    assert_eq!(
        affected(&mut s, "UPDATE sec_barrier SET pin = 2 WHERE 1 / pin = 1"),
        1
    );
    assert_eq!(
        affected(&mut s, "DELETE FROM sec_barrier WHERE 2 / pin = 1"),
        1
    );
    run(&mut s, "ROLLBACK;");

    // Subquery policy security barrier on UPDATE/DELETE:
    run(
        &mut s,
        "CREATE TABLE allowed_users (u TEXT);
         INSERT INTO allowed_users VALUES ('alice');
         DROP POLICY p_sec ON sec_barrier;
         CREATE POLICY p_sec_sub ON sec_barrier FOR ALL TO alice
             USING (owner IN (SELECT u FROM allowed_users));",
    );
    run(&mut s, "BEGIN; SET LOCAL ROLE alice;");
    assert_eq!(
        affected(&mut s, "UPDATE sec_barrier SET pin = 99 WHERE 1 / pin = 1"),
        1
    );
    run(&mut s, "ROLLBACK;");

    // 3. Correlated subquery and ctid in DELETE/UPDATE must still enforce SELECT RLS!
    run(
        &mut s,
        "CREATE TABLE secret_docs (id INT PRIMARY KEY, owner TEXT, secret TEXT);
         CREATE TABLE probe (x TEXT);
         INSERT INTO secret_docs VALUES (1, 'bob', 's3cr3t');
         INSERT INTO probe VALUES ('s3cr3t');
         ALTER TABLE secret_docs ENABLE ROW LEVEL SECURITY;
         CREATE POLICY sel_p ON secret_docs FOR SELECT TO alice USING (owner = 'alice');
         CREATE POLICY del_p ON secret_docs FOR DELETE TO alice USING (true);",
    );
    run(&mut s, "BEGIN; SET LOCAL ROLE alice;");
    assert_eq!(
        affected(
            &mut s,
            "DELETE FROM secret_docs WHERE EXISTS (SELECT 1 FROM probe WHERE probe.x = secret_docs.secret)"
        ),
        0
    );
    assert_eq!(
        affected(&mut s, "DELETE FROM secret_docs WHERE ctid = '(0,1)'"),
        0
    );
    run(&mut s, "COMMIT;");
    assert_eq!(rows(&mut s, "SELECT count(*) FROM secret_docs"), "1");

    // 4. HNSW vector index scan inside DO block (unfolded current_user) respects RLS!
    run(
        &mut s,
        "CREATE TABLE vecs (id INT PRIMARY KEY, owner TEXT, v VECTOR(2));
         CREATE INDEX idx_vecs_hnsw ON vecs USING hnsw (v vector_l2_ops);
         INSERT INTO vecs VALUES (1, 'postgres', '[0,0]'), (2, 'alice', '[1,1]');
         ALTER TABLE vecs ENABLE ROW LEVEL SECURITY;
         CREATE POLICY p_vec ON vecs FOR SELECT TO alice USING (owner = current_user);
         CREATE TABLE vec_out (id INT);",
    );
    run(
        &mut s,
        "BEGIN;
         SET LOCAL ROLE alice;
         DO $$ DECLARE r INT; BEGIN
             SELECT id INTO r FROM vecs ORDER BY v <-> '[0,0]' LIMIT 1;
             INSERT INTO vec_out VALUES (r);
         END $$;
         COMMIT;",
    );
    assert_eq!(rows(&mut s, "SELECT id FROM vec_out"), "2");

    // 5. UDF-based RLS policy detects infinite recursion with 42P17!
    run(
        &mut s,
        "CREATE TABLE udf_rec (id INT PRIMARY KEY, owner TEXT);
         INSERT INTO udf_rec VALUES (1, 'alice');
         CREATE FUNCTION check_udf_rec(doc_id INT) RETURNS BOOL LANGUAGE sql AS $$
             SELECT EXISTS (SELECT 1 FROM udf_rec WHERE id = doc_id);
         $$;
         ALTER TABLE udf_rec ENABLE ROW LEVEL SECURITY;
         CREATE POLICY p_udf_rec ON udf_rec FOR ALL TO alice USING (check_udf_rec(id));",
    );
    run(&mut s, "BEGIN; SET LOCAL ROLE alice;");
    assert_eq!(code(&mut s, "UPDATE udf_rec SET owner = 'alice'"), "42P17");
    run(&mut s, "ROLLBACK;");

    // 6. MERGE BEFORE UPDATE trigger must NOT swallow UPDATE USING violation!
    run(
        &mut s,
        "CREATE TABLE m_tgt (id INT PRIMARY KEY, can_upd BOOL);
         INSERT INTO m_tgt VALUES (1, false);
         CREATE FUNCTION skip_upd() RETURNS TRIGGER LANGUAGE plpgsql AS $$
         BEGIN RETURN NULL; END $$;
         CREATE TRIGGER trg_skip BEFORE UPDATE ON m_tgt FOR EACH ROW EXECUTE FUNCTION skip_upd();
         ALTER TABLE m_tgt ENABLE ROW LEVEL SECURITY;
         CREATE POLICY m_sel ON m_tgt FOR SELECT TO alice USING (true);
         CREATE POLICY m_upd ON m_tgt FOR UPDATE TO alice USING (can_upd);",
    );
    run(&mut s, "BEGIN; SET LOCAL ROLE alice;");
    assert_eq!(
        code(
            &mut s,
            "MERGE INTO m_tgt t USING (VALUES (1)) AS s(id) ON t.id = s.id
             WHEN MATCHED THEN UPDATE SET can_upd = true"
        ),
        "42501"
    );
    run(&mut s, "ROLLBACK;");

    // 7. Zero-row INSERT and COPY FROM still raise 42501 when row_security = off!
    run(&mut s, "CREATE TABLE empty_src (id INT, owner TEXT);");
    run(
        &mut s,
        "BEGIN; SET LOCAL ROLE alice; SET LOCAL row_security = off;",
    );
    run(&mut s, "SAVEPOINT sp_z1;");
    assert_eq!(
        code(&mut s, "INSERT INTO bulk_docs SELECT * FROM empty_src"),
        "42501"
    );
    run(&mut s, "ROLLBACK TO SAVEPOINT sp_z1;");
    let copy_err = s
        .exec_copy_from_text("bulk_docs", None, '\t', "")
        .unwrap_err();
    assert_eq!(copy_err.sqlstate(), "42501");
    run(&mut s, "ROLLBACK;");

    // 8. Time-travel (kvist.as_of_commit) cannot bypass RLS enabled after that commit!
    run(
        &mut s,
        "CREATE TABLE hist_tbl (id INT PRIMARY KEY, owner TEXT);
         INSERT INTO hist_tbl VALUES (1, 'bob'), (2, 'alice');",
    );
    let before_rls = rows(&mut s, "SELECT kvist_current_commit()");
    run(
        &mut s,
        "ALTER TABLE hist_tbl ENABLE ROW LEVEL SECURITY;
         CREATE POLICY p_hist ON hist_tbl FOR SELECT TO alice USING (owner = 'alice');",
    );
    run(
        &mut s,
        &format!(
            "BEGIN;
             SET LOCAL ROLE alice;
             SET LOCAL kvist.as_of_commit = '{before_rls}';"
        ),
    );
    assert_eq!(rows(&mut s, "SELECT id FROM hist_tbl ORDER BY id"), "2");
    run(&mut s, "COMMIT;");

    // 9. 3-part schema.table.col in policy, DROP COLUMN ignoring subquery other-table col,
    //    and in-statement set_config('role', ...) reflected by current_user!
    run(
        &mut s,
        "CREATE TABLE other_tbl (tag TEXT);
         CREATE TABLE q_tbl (id INT PRIMARY KEY, owner TEXT, tag TEXT);
         INSERT INTO q_tbl VALUES (1, 'alice', 'x'), (2, 'bob', 'y');
         INSERT INTO other_tbl VALUES ('x');
         ALTER TABLE q_tbl ENABLE ROW LEVEL SECURITY;
         CREATE POLICY p_3part ON q_tbl FOR SELECT TO alice
             USING (public.q_tbl.owner = current_user AND EXISTS (SELECT 1 FROM other_tbl WHERE other_tbl.tag = 'x'));",
    );
    run(&mut s, "BEGIN; SET LOCAL ROLE alice;");
    assert_eq!(rows(&mut s, "SELECT d.id FROM q_tbl d"), "1");
    run(&mut s, "COMMIT;");
    // Dropping q_tbl.tag must NOT be blocked by `other_tbl.tag` inside the policy subquery!
    run(&mut s, "ALTER TABLE q_tbl DROP COLUMN tag;");

    // In-statement set_config('role', 'alice', false) immediately updates current_user/current_role!
    assert_eq!(
        rows(
            &mut s,
            "SELECT set_config('role', 'alice', false), current_user, current_role, current_setting('is_superuser')"
        ),
        "alice|alice|alice|off"
    );
    run(&mut s, "RESET ROLE;");
}

#[test]
fn rls_catalog_downgrade_barrier_round_trip() {
    use kvist_sql::catalog::table_catalog_key_in_schema;

    let data_dir = std::env::temp_dir().join(format!(
        "kvist_rls_downgrade_barrier_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&data_dir).unwrap();

    let raw_catalog_json = |st: &KvistStore, name: &str| -> serde_json::Value {
        let key = table_catalog_key_in_schema("public", name);
        let raw = st.read_branch("main").unwrap().get(&key).unwrap().unwrap();
        serde_json::from_slice(&raw).unwrap()
    };

    // 1. Plain table starts in v1 format (`"columns"`, no `"stored_columns"` or `"min_version"`).
    {
        let st = KvistStore::open(&data_dir, StoreConfig::default()).unwrap();
        let mut s = Session::new(st.clone(), "main");
        run(
            &mut s,
            "CREATE TABLE guarded (id INT PRIMARY KEY, owner TEXT NOT NULL);
             INSERT INTO guarded VALUES (1, 'alice'), (2, 'bob');",
        );
        let v1 = raw_catalog_json(&st, "guarded");
        assert!(v1.get("columns").is_some());
        assert!(v1.get("stored_columns").is_none());
        assert!(v1.get("min_version").is_none());

        // 2. ENABLE ROW LEVEL SECURITY switches catalog entry to v2 (`"stored_columns"` + `"min_version": 2`).
        run(
            &mut s,
            "ALTER TABLE guarded ENABLE ROW LEVEL SECURITY;
             CREATE POLICY p_owner ON guarded FOR SELECT TO alice USING (owner = 'alice');",
        );
        let v2 = raw_catalog_json(&st, "guarded");
        assert!(v2.get("columns").is_none());
        assert!(v2.get("stored_columns").is_some());
        assert_eq!(v2.get("min_version"), Some(&serde_json::json!(2)));
    }

    // 3. Reopen from disk: RLS stays enforced, FORCE keeps v2 even after DISABLE, and
    //    NO FORCE + DISABLE restores v1 format cleanly.
    {
        let st = KvistStore::open(&data_dir, StoreConfig::default()).unwrap();
        let mut s = Session::new(st.clone(), "main");
        run(&mut s, "BEGIN; SET LOCAL ROLE alice;");
        assert_eq!(rows(&mut s, "SELECT id FROM guarded ORDER BY id"), "1");
        run(&mut s, "COMMIT;");

        run(
            &mut s,
            "ALTER TABLE guarded FORCE ROW LEVEL SECURITY;
             ALTER TABLE guarded DISABLE ROW LEVEL SECURITY;",
        );
        let still_forced = raw_catalog_json(&st, "guarded");
        assert!(still_forced.get("columns").is_none());
        assert!(still_forced.get("stored_columns").is_some());
        assert_eq!(still_forced.get("min_version"), Some(&serde_json::json!(2)));

        run(&mut s, "ALTER TABLE guarded NO FORCE ROW LEVEL SECURITY;");
        let restored = raw_catalog_json(&st, "guarded");
        assert!(restored.get("columns").is_some());
        assert!(restored.get("stored_columns").is_none());
        assert!(restored.get("min_version").is_none());
    }

    // 4. Reopen again after disabling RLS: table loads cleanly and returns all rows to non-superuser.
    {
        let st = KvistStore::open(&data_dir, StoreConfig::default()).unwrap();
        let mut s = Session::new(st, "main");
        run(&mut s, "BEGIN; SET LOCAL ROLE alice;");
        assert_eq!(rows(&mut s, "SELECT id FROM guarded ORDER BY id"), "1\n2");
        run(&mut s, "COMMIT;");
    }

    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn rls_subquery_cache_isolates_aliases_and_matches_pg_initplan() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE mem (team_id INT);
         INSERT INTO mem VALUES (10);
         CREATE TABLE docs (id INT PRIMARY KEY, team_id INT, grp INT);
         INSERT INTO docs VALUES (1, 10, 1), (2, 10, 1), (3, 10, 2), (4, 20, 2);
         ALTER TABLE docs ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY;
         CREATE POLICY p ON docs FOR SELECT TO alice
             USING (EXISTS (SELECT 1 FROM mem m WHERE m.team_id = docs.team_id));",
    );

    // Self-join, UNION ALL (distinct and same aliases), CTE used twice, and LEFT JOIN with self
    // under a correlated EXISTS RLS policy.
    run(&mut s, "BEGIN; SET LOCAL ROLE alice;");
    assert_eq!(
        rows(
            &mut s,
            "SELECT a.id, b.id FROM docs a JOIN docs b ON a.grp = b.grp WHERE a.id <> b.id ORDER BY a.id, b.id"
        ),
        "1|2\n2|1"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT a.id FROM docs a WHERE a.grp = 1 UNION ALL SELECT b.id FROM docs b WHERE b.grp = 2 ORDER BY 1"
        ),
        "1\n2\n3"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT a.id FROM docs a WHERE a.grp = 1 UNION ALL SELECT a.id FROM docs a WHERE a.grp = 2 ORDER BY 1"
        ),
        "1\n2\n3"
    );
    assert_eq!(
        rows(
            &mut s,
            "WITH c AS (SELECT x.id, x.grp FROM docs x)
             SELECT c1.id, c2.id FROM c c1 JOIN c c2 ON c1.grp = c2.grp WHERE c1.id < c2.id ORDER BY c1.id, c2.id"
        ),
        "1|2"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT a.id, b.id FROM docs a LEFT JOIN docs b ON a.id = b.id + 1 ORDER BY a.id"
        ),
        "1|~\n2|1\n3|2"
    );
    run(&mut s, "COMMIT;");

    // PostgreSQL 18 InitPlan semantics: uncorrelated subqueries run once per statement even when
    // set_config changes a setting mid-statement.
    run(
        &mut s,
        "CREATE TABLE mem2 (user_id INT, team_id INT);
         INSERT INTO mem2 VALUES (1, 10), (2, 20);
         CREATE TABLE docs2 (id INT PRIMARY KEY, team_id INT);
         INSERT INTO docs2 VALUES (1, 10), (2, 20), (3, 20);
         ALTER TABLE docs2 ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY;
         CREATE POLICY p2 ON docs2 FOR ALL TO alice
             USING (team_id IN (SELECT team_id FROM mem2 WHERE user_id = current_setting('app.u')::int))
             WITH CHECK (team_id IN (SELECT team_id FROM mem2 WHERE user_id = current_setting('app.u')::int));",
    );

    // PG 18 case 1: per-row set_config with docs2 returns 1|1|1 and 2|2|1.
    run(
        &mut s,
        "BEGIN; SET LOCAL ROLE alice; SET LOCAL app.u = '1';",
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT g, set_config('app.u', g::text, true), (SELECT min(id) FROM docs2 WHERE id >= g - 10)
             FROM generate_series(1, 2) AS g
             ORDER BY g"
        ),
        "1|1|1\n2|2|1"
    );
    run(&mut s, "COMMIT;");

    // PG 18 case 2: BEFORE INSERT trigger changing app.u mid-INSERT still fails with 42501 on row 2.
    run(
        &mut s,
        "CREATE FUNCTION set_u_trg() RETURNS TRIGGER LANGUAGE plpgsql AS $$
         BEGIN
             PERFORM set_config('app.u', CASE WHEN NEW.team_id = 10 THEN '1' ELSE '2' END, true);
             RETURN NEW;
         END $$;
         CREATE TRIGGER trg_u BEFORE INSERT ON docs2 FOR EACH ROW EXECUTE FUNCTION set_u_trg();",
    );
    run(
        &mut s,
        "BEGIN; SET LOCAL ROLE alice; SET LOCAL app.u = '1';",
    );
    assert_eq!(
        code(&mut s, "INSERT INTO docs2 VALUES (10, 10), (11, 20)"),
        "42501"
    );
    run(&mut s, "ROLLBACK;");

    // PG 18 case 3: uncorrelated (SELECT random()) and (SELECT current_setting('app.x', true))
    // return the same random() and same setting across all rows.
    run(&mut s, "BEGIN; SET LOCAL app.x = 'init';");
    let res = s
        .execute_sql(
            "SELECT g, set_config('app.x', g::text, true), (SELECT random()), (SELECT current_setting('app.x', true))
             FROM generate_series(1, 3) AS g
             ORDER BY g",
        )
        .unwrap();
    let r = &res.last().unwrap().rows;
    assert_eq!(r.len(), 3);
    assert_eq!(r[0][2], r[1][2]);
    assert_eq!(r[1][2], r[2][2]);
    assert_eq!(r[0][3], r[1][3]);
    assert_eq!(r[1][3], r[2][3]);
    run(&mut s, "COMMIT;");
}

#[test]
fn prepared_rls_invariance_dynamic_volatile_recursion_aliases() {
    let mut s = sess(&store());

    // 1. User query calling set_config('app.tenant', ...) per row must NOT freeze RLS setting.
    run(
        &mut s,
        "CREATE TABLE dyn_t (id INT PRIMARY KEY, tenant_id INT);
         INSERT INTO dyn_t VALUES (1, 1), (2, 2), (3, 3);
         ALTER TABLE dyn_t ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY;
         CREATE POLICY p_dyn ON dyn_t FOR SELECT TO alice
             USING (tenant_id = current_setting('app.tenant')::int);",
    );
    run(
        &mut s,
        "BEGIN; SET LOCAL ROLE alice; SET LOCAL app.tenant = '1';",
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT g, (SELECT count(*) FROM dyn_t)
             FROM generate_series(1, 3) AS g
             WHERE set_config('app.tenant', g::text, true) IS NOT NULL
             ORDER BY g"
        ),
        "1|1\n2|1\n3|1"
    );
    run(&mut s, "COMMIT;");

    // 2. Policy with volatile random() and a VOLATILE user function still evaluates per row.
    run(
        &mut s,
        "CREATE SEQUENCE vol_seq;
         CREATE FUNCTION vol_allow(row_id INT) RETURNS BOOLEAN LANGUAGE sql VOLATILE AS $$
             SELECT nextval('vol_seq') % 2 = 1 AND row_id > 0
         $$;
         CREATE TABLE vol_t (id INT PRIMARY KEY);
         INSERT INTO vol_t VALUES (1), (2), (3), (4);
         ALTER TABLE vol_t ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY;
         CREATE POLICY p_vol ON vol_t FOR SELECT TO alice USING (vol_allow(id) AND random() >= 0.0);",
    );
    run(&mut s, "BEGIN; SET LOCAL ROLE alice;");
    assert_eq!(rows(&mut s, "SELECT id FROM vol_t ORDER BY id"), "1\n3");
    run(&mut s, "COMMIT;");
    assert_eq!(rows(&mut s, "SELECT currval('vol_seq')"), "4");

    // 3. Self-referential policy (including one using current_setting) still raises 42P17, no stack overflow.
    run(
        &mut s,
        "CREATE TABLE rec_t (id INT PRIMARY KEY, tenant_id INT);
         INSERT INTO rec_t VALUES (1, 1);
         ALTER TABLE rec_t ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY;
         CREATE POLICY p_rec ON rec_t FOR SELECT TO alice
             USING (id IN (SELECT id FROM rec_t WHERE tenant_id = current_setting('app.tenant')::int));",
    );
    run(
        &mut s,
        "BEGIN; SET LOCAL ROLE alice; SET LOCAL app.tenant = '1';",
    );
    assert_eq!(code(&mut s, "SELECT * FROM rec_t"), "42P17");
    run(&mut s, "ROLLBACK;");

    // 4. Policy whose subquery table ALSO has RLS policies (both using current_setting).
    run(
        &mut s,
        "CREATE TABLE inner_mem (user_id INT, team_id INT, org_id INT);
         INSERT INTO inner_mem VALUES (1, 10, 100), (1, 20, 200);
         ALTER TABLE inner_mem ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY;
         CREATE POLICY p_mem ON inner_mem FOR SELECT TO alice
             USING (org_id = current_setting('app.org')::int);

         CREATE TABLE outer_doc (id INT PRIMARY KEY, team_id INT);
         INSERT INTO outer_doc VALUES (1, 10), (2, 20);
         ALTER TABLE outer_doc ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY;
         CREATE POLICY p_doc ON outer_doc FOR SELECT TO alice
             USING (team_id IN (SELECT team_id FROM inner_mem WHERE user_id = current_setting('app.user_id')::int));",
    );
    run(
        &mut s,
        "BEGIN; SET LOCAL ROLE alice; SET LOCAL app.user_id = '1'; SET LOCAL app.org = '100';",
    );
    assert_eq!(rows(&mut s, "SELECT id FROM outer_doc ORDER BY id"), "1");
    run(&mut s, "SET LOCAL app.org = '200';");
    assert_eq!(rows(&mut s, "SELECT id FROM outer_doc ORDER BY id"), "2");
    run(&mut s, "COMMIT;");

    // 5. Two aliases of the same table in one query (both plain and correlated subquery policy).
    run(
        &mut s,
        "CREATE TABLE team_mem (user_id INT, team_id INT);
         INSERT INTO team_mem VALUES (1, 10), (1, 20);
         CREATE TABLE aliased_t (id INT PRIMARY KEY, team_id INT, parent_id INT);
         INSERT INTO aliased_t VALUES (1, 10, NULL), (2, 20, 1), (3, 30, 1);
         ALTER TABLE aliased_t ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY;
         CREATE POLICY p_alias ON aliased_t FOR SELECT TO alice
             USING (EXISTS (SELECT 1 FROM team_mem tm WHERE tm.team_id = aliased_t.team_id AND tm.user_id = current_setting('app.user_id')::int));",
    );
    run(
        &mut s,
        "BEGIN; SET LOCAL ROLE alice; SET LOCAL app.user_id = '1';",
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT a.id, b.id FROM aliased_t a JOIN aliased_t b ON a.id = b.parent_id ORDER BY a.id, b.id"
        ),
        "1|2"
    );
    run(&mut s, "COMMIT;");

    // 6. User function called by the query that changes role or custom setting mid-statement.
    run(
        &mut s,
        "CREATE FUNCTION flip_tenant(next_t TEXT) RETURNS INT LANGUAGE sql VOLATILE AS $$
             SELECT CASE WHEN set_config('app.tenant', next_t, true) IS NOT NULL THEN 1 ELSE 0 END
         $$;
         CREATE FUNCTION flip_role(next_r TEXT) RETURNS INT LANGUAGE sql VOLATILE AS $$
             SELECT CASE WHEN set_config('role', next_r, true) IS NOT NULL THEN 1 ELSE 0 END
         $$;",
    );
    run(
        &mut s,
        "BEGIN; SET LOCAL ROLE alice; SET LOCAL app.tenant = '1';",
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT g, flip_tenant(g::text), (SELECT count(*) FROM dyn_t)
             FROM generate_series(1, 3) AS g
             ORDER BY g"
        ),
        "1|1|1\n2|1|1\n3|1|1"
    );
    run(&mut s, "SET LOCAL app.tenant = '1';");
    // Flip role from postgres to alice mid-statement: rows seen after flip obey alice's policy.
    run(&mut s, "RESET ROLE;");
    assert_eq!(
        rows(
            &mut s,
            "SELECT flip_role('alice'), (SELECT count(*) FROM dyn_t)"
        ),
        "1|1"
    );
    run(&mut s, "COMMIT;");
}

#[test]
fn prepared_statement_revalidation_and_empty_table_error_timing() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE mems (user_id INT, team_id INT);
         CREATE INDEX idx_mems_user ON mems(user_id);
         INSERT INTO mems VALUES (1, 10), (2, 20);
         CREATE TABLE items (id INT PRIMARY KEY, tenant_id INT, team_id INT);
         INSERT INTO items VALUES (1, 1, 10), (2, 2, 20);
         ALTER TABLE items ENABLE ROW LEVEL SECURITY;
         CREATE POLICY p_alice ON items FOR ALL TO alice
             USING (team_id IN (SELECT team_id FROM mems WHERE user_id = current_setting('app.user_id')::int));
         CREATE POLICY p_bob ON items FOR ALL TO bob
             USING (tenant_id = current_setting('app.tenant')::int);",
    );

    let stmt = kvist_sql::parse_one("SELECT id FROM items WHERE id >= $1 ORDER BY id").unwrap();
    let run_prep = |s: &mut Session| -> String {
        let res = s
            .execute_stmt(&stmt, &[kvist_sql::Value::Int64(1)])
            .unwrap();
        res.rows
            .iter()
            .map(|r| r[0].to_string())
            .collect::<Vec<_>>()
            .join(",")
    };

    // Superuser sees both rows.
    assert_eq!(run_prep(&mut s), "1,2");

    // SET ROLE alice + SET app.user_id.
    run(&mut s, "SET ROLE alice; SET app.user_id = '1';");
    assert_eq!(run_prep(&mut s), "1");
    run(&mut s, "SET app.user_id = '2';");
    assert_eq!(run_prep(&mut s), "2");

    // SET LOCAL + COMMIT reverts to prior setting ('2').
    run(&mut s, "BEGIN; SET LOCAL app.user_id = '1';");
    assert_eq!(run_prep(&mut s), "1");
    run(&mut s, "COMMIT;");
    assert_eq!(run_prep(&mut s), "2");

    // SET ROLE bob + SET app.tenant + RESET.
    run(&mut s, "SET ROLE bob; SET app.tenant = '1';");
    assert_eq!(run_prep(&mut s), "1");
    run(&mut s, "SET app.tenant = '2';");
    assert_eq!(run_prep(&mut s), "2");
    run(&mut s, "RESET ROLE;");
    assert_eq!(run_prep(&mut s), "1,2");

    // Policy DDL invalidates prepared execution immediately.
    run(&mut s, "ALTER POLICY p_bob ON items USING (tenant_id = 1);");
    run(&mut s, "SET ROLE bob;");
    assert_eq!(run_prep(&mut s), "1");
    run(
        &mut s,
        "RESET ROLE; DROP POLICY p_bob ON items; SET ROLE bob;",
    );
    assert_eq!(run_prep(&mut s), "");
    run(
        &mut s,
        "RESET ROLE; ALTER TABLE items DISABLE ROW LEVEL SECURITY; SET ROLE bob;",
    );
    assert_eq!(run_prep(&mut s), "1,2");
    run(&mut s, "RESET ROLE;");

    // Error timing: cast of empty/missing setting must NOT fail on an empty table,
    // and MUST fail on a non-empty table with exact SQLSTATE.
    run(
        &mut s,
        "CREATE TABLE err_t (id INT PRIMARY KEY, tenant_id INT);
         ALTER TABLE err_t ENABLE ROW LEVEL SECURITY;
         CREATE POLICY p_err ON err_t FOR SELECT TO alice
             USING (tenant_id = current_setting('app.empty_int')::int);",
    );
    run(
        &mut s,
        "BEGIN; SET LOCAL ROLE alice; SET LOCAL app.empty_int = '';",
    );
    // Empty table: 0 rows, NO error!
    assert_eq!(rows(&mut s, "SELECT id FROM err_t"), "");
    assert_eq!(rows(&mut s, "SELECT id FROM err_t WHERE id = 1"), "");
    run(&mut s, "COMMIT;");

    // Insert 1 row -> now fails with 22P02.
    run(&mut s, "INSERT INTO err_t VALUES (1, 1);");
    run(
        &mut s,
        "BEGIN; SET LOCAL ROLE alice; SET LOCAL app.empty_int = '';",
    );
    assert_eq!(code(&mut s, "SELECT id FROM err_t"), "22P02");
    run(&mut s, "ROLLBACK;");

    // Missing setting (never set) on empty vs non-empty table.
    run(
        &mut s,
        "DROP POLICY p_err ON err_t;
         CREATE POLICY p_miss ON err_t FOR SELECT TO alice
             USING (tenant_id = current_setting('app.never_set')::int);
         DELETE FROM err_t;",
    );
    run(&mut s, "BEGIN; SET LOCAL ROLE alice;");
    assert_eq!(rows(&mut s, "SELECT id FROM err_t"), "");
    run(&mut s, "COMMIT;");
    run(&mut s, "INSERT INTO err_t VALUES (1, 1);");
    run(&mut s, "BEGIN; SET LOCAL ROLE alice;");
    assert_eq!(code(&mut s, "SELECT id FROM err_t"), "42704");
    run(&mut s, "ROLLBACK;");

    // Column-NULL AND (1/0 = 1) in policy preserves exact 22012 error on PK lookup
    // (CompiledExpr::eval_bool would short-circuit on NULL LHS; can_use_fast_bool guards this).
    run(
        &mut s,
        "DROP POLICY p_miss ON err_t;
         CREATE POLICY p_3vl ON err_t FOR SELECT TO alice
             USING ((tenant_id > 0) AND (1 / 0 = 1));
         UPDATE err_t SET tenant_id = NULL WHERE id = 1;",
    );
    run(&mut s, "BEGIN; SET LOCAL ROLE alice;");
    assert_eq!(code(&mut s, "SELECT id FROM err_t WHERE id = 1"), "22012");
    run(&mut s, "ROLLBACK;");
}

#[test]
fn copy_from_rls_trigger_and_default_set_config() {
    let mut s = sess(&store());

    // 1. COPY FROM where BEFORE INSERT trigger calls set_config on the setting the RLS policy reads.
    run(
        &mut s,
        "CREATE TABLE copy_trg (id INT PRIMARY KEY, tenant_id INT NOT NULL);
         ALTER TABLE copy_trg ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY;
         CREATE POLICY p_copy_trg ON copy_trg FOR ALL TO alice
             USING (tenant_id = current_setting('app.tenant')::int)
             WITH CHECK (tenant_id = current_setting('app.tenant')::int);
         CREATE FUNCTION set_copy_tenant() RETURNS TRIGGER LANGUAGE plpgsql AS $$
         BEGIN
             PERFORM set_config('app.tenant', NEW.tenant_id::text, true);
             RETURN NEW;
         END $$;
         CREATE TRIGGER trg_copy_tenant BEFORE INSERT ON copy_trg
             FOR EACH ROW EXECUTE FUNCTION set_copy_tenant();",
    );
    run(
        &mut s,
        "BEGIN; SET LOCAL ROLE alice; SET LOCAL app.tenant = '1';",
    );
    let inserted = s
        .exec_copy_from_text("copy_trg", None, '\t', "1\t1\n2\t2\n3\t3\n")
        .unwrap();
    assert_eq!(inserted, 3);
    assert_eq!(rows(&mut s, "SELECT id FROM copy_trg ORDER BY id"), "3");
    run(&mut s, "SET LOCAL app.tenant = '2';");
    assert_eq!(rows(&mut s, "SELECT id FROM copy_trg ORDER BY id"), "2");
    run(&mut s, "COMMIT;");

    // 2. COPY FROM where a column DEFAULT expression calls set_config on the setting the policy reads.
    run(
        &mut s,
        "CREATE SEQUENCE copy_def_seq;
         CREATE TABLE copy_def (
             id INT PRIMARY KEY,
             tenant_id INT NOT NULL DEFAULT set_config('app.tenant', nextval('copy_def_seq')::text, true)::int
         );
         ALTER TABLE copy_def ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY;
         CREATE POLICY p_copy_def ON copy_def FOR ALL TO alice
             USING (tenant_id = current_setting('app.tenant')::int)
             WITH CHECK (tenant_id = current_setting('app.tenant')::int);",
    );
    run(
        &mut s,
        "BEGIN; SET LOCAL ROLE alice; SET LOCAL app.tenant = '999';",
    );
    let cols = vec!["id".to_string()];
    let inserted = s
        .exec_copy_from_text("copy_def", Some(&cols), '\t', "10\n20\n30\n")
        .unwrap();
    assert_eq!(inserted, 3);
    assert_eq!(
        rows(&mut s, "SELECT id, tenant_id FROM copy_def ORDER BY id"),
        "30|3"
    );
    run(&mut s, "SET LOCAL app.tenant = '1';");
    assert_eq!(
        rows(&mut s, "SELECT id, tenant_id FROM copy_def ORDER BY id"),
        "10|1"
    );
    run(&mut s, "COMMIT;");
}

#[test]
fn rls_recursion_and_pg18_initplan_parity() {
    let mut s = sess(&store());

    // 1. UPDATE policy with a subquery on its own table whose SELECT policy is simple or const
    //    matches PostgreSQL 18 (succeeds, no 42P17), while mutual subquery policies still raise 42P17.
    run(
        &mut s,
        "CREATE TABLE rec_u (id INT PRIMARY KEY, tenant_id INT, v INT);
         INSERT INTO rec_u VALUES (1, 1, 10);
         ALTER TABLE rec_u ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY;
         CREATE POLICY p_sel ON rec_u FOR SELECT TO alice USING (tenant_id = 1);
         CREATE POLICY p_upd ON rec_u FOR UPDATE TO alice
             USING (id IN (SELECT id FROM rec_u WHERE v > 0));

         CREATE TABLE rec_u_const (id INT PRIMARY KEY, v INT);
         INSERT INTO rec_u_const VALUES (1, 10);
         ALTER TABLE rec_u_const ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY;
         CREATE POLICY p_sel ON rec_u_const FOR SELECT TO alice USING (true);
         CREATE POLICY p_upd ON rec_u_const FOR UPDATE TO alice
             USING (id IN (SELECT id FROM rec_u_const));

         CREATE TABLE rec_a (id INT PRIMARY KEY);
         CREATE TABLE rec_b (id INT PRIMARY KEY);
         INSERT INTO rec_a VALUES (1);
         INSERT INTO rec_b VALUES (1);
         ALTER TABLE rec_a ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY;
         ALTER TABLE rec_b ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY;
         CREATE POLICY pa ON rec_a FOR SELECT TO alice USING (id IN (SELECT id FROM rec_b));
         CREATE POLICY pb ON rec_b FOR SELECT TO alice USING (id IN (SELECT id FROM rec_a));",
    );
    run(&mut s, "BEGIN; SET LOCAL ROLE alice;");
    run(&mut s, "UPDATE rec_u SET v = v + 1 WHERE id = 1;");
    assert_eq!(rows(&mut s, "SELECT v FROM rec_u WHERE id = 1"), "11");
    run(&mut s, "UPDATE rec_u_const SET v = v + 1 WHERE id = 1;");
    assert_eq!(rows(&mut s, "SELECT v FROM rec_u_const WHERE id = 1"), "11");
    run(&mut s, "COMMIT;");

    run(&mut s, "BEGIN; SET LOCAL ROLE alice;");
    assert_eq!(code(&mut s, "SELECT id FROM rec_a"), "42P17");
    run(&mut s, "ROLLBACK;");

    // 2. Slow path (settings_are_fixed() == false) matches PG 18 InitPlan results for all 3 cases.
    run(
        &mut s,
        "CREATE TABLE mem2 (user_id INT, team_id INT);
         INSERT INTO mem2 VALUES (1, 10), (2, 20);
         CREATE TABLE docs2 (id INT PRIMARY KEY, team_id INT);
         INSERT INTO docs2 VALUES (1, 10), (2, 20), (3, 20);
         ALTER TABLE docs2 ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY;
         CREATE POLICY p2 ON docs2 FOR ALL TO alice
             USING (team_id IN (SELECT team_id FROM mem2 WHERE user_id = current_setting('app.u')::int))
             WITH CHECK (team_id IN (SELECT team_id FROM mem2 WHERE user_id = current_setting('app.u')::int));
         CREATE FUNCTION set_u_trg() RETURNS TRIGGER LANGUAGE plpgsql AS $$
         BEGIN
             PERFORM set_config('app.u', CASE WHEN NEW.team_id = 10 THEN '1' ELSE '2' END, true);
             RETURN NEW;
         END $$;
         CREATE TRIGGER trg_u BEFORE INSERT ON docs2 FOR EACH ROW EXECUTE FUNCTION set_u_trg();",
    );
    run(
        &mut s,
        "BEGIN; SET LOCAL ROLE alice; SET LOCAL app.u = '1';",
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT g, set_config('app.u', g::text, true), (SELECT min(id) FROM docs2 WHERE id >= g - 10)
             FROM generate_series(1, 2) AS g
             ORDER BY g"
        ),
        "1|1|1\n2|2|1"
    );
    run(&mut s, "COMMIT;");

    run(
        &mut s,
        "BEGIN; SET LOCAL ROLE alice; SET LOCAL app.u = '1';",
    );
    assert_eq!(
        code(&mut s, "INSERT INTO docs2 VALUES (10, 10), (11, 20)"),
        "42501"
    );
    run(&mut s, "ROLLBACK;");

    run(&mut s, "BEGIN; SET LOCAL app.x = 'init';");
    let res = s
        .execute_sql(
            "SELECT g, set_config('app.x', g::text, true), (SELECT random()), (SELECT current_setting('app.x', true))
             FROM generate_series(1, 3) AS g
             ORDER BY g",
        )
        .unwrap();
    let r = &res.last().unwrap().rows;
    assert_eq!(r.len(), 3);
    assert_eq!(r[0][2], r[1][2]);
    assert_eq!(r[1][2], r[2][2]);
    assert_eq!(r[0][3], r[1][3]);
    assert_eq!(r[1][3], r[2][3]);
    run(&mut s, "COMMIT;");
}

#[test]
fn late_prepare_threshold_errors_order_and_call_counts() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE items (
             id INT PRIMARY KEY,
             uk INT UNIQUE,
             tenant_id INT NOT NULL,
             tag TEXT NOT NULL
         );
         CREATE TABLE teams (team_id INT PRIMARY KEY, owner INT NOT NULL);
         INSERT INTO teams VALUES (1, 1), (2, 2);
         INSERT INTO items VALUES
             (1, 101, 1, '1'), (2, 102, 1, '2'), (3, 103, 1, '3'),
             (4, 104, 1, '4'), (5, 105, 1, '5'), (6, 106, 1, '6'),
             (7, 107, 1, '7'), (8, 108, 1, '8'), (9, 109, 1, '9'),
             (10, 110, 1, '10');
         ALTER TABLE items ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY;
         CREATE POLICY p_admin ON items FOR ALL TO postgres USING (true) WITH CHECK (true);
         CREATE POLICY p_cast ON items FOR ALL TO r_cast
             USING (tenant_id = current_setting('app.t')::int AND tag::int > 0)
             WITH CHECK (tenant_id = current_setting('app.t')::int AND tag::int > 0);

         CREATE SEQUENCE rls_cnt;
         CREATE FUNCTION count_check(v INT) RETURNS BOOL LANGUAGE plpgsql VOLATILE AS $$
         BEGIN
             PERFORM nextval('rls_cnt');
             RETURN v = current_setting('app.t')::int;
         END $$;
         CREATE POLICY p_cnt ON items FOR ALL TO r_cnt
             USING (count_check(tenant_id))
             WITH CHECK (count_check(tenant_id));

         CREATE POLICY p_seq ON items FOR ALL TO r_seq
             USING (nextval('rls_cnt') > 0 AND tenant_id = current_setting('app.t')::int)
             WITH CHECK (nextval('rls_cnt') > 0 AND tenant_id = current_setting('app.t')::int);

         CREATE POLICY p_sub ON items FOR ALL TO r_sub
             USING (
                 EXISTS (SELECT 1 FROM teams tm WHERE tm.team_id = items.tenant_id AND tm.owner = current_setting('app.t')::int)
                 AND tag::int > 0
             )
             WITH CHECK (
                 EXISTS (SELECT 1 FROM teams tm WHERE tm.team_id = items.tenant_id AND tm.owner = current_setting('app.t')::int)
                 AND tag::int > 0
             );",
    );

    // 1. Failing on 1st, 4th, 5th (right at prepare switch), and last (10th) row:
    //    exact error code and row-specific message across SELECT, UPDATE, DELETE, MERGE, and INSERT.
    for bad_id in [1, 4, 5, 10] {
        let marker = format!("bad_{bad_id}");
        run(
            &mut s,
            &format!(
                "RESET ROLE; UPDATE items SET tag = id::text; UPDATE items SET tag = '{marker}' WHERE id = {bad_id};"
            ),
        );
        for role in ["r_cast", "r_sub"] {
            run(&mut s, &format!("SET ROLE {role}; SET app.t = '1';"));
            for sql in [
                "SELECT id FROM items ORDER BY id",
                "SELECT id FROM items WHERE id >= 1 ORDER BY id",
                "UPDATE items SET tenant_id = 1 WHERE id >= 1",
                "DELETE FROM items WHERE id >= 1",
                "MERGE INTO items t USING (SELECT 1 AS k) s ON t.id = s.k WHEN MATCHED THEN UPDATE SET tenant_id = 1",
            ] {
                let err = s.execute_sql(sql).unwrap_err().to_string();
                assert!(
                    err.contains(&marker),
                    "role={role} bad_id={bad_id} sql={sql} got err={err}"
                );
            }
            // Unique lookup on a good row never fails even when another row is bad.
            let good_id = if bad_id == 1 { 2 } else { 1 };
            assert_eq!(
                rows(
                    &mut s,
                    &format!("SELECT id FROM items WHERE id = {good_id}")
                ),
                good_id.to_string()
            );
            assert_eq!(
                rows(
                    &mut s,
                    &format!("SELECT id FROM items WHERE uk = {}", 100 + good_id)
                ),
                good_id.to_string()
            );
        }

        // INSERT WITH CHECK failing at 1st, 4th, 5th, and 10th inserted row.
        run(&mut s, "SET ROLE r_cast; SET app.t = '1';");
        let vals: Vec<String> = (1..=10)
            .map(|i| {
                let tag = if i == bad_id {
                    marker.clone()
                } else {
                    i.to_string()
                };
                format!("({}, {}, 1, '{tag}')", 1000 + i, 2000 + i)
            })
            .collect();
        let ins_sql = format!("INSERT INTO items VALUES {}", vals.join(", "));
        let err = s.execute_sql(&ins_sql).unwrap_err().to_string();
        assert!(
            err.contains(&marker),
            "INSERT bad_id={bad_id} got err={err}"
        );
    }

    // Restore clean tags.
    run(&mut s, "RESET ROLE; UPDATE items SET tag = id::text;");

    // 2. Volatile counting function (PL/pgSQL UDF and built-in nextval) runs once per scanned row
    //    across 1, 4, 5, and 10 rows without skipping or double-counting at the prepare boundary.
    for role in ["r_cnt", "r_seq"] {
        run(&mut s, &format!("SET ROLE {role}; SET app.t = '1';"));
        for n in [1, 4, 5, 10] {
            let before: i64 = rows(&mut s, "SELECT nextval('rls_cnt')").parse().unwrap();
            let got = rows(
                &mut s,
                &format!("SELECT count(*) FROM items WHERE id <= {n}"),
            );
            assert_eq!(got, n.to_string());
            let after: i64 = rows(&mut s, "SELECT nextval('rls_cnt')").parse().unwrap();
            let calls = after - before - 1;
            assert_eq!(
                calls, n as i64,
                "role={role} n={n}: expected {n} volatile calls, got {calls}"
            );
        }
    }
}

#[test]
fn pr2_leakproof_index_ordered_limit_streaming_agg_and_barrier() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE docs (
             id INT PRIMARY KEY,
             uk INT UNIQUE NOT NULL,
             tenant_id INT NOT NULL,
             status INT NOT NULL,
             created_at INT NOT NULL,
             pin INT NOT NULL,
             tag TEXT NOT NULL
         );
         -- Rows 1..=10 and 191..=200 belong to tenant 2 (hidden from tenant 1) with pin=0 and bad tag!
         -- Rows 11..=190 belong to tenant 1 (visible) with pin=1 and numeric tag.
         INSERT INTO docs
         SELECT g,
                g,
                CASE WHEN g <= 10 OR g > 190 THEN 2 ELSE 1 END,
                g % 2,
                g,
                CASE WHEN g <= 10 OR g > 190 THEN 0 ELSE 1 END,
                CASE WHEN g <= 10 OR g > 190 THEN 'bad_hidden' ELSE g::text END
         FROM generate_series(1, 200) AS g;
         CREATE INDEX idx_docs_tenant ON docs(tenant_id);
         CREATE INDEX idx_docs_tenant_created ON docs(tenant_id, created_at);
         CREATE INDEX idx_docs_status_created ON docs(status, created_at);
         CREATE INDEX idx_docs_created ON docs(created_at);

         CREATE SEQUENCE notice_calls;
         CREATE FUNCTION leaky_fn(x INT) RETURNS BOOL LANGUAGE plpgsql VOLATILE AS $$
         BEGIN
             PERFORM nextval('notice_calls');
             RETURN x > 0;
         END $$;

         ALTER TABLE docs ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY;
         CREATE POLICY p_tenant ON docs FOR ALL TO app_user
             USING (tenant_id = current_setting('app.tenant')::int)
             WITH CHECK (tenant_id = current_setting('app.tenant')::int);
         SET ROLE app_user;
         SET app.tenant = '1';",
    );

    // 1. LIMIT 1 where the first 10 matching rows (200, 198, ..., 192 and 199..191) are hidden:
    //    ordered index walk must count LIMIT strictly AFTER the RLS policy.
    assert_eq!(
        rows(
            &mut s,
            "SELECT id FROM docs WHERE status = 0 ORDER BY created_at DESC LIMIT 1"
        ),
        "190"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT id FROM docs WHERE status = 1 ORDER BY created_at ASC LIMIT 1"
        ),
        "11"
    );
    // Unique index range with LIMIT 1 where first 10 rows (uk 1..10) are hidden.
    assert_eq!(
        rows(
            &mut s,
            "SELECT id FROM docs WHERE uk >= 1 ORDER BY uk ASC LIMIT 1"
        ),
        "11"
    );

    // 2. EXPLAIN shows ordered backward index walk + LIMIT pushdown for leakproof WHERE + RLS.
    let plan = rows(
        &mut s,
        "EXPLAIN SELECT id, created_at FROM docs WHERE status = 1 ORDER BY created_at DESC LIMIT 5",
    );
    assert!(
        plan.contains("LIMIT pushdown=5") && plan.contains("backward"),
        "expected ordered backward LIMIT pushdown on RLS + leakproof WHERE, got:\n{plan}"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT id FROM docs WHERE status = 1 ORDER BY created_at DESC LIMIT 5"
        ),
        "189\n187\n185\n183\n181"
    );

    // 3. COUNT(*) from index only when policy is covered; never counts hidden rows.
    assert_eq!(
        rows(&mut s, "SELECT count(*) FROM docs WHERE created_at >= 180"),
        "11"
    );
    let idx_count_plan = rows(
        &mut s,
        "EXPLAIN SELECT count(*) FROM docs WHERE created_at >= 180",
    );
    assert!(
        idx_count_plan.contains("IndexOnlyCount")
            && idx_count_plan.contains("idx_docs_tenant_created"),
        "expected IndexOnlyCount covering policy + created_at, got:\n{idx_count_plan}"
    );
    // Unindexed leakproof WHERE `status = 1`: must NOT use IndexOnlyCount on tenant_id alone.
    assert_eq!(
        rows(&mut s, "SELECT count(*) FROM docs WHERE status = 1"),
        "90"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT status, count(*) FROM docs WHERE created_at >= 100 GROUP BY status ORDER BY status"
        ),
        "0|46\n1|45"
    );

    // 4. MIN/MAX from index end skips the 10 hidden rows at both ends.
    assert_eq!(
        rows(&mut s, "SELECT min(created_at), max(created_at) FROM docs"),
        "11|190"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT min(created_at), max(created_at) FROM docs WHERE status = 1"
        ),
        "11|189"
    );

    // 5. Security barrier: non-leakproof user WHERE mixed with leakproof WHERE never sees hidden
    //    rows (pin = 0, tag = 'bad_hidden', leaky_fn sequence).
    assert_eq!(
        rows(
            &mut s,
            "SELECT id FROM docs WHERE status = 1 AND 1 / pin > 0 ORDER BY created_at DESC LIMIT 3"
        ),
        "189\n187\n185"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT count(*) FROM docs WHERE status = 0 AND tag::int > 0"
        ),
        "90"
    );
    let before: i64 = rows(&mut s, "SELECT nextval('notice_calls')")
        .parse()
        .unwrap();
    assert_eq!(
        rows(
            &mut s,
            "SELECT count(*) FROM docs WHERE created_at >= 185 AND leaky_fn(id)"
        ),
        "6"
    );
    let after: i64 = rows(&mut s, "SELECT nextval('notice_calls')")
        .parse()
        .unwrap();
    // Only the 6 visible rows (185..190) may invoke leaky_fn — NEVER the 10 hidden rows (191..200)!
    assert_eq!(after - before - 1, 6);

    // 6. EXPLAIN ANALYZE only exposes visible row count.
    let ea = rows(
        &mut s,
        "EXPLAIN ANALYZE SELECT id FROM docs WHERE status = 1 AND created_at >= 185",
    );
    assert!(
        ea.contains("(rows=3)"),
        "expected EXPLAIN ANALYZE to show only visible rows=3, got:\n{ea}"
    );

    // 7. UPDATE / DELETE / FOR UPDATE with leakproof + non-leakproof WHERE never touch or fail on
    //    hidden rows.
    assert_eq!(
        rows(
            &mut s,
            "SELECT id FROM docs WHERE created_at >= 188 AND 1 / pin > 0 ORDER BY id FOR UPDATE"
        ),
        "188\n189\n190"
    );
    assert_eq!(
        affected(
            &mut s,
            "UPDATE docs SET status = status WHERE created_at >= 188 AND 1 / pin > 0"
        ),
        3
    );
    assert_eq!(
        affected(
            &mut s,
            "DELETE FROM docs WHERE created_at = 195 AND 1 / pin > 0"
        ),
        0
    );

    // 8. Streaming HAVING, SELECT DISTINCT (#424), and SELECT DISTINCT ON (#432) never surface
    //    or leak hidden rows (191..200 have pin=0 and tag='bad_hidden').
    assert_eq!(
        rows(
            &mut s,
            "SELECT DISTINCT status FROM docs WHERE created_at >= 185 ORDER BY status"
        ),
        "0\n1"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT status, count(*) FROM docs WHERE created_at >= 180 GROUP BY status HAVING count(*) > 5"
        ),
        "0|6"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT DISTINCT ON (status) id, status FROM docs WHERE created_at >= 180 ORDER BY status, created_at DESC"
        ),
        "190|0\n189|1"
    );
}

#[test]
fn pr2_enum_and_domain_columns_leakproof_and_error_parity() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TYPE rls_mood AS ENUM ('happy', 'sad', 'calm');
         CREATE DOMAIN rls_pos_int AS INT CHECK (VALUE > 0);
         CREATE TABLE ed_with_hidden (
             id INT PRIMARY KEY,
             tenant_id INT NOT NULL,
             mood rls_mood NOT NULL,
             score rls_pos_int NOT NULL
         );
         CREATE TABLE ed_empty (
             id INT PRIMARY KEY,
             tenant_id INT NOT NULL,
             mood rls_mood NOT NULL,
             score rls_pos_int NOT NULL
         );
         INSERT INTO ed_with_hidden VALUES
             (1, 2, 'sad', 10),
             (2, 2, 'calm', 20),
             (3, 1, 'happy', 30);
         CREATE INDEX idx_ed_mood ON ed_with_hidden (mood);
         CREATE INDEX idx_ed_score ON ed_with_hidden (score);
         ALTER TABLE ed_with_hidden ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY;
         ALTER TABLE ed_empty ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY;
         CREATE POLICY p_h ON ed_with_hidden FOR ALL TO app_user
             USING (tenant_id = current_setting('app.tenant')::int);
         CREATE POLICY p_e ON ed_empty FOR ALL TO app_user
             USING (tenant_id = current_setting('app.tenant')::int);
         SET ROLE app_user;
         SET app.tenant = '1';",
    );

    // Enum columns store `DataType::Text` (ScalarClass::Text), domain `rls_pos_int` stores
    // `DataType::Int4` (ScalarClass::Numeric): both return exact visible rows.
    assert_eq!(
        rows(&mut s, "SELECT id FROM ed_with_hidden WHERE mood = 'happy'"),
        "3"
    );
    assert_eq!(
        rows(&mut s, "SELECT id FROM ed_with_hidden WHERE mood = 'sad'"),
        ""
    );
    assert_eq!(
        rows(&mut s, "SELECT id FROM ed_with_hidden WHERE score = 30"),
        "3"
    );
    assert_eq!(
        rows(&mut s, "SELECT id FROM ed_with_hidden WHERE score = 10"),
        ""
    );

    // Invalid enum label MUST give the exact same error/result whether hidden rows exist or not.
    let err_with_hidden = s
        .execute_sql("SELECT id FROM ed_with_hidden WHERE mood = 'no_such_label'")
        .unwrap_err();
    let err_empty = s
        .execute_sql("SELECT id FROM ed_empty WHERE mood = 'no_such_label'")
        .unwrap_err();
    assert_eq!(err_with_hidden.sqlstate(), err_empty.sqlstate());
    assert_eq!(err_with_hidden.sqlstate(), "22P02");

    // Same parity when tenant has ZERO visible rows (only hidden rows vs empty table).
    run(&mut s, "SET app.tenant = '999';");
    let err_only_hidden = s
        .execute_sql("SELECT id FROM ed_with_hidden WHERE mood = 'no_such_label'")
        .unwrap_err();
    let err_empty2 = s
        .execute_sql("SELECT id FROM ed_empty WHERE mood = 'no_such_label'")
        .unwrap_err();
    assert_eq!(err_only_hidden.sqlstate(), err_empty2.sqlstate());
    assert_eq!(err_only_hidden.sqlstate(), "22P02");
}

#[test]
fn pr2_differential_where_shapes_and_barrier_order_limit() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE rls_t (
             id INT PRIMARY KEY,
             uid UUID NOT NULL,
             tenant_id INT NOT NULL,
             status INT NOT NULL,
             created_at TIMESTAMPTZ NOT NULL,
             pin INT NOT NULL,
             tag TEXT
         );
         CREATE TABLE plain_t (
             id INT PRIMARY KEY,
             uid UUID NOT NULL,
             tenant_id INT NOT NULL,
             status INT NOT NULL,
             created_at TIMESTAMPTZ NOT NULL,
             pin INT NOT NULL,
             tag TEXT
         );
         -- Hidden rows (1..=40, 161..=200) belong to tenant 2 with trap pin=0.
         -- Visible rows (41..=160) belong to tenant 1: rows 151..=160 have pin=10 (so 100/pin=10
         -- fails barrier `100/pin > 20`), rows 41..=150 have pin=2 (passes `100/pin > 20`).
         INSERT INTO rls_t
         SELECT g,
                ('00000000-0000-0000-0000-' || lpad(to_hex(g), 12, '0'))::uuid,
                CASE WHEN g <= 40 OR g > 160 THEN 2 ELSE 1 END,
                g % 4,
                date_trunc('day', now()) - ((200 - g) * interval '1 hour'),
                CASE WHEN g <= 40 OR g > 160 THEN 0 WHEN g > 150 THEN 10 ELSE 2 END,
                CASE WHEN g % 7 = 0 THEN NULL ELSE 't' || (g % 5)::text END
         FROM generate_series(1, 200) AS g;
         INSERT INTO plain_t SELECT * FROM rls_t WHERE tenant_id = 1;

         CREATE INDEX idx_rls_tenant ON rls_t (tenant_id);
         CREATE INDEX idx_rls_tc ON rls_t (tenant_id, created_at);
         CREATE INDEX idx_rls_uid ON rls_t (uid);

         -- Helper table for uncorrelated `id IN (SELECT ...)` with its OWN RLS policy!
         CREATE TABLE wanted (id INT PRIMARY KEY, owner_tenant INT NOT NULL);
         INSERT INTO wanted VALUES (10, 1), (45, 1), (50, 1), (55, 2), (100, 1), (170, 1);
         ALTER TABLE wanted ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY;
         CREATE POLICY p_wanted ON wanted FOR SELECT TO app_user
             USING (owner_tenant = current_setting('app.tenant')::int);

         ALTER TABLE rls_t ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY;
         CREATE POLICY p_rls ON rls_t FOR ALL TO app_user
             USING (tenant_id = current_setting('app.tenant')::int)
             WITH CHECK (tenant_id = current_setting('app.tenant')::int);

         SET ROLE app_user;
         SET app.tenant = '1';
         SET app.target = '100';",
    );

    let uid_100 = "00000000-0000-0000-0000-000000000064";
    let uid_50 = "00000000-0000-0000-0000-000000000032";
    let uid_hidden = "00000000-0000-0000-0000-00000000000a";

    // Compare every WHERE shape on `rls_t` vs `plain_t` (which holds ONLY the visible rows).
    let queries = [
        // Shape 1: columnless expressions
        format!("SELECT id FROM {{T}} WHERE uid = '{uid_100}'::uuid"),
        format!("SELECT id FROM {{T}} WHERE uid = '{uid_hidden}'::uuid"),
        "SELECT id FROM {T} WHERE id = 99::int + 1".into(),
        "SELECT id FROM {T} WHERE created_at > now() - interval '3 days' ORDER BY created_at DESC LIMIT 10".into(),
        "SELECT id FROM {T} WHERE id = current_setting('app.target')::int".into(),
        "SELECT id FROM {T} WHERE created_at >= date_trunc('day', now()) - interval '4 days' ORDER BY created_at ASC LIMIT 8 OFFSET 2".into(),
        // Shape 2: = ANY(...)
        "SELECT id FROM {T} WHERE id = ANY(ARRAY[10, 45, 50, 100, 170]) ORDER BY id".into(),
        format!("SELECT id FROM {{T}} WHERE uid = ANY('{{{uid_hidden},{uid_50},{uid_100}}}'::uuid[]) ORDER BY id"),
        "SELECT id FROM {T} WHERE id = ANY(ARRAY[45, NULL, 100]) ORDER BY id".into(),
        // Shape 3: uncorrelated & empty & correlated IN (SELECT ...) (with wanted's OWN RLS!)
        "SELECT id FROM {T} WHERE id IN (SELECT id FROM wanted) ORDER BY id".into(),
        "SELECT id FROM {T} WHERE id IN (SELECT id FROM wanted WHERE id < 0) ORDER BY id".into(),
        "SELECT id FROM {T} WHERE id IN (SELECT w.id FROM wanted w WHERE w.id = {T}.id) ORDER BY id".into(),
        // Mixed AND/OR/NOT, IS DISTINCT FROM, BETWEEN, IS NULL, LIMIT/OFFSET, ORDER BY both ways
        "SELECT id FROM {T} WHERE (status = 1 OR status = 2) AND NOT (id BETWEEN 60 AND 120) ORDER BY id DESC LIMIT 12 OFFSET 3".into(),
        "SELECT id FROM {T} WHERE tag IS DISTINCT FROM 't1' AND tag IS NOT NULL ORDER BY created_at ASC LIMIT 10".into(),
        // Aggregates & ends
        "SELECT count(*) FROM {T} WHERE status = 1 AND created_at > now() - interval '5 days'".into(),
        "SELECT min(created_at), max(created_at) FROM {T} WHERE status = 2".into(),
        "SELECT status, count(*) FROM {T} WHERE id = ANY(ARRAY[10, 41, 42, 45, 49, 170]) GROUP BY status ORDER BY status".into(),
        // Barrier condition + LIMIT + ORDER BY where top visible rows (151..=160) fail ONLY the
        // barrier condition `100 / pin > 20` and hidden rows (161..=200) have trap `pin = 0`!
        "SELECT id FROM {T} WHERE status = 1 AND (100 / pin) > 20 ORDER BY created_at DESC LIMIT 3".into(),
        "SELECT id FROM {T} WHERE status = 1 AND (100 / pin) > 20 ORDER BY created_at DESC LIMIT 5 OFFSET 2".into(),
        // FOR UPDATE
        "SELECT id FROM {T} WHERE id = ANY(ARRAY[10, 45, 50, 170]) AND (100 / pin) > 20 ORDER BY id FOR UPDATE".into(),
    ];

    for tmpl in &queries {
        let q_rls = tmpl.replace("{T}", "rls_t");
        let q_plain = tmpl.replace("{T}", "plain_t");
        assert_eq!(
            rows(&mut s, &q_rls),
            rows(&mut s, &q_plain),
            "mismatch between RLS table and plain visible-only table for:\n  {q_rls}"
        );
    }

    // Parameterized `id = $1::int + 1`, `uid = $1::uuid`, `id = ANY($1)` parity.
    use kvist_sql::Value;
    for (tmpl, params) in [
        (
            "SELECT id FROM {T} WHERE id = $1::int + 1",
            vec![Value::Int64(99)],
        ),
        (
            "SELECT id FROM {T} WHERE uid = $1::uuid",
            vec![Value::Text(uid_100.into())],
        ),
        (
            "SELECT id FROM {T} WHERE id = ANY($1) ORDER BY id",
            vec![Value::Array(vec![
                Value::Int64(10),
                Value::Int64(45),
                Value::Int64(55),
                Value::Int64(170),
            ])],
        ),
    ] {
        let stmt_rls = kvist_sql::parse_one(&tmpl.replace("{T}", "rls_t")).unwrap();
        let stmt_plain = kvist_sql::parse_one(&tmpl.replace("{T}", "plain_t")).unwrap();
        let r1 = s.execute_stmt(&stmt_rls, &params).unwrap().rows;
        let r2 = s.execute_stmt(&stmt_plain, &params).unwrap().rows;
        assert_eq!(r1, r2, "param mismatch for {tmpl}");
    }

    // Verify `wanted`'s own RLS hid id=55 (owner_tenant=2) on `id IN (SELECT id FROM wanted)`.
    assert_eq!(
        rows(
            &mut s,
            "SELECT id FROM rls_t WHERE id IN (SELECT id FROM wanted) ORDER BY id"
        ),
        "45\n50\n100"
    );

    // UPDATE .. RETURNING and DELETE .. RETURNING parity between `rls_t` and `plain_t`.
    let upd_rls = rows(
        &mut s,
        "UPDATE rls_t SET status = status WHERE id = ANY(ARRAY[10, 45, 50, 170]) AND (100 / pin) > 20 RETURNING id",
    );
    let upd_plain = rows(
        &mut s,
        "UPDATE plain_t SET status = status WHERE id = ANY(ARRAY[10, 45, 50, 170]) AND (100 / pin) > 20 RETURNING id",
    );
    assert_eq!(upd_rls, upd_plain);
    assert_eq!(upd_rls, "45\n50");

    let del_rls = rows(
        &mut s,
        "DELETE FROM rls_t WHERE id = 99::int + 1 AND (100 / pin) > 20 RETURNING id",
    );
    let del_plain = rows(
        &mut s,
        "DELETE FROM plain_t WHERE id = 99::int + 1 AND (100 / pin) > 20 RETURNING id",
    );
    assert_eq!(del_rls, del_plain);
    assert_eq!(del_rls, "100");
}

#[test]
fn rls_outer_refs_lateral_and_correlated_parity() {
    let mut s = sess(&store());
    s.execute_sql(
        "CREATE TABLE orders_rls (id INT PRIMARY KEY, tenant_id INT, code INT, label TEXT);
         CREATE TABLE items_rls (id INT PRIMARY KEY, tenant_id INT, order_id INT, code TEXT, pin INT);
         CREATE INDEX idx_ir_t ON items_rls (tenant_id);
         CREATE INDEX idx_ir_o ON items_rls (order_id, id);

         INSERT INTO orders_rls VALUES
             (1, 1, 10, '1'),
             (2, 1, 20, '2'),
             (3, 1, 30, 'bad'),
             (4, 2, 40, '4');

         -- Include hidden rows with trap pin=0 belonging to visible orders!
         INSERT INTO items_rls VALUES
             (101, 1, 1, 'a', 5),
             (102, 1, 1, 'b', 4),
             (103, 1, 1, 'c', 2),
             (104, 2, 1, 'hidden_trap', 0),
             (201, 1, 2, 'd', 5),
             (202, 2, 2, 'hidden_trap', 0),
             (401, 2, 4, 'other_order', 0);

         CREATE TABLE orders_plain AS SELECT * FROM orders_rls WHERE tenant_id = 1;
         CREATE TABLE items_plain AS SELECT * FROM items_rls WHERE tenant_id = 1;

         ALTER TABLE orders_rls ENABLE ROW LEVEL SECURITY;
         ALTER TABLE orders_rls FORCE ROW LEVEL SECURITY;
         CREATE POLICY po ON orders_rls FOR SELECT TO u_lat
             USING (tenant_id = current_setting('app.t')::int);

         ALTER TABLE items_rls ENABLE ROW LEVEL SECURITY;
         ALTER TABLE items_rls FORCE ROW LEVEL SECURITY;
         CREATE POLICY pi ON items_rls FOR SELECT TO u_lat
             USING (tenant_id = current_setting('app.t')::int);

         SET ROLE u_lat;
         SET app.t = '1';",
    )
    .unwrap();

    for (q_rls, q_plain) in [
        // PostgREST-style LEFT JOIN LATERAL with ORDER BY + LIMIT
        (
            "SELECT o.id, i.id FROM orders_rls o
             LEFT JOIN LATERAL (
                 SELECT i.id FROM items_rls i WHERE i.order_id = o.id ORDER BY i.id DESC LIMIT 2
             ) i ON true ORDER BY o.id, i.id DESC",
            "SELECT o.id, i.id FROM orders_plain o
             LEFT JOIN LATERAL (
                 SELECT i.id FROM items_plain i WHERE i.order_id = o.id ORDER BY i.id DESC LIMIT 2
             ) i ON true ORDER BY o.id, i.id DESC",
        ),
        // LATERAL with non-leakproof barrier predicate: hidden pin=0 rows must NOT raise 22012!
        (
            "SELECT o.id, i.id FROM orders_rls o
             LEFT JOIN LATERAL (
                 SELECT i.id FROM items_rls i
                 WHERE i.order_id = o.id AND 100 / i.pin >= 25
                 ORDER BY i.id DESC LIMIT 2
             ) i ON true ORDER BY o.id, i.id DESC",
            "SELECT o.id, i.id FROM orders_plain o
             LEFT JOIN LATERAL (
                 SELECT i.id FROM items_plain i
                 WHERE i.order_id = o.id AND 100 / i.pin >= 25
                 ORDER BY i.id DESC LIMIT 2
             ) i ON true ORDER BY o.id, i.id DESC",
        ),
        // Inner column shadowing: unqualified `code` is `items.code` (TEXT), NOT `o.code` (INT)
        (
            "SELECT o.id, i.id FROM orders_rls o
             LEFT JOIN LATERAL (
                 SELECT i.id FROM items_rls i WHERE i.order_id = o.id AND code = 'b'
             ) i ON true ORDER BY o.id, i.id",
            "SELECT o.id, i.id FROM orders_plain o
             LEFT JOIN LATERAL (
                 SELECT i.id FROM items_plain i WHERE i.order_id = o.id AND code = 'b'
             ) i ON true ORDER BY o.id, i.id",
        ),
        // Correlated scalar subquery + EXISTS
        (
            "SELECT o.id, (SELECT count(*) FROM items_rls i WHERE i.order_id = o.id)
             FROM orders_rls o
             WHERE EXISTS (SELECT 1 FROM items_rls i WHERE i.order_id = o.id AND 100 / i.pin > 0)
             ORDER BY o.id",
            "SELECT o.id, (SELECT count(*) FROM items_plain i WHERE i.order_id = o.id)
             FROM orders_plain o
             WHERE EXISTS (SELECT 1 FROM items_plain i WHERE i.order_id = o.id AND 100 / i.pin > 0)
             ORDER BY o.id",
        ),
    ] {
        assert_eq!(
            rows(&mut s, q_rls),
            rows(&mut s, q_plain),
            "mismatch: {q_rls}"
        );
    }
}

#[test]
fn rls_gin_fts_trigram_array_like_indexes_and_no_leaks() {
    let mut s = sess(&store());
    s.execute_sql(
        "CREATE TABLE docs_rls (
             id INT PRIMARY KEY,
             tenant_id INT,
             data JSONB,
             tsv TSVECTOR,
             tags TEXT[],
             name TEXT,
             pin INT
         );
         CREATE INDEX idx_dr_gin_data ON docs_rls USING GIN (data);
         CREATE INDEX idx_dr_gin_tsv ON docs_rls USING GIN (tsv);
         CREATE INDEX idx_dr_trgm_name ON docs_rls USING GIN (name gin_trgm_ops);

         INSERT INTO docs_rls VALUES
             (1, 1, '{\"role\":\"admin\",\"k\":1}', to_tsvector('english', 'rust postgres database'), ARRAY['a','b'], 'abc_alpha', 5),
             (2, 1, '{\"role\":\"user\",\"m\":2}', to_tsvector('english', 'kvist security barrier'), ARRAY['b','c'], 'xyz_beta', 4),
             (3, 1, '{\"role\":\"guest\"}', to_tsvector('english', 'empty'), ARRAY['d'], '', 2),
             -- Hidden tenant 2 rows, including trap `name = 'a'` (triggers LIKE 'a\\' 22025 if evaluated!)
             -- and trap `name = 'a:bad'` (triggers tsquery @@ text_col parse error if evaluated!)
             (10, 2, '{\"role\":\"admin\",\"k\":1}', to_tsvector('english', 'rust postgres secret'), ARRAY['a','b'], 'a', 0),
             (11, 2, '{\"role\":\"admin\"}', to_tsvector('english', 'secret'), ARRAY['a'], 'a:bad', 0),
             (12, 2, '{\"role\":\"admin\"}', to_tsvector('english', 'rust'), ARRAY['a'], 'abc_secret', 0);

         CREATE TABLE docs_plain AS SELECT * FROM docs_rls WHERE tenant_id = 1;

         ALTER TABLE docs_rls ENABLE ROW LEVEL SECURITY;
         ALTER TABLE docs_rls FORCE ROW LEVEL SECURITY;
         CREATE POLICY p_docs ON docs_rls FOR SELECT TO u_gin
             USING (tenant_id = current_setting('app.t')::int);

         SET ROLE u_gin;
         SET app.t = '1';",
    )
    .unwrap();

    // 1. EXPLAIN proves GIN JSONB, GIN FTS, and GIN trigram indexes are chosen under RLS.
    let exp_jsonb = rows(
        &mut s,
        "EXPLAIN SELECT id FROM docs_rls WHERE data @> '{\"role\":\"admin\"}'::jsonb",
    );
    assert!(
        exp_jsonb.contains("GinJsonbScan"),
        "expected GinJsonbScan under RLS, got:\n{exp_jsonb}"
    );
    let exp_fts = rows(
        &mut s,
        "EXPLAIN SELECT id FROM docs_rls WHERE tsv @@ to_tsquery('english', 'rust & postgres')",
    );
    assert!(
        exp_fts.contains("GinTextScan"),
        "expected GinTextScan under RLS, got:\n{exp_fts}"
    );
    let exp_trgm = rows(
        &mut s,
        "EXPLAIN SELECT id FROM docs_rls WHERE name ILIKE '%alpha%'",
    );
    assert!(
        exp_trgm.contains("GinTrigramScan"),
        "expected GinTrigramScan under RLS, got:\n{exp_trgm}"
    );

    // 2. Result parity against plain visible-only table for every B operator (+ LIMIT / ORDER BY / barrier).
    for tmpl in [
        "SELECT id FROM {T} WHERE data @> '{\"role\":\"admin\"}'::jsonb ORDER BY id",
        "SELECT id FROM {T} WHERE data @> '{\"k\":1}' ORDER BY id",
        "SELECT id FROM {T} WHERE data <@ '{\"role\":\"guest\",\"extra\":1}' ORDER BY id",
        "SELECT id FROM {T} WHERE data ? 'k' ORDER BY id",
        "SELECT id FROM {T} WHERE data ?| ARRAY['k','m'] ORDER BY id",
        "SELECT id FROM {T} WHERE data ?& ARRAY['role','k'] ORDER BY id",
        "SELECT id FROM {T} WHERE tsv @@ to_tsquery('english', 'rust & postgres') ORDER BY id",
        "SELECT id FROM {T} WHERE to_tsquery('english', 'barrier') @@ tsv ORDER BY id",
        "SELECT id FROM {T} WHERE tsv @@ plainto_tsquery('security barrier') ORDER BY id",
        "SELECT id FROM {T} WHERE name @@ to_tsquery('english', 'abc_alpha') ORDER BY id",
        "SELECT id FROM {T} WHERE tags && ARRAY['a','z'] ORDER BY id",
        "SELECT id FROM {T} WHERE tags @> ARRAY['b'] ORDER BY id",
        "SELECT id FROM {T} WHERE tags <@ ARRAY['a','b','c'] ORDER BY id",
        "SELECT id FROM {T} WHERE name LIKE 'abc%' ORDER BY id LIMIT 5",
        "SELECT id FROM {T} WHERE name ILIKE '%BETA%' ORDER BY id DESC LIMIT 5",
        "SELECT id FROM {T} WHERE name NOT LIKE 'abc%' ORDER BY id",
        "SELECT id FROM {T} WHERE name NOT ILIKE '%beta%' ORDER BY id",
        // Combined with non-leakproof barrier predicate: hidden pin=0 rows must NOT error!
        "SELECT id FROM {T} WHERE data @> '{\"role\":\"admin\"}'::jsonb AND 100 / pin > 0 ORDER BY id",
    ] {
        let q_rls = tmpl.replace("{T}", "docs_rls");
        let q_plain = tmpl.replace("{T}", "docs_plain");
        assert_eq!(
            rows(&mut s, &q_rls),
            rows(&mut s, &q_plain),
            "mismatch: {q_rls}"
        );
    }

    // 3. Leak regression test: switch to tenant 999 (0 visible rows, while hidden row 10 has
    // `name = 'a'` and hidden row 11 has `name = 'a:bad'`).
    // Invalid trailing-backslash LIKE `'a\\'` MUST stay behind the barrier and NOT raise 22025
    // on hidden row `'a'` (main previously leaked 22025 here!).
    // Likewise invalid JSON, invalid tsquery, and `tsquery @@ text_col` MUST NOT error when
    // 0 visible rows exist!
    s.execute_sql("SET app.t = '999';").unwrap();
    for q in [
        "SELECT id FROM docs_rls WHERE name LIKE 'a\\'",
        "SELECT id FROM docs_rls WHERE name ILIKE 'a\\'",
        "SELECT id FROM docs_rls WHERE data @> '{bad'",
        "SELECT id FROM docs_rls WHERE tsv @@ 'a &'",
        "SELECT id FROM docs_rls WHERE to_tsquery('english', 'foo') @@ name",
    ] {
        assert_eq!(
            rows(&mut s, q),
            "",
            "must NOT leak error from hidden rows when 0 rows are visible: {q}"
        );
    }
}

#[test]
fn rls_in_subquery_cancel_and_statement_timeout_stop_with_57014() {
    use std::time::{Duration, Instant};

    let mut s = sess(&store());
    s.execute_sql(
        "CREATE TABLE rls_big (id INT PRIMARY KEY, tenant_id INT);
         INSERT INTO rls_big SELECT g, 1 FROM generate_series(1, 10000) g;
         CREATE TABLE slow_in (id INT PRIMARY KEY);
         INSERT INTO slow_in SELECT generate_series(1, 8000);
         ALTER TABLE rls_big ENABLE ROW LEVEL SECURITY;
         ALTER TABLE rls_big FORCE ROW LEVEL SECURITY;
         CREATE POLICY p_big ON rls_big FOR SELECT TO u_cancel
             USING (tenant_id = current_setting('app.t')::int);
         SET ROLE u_cancel;
         SET app.t = '1';",
    )
    .unwrap();

    // Uncorrelated IN subquery whose 1-table rough_cost (400) fits inside rls_big's budget
    // (500) and uses only 8,000 steps (below the 30,000 step budget). Keep each row's hash work
    // small enough (~60 KB) that `interrupt.tick()` (every 1,024 rows) checks within ~200 ms even
    // on unoptimized CI runners while a full scan still takes >200 ms on fast hardware.
    let slow_sql = "SELECT id FROM rls_big WHERE id IN (
        SELECT id FROM slow_in
        WHERE md5(repeat('x', 30000) || id::text) = md5(repeat('y', 30000) || id::text)
    )";

    // 1. statement_timeout must abort the plan-time subquery with 57014 promptly.
    s.execute_sql("SET statement_timeout = '30ms'").unwrap();
    let t0 = Instant::now();
    let err = s.execute_sql(slow_sql).unwrap_err();
    assert_eq!(err.sqlstate(), "57014");
    assert!(
        t0.elapsed() < Duration::from_secs(3),
        "statement_timeout took too long: {:?}",
        t0.elapsed()
    );
    s.execute_sql("SET statement_timeout = 0").unwrap();

    // 2. Concurrent user cancel must abort with 57014 promptly and leave session usable.
    let handle = s.interrupt();
    let t1 = Instant::now();
    std::thread::scope(|sc| {
        sc.spawn(|| {
            std::thread::sleep(Duration::from_millis(30));
            handle.cancel();
        });
        let err = s.execute_sql(slow_sql).unwrap_err();
        assert_eq!(err.sqlstate(), "57014");
    });
    assert!(
        t1.elapsed() < Duration::from_secs(3),
        "cancel took too long: {:?}",
        t1.elapsed()
    );
    assert_eq!(rows(&mut s, "SELECT count(*) FROM rls_big"), "10000");
}

#[test]
fn rls_cbo_never_uses_non_leakproof_user_filter_before_policy() {
    let mut s = sess(&store());
    s.execute_sql(
        "CREATE TABLE cbo_rls (
             id INT PRIMARY KEY,
             tenant_id INT NOT NULL,
             code TEXT NOT NULL,
             pin INT NOT NULL
         );
         CREATE INDEX idx_cbo_tenant ON cbo_rls (tenant_id);
         CREATE INDEX idx_cbo_lower_code ON cbo_rls ((lower(code)));
         INSERT INTO cbo_rls
         SELECT g,
                CASE WHEN g <= 1000 THEN 1 ELSE 2 END,
                CASE WHEN g = 1001 THEN 'secret_needle' ELSE 'common_' || (g % 5)::text END,
                CASE WHEN g <= 1000 THEN 5 ELSE 0 END
         FROM generate_series(1, 1500) g;
         ANALYZE cbo_rls;
         ALTER TABLE cbo_rls ENABLE ROW LEVEL SECURITY;
         ALTER TABLE cbo_rls FORCE ROW LEVEL SECURITY;
         CREATE POLICY p_cbo ON cbo_rls FOR SELECT TO u_cbo
             USING (tenant_id = current_setting('app.t')::int);
         SET ROLE u_cbo;
         SET app.t = '1';",
    )
    .unwrap();

    // Even after ANALYZE, a non-leakproof user predicate (`lower(code) = ...` or `100 / pin = 20`)
    // MUST NOT reach CBO index selection (idx_cbo_lower_code must not be chosen) and MUST NOT
    // evaluate `100 / pin` on hidden tenant-2 rows (pin = 0).
    let plan = rows(
        &mut s,
        "EXPLAIN SELECT id FROM cbo_rls WHERE lower(code) = 'secret_needle' AND 100 / pin = 20",
    );
    assert!(
        !plan.contains("idx_cbo_lower_code"),
        "CBO must not pick an index for a non-leakproof user predicate under RLS:\n{plan}"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT id FROM cbo_rls WHERE lower(code) = 'secret_needle' AND 100 / pin = 20"
        ),
        ""
    );
}

#[test]
fn rls_time_travel_enforces_current_policies_across_all_query_shapes() {
    use kvist_sql::{Value, parse_one};

    let setup_base = || {
        let st = store();
        let mut s = sess(&st);
        run(
            &mut s,
            "CREATE TABLE u (id INT PRIMARY KEY, label TEXT);
             INSERT INTO u SELECT i, 'u' || i FROM generate_series(1, 50) i;
             CREATE TABLE t (
                 id INT PRIMARY KEY,
                 uid INT NOT NULL,
                 grp INT NOT NULL,
                 val INT NOT NULL,
                 owner TEXT NOT NULL
             );
             CREATE INDEX idx_t_grp ON t (grp);
             CREATE INDEX idx_t_grp_val ON t (grp, val);
             CREATE INDEX idx_t_uid ON t (uid);
             CREATE INDEX idx_t_owner ON t (owner);
             INSERT INTO t
             SELECT i, ((i - 1) % 50) + 1, i % 10, i,
                    CASE WHEN i % 2 = 0 THEN 'alice' ELSE 'bob' END
             FROM generate_series(1, 2500) i;
             CREATE VIEW v_t AS SELECT id, grp, val, owner FROM t;",
        );
        (st, s)
    };

    let shapes: &[(&str, &str)] = &[
        ("count_star", "SELECT count(*) FROM t"),
        ("sum_val", "SELECT sum(val) FROM t"),
        ("idx_count_hidden", "SELECT count(*) FROM t WHERE grp = 1"),
        ("idx_count_visible", "SELECT count(*) FROM t WHERE grp = 2"),
        (
            "plain_select",
            "SELECT id, owner FROM t WHERE id <= 6 ORDER BY id",
        ),
        ("select_by_id", "SELECT id, owner FROM t WHERE id = 1"),
        (
            "distinct_on",
            "SELECT DISTINCT ON (grp) grp, id, owner FROM t ORDER BY grp, id",
        ),
        (
            "window_count_limit",
            "SELECT id, count(*) OVER () FROM t ORDER BY id LIMIT 4",
        ),
        (
            "window_rn_limit",
            "SELECT id, row_number() OVER (ORDER BY id) FROM t ORDER BY id LIMIT 4",
        ),
        (
            "window_topn",
            "SELECT id, grp, val, owner FROM (SELECT id, grp, val, owner, row_number() OVER (PARTITION BY grp ORDER BY val DESC) rn FROM t) s WHERE rn = 1 ORDER BY grp LIMIT 4",
        ),
        (
            "exists_u_in_t",
            "SELECT count(*) FROM u WHERE EXISTS (SELECT 1 FROM t WHERE t.uid = u.id)",
        ),
        (
            "exists_t_in_u",
            "SELECT id, owner FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.id = t.uid) ORDER BY id LIMIT 4",
        ),
        (
            "in_u_in_t",
            "SELECT count(*) FROM u WHERE u.id IN (SELECT t.uid FROM t)",
        ),
        (
            "in_u_rows_in_t",
            "SELECT u.id FROM u WHERE u.id IN (SELECT t.uid FROM t) ORDER BY u.id LIMIT 4",
        ),
        (
            "in_t_in_u",
            "SELECT count(*) FROM t WHERE t.uid IN (SELECT u.id FROM u WHERE u.id <= 10)",
        ),
        (
            "join_limit_t_u",
            "SELECT t.id, t.owner, u.label FROM t JOIN u ON u.id = t.uid ORDER BY t.id LIMIT 4",
        ),
        (
            "join_limit_u_t",
            "SELECT u.id, t.id, t.owner FROM u JOIN t ON t.uid = u.id ORDER BY u.id, t.id LIMIT 4",
        ),
        (
            "stream_join_t_u",
            "SELECT count(*) FROM (SELECT t.id, u.label FROM t JOIN u ON u.id = t.uid) j",
        ),
        (
            "derived_count",
            "SELECT count(*) FROM (SELECT id, val FROM t) d",
        ),
        (
            "derived_by_id",
            "SELECT id, owner FROM (SELECT id, owner FROM t) d WHERE id = 1",
        ),
        (
            "cte_count",
            "WITH c AS (SELECT id, owner FROM t) SELECT count(*) FROM c",
        ),
        ("min_max_pk", "SELECT min(id), max(id) FROM t"),
        ("min_max_idx", "SELECT min(grp), max(grp) FROM t"),
        (
            "group_by_single",
            "SELECT grp, count(*), sum(val) FROM t GROUP BY grp ORDER BY grp",
        ),
        (
            "group_by_join",
            "SELECT u.id, count(*) FROM t JOIN u ON u.id = t.uid WHERE u.id <= 4 GROUP BY u.id ORDER BY u.id",
        ),
    ];

    let stream_join_sql = "SELECT t.id, u.label FROM t JOIN u ON u.id = t.uid ORDER BY t.id";
    let count_parts = |s: &mut Session, sql: &str| -> usize {
        let stmt = parse_one(sql).unwrap();
        if !s.can_stream(&stmt) {
            return s.execute_stmt(&stmt, &[]).unwrap().rows.len();
        }
        let (first, rest) = s
            .execute_in_parts(&stmt, &[], Vec::new(), |_| Ok(()))
            .unwrap();
        let mut total = first.rows.len();
        if let Some((mut stream, _wait)) = rest {
            loop {
                let chunk = s.next_rows(&mut stream).unwrap();
                if chunk.is_empty() {
                    break;
                }
                total += chunk.len();
            }
        }
        total
    };

    // Baseline under today's policy (`owner = 'alice'`).
    let (_st0, mut s0) = setup_base();
    run(
        &mut s0,
        "ALTER TABLE t ENABLE ROW LEVEL SECURITY;
         CREATE POLICY p_alice ON t FOR SELECT TO alice USING (owner = 'alice');
         SET ROLE alice;",
    );
    let expected: Vec<(&str, String)> = shapes
        .iter()
        .map(|&(name, sql)| (name, rows(&mut s0, sql)))
        .collect();
    let expected_stream_rows = count_parts(&mut s0, stream_join_sql);
    assert_eq!(expected_stream_rows, 1250);

    let check_all = |label: &str, mut s: Session, cid: &str, ts: &str, role_sql: &str| {
        // 1. Pinned commit (`SET LOCAL kvist.as_of_commit = C1`).
        run(
            &mut s,
            &format!("BEGIN; {role_sql} SET LOCAL kvist.as_of_commit = {cid};"),
        );
        for (&(name, sql), (_, want)) in shapes.iter().zip(&expected) {
            let got = rows(&mut s, sql);
            assert_eq!(got, *want, "{label} [pin] {name}: {sql}");
        }
        assert_eq!(
            rows(&mut s, "SELECT count(*) FROM v_t"),
            "1250",
            "{label} [pin] view"
        );
        let prep = parse_one("SELECT id, owner FROM t WHERE id = $1").unwrap();
        assert_eq!(
            s.execute_stmt(&prep, &[Value::Int64(1)])
                .unwrap()
                .rows
                .len(),
            0,
            "{label} [pin] prepared_by_id hidden"
        );
        assert_eq!(
            s.execute_stmt(&prep, &[Value::Int64(2)])
                .unwrap()
                .rows
                .len(),
            1,
            "{label} [pin] prepared_by_id visible"
        );
        assert_eq!(
            count_parts(&mut s, stream_join_sql),
            expected_stream_rows,
            "{label} [pin] stream_join execute_in_parts"
        );
        run(&mut s, "COMMIT;");

        // 2. Inline `AS OF '<ts>'` (mixed on joins, uniform on single-table shapes).
        run(&mut s, &format!("BEGIN; {role_sql}"));
        for (&(name, sql), (_, want)) in shapes.iter().zip(&expected) {
            let sql_as_of = sql
                .replace("FROM t", &format!("FROM t AS OF '{ts}'"))
                .replace("JOIN t ", &format!("JOIN t AS OF '{ts}' "));
            let got = rows(&mut s, &sql_as_of);
            assert_eq!(got, *want, "{label} [as_of] {name}: {sql_as_of}");
        }
        // 3. Uniform inline `AS OF '<ts>'` on all multi-table shapes, view, prepared, stream join.
        for (&(name, sql), (_, want)) in shapes.iter().zip(&expected) {
            if !sql.contains("FROM u") && !sql.contains("JOIN u ") {
                continue;
            }
            let sql_uniform = sql
                .replace("FROM t", &format!("FROM t AS OF '{ts}'"))
                .replace("JOIN t ", &format!("JOIN t AS OF '{ts}' "))
                .replace("FROM u", &format!("FROM u AS OF '{ts}'"))
                .replace("JOIN u ", &format!("JOIN u AS OF '{ts}' "));
            let got = rows(&mut s, &sql_uniform);
            assert_eq!(got, *want, "{label} [as_of_uniform] {name}: {sql_uniform}");
        }
        if matches!(
            label,
            "rls_enabled_later" | "policy_tightened_later" | "force_rls_later_owner"
        ) {
            assert_eq!(
                rows(&mut s, &format!("SELECT count(*) FROM v_t AS OF '{ts}'")),
                "1250",
                "{label} [as_of_uniform] view"
            );
        }
        let prep_as_of = parse_one(&format!(
            "SELECT id, owner FROM t AS OF '{ts}' WHERE id = $1"
        ))
        .unwrap();
        assert_eq!(
            s.execute_stmt(&prep_as_of, &[Value::Int64(1)])
                .unwrap()
                .rows
                .len(),
            0,
            "{label} [as_of_uniform] prepared_by_id hidden"
        );
        assert_eq!(
            s.execute_stmt(&prep_as_of, &[Value::Int64(2)])
                .unwrap()
                .rows
                .len(),
            1,
            "{label} [as_of_uniform] prepared_by_id visible"
        );
        let stream_join_as_of = stream_join_sql
            .replace("FROM t", &format!("FROM t AS OF '{ts}'"))
            .replace("JOIN u ", &format!("JOIN u AS OF '{ts}' "));
        assert_eq!(
            count_parts(&mut s, &stream_join_as_of),
            expected_stream_rows,
            "{label} [as_of_uniform] stream_join execute_in_parts"
        );
        run(&mut s, "COMMIT;");
    };

    let pause = || std::thread::sleep(std::time::Duration::from_millis(20));

    // S1: RLS enabled after C1 (non-superuser, non-owner `alice`).
    {
        let (_st, mut s) = setup_base();
        let cid = rows(&mut s, "SELECT kvist_current_commit()");
        pause();
        let ts = rows(&mut s, "SELECT now()");
        pause();
        run(
            &mut s,
            "ALTER TABLE t ENABLE ROW LEVEL SECURITY;
             CREATE POLICY p_alice ON t FOR SELECT TO alice USING (owner = 'alice');",
        );
        // Non-superuser `row_security = off` must raise 42501 on pinned fast paths too.
        run(
            &mut s,
            &format!(
                "BEGIN; SET LOCAL ROLE alice; SET LOCAL row_security = off; SET LOCAL kvist.as_of_commit = {cid};"
            ),
        );
        assert_eq!(code(&mut s, "SELECT count(*) FROM t"), "42501");
        run(&mut s, "ROLLBACK;");
        check_all("rls_enabled_later", s, &cid, &ts, "SET LOCAL ROLE alice;");
    }

    // S2: Policy tightened after C1.
    {
        let (_st, mut s) = setup_base();
        run(
            &mut s,
            "ALTER TABLE t ENABLE ROW LEVEL SECURITY;
             CREATE POLICY p_wide ON t FOR SELECT TO alice USING (owner IN ('alice', 'bob'));",
        );
        let cid = rows(&mut s, "SELECT kvist_current_commit()");
        pause();
        let ts = rows(&mut s, "SELECT now()");
        pause();
        run(
            &mut s,
            "DROP POLICY p_wide ON t;
             CREATE POLICY p_alice ON t FOR SELECT TO alice USING (owner = 'alice');",
        );
        check_all(
            "policy_tightened_later",
            s,
            &cid,
            &ts,
            "SET LOCAL ROLE alice;",
        );
    }

    // S3: FORCE RLS enabled after C1 (owner / superuser).
    {
        let (_st, mut s) = setup_base();
        run(
            &mut s,
            "ALTER TABLE t ENABLE ROW LEVEL SECURITY;
             CREATE POLICY p_all ON t FOR SELECT USING (owner = 'alice');",
        );
        let cid = rows(&mut s, "SELECT kvist_current_commit()");
        pause();
        let ts = rows(&mut s, "SELECT now()");
        pause();
        run(&mut s, "ALTER TABLE t FORCE ROW LEVEL SECURITY;");
        check_all("force_rls_later_owner", s, &cid, &ts, "");
    }

    // S4: Table renamed after C1 before enabling RLS.
    {
        let (_st, mut s) = setup_base();
        let cid = rows(&mut s, "SELECT kvist_current_commit()");
        pause();
        let ts = rows(&mut s, "SELECT now()");
        pause();
        run(
            &mut s,
            "ALTER TABLE t RENAME TO t_renamed;
             ALTER TABLE t_renamed ENABLE ROW LEVEL SECURITY;
             CREATE POLICY p_alice ON t_renamed FOR SELECT TO alice USING (owner = 'alice');",
        );
        check_all("table_renamed", s, &cid, &ts, "SET LOCAL ROLE alice;");
    }

    // S5: Table dropped and recreated with the same name after C1.
    {
        let (_st, mut s) = setup_base();
        let cid = rows(&mut s, "SELECT kvist_current_commit()");
        pause();
        let ts = rows(&mut s, "SELECT now()");
        pause();
        run(
            &mut s,
            "DROP VIEW v_t;
             DROP TABLE t;
             CREATE TABLE t (id INT PRIMARY KEY, uid INT NOT NULL, grp INT NOT NULL, val INT NOT NULL, owner TEXT NOT NULL);
             ALTER TABLE t ENABLE ROW LEVEL SECURITY;
             CREATE POLICY p_alice ON t FOR SELECT TO alice USING (owner = 'alice');",
        );
        check_all(
            "dropped_and_recreated",
            s,
            &cid,
            &ts,
            "SET LOCAL ROLE alice;",
        );
    }

    // S6: Table renamed with RLS enabled, and a new unguarded table created under the old name.
    {
        let (_st, mut s) = setup_base();
        let cid = rows(&mut s, "SELECT kvist_current_commit()");
        pause();
        let ts = rows(&mut s, "SELECT now()");
        pause();
        run(
            &mut s,
            "ALTER TABLE t RENAME TO t_real;
             ALTER TABLE t_real ENABLE ROW LEVEL SECURITY;
             CREATE POLICY p_alice ON t_real FOR SELECT TO alice USING (owner = 'alice');
             CREATE TABLE t (id INT PRIMARY KEY, uid INT, grp INT, val INT, owner TEXT);",
        );
        check_all(
            "renamed_and_name_reused",
            s,
            &cid,
            &ts,
            "SET LOCAL ROLE alice;",
        );
    }

    // S7: Default-deny (RLS enabled after C1 with zero policies) & uncommitted staged RLS.
    {
        let (_st, mut s) = setup_base();
        let cid = rows(&mut s, "SELECT kvist_current_commit()");
        pause();
        let ts = rows(&mut s, "SELECT now()");
        pause();
        run(
            &mut s,
            "BEGIN;
             ALTER TABLE t ENABLE ROW LEVEL SECURITY;
             SET LOCAL ROLE alice;",
        );
        assert_eq!(
            rows(&mut s, &format!("SELECT count(*) FROM t AS OF '{ts}'")),
            "0"
        );
        run(&mut s, "COMMIT;");
        run(
            &mut s,
            &format!("BEGIN; SET LOCAL ROLE alice; SET LOCAL kvist.as_of_commit = {cid};"),
        );
        assert_eq!(rows(&mut s, "SELECT count(*) FROM t"), "0");
        assert_eq!(rows(&mut s, "SELECT min(id), max(id) FROM t"), "~|~");
        assert_eq!(
            rows(
                &mut s,
                "SELECT DISTINCT ON (grp) grp, id FROM t ORDER BY grp, id"
            ),
            ""
        );
        run(&mut s, "COMMIT;");
    }
}
