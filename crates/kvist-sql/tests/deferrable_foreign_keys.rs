//! Integration tests for PostgreSQL 18-compatible deferrable foreign key constraints,
//! `SET CONSTRAINTS`, and `ALTER TABLE ... ALTER CONSTRAINT`.

mod common;

use common::*;

#[test]
fn django_child_before_parent_and_commit_failure_rollback() {
    let st = store();
    let mut s = sess(&st);

    run(
        &mut s,
        "CREATE TABLE auth_user (
            id INT PRIMARY KEY,
            username TEXT NOT NULL
        );
        CREATE TABLE blog_post (
            id INT PRIMARY KEY,
            author_id INT NOT NULL REFERENCES auth_user(id) DEFERRABLE INITIALLY DEFERRED,
            title TEXT NOT NULL
        );",
    );

    // Valid Django pattern: insert child before parent inside an explicit transaction -> succeeds.
    run(
        &mut s,
        "BEGIN;
         INSERT INTO blog_post VALUES (100, 1, 'Hello Django');
         INSERT INTO auth_user VALUES (1, 'alice');
         COMMIT;",
    );
    assert_eq!(
        q(&mut s, "SELECT id, author_id, title FROM blog_post"),
        "100|1|Hello Django"
    );

    // Committing without inserting parent fails with 23503 and rolls back the entire transaction.
    run(
        &mut s,
        "BEGIN;
         INSERT INTO auth_user VALUES (2, 'bob');
         INSERT INTO blog_post VALUES (101, 999, 'Orphan');",
    );
    assert_eq!(code(&mut s, "COMMIT"), "23503");
    // Transaction is finished and rolled back; bob must not be present.
    assert_eq!(
        q(&mut s, "SELECT id, username FROM auth_user ORDER BY id"),
        "1|alice"
    );
    assert_eq!(q(&mut s, "SELECT count(*) FROM blog_post"), "1");

    // Autocommit statements commit at statement end, so orphan insert fails immediately.
    assert_eq!(
        code(
            &mut s,
            "INSERT INTO blog_post VALUES (102, 999, 'Autocommit orphan')"
        ),
        "23503"
    );
}

#[test]
fn cyclic_two_table_references_in_one_transaction() {
    let st = store();
    let mut s = sess(&st);

    run(
        &mut s,
        "CREATE TABLE team (
            id INT PRIMARY KEY,
            captain_id INT NOT NULL
        );
        CREATE TABLE player (
            id INT PRIMARY KEY,
            team_id INT NOT NULL REFERENCES team(id) DEFERRABLE INITIALLY DEFERRED
        );
        ALTER TABLE team
            ADD CONSTRAINT team_captain_fk
            FOREIGN KEY (captain_id) REFERENCES player(id)
            DEFERRABLE INITIALLY DEFERRED;",
    );

    run(
        &mut s,
        "BEGIN;
         INSERT INTO team VALUES (1, 10);
         INSERT INTO player VALUES (10, 1);
         COMMIT;",
    );
    assert_eq!(q(&mut s, "SELECT id, captain_id FROM team"), "1|10");
    assert_eq!(q(&mut s, "SELECT id, team_id FROM player"), "10|1");

    // Deleting both sides of a cycle in one transaction succeeds under NO ACTION DEFERRABLE.
    run(
        &mut s,
        "BEGIN;
         DELETE FROM team WHERE id = 1;
         DELETE FROM player WHERE id = 10;
         COMMIT;",
    );
    assert_eq!(q(&mut s, "SELECT count(*) FROM team"), "0");
    assert_eq!(q(&mut s, "SELECT count(*) FROM player"), "0");

    // Leaving one side dangling fails at COMMIT and rolls back.
    run(
        &mut s,
        "BEGIN;
         INSERT INTO team VALUES (2, 20);
         INSERT INTO player VALUES (20, 999);",
    );
    assert_eq!(code(&mut s, "COMMIT"), "23503");
    assert_eq!(q(&mut s, "SELECT count(*) FROM team"), "0");
}

#[test]
fn self_referencing_subordinate_before_manager_and_autocommit_multi_row() {
    let st = store();
    let mut s = sess(&st);

    run(
        &mut s,
        "CREATE TABLE employee (
            id INT PRIMARY KEY,
            manager_id INT REFERENCES employee(id) DEFERRABLE INITIALLY DEFERRED,
            name TEXT NOT NULL
        );",
    );

    // Explicit transaction: insert subordinate before manager.
    run(
        &mut s,
        "BEGIN;
         INSERT INTO employee VALUES (2, 1, 'Bob');
         INSERT INTO employee VALUES (1, NULL, 'Alice');
         COMMIT;",
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT id, manager_id, name FROM employee ORDER BY id"
        ),
        "1|NULL|Alice;2|1|Bob"
    );

    // Autocommit multi-row INSERT inserting child and parent together in one statement works.
    run(
        &mut s,
        "INSERT INTO employee VALUES (4, 3, 'Dave'), (3, 1, 'Carol');",
    );
    assert_eq!(
        q(&mut s, "SELECT id, manager_id FROM employee ORDER BY id"),
        "1|NULL;2|1;3|1;4|3"
    );

    // Swap hierarchy in a transaction (child becomes manager, old manager points to new manager).
    run(
        &mut s,
        "BEGIN;
         DELETE FROM employee WHERE id = 3;
         UPDATE employee SET manager_id = 1 WHERE id = 4;
         COMMIT;",
    );
    assert_eq!(
        q(&mut s, "SELECT id, manager_id FROM employee ORDER BY id"),
        "1|NULL;2|1;4|1"
    );

    // Remapping a child's PK mid-transaction still enforces its pending deferred FK check.
    run(
        &mut s,
        "BEGIN;
         INSERT INTO employee VALUES (50, 999, 'Temp');
         UPDATE employee SET id = 51 WHERE id = 50;",
    );
    assert_eq!(code(&mut s, "COMMIT"), "23503");
    assert_eq!(
        q(&mut s, "SELECT count(*) FROM employee WHERE id IN (50, 51)"),
        "0"
    );
}

#[test]
fn parent_delete_and_update_no_action_vs_restrict_vs_cascade() {
    let st = store();
    let mut s = sess(&st);

    run(
        &mut s,
        "CREATE TABLE p (id INT PRIMARY KEY);
         CREATE TABLE c_no_action (
             id INT PRIMARY KEY,
             pid INT REFERENCES p(id) ON DELETE NO ACTION ON UPDATE NO ACTION DEFERRABLE INITIALLY DEFERRED
         );
         CREATE TABLE c_restrict (
             id INT PRIMARY KEY,
             pid INT REFERENCES p(id) ON DELETE RESTRICT ON UPDATE RESTRICT DEFERRABLE INITIALLY DEFERRED
         );
         CREATE TABLE c_cascade (
             id INT PRIMARY KEY,
             pid INT REFERENCES p(id) ON DELETE CASCADE ON UPDATE CASCADE DEFERRABLE INITIALLY DEFERRED
         );
         CREATE TABLE c_set_null (
             id INT PRIMARY KEY,
             pid INT REFERENCES p(id) ON DELETE SET NULL DEFERRABLE INITIALLY DEFERRED
         );
         INSERT INTO p VALUES (1), (2), (3), (4);
         INSERT INTO c_no_action VALUES (10, 1);
         INSERT INTO c_restrict VALUES (20, 2);
         INSERT INTO c_cascade VALUES (30, 3);
         INSERT INTO c_set_null VALUES (40, 4);",
    );

    // NO ACTION + DEFERRABLE INITIALLY DEFERRED: parent DELETE before child DELETE succeeds.
    run(
        &mut s,
        "BEGIN;
         DELETE FROM p WHERE id = 1;
         DELETE FROM c_no_action WHERE id = 10;
         COMMIT;",
    );
    assert_eq!(q(&mut s, "SELECT count(*) FROM c_no_action"), "0");

    // NO ACTION parent UPDATE before child UPDATE succeeds when restored or updated before COMMIT.
    run(
        &mut s,
        "INSERT INTO p VALUES (1);
         INSERT INTO c_no_action VALUES (10, 1);
         BEGIN;
         UPDATE p SET id = 11 WHERE id = 1;
         UPDATE c_no_action SET pid = 11 WHERE id = 10;
         COMMIT;",
    );
    assert_eq!(q(&mut s, "SELECT pid FROM c_no_action WHERE id = 10"), "11");

    // NO ACTION parent DELETE without fixing child fails at COMMIT with 23503 and rolls back.
    run(
        &mut s,
        "BEGIN;
         DELETE FROM p WHERE id = 11;",
    );
    assert_eq!(code(&mut s, "COMMIT"), "23503");
    assert_eq!(q(&mut s, "SELECT id FROM p WHERE id = 11"), "11");

    // RESTRICT is NEVER deferrable even when declared DEFERRABLE INITIALLY DEFERRED.
    run(&mut s, "BEGIN;");
    assert_eq!(code(&mut s, "DELETE FROM p WHERE id = 2"), "23001");
    run(&mut s, "ROLLBACK;");

    run(&mut s, "BEGIN;");
    assert_eq!(code(&mut s, "UPDATE p SET id = 22 WHERE id = 2"), "23001");
    run(&mut s, "ROLLBACK;");

    // CASCADE fires immediately during parent DELETE/UPDATE (visible inside the same transaction).
    run(
        &mut s,
        "BEGIN;
         UPDATE p SET id = 33 WHERE id = 3;",
    );
    assert_eq!(q(&mut s, "SELECT pid FROM c_cascade WHERE id = 30"), "33");
    run(&mut s, "DELETE FROM p WHERE id = 33;");
    assert_eq!(q(&mut s, "SELECT count(*) FROM c_cascade"), "0");
    run(&mut s, "COMMIT;");

    // SET NULL fires immediately during parent DELETE.
    run(
        &mut s,
        "BEGIN;
         DELETE FROM p WHERE id = 4;",
    );
    assert_eq!(
        q(&mut s, "SELECT pid FROM c_set_null WHERE id = 40"),
        "NULL"
    );
    run(&mut s, "COMMIT;");
}

#[test]
fn set_constraints_all_named_immediate_and_errors() {
    let st = store();
    let mut s = sess(&st);

    run(
        &mut s,
        "CREATE TABLE p (id INT PRIMARY KEY);
         CREATE TABLE c (
             id INT PRIMARY KEY,
             p_def INT,
             p_imm INT,
             p_nondef INT,
             CONSTRAINT fk_def FOREIGN KEY (p_def) REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED,
             CONSTRAINT fk_imm FOREIGN KEY (p_imm) REFERENCES p(id) DEFERRABLE INITIALLY IMMEDIATE,
             CONSTRAINT fk_nondef FOREIGN KEY (p_nondef) REFERENCES p(id) NOT DEFERRABLE
         );
         INSERT INTO p VALUES (1);",
    );

    // fk_imm rejects orphan immediately by default.
    run(&mut s, "BEGIN;");
    assert_eq!(code(&mut s, "INSERT INTO c VALUES (1, 1, 99, 1)"), "23503");
    run(&mut s, "ROLLBACK;");

    // SET CONSTRAINTS fk_imm DEFERRED allows inserting child before parent.
    run(
        &mut s,
        "BEGIN;
         SET CONSTRAINTS fk_imm DEFERRED;
         INSERT INTO c VALUES (1, 1, 2, 1);
         INSERT INTO p VALUES (2);
         SET CONSTRAINTS fk_imm IMMEDIATE;
         COMMIT;",
    );
    assert_eq!(q(&mut s, "SELECT id, p_imm FROM c"), "1|2");

    // SET CONSTRAINTS fk_def IMMEDIATE triggers immediate validation and raises 23503 before COMMIT.
    run(
        &mut s,
        "BEGIN;
         INSERT INTO c VALUES (2, 777, 1, 1);",
    );
    assert_eq!(code(&mut s, "SET CONSTRAINTS fk_def IMMEDIATE"), "23503");
    assert_eq!(code(&mut s, "SELECT 1"), "25P02");
    run(&mut s, "ROLLBACK;");

    // SET CONSTRAINTS ALL DEFERRED defers INITIALLY IMMEDIATE deferrable FKs too.
    run(
        &mut s,
        "BEGIN;
         SET CONSTRAINTS ALL DEFERRED;
         INSERT INTO c VALUES (3, 30, 30, 1);
         INSERT INTO p VALUES (30);
         SET CONSTRAINTS ALL IMMEDIATE;
         COMMIT;",
    );
    assert_eq!(
        q(&mut s, "SELECT id, p_def, p_imm FROM c WHERE id = 3"),
        "3|30|30"
    );

    // SET CONSTRAINTS fk_def IMMEDIATE fails on pending parent-side NO ACTION violation too.
    run(
        &mut s,
        "INSERT INTO p VALUES (31);
         INSERT INTO c VALUES (4, 31, 1, 1);
         BEGIN;
         DELETE FROM p WHERE id = 31;",
    );
    assert_eq!(code(&mut s, "SET CONSTRAINTS fk_def IMMEDIATE"), "23503");
    run(&mut s, "ROLLBACK;");

    // SET CONSTRAINTS on non-deferrable FK -> 42809; nonexistent -> 42704.
    run(&mut s, "BEGIN;");
    assert_eq!(code(&mut s, "SET CONSTRAINTS fk_nondef DEFERRED"), "42809");
    run(&mut s, "ROLLBACK;");

    run(&mut s, "BEGIN;");
    assert_eq!(code(&mut s, "SET CONSTRAINTS no_such_fk DEFERRED"), "42704");
    run(&mut s, "ROLLBACK;");

    // SET CONSTRAINTS overrides are cleared after ROLLBACK / COMMIT.
    run(
        &mut s,
        "BEGIN;
         SET CONSTRAINTS fk_imm DEFERRED;
         ROLLBACK;
         BEGIN;",
    );
    assert_eq!(code(&mut s, "INSERT INTO c VALUES (9, 1, 999, 1)"), "23503");
    run(&mut s, "ROLLBACK;");
}

#[test]
fn savepoints_rollback_truncate_and_drop_table_mid_transaction() {
    let st = store();
    let mut s = sess(&st);

    run(
        &mut s,
        "CREATE TABLE p (id INT PRIMARY KEY);
         CREATE TABLE c (
             id INT PRIMARY KEY,
             pid INT REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED
         );
         INSERT INTO p VALUES (1);",
    );

    // Savepoint rollback discards deferred checks queued after the savepoint.
    run(
        &mut s,
        "BEGIN;
         INSERT INTO c VALUES (1, 1);
         SAVEPOINT sp;
         INSERT INTO c VALUES (2, 999);
         ROLLBACK TO SAVEPOINT sp;
         COMMIT;",
    );
    assert_eq!(q(&mut s, "SELECT id, pid FROM c"), "1|1");

    // Savepoint rollback after SET CONSTRAINTS ALL IMMEDIATE restores pending deferred checks.
    run(
        &mut s,
        "BEGIN;
         INSERT INTO c VALUES (2, 888);
         SAVEPOINT sp;
         DELETE FROM c WHERE id = 2;
         SET CONSTRAINTS ALL IMMEDIATE;
         ROLLBACK TO SAVEPOINT sp;",
    );
    assert_eq!(code(&mut s, "COMMIT"), "23503");
    assert_eq!(q(&mut s, "SELECT id FROM c"), "1");

    // TRUNCATE child mid-transaction clears orphan rows cleanly before COMMIT.
    run(
        &mut s,
        "BEGIN;
         INSERT INTO c VALUES (2, 777);
         TRUNCATE TABLE c;
         COMMIT;",
    );
    assert_eq!(q(&mut s, "SELECT count(*) FROM c"), "0");

    // DROP TABLE child mid-transaction after inserting orphan row succeeds cleanly.
    run(
        &mut s,
        "BEGIN;
         INSERT INTO c VALUES (3, 666);
         DROP TABLE c;
         COMMIT;",
    );

    // DROP TABLE parent CASCADE mid-transaction after deleting parent row succeeds cleanly.
    run(
        &mut s,
        "CREATE TABLE c2 (
             id INT PRIMARY KEY,
             pid INT REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED
         );
         INSERT INTO c2 VALUES (1, 1);
         BEGIN;
         DELETE FROM p WHERE id = 1;
         DROP TABLE p CASCADE;
         COMMIT;",
    );
    assert_eq!(q(&mut s, "SELECT id, pid FROM c2"), "1|1");
}

#[test]
fn alter_table_add_alter_constraint_and_catalog_metadata() {
    let st = store();
    let mut s = sess(&st);

    // Reject NOT DEFERRABLE INITIALLY DEFERRED and bare INITIALLY DEFERRED with 42601.
    run(&mut s, "CREATE TABLE p (id INT PRIMARY KEY);");
    assert_eq!(
        code(
            &mut s,
            "CREATE TABLE bad1 (
                 id INT PRIMARY KEY,
                 pid INT REFERENCES p(id) NOT DEFERRABLE INITIALLY DEFERRED
             )"
        ),
        "42601"
    );
    assert_eq!(
        code(
            &mut s,
            "CREATE TABLE bad2 (
                 id INT PRIMARY KEY,
                 pid INT,
                 FOREIGN KEY (pid) REFERENCES p(id) INITIALLY DEFERRED
             )"
        ),
        "42601"
    );

    // CREATE TABLE with column-level and table-level deferrable FKs + ALTER TABLE ADD CONSTRAINT.
    run(
        &mut s,
        "CREATE TABLE c (
             id INT PRIMARY KEY,
             p1 INT REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED,
             p2 INT,
             p3 INT,
             CONSTRAINT fk_p2 FOREIGN KEY (p2) REFERENCES p(id) DEFERRABLE INITIALLY IMMEDIATE
         );
         ALTER TABLE c ADD CONSTRAINT fk_p3 FOREIGN KEY (p3) REFERENCES p(id) NOT DEFERRABLE;",
    );

    assert_eq!(
        q(
            &mut s,
            "SELECT conname, condeferrable, condeferred, pg_get_constraintdef(oid)
             FROM pg_constraint
             WHERE conrelid = 'c'::regclass AND contype = 'f'
             ORDER BY conname"
        ),
        "c_p1_fkey|t|t|FOREIGN KEY (p1) REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED;\
         fk_p2|t|f|FOREIGN KEY (p2) REFERENCES p(id) DEFERRABLE;\
         fk_p3|f|f|FOREIGN KEY (p3) REFERENCES p(id)"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT constraint_name, is_deferrable, initially_deferred
             FROM information_schema.table_constraints
             WHERE table_name = 'c' AND constraint_type = 'FOREIGN KEY'
             ORDER BY constraint_name"
        ),
        "c_p1_fkey|YES|YES;fk_p2|YES|NO;fk_p3|NO|NO"
    );

    // ALTER TABLE ... ALTER CONSTRAINT changes deferrability and initial mode.
    run(
        &mut s,
        "ALTER TABLE c ALTER CONSTRAINT fk_p3 DEFERRABLE INITIALLY DEFERRED;
         ALTER TABLE c ALTER CONSTRAINT fk_p2 DEFERRABLE INITIALLY DEFERRED;
         ALTER TABLE c ALTER CONSTRAINT c_p1_fkey NOT DEFERRABLE;",
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT conname, condeferrable, condeferred, pg_get_constraintdef(oid)
             FROM pg_constraint
             WHERE conrelid = 'c'::regclass AND contype = 'f'
             ORDER BY conname"
        ),
        "c_p1_fkey|f|f|FOREIGN KEY (p1) REFERENCES p(id);\
         fk_p2|t|t|FOREIGN KEY (p2) REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED;\
         fk_p3|t|t|FOREIGN KEY (p3) REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT constraint_name, is_deferrable, initially_deferred
             FROM information_schema.table_constraints
             WHERE table_name = 'c' AND constraint_type = 'FOREIGN KEY'
             ORDER BY constraint_name"
        ),
        "c_p1_fkey|NO|NO;fk_p2|YES|YES;fk_p3|YES|YES"
    );

    // Altered fk_p3 now defers inside a transaction; altered c_p1_fkey now fails immediately.
    run(
        &mut s,
        "BEGIN;
         INSERT INTO c VALUES (1, NULL, 10, 10);
         INSERT INTO p VALUES (10);
         COMMIT;",
    );
    run(&mut s, "BEGIN;");
    assert_eq!(
        code(&mut s, "INSERT INTO c VALUES (2, 999, NULL, NULL)"),
        "23503"
    );
    run(&mut s, "ROLLBACK;");

    // ALTER CONSTRAINT errors: invalid combo -> 42601, non-FK constraint -> 42809, missing -> 42704.
    assert_eq!(
        code(
            &mut s,
            "ALTER TABLE c ALTER CONSTRAINT fk_p3 NOT DEFERRABLE INITIALLY DEFERRED"
        ),
        "42601"
    );
    assert_eq!(
        code(
            &mut s,
            "ALTER TABLE c ALTER CONSTRAINT c_pkey DEFERRABLE INITIALLY DEFERRED"
        ),
        "42809"
    );
    assert_eq!(
        code(
            &mut s,
            "ALTER TABLE c ALTER CONSTRAINT no_such_con DEFERRABLE"
        ),
        "42704"
    );

    // Altering a constraint to NOT DEFERRABLE mid-transaction validates pending deferred checks.
    run(
        &mut s,
        "BEGIN;
         INSERT INTO c VALUES (3, NULL, 555, NULL);",
    );
    assert_eq!(
        code(
            &mut s,
            "ALTER TABLE c ALTER CONSTRAINT fk_p2 NOT DEFERRABLE"
        ),
        "23503"
    );
    run(&mut s, "ROLLBACK;");
}

#[test]
fn composite_fk_nulls_set_default_and_concurrent_parent() {
    let st = store();
    let mut s = sess(&st);

    run(
        &mut s,
        "CREATE TABLE cp (
             a INT NOT NULL,
             b INT NOT NULL,
             PRIMARY KEY (a, b)
         );
         CREATE TABLE cc (
             id INT PRIMARY KEY,
             a INT,
             b INT,
             CONSTRAINT cc_cp_fk FOREIGN KEY (a, b) REFERENCES cp(a, b)
                 DEFERRABLE INITIALLY DEFERRED
         );",
    );

    // Composite deferrable FK: child inserted before parent; partial NULL (MATCH SIMPLE) allowed.
    run(
        &mut s,
        "BEGIN;
         INSERT INTO cc VALUES (1, 10, 20);
         INSERT INTO cc VALUES (2, 999, NULL);
         INSERT INTO cp VALUES (10, 20);
         COMMIT;",
    );
    assert_eq!(
        q(&mut s, "SELECT id, a, b FROM cc ORDER BY id"),
        "1|10|20;2|999|NULL"
    );

    // ON DELETE SET DEFAULT fires immediately; if default parent does not yet exist, the
    // resulting child reference check is deferred until COMMIT when the FK is deferred.
    run(
        &mut s,
        "CREATE TABLE dp (id INT PRIMARY KEY);
         CREATE TABLE dc (
             id INT PRIMARY KEY,
             pid INT DEFAULT 0 REFERENCES dp(id) ON DELETE SET DEFAULT DEFERRABLE INITIALLY DEFERRED
         );
         INSERT INTO dp VALUES (1);
         INSERT INTO dc VALUES (10, 1);
         BEGIN;
         DELETE FROM dp WHERE id = 1;",
    );
    assert_eq!(q(&mut s, "SELECT pid FROM dc WHERE id = 10"), "0");
    run(
        &mut s,
        "INSERT INTO dp VALUES (0);
         COMMIT;",
    );
    assert_eq!(q(&mut s, "SELECT pid FROM dc WHERE id = 10"), "0");

    // Concurrent session inserts the parent before the deferred transaction commits.
    let mut s1 = sess(&st);
    let mut s2 = sess(&st);
    run(
        &mut s1,
        "BEGIN;
         INSERT INTO cc VALUES (3, 30, 40);",
    );
    run(&mut s2, "INSERT INTO cp VALUES (30, 40);");
    run(&mut s1, "COMMIT;");
    assert_eq!(q(&mut s, "SELECT a, b FROM cc WHERE id = 3"), "30|40");

    // Concurrent session deletes the parent before the deferred transaction commits -> fails.
    run(
        &mut s1,
        "BEGIN;
         INSERT INTO cc VALUES (4, 30, 40);",
    );
    run(
        &mut s2,
        "DELETE FROM cc WHERE id = 3; DELETE FROM cp WHERE a = 30 AND b = 40;",
    );
    assert_eq!(code(&mut s1, "COMMIT"), "23503");
    assert_eq!(q(&mut s, "SELECT count(*) FROM cc WHERE id = 4"), "0");
}

#[test]
fn review_regressions_mvcc_parent_race_do_cte_triggers_rekey_and_implicit_drops() {
    let st = store();
    let mut s = sess(&st);

    // 1. MVCC race: ParentKeys validation must record effects.parents when a concurrent
    //    replacement parent key exists, so deleting that parent before COMMIT cannot leave orphans.
    run(
        &mut s,
        "CREATE TABLE rp (id INT PRIMARY KEY, code INT UNIQUE NOT NULL);
         CREATE TABLE rc (
             id INT PRIMARY KEY,
             code INT NOT NULL,
             CONSTRAINT rc_code_fk FOREIGN KEY (code) REFERENCES rp(code)
                 DEFERRABLE INITIALLY IMMEDIATE
         );",
    );
    let mut t1 = sess(&st);
    let mut t2 = sess(&st);
    let mut t3 = sess(&st);
    // Use REPEATABLE READ for T1 so T1 doesn't take row-level locks on rp(2, 100) before COMMIT,
    // allowing T3 to commit DELETE FROM rp WHERE id = 2 synchronously on a single thread.
    run(
        &mut t1,
        "BEGIN ISOLATION LEVEL REPEATABLE READ;
         INSERT INTO rp VALUES (1, 100);
         INSERT INTO rc VALUES (10, 100);
         SET CONSTRAINTS rc_code_fk DEFERRED;
         UPDATE rp SET code = 200 WHERE id = 1;",
    );
    run(&mut t2, "INSERT INTO rp VALUES (2, 100);");
    run(&mut t1, "SET CONSTRAINTS rc_code_fk IMMEDIATE;");
    run(&mut t3, "DELETE FROM rp WHERE id = 2;");
    // T1's commit must fail (serialization failure 40001) instead of committing orphan rc(10, 100).
    assert_eq!(code(&mut t1, "COMMIT"), "40001");
    assert_eq!(q(&mut s, "SELECT count(*) FROM rc"), "0");

    // 2. Autocommit DO block and data-modifying CTE run in own_statement transactions and must
    //    honor DEFERRABLE INITIALLY DEFERRED and SET CONSTRAINTS until statement/block end.
    run(
        &mut s,
        "CREATE TABLE ap (id INT PRIMARY KEY);
         CREATE TABLE ac (
             id INT PRIMARY KEY,
             pid INT NOT NULL REFERENCES ap(id) DEFERRABLE INITIALLY DEFERRED
         );",
    );
    run(
        &mut s,
        "DO $$
         BEGIN
             INSERT INTO ac VALUES (1, 10);
             INSERT INTO ap VALUES (10);
         END
         $$;",
    );
    assert_eq!(q(&mut s, "SELECT id, pid FROM ac WHERE id = 1"), "1|10");

    // Unresolved orphan inside autocommit DO fails at block end with 23503 and rolls back.
    assert_eq!(
        code(
            &mut s,
            "DO $$
             BEGIN
                 INSERT INTO ac VALUES (2, 999);
             END
             $$;"
        ),
        "23503"
    );
    assert_eq!(q(&mut s, "SELECT count(*) FROM ac WHERE id = 2"), "0");

    // Autocommit data-modifying CTE inserting child before parent succeeds.
    run(
        &mut s,
        "WITH ins_child AS (INSERT INTO ac VALUES (3, 30) RETURNING id)
         INSERT INTO ap VALUES (30);",
    );
    assert_eq!(q(&mut s, "SELECT id, pid FROM ac WHERE id = 3"), "3|30");

    // 3. Row-trigger flush + SET CONSTRAINTS IMMEDIATE mid-statement must still catch orphan
    //    after PK rekeying.
    run(
        &mut s,
        "CREATE TABLE tp (id INT PRIMARY KEY);
         CREATE TABLE tc (
             id INT PRIMARY KEY,
             pid INT NOT NULL REFERENCES tp(id) DEFERRABLE INITIALLY DEFERRED,
             note TEXT
         );
         CREATE FUNCTION tc_before_upd() RETURNS TRIGGER LANGUAGE plpgsql AS $$
         BEGIN
             IF NEW.id = 2 THEN
                 SET CONSTRAINTS ALL IMMEDIATE;
             END IF;
             RETURN NEW;
         END;
         $$;
         CREATE TRIGGER tc_bu BEFORE UPDATE ON tc FOR EACH ROW EXECUTE FUNCTION tc_before_upd();
         INSERT INTO tp VALUES (1);
         INSERT INTO tc VALUES (2, 1, 'ok');",
    );
    run(
        &mut s,
        "BEGIN;
         INSERT INTO tc VALUES (1, 999, 'orphan');",
    );
    // Row 1 is rekeyed from id=1 to id=10 and flushed before row 2's BEFORE UPDATE trigger runs
    // `SET CONSTRAINTS ALL IMMEDIATE`. The trigger must catch the orphan on row id=10!
    assert_eq!(
        code(
            &mut s,
            "UPDATE tc SET id = CASE WHEN id = 1 THEN 10 ELSE 2 END, note = 'upd'"
        ),
        "23503"
    );
    run(&mut s, "ROLLBACK;");

    // 4. Implicit FK drop via DROP COLUMN clears stale SET CONSTRAINTS override so a re-added
    //    constraint with the same default name is not unexpectedly deferred.
    run(
        &mut s,
        "CREATE TABLE ip (id INT PRIMARY KEY);
         CREATE TABLE ic (
             id INT PRIMARY KEY,
             pid INT REFERENCES ip(id) DEFERRABLE INITIALLY IMMEDIATE
         );
         BEGIN;
         SET CONSTRAINTS ic_pid_fkey DEFERRED;
         ALTER TABLE ic DROP COLUMN pid;
         ALTER TABLE ic ADD COLUMN pid INT REFERENCES ip(id) DEFERRABLE INITIALLY IMMEDIATE;",
    );
    assert_eq!(code(&mut s, "INSERT INTO ic VALUES (1, 999)"), "23503");
    run(&mut s, "ROLLBACK;");
}
