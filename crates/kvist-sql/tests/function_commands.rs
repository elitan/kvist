//! Commands in functions that have no effect here, or that only a session can run.

mod common;

use common::*;

const COMMANDS: [&str; 7] = [
    "GRANT SELECT ON t TO bob",
    "GRANT ALL ON ALL TABLES IN SCHEMA public TO bob",
    "REVOKE ALL ON t FROM bob",
    "COMMENT ON TABLE t IS 'it''s; a table'",
    "COMMENT ON COLUMN t.a IS NULL",
    "ALTER DATABASE main SET search_path = public",
    "DISCARD PLANS",
];

#[test]
fn commands_without_an_effect_run_in_functions() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE t (a INT); CREATE TABLE log (n INT, found BOOL)",
    );
    for (i, command) in COMMANDS.iter().enumerate() {
        let quoted = command.replace('\'', "''");
        // As in PostgreSQL, `FOUND` stays and the row count is 0.
        run(
            &mut s,
            &format!(
                "CREATE FUNCTION f{i}() RETURNS text LANGUAGE plpgsql AS $$
                 DECLARE n int;
                 BEGIN
                     PERFORM 1;
                     {command};
                     GET DIAGNOSTICS n = ROW_COUNT;
                     EXECUTE '{quoted}';
                     RETURN n || ' ' || FOUND;
                 END $$;
                 CREATE FUNCTION s{i}() RETURNS void LANGUAGE sql AS $$ {command}; $$;
                 CREATE PROCEDURE p{i}() LANGUAGE plpgsql AS $$
                 BEGIN {command}; INSERT INTO log VALUES ({i}, true); END $$;"
            ),
        );
        for begin in ["", "BEGIN"] {
            run(&mut s, begin);
            assert_eq!(q(&mut s, &format!("SELECT f{i}()")), "0 true", "{command}");
            run(&mut s, &format!("SELECT s{i}(); CALL p{i}()"));
            if !begin.is_empty() {
                run(&mut s, "COMMIT");
            }
        }
    }
    assert_eq!(
        q(&mut s, "SELECT count(*), count(DISTINCT n) FROM log"),
        "14|7"
    );
}

#[test]
fn commands_without_an_effect_run_in_triggers() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE t (a INT);
         CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             GRANT SELECT ON t TO bob; REVOKE ALL ON t FROM bob; COMMENT ON TABLE t IS 'x';
             NEW.a := NEW.a + 1;
             RETURN NEW;
         END $$;
         CREATE TRIGGER g BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION f();
         INSERT INTO t VALUES (1), (2);",
    );
    assert_eq!(q(&mut s, "SELECT a FROM t ORDER BY a"), "2;3");
    assert_eq!(q(&mut s, "SELECT obj_description('t'::regclass)"), "x");
}

/// The errors are those of PostgreSQL.
#[test]
fn commands_without_an_effect_give_no_rows_and_need_to_write() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE t (a INT);
         CREATE FUNCTION f() RETURNS void LANGUAGE plpgsql AS
             $$ BEGIN GRANT SELECT ON t TO bob; END $$;
         CREATE FUNCTION stable() RETURNS void LANGUAGE plpgsql STABLE AS
             $$ BEGIN GRANT SELECT ON t TO bob; END $$;
         CREATE FUNCTION into_x() RETURNS void LANGUAGE plpgsql AS
             $$ DECLARE x int; BEGIN EXECUTE 'GRANT SELECT ON t TO bob' INTO x; END $$;",
    );
    assert_eq!(code(&mut s, "SELECT stable()"), "0A000");
    assert_eq!(code(&mut s, "SELECT into_x()"), "42601");
    run(&mut s, "BEGIN READ ONLY");
    assert_eq!(code(&mut s, "SELECT f()"), "25006");
    run(&mut s, "ROLLBACK");
}

#[test]
fn transaction_commands_inside_of_others_are_errors() {
    let mut s = sess(&store());
    let commands = [
        "BEGIN",
        "COMMIT",
        "ROLLBACK",
        "SAVEPOINT a",
        "RELEASE SAVEPOINT a",
        "ROLLBACK TO SAVEPOINT a",
    ];
    for (i, command) in commands.iter().enumerate() {
        let explain = format!("EXPLAIN ANALYZE {command}");
        assert_eq!(code(&mut s, &explain), "0A000", "{explain}");
        run(
            &mut s,
            &format!(
                "CREATE FUNCTION f{i}() RETURNS void LANGUAGE plpgsql AS
                     $$ BEGIN EXECUTE '{explain}'; END $$;
                 CREATE FUNCTION s{i}() RETURNS void LANGUAGE sql AS $$ {command}; $$;"
            ),
        );
        assert_eq!(
            code(&mut s, &format!("SELECT f{i}()")),
            "0A000",
            "{explain}"
        );
        // PostgreSQL has `0A000` for all of them.
        let expected = match *command {
            "COMMIT" | "ROLLBACK" => "2D000",
            _ => "0A000",
        };
        assert_eq!(
            code(&mut s, &format!("SELECT s{i}()")),
            expected,
            "{command}"
        );
    }
    run(&mut s, "EXPLAIN ANALYZE GRANT SELECT ON t TO bob");
}
