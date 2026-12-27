//! `UPDATE .. WHERE id = (SELECT .. FOR UPDATE SKIP LOCKED)`: the subquery runs before the plan is
//! made. A second run would lock other rows.

mod common;

use common::{code, parallel, q, run, sess, store};
use kvist_store::KvistStore;

const FORMS: [&str; 4] = [
    "id = (SELECT id FROM jobs WHERE status = 'pending' ORDER BY id LIMIT 1
           FOR UPDATE SKIP LOCKED)",
    "id IN (SELECT id FROM jobs WHERE status = 'pending' ORDER BY id LIMIT 1
            FOR UPDATE SKIP LOCKED)",
    "id = ANY (SELECT id FROM jobs WHERE status = 'pending' ORDER BY id LIMIT 1
               FOR UPDATE SKIP LOCKED)",
    "status = 'pending' AND id = (SELECT id FROM jobs WHERE status = 'pending' ORDER BY id LIMIT 1
                                  FOR NO KEY UPDATE SKIP LOCKED)",
];

fn jobs(n: usize) -> KvistStore {
    let st = store();
    run(
        &mut sess(&st),
        &format!(
            "CREATE TABLE jobs (id INT PRIMARY KEY, status TEXT, runs INT DEFAULT 0);
             INSERT INTO jobs SELECT g, 'pending' FROM generate_series(1, {n}) g;
             CREATE INDEX ON jobs (status);
             CREATE TABLE empty (id INT PRIMARY KEY)"
        ),
    );
    st
}

fn free(st: &KvistStore) -> usize {
    let mut s = sess(st);
    let sql = "SELECT id FROM jobs WHERE status = 'pending' FOR UPDATE SKIP LOCKED";
    s.execute_sql(sql).unwrap()[0].rows.len()
}

/// There are always more free jobs than workers.
#[test]
fn each_of_50_workers_gets_a_job_each_time() {
    for form in [0, 1, 3] {
        let st = jobs(400);
        let sql = format!(
            "UPDATE jobs SET status = 'taken', runs = runs + 1 WHERE {} RETURNING id",
            FORMS[form]
        );
        parallel(&st, 50, |t, s| {
            for i in 0..6 {
                if (t + i) % 3 > 0 {
                    assert!(!q(s, &sql).is_empty(), "{sql}");
                    continue;
                }
                run(s, "BEGIN");
                assert!(!q(s, &sql).is_empty(), "{sql}");
                run(s, "COMMIT");
            }
        });
        let mut s = sess(&st);
        let taken = "SELECT count(*), sum(runs), max(runs) FROM jobs WHERE status = 'taken'";
        assert_eq!(q(&mut s, taken), "300|300|1", "{sql}");
    }
}

#[test]
fn one_job_is_locked() {
    // With more jobs, the plan by `status` is not taken.
    for (form, n) in FORMS.iter().flat_map(|f| [(f, 10), (f, 40)]) {
        for sql in [
            format!("UPDATE jobs SET status = 'taken' WHERE {form} RETURNING id"),
            format!("DELETE FROM jobs WHERE {form} RETURNING id"),
        ] {
            let st = jobs(n);
            let (mut a, mut b) = (sess(&st), sess(&st));
            run(&mut a, "BEGIN");
            assert_eq!(q(&mut a, &sql), "1", "{sql}");
            assert_eq!(free(&st), n - 1, "{sql}");
            run(&mut b, "BEGIN");
            assert_eq!(q(&mut b, &sql), "2", "{sql}");
            run(&mut a, "ROLLBACK");
            run(&mut b, "COMMIT");
            assert_eq!(q(&mut a, &sql), "1", "{sql}");
            assert_eq!(q(&mut a, &sql), "3", "{sql}");
            run(&mut a, "UPDATE jobs SET status = 'done'");
            assert_eq!(q(&mut a, &sql), "", "{sql}");
        }
    }
}

#[test]
fn nothing_is_locked_if_there_is_no_row_for_it() {
    let st = jobs(10);
    let mut s = sess(&st);
    for form in FORMS {
        let of_empty = form.replacen("status = 'pending' AND ", "", 1);
        for sql in [
            format!("UPDATE empty SET id = 1 WHERE {of_empty}"),
            format!("DELETE FROM empty WHERE {of_empty}"),
            format!("DELETE FROM jobs WHERE 1 = 0 AND {form}"),
            format!("UPDATE jobs SET runs = 5 WHERE id = 9999 AND {form}"),
        ] {
            run(&mut s, "BEGIN");
            run(&mut s, &sql);
            assert_eq!(free(&st), 10, "{sql}");
            run(&mut s, "ROLLBACK");
        }
    }
}

#[test]
fn several_jobs() {
    let st = jobs(10);
    let mut s = sess(&st);
    let some = "(SELECT id FROM jobs WHERE status = 'pending' ORDER BY id LIMIT 3
                 FOR UPDATE SKIP LOCKED)";
    assert_eq!(
        code(
            &mut s,
            &format!("UPDATE jobs SET runs = 1 WHERE id = {some}")
        ),
        "21000"
    );
    for sql in [
        format!("UPDATE jobs SET status = 'taken' WHERE id IN {some}"),
        format!("DELETE FROM jobs WHERE id = ANY {some}"),
    ] {
        let done = s.execute_sql(&sql).unwrap();
        assert_eq!(done[0].rows_affected, 3, "{sql}");
    }
    assert_eq!(free(&st), 4);
}

/// The second worker waits for the job of the first one, which commits then. PostgreSQL 18 gives the
/// same rows.
#[test]
fn a_job_that_changed_while_waiting_is_checked_again() {
    for (change, job, not_free) in [
        // The next job, and no other one.
        ("UPDATE jobs SET status = 'taken' WHERE id = 1", "2|1", 2),
        ("DELETE FROM jobs WHERE id = 1", "2|1", 2),
        // Still pending, with the new number of runs.
        ("UPDATE jobs SET runs = runs + 1 WHERE id = 1", "1|2", 1),
    ] {
        for (form, n) in FORMS.iter().flat_map(|f| [(f, 10), (f, 40)]) {
            let form = form.replace("SKIP LOCKED", "");
            for sql in [
                format!("UPDATE jobs SET runs = runs + 1 WHERE {form} RETURNING id, runs"),
                format!("DELETE FROM jobs WHERE {form} RETURNING id, runs + 1"),
            ] {
                let st = jobs(n);
                let (mut a, mut b) = (sess(&st), sess(&st));
                run(&mut a, "BEGIN");
                run(&mut a, change);
                run(&mut b, "BEGIN");
                std::thread::scope(|sc| {
                    let second = sc.spawn(|| q(&mut b, &sql));
                    std::thread::sleep(std::time::Duration::from_millis(100));
                    assert!(!second.is_finished(), "{change}; {sql} does not wait");
                    run(&mut a, "COMMIT");
                    assert_eq!(second.join().unwrap(), job, "{change}; {sql}");
                });
                assert_eq!(free(&st), n - not_free, "{change}; {sql}");
                run(&mut b, "COMMIT");
                let twice = "SELECT count(*) FROM jobs WHERE runs > 0 AND id > 2";
                assert_eq!(q(&mut a, twice), "0", "{change}; {sql}");
            }
        }
    }
}
