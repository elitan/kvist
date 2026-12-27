//! Reading the history of one branch: pages, groups and lookups by time.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use kvist_db::history::{BranchHistory, CommitKind, HistoryCommit, HistoryRange};
use kvist_db::{CommitId, Session, StoreConfig};
use kvist_store::{Clock, KvistStore, SimIo, StoreError};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

const MINUTE: u64 = 60_000;
const HOUR: u64 = 60 * MINUTE;
const ALL: HistoryRange = HistoryRange {
    before_commit: None,
    before_ms: None,
    since_ms: None,
};

/// Only moves when a test says so, also back.
struct TestClock(AtomicU64);

impl TestClock {
    fn advance(&self, ms: u64) {
        self.0.fetch_add(ms, Ordering::Relaxed);
    }
}

impl Clock for TestClock {
    fn now_ms(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

fn sim(start_ms: u64) -> (KvistStore, Arc<TestClock>, BranchHistory) {
    let clock = Arc::new(TestClock(AtomicU64::new(start_ms)));
    let (data, wal) = (Arc::new(SimIo::new()), Arc::new(SimIo::new()));
    let store = KvistStore::open_with_io(data, wal, clock.clone(), StoreConfig::default()).unwrap();
    let history = BranchHistory::new(store.clone());
    (store, clock, history)
}

fn put(store: &KvistStore, branch: &str) -> CommitId {
    store.put(branch, b"k".to_vec(), b"v".to_vec()).unwrap()
}

fn sql(store: &KvistStore, branch: &str, sql: &str) -> CommitId {
    Session::new(store.clone(), branch)
        .execute_sql(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    store.branch_head(branch).unwrap()
}

/// Every commit in `range`, read `limit` at a time.
fn pages(
    history: &BranchHistory,
    branch: &str,
    mut range: HistoryRange,
    limit: usize,
) -> Vec<HistoryCommit> {
    let mut all = Vec::new();
    loop {
        let page = history.commits(branch, range, limit).unwrap();
        assert!(page.commits.len() == limit || page.next.is_none());
        all.extend(page.commits);
        match page.next {
            Some(next) => range.before_commit = Some(next),
            None => return all,
        }
    }
}

fn ids(commits: &[HistoryCommit]) -> Vec<u64> {
    commits.iter().map(|c| c.id.0).collect()
}

/// What recovery itself does with a time.
fn recovers_to(store: &KvistStore, branch: &str, ms: u64) -> Option<CommitId> {
    match store.create_branch_at_time("_probe", branch, ms) {
        Ok(commit) => {
            store.delete_branch("_probe").unwrap();
            Some(commit)
        }
        Err(StoreError::BeforeHistory { .. } | StoreError::HistoryPruned { .. }) => None,
        Err(e) => panic!("{e}"),
    }
}

/// The server used to send the newest 80 commits of all branches together.
#[test]
fn a_busy_branch_hides_nothing_of_a_quiet_one() {
    let (store, clock, history) = sim(HOUR);
    clock.advance(1);
    let first = put(&store, "main");
    store.create_branch("quiet", "main").unwrap();
    store.create_branch("busy", "main").unwrap();
    clock.advance(1);
    let own = put(&store, "quiet");
    let busy: Vec<u64> = (0..600)
        .map(|_| {
            clock.advance(6);
            put(&store, "busy").0
        })
        .collect();
    clock.advance(1);

    let quiet = pages(&history, "quiet", ALL, 50);
    assert_eq!(ids(&quiet), [own.0, first.0, 1]);

    // Every commit once, whatever the size of a page.
    let expected: Vec<u64> = (busy.iter().rev().copied()).chain([first.0, 1]).collect();
    for limit in [1, 7, 200, 602, 5_000] {
        assert_eq!(ids(&pages(&history, "busy", ALL, limit)), expected);
    }

    let none = history.commits("busy", ALL, 0).unwrap();
    assert_eq!((none.commits.len(), none.next), (0, None));

    let since = history.head("busy", Some(CommitId(busy[589]))).unwrap();
    assert_eq!((since.commit.0, since.newer), (busy[599], 10));
    let same = history.head("quiet", Some(own)).unwrap();
    assert_eq!((same.commit, same.newer), (own, 0));
    assert!(history.head("missing", None).is_err());
}

#[test]
fn a_page_can_start_and_end_at_a_time() {
    let (store, clock, history) = sim(1_000);
    for _ in 0..9 {
        clock.advance(1_000);
        put(&store, "main");
    }
    // Commit `n` was made at `n * 1000`.
    let page = |before_ms: Option<u64>, since_ms: Option<u64>, before: Option<u64>| {
        let range = HistoryRange {
            before_commit: before.map(CommitId),
            before_ms,
            since_ms,
        };
        let all = pages(&history, "main", range, 2);
        assert_eq!(all, pages(&history, "main", range, 100));
        ids(&all)
    };
    assert_eq!(page(Some(5_000), None, None), [4, 3, 2, 1]);
    assert_eq!(page(Some(5_001), Some(3_000), None), [5, 4, 3]);
    assert_eq!(page(None, Some(9_001), None), [10]);
    assert_eq!(page(Some(8_000), None, Some(4)), [3, 2, 1]);
    assert_eq!(page(Some(3_000), None, Some(8)), [2, 1]);
    assert_eq!(page(Some(3_000), Some(3_000), None), [0; 0]);
    assert_eq!(page(Some(1_000), None, None), [0; 0]);
    assert_eq!(page(None, Some(20_000), None), [0; 0]);
}

#[test]
fn the_nearest_saved_point_is_the_one_recovery_uses() {
    let (store, clock, history) = sim(1_000);
    clock.advance(1_000);
    put(&store, "main");
    clock.advance(5_000);
    put(&store, "main");
    let twin = put(&store, "main");
    let at = |ms| {
        let found = history.commit_at("main", ms).unwrap();
        assert_eq!(
            found.as_ref().map(|c| c.id),
            recovers_to(&store, "main", ms),
            "at {ms}"
        );
        found.map(|c| (c.id.0, c.timestamp_ms))
    };
    assert_eq!(at(999), None);
    assert_eq!(at(1_000), Some((1, 1_000)));
    assert_eq!(at(1_999), Some((1, 1_000)));
    assert_eq!(at(6_999), Some((2, 2_000)));
    // Two commits in one millisecond: the last one counts.
    assert_eq!(at(7_000), Some((twin.0, 7_000)));
    assert_eq!(at(u64::MAX), Some((twin.0, 7_000)));

    assert_eq!(history.earliest_ms("main", 0).unwrap(), Some(1_000));
    assert_eq!(history.earliest_ms("main", 3_000).unwrap(), Some(3_000));
}

#[test]
fn groups_count_a_burst_and_name_what_matters_in_it() {
    let (store, clock, history) = sim(10 * HOUR);
    clock.advance(5_000);
    let table = sql(&store, "main", "CREATE TABLE t (id INT PRIMARY KEY, n INT)");
    // 10:01, with a migration in a transaction in the middle of a burst.
    clock.advance(MINUTE);
    let mut burst = Vec::new();
    let mut migration = table;
    for id in 0..300 {
        clock.advance(10);
        burst.push(sql(
            &store,
            "main",
            &format!("INSERT INTO t VALUES ({id}, 1)"),
        ));
        if id == 123 {
            let text = "BEGIN; INSERT INTO t VALUES (-1, 1); CREATE INDEX n ON t (n);
                        ALTER TABLE t ADD COLUMN c TEXT; COMMIT";
            migration = sql(&store, "main", text);
            burst.push(migration);
        }
    }
    let snapshot = burst[200];
    // Nothing for more than an hour, then one write and a restore at 11:31.
    clock.advance(90 * MINUTE);
    let late = sql(&store, "main", "DELETE FROM t");
    clock.advance(1_000);
    let restored = store.restore_branch_at_time("main", None, "main", 11 * HOUR);
    let restored = restored.unwrap();
    store.create_branch("other", "main").unwrap();
    let elsewhere = put(&store, "other");

    let marked = BTreeSet::from([snapshot, elsewhere]);
    let groups = |range, bucket, limit| {
        let found = history.groups("main", range, bucket, limit, &marked);
        found.unwrap()
    };
    let all = groups(ALL, MINUTE, 50);
    assert_eq!(all.next, None);
    let summary: Vec<_> = (all.groups.iter())
        .map(|g| {
            let named: Vec<_> = g.highlights.iter().map(|c| (c.id, c.kind)).collect();
            (
                (g.start_ms - 10 * HOUR) / MINUTE,
                g.commits,
                g.newest.id,
                named,
            )
        })
        .collect();
    let expected = [
        (91, 2, restored, vec![(restored, CommitKind::Restore)]),
        (
            1,
            301,
            burst[300],
            vec![
                (snapshot, CommitKind::Write),
                (migration, CommitKind::Schema),
            ],
        ),
        (0, 2, table, vec![(table, CommitKind::Schema)]),
    ];
    assert_eq!(summary, expected);

    // The commits of a group are the range from its start to its newest commit.
    for group in &all.groups {
        let range = HistoryRange {
            before_commit: Some(CommitId(group.newest.id.0 + 1)),
            before_ms: None,
            since_ms: Some(group.start_ms),
        };
        let commits = pages(&history, "main", range, 64);
        assert_eq!(commits.len(), group.commits);
        assert_eq!(commits.last().unwrap().id, group.oldest);
    }

    // The same in pages of one group.
    let mut paged = Vec::new();
    let mut range = ALL;
    loop {
        let page = groups(range, MINUTE, 1);
        paged.extend(page.groups);
        range.before_commit = page.next;
        if page.next.is_none() {
            break;
        }
    }
    assert_eq!(paged, all.groups);

    let by_hour = groups(ALL, HOUR, 50);
    let counts: Vec<_> = by_hour.groups.iter().map(|g| g.commits).collect();
    assert_eq!(counts, [2, 303]);

    // A range that ends inside a group only has a part of it.
    let from = HistoryRange {
        since_ms: Some(all.groups[1].newest.timestamp_ms),
        before_commit: Some(late),
        ..ALL
    };
    let part = groups(from, MINUTE, 50);
    assert_eq!(part.groups.len(), 1);
    assert_eq!(part.groups[0].commits, 1);
}

#[test]
fn only_marked_commits_of_the_branch_are_listed() {
    let (store, clock, history) = sim(1_000);
    let mut mine = Vec::new();
    for _ in 0..30 {
        clock.advance(10);
        mine.push(put(&store, "main"));
    }
    store.create_branch("other", "main").unwrap();
    let other = put(&store, "other");
    let marked = BTreeSet::from([mine[3], mine[10], mine[29], other]);
    let list = |range, limit| {
        let page = history.commits_among("main", range, limit, &marked);
        let page = page.unwrap();
        (ids(&page.commits), page.next)
    };
    assert_eq!(
        list(ALL, 9),
        (vec![mine[29].0, mine[10].0, mine[3].0], None)
    );
    assert_eq!(list(ALL, 2), (vec![mine[29].0, mine[10].0], Some(mine[10])));
    let older = HistoryRange {
        before_commit: Some(mine[10]),
        ..ALL
    };
    assert_eq!(list(older, 2), (vec![mine[3].0], None));
}

/// Whatever happens to a branch, the history has the same answers as the store, which walks the
/// commits one by one.
#[test]
fn the_history_agrees_with_the_store() {
    compare_with_the_store(true);
}

#[test]
fn the_history_agrees_with_the_store_if_the_clock_is_set_back() {
    compare_with_the_store(false);
}

fn compare_with_the_store(is_steady: bool) {
    for seed in 0..5 {
        let mut rng = StdRng::seed_from_u64(seed);
        let mut now = 1_000_000u64;
        let (store, clock, history) = sim(now);
        let mut names = vec!["main".to_string()];
        store.set_history_retention(Some(Duration::from_millis(400)));
        for step in 0..250 {
            // Often not at all, so that commits share a millisecond.
            now += rng.random_range(0..12u64).saturating_sub(4);
            if !is_steady && rng.random_range(0..40) == 0 {
                now -= rng.random_range(0..60);
            }
            clock.0.store(now, Ordering::Relaxed);
            let branch = names[rng.random_range(0..names.len())].clone();
            let from = names[rng.random_range(0..names.len())].clone();
            let past = now.saturating_sub(rng.random_range(0..500));
            match rng.random_range(0..100) {
                0..70 => drop(put(&store, &branch)),
                70..76 if names.len() < 5 => {
                    let name = format!("b{step}");
                    store.create_branch(&name, &from).unwrap();
                    names.push(name);
                }
                76..82 => {
                    let _ = store.restore_branch_at_time(&branch, None, &from, past);
                }
                82..86 => store.reset_branch_to_branch(&branch, &from).unwrap(),
                86..88 if branch != "main" => {
                    // Another branch takes the name.
                    store.delete_branch(&branch).unwrap();
                    store.create_branch(&branch, "main").unwrap();
                }
                88..92 => drop(store.vacuum().unwrap()),
                _ => {}
            }

            let what = format!("seed {seed}, step {step}, {branch}");
            let earliest = history.earliest_ms(&branch, 0).unwrap().unwrap();
            for ms in [
                past,
                now,
                earliest,
                earliest - 1,
                rng.random_range(earliest..=now.max(earliest)),
            ] {
                let found = history.commit_at(&branch, ms).unwrap().map(|c| c.id);
                let expected = recovers_to(&store, &branch, ms);
                assert_eq!(found, expected, "{what} at {ms}");
                assert_eq!(found.is_some(), ms >= earliest, "{what} at {ms}");
            }
            let all = pages(&history, &branch, ALL, 1 + step % 9);
            assert_eq!(all[0].id, store.branch_head(&branch).unwrap(), "{what}");
            assert!(all.is_sorted_by(|a, b| a.id > b.id), "{what}");
            for commit in &all {
                let is_there = store.branch_contains_commit(&branch, commit.id).unwrap();
                assert!(is_there, "{what}: {commit:?}");
            }
            if is_steady {
                let fresh = BranchHistory::new(store.clone());
                assert_eq!(all, pages(&fresh, &branch, ALL, 1_000), "{what}");
            }
            let groups = history.groups(&branch, ALL, 20, 1_000, &BTreeSet::new());
            let groups = groups.unwrap().groups;
            let total: usize = groups.iter().map(|g| g.commits).sum();
            assert_eq!(total, all.len(), "{what}");
            assert!(
                groups.is_sorted_by(|a, b| a.start_ms > b.start_ms),
                "{what}"
            );
        }
    }
}

/// Readers of a long history take turns, and all of them get the whole answer.
#[test]
fn a_long_history_can_be_read_by_many_at_once() {
    const COMMITS: usize = 25_000;
    let (store, clock, history) = sim(HOUR);
    for _ in 1..COMMITS {
        clock.advance(6);
        put(&store, "main");
    }
    std::thread::scope(|scope| {
        for _ in 0..3 {
            scope.spawn(|| assert_eq!(history.earliest_ms("main", 0).unwrap(), Some(HOUR)));
            scope.spawn(|| {
                let first = CommitId(1);
                let head = history.head("main", Some(first)).unwrap();
                assert_eq!(head.newer, COMMITS - 1);
            });
            scope.spawn(|| {
                let groups = history.groups("main", ALL, MINUTE, 50, &BTreeSet::new());
                let groups = groups.unwrap().groups;
                assert_eq!(groups.iter().map(|g| g.commits).sum::<usize>(), COMMITS);
            });
        }
    });
    history.forget_unused();
    assert_eq!(history.earliest_ms("main", 0).unwrap(), Some(HOUR));
}

/// Readers while commits, restores, resets, migrations and vacuums change the history under them.
#[test]
fn a_history_can_be_read_while_it_changes() {
    let dir = tempfile::tempdir().unwrap();
    let store = KvistStore::open(dir.path(), StoreConfig::default()).unwrap();
    store.set_history_retention(Some(Duration::from_millis(50)));
    store.create_branch("other", "main").unwrap();
    let history = BranchHistory::new(store.clone());
    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            for n in 0..600 {
                put(&store, "main");
                put(&store, "other");
                let now = chrono::Utc::now().timestamp_millis() as u64;
                if n % 7 == 6 {
                    sql(&store, "main", &format!("CREATE TABLE t{n} (id INT)"));
                }
                if n % 30 == 29 {
                    store.reset_branch_to_branch("other", "main").unwrap();
                }
                if n % 40 == 39 {
                    let _ = store.restore_branch_at_time("main", None, "main", now - 5);
                }
                if n % 60 == 59 {
                    store.vacuum().unwrap();
                }
            }
            done.store(true, Ordering::Relaxed);
        });
        for _ in 0..2 {
            scope.spawn(|| {
                let mut newest = CommitId(0);
                while !done.load(Ordering::Relaxed) {
                    let other = pages(&history, "other", ALL, 50);
                    assert!(other.is_sorted_by(|a, b| a.id > b.id));
                    let page = history.commits("main", ALL, 100).unwrap();
                    assert!(page.commits.is_sorted_by(|a, b| a.id > b.id));
                    assert!(page.commits[0].id >= newest);
                    newest = page.commits[0].id;
                    let found = history.commit_at("main", u64::MAX).unwrap().unwrap();
                    assert!(found.id >= newest);
                }
            });
        }
    });
}
