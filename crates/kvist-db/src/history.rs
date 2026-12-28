//! The history of one branch, by time: pages of commits, groups of them, and the commit that a
//! point in time leads to.
//!
//! The store links each commit to the one before it, so finding a time there means walking from
//! the head. A [`BranchHistory`] remembers the walk: every commit is visited once, only as far back
//! as somebody asked, and lookups after that are binary searches. The store's lock is only held
//! for one commit at a time, so a long walk does not hold up writers. Restores are the exception:
//! the store itself looks up what was there before, which takes it a walk from the head.
//!
//! What counts as history is what time travel sees ([`KvistStore::read_branch_as_of`]): it goes on
//! before a restore with what the restore undid, and it ignores the second parent of old merges.

use std::cell::Cell;
use std::collections::{BTreeSet, HashMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use kvist_core::{KvistError, Result};
use kvist_sql::{SqlError, schema_differs};
use kvist_store::{BranchInfo, CommitId, CommitNode, KvistStore, StoreError};
use parking_lot::{Mutex, MutexGuard};

use crate::manager::store_err;

/// How long the walk of a branch that nobody looks at is remembered.
const FORGET_AFTER: Duration = Duration::from_secs(10 * 60);
/// How often to try again when the history is pruned or reset in the middle of a walk.
const ATTEMPTS: usize = 8;
/// After walking this many commits, others who want to read the same branch get a turn.
const TURN: usize = 10_000;
/// After walking this many commits, a page of groups ends early instead of keeping its reader
/// waiting. The next page goes on from there.
const MAX_WALK: usize = 1_000_000;
/// Schema changes, restores and marked commits that are named per group, of each kind.
const MAX_HIGHLIGHTS: usize = 5;

/// A part of a branch's history. Everything given has to match.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HistoryRange {
    /// Only commits older than this one, which does not have to be on the branch.
    pub before_commit: Option<CommitId>,
    /// Only commits before this time, in milliseconds since the Unix epoch.
    pub before_ms: Option<u64>,
    /// Only commits at or after this time.
    pub since_ms: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitKind {
    Write,
    /// It changed the definition of a table, view, type, function or the like.
    Schema,
    /// It gave the branch the content of an earlier commit or a backup again.
    Restore,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoryCommit {
    pub id: CommitId,
    pub parent: Option<CommitId>,
    pub timestamp_ms: u64,
    pub message: String,
    pub kind: CommitKind,
}

/// Newest first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoryPage {
    pub commits: Vec<HistoryCommit>,
    /// Give this as [`HistoryRange::before_commit`] for the next page. `None` on the last one.
    pub next: Option<CommitId>,
}

/// The commits of a branch in one stretch of time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoryGroup {
    /// When the group starts: a whole minute, hour or whatever was asked for.
    pub start_ms: u64,
    pub commits: usize,
    pub newest: HistoryCommit,
    pub oldest: CommitId,
    /// Schema changes, restores and marked commits, newest first. A few of each at most. A change
    /// that was undone in the same group is not among them.
    pub highlights: Vec<HistoryCommit>,
}

/// Newest first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoryGroups {
    pub groups: Vec<HistoryGroup>,
    pub next: Option<CommitId>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HistoryHead {
    pub commit: CommitId,
    pub timestamp_ms: u64,
    /// Commits that are newer than the one that was asked about.
    pub newer: usize,
}

/// Why a walk ended early. What is known by then stays good.
enum Stop {
    /// It is the turn of others.
    Paused,
    /// The branch changed in a way that the walk has to know about.
    Moved,
    Store(StoreError),
}

impl From<StoreError> for Stop {
    fn from(e: StoreError) -> Self {
        Self::Store(e)
    }
}

type Walked<T> = std::result::Result<T, Stop>;

#[derive(Debug, Clone, Copy)]
struct Point {
    id: CommitId,
    /// The time from which the branch had this commit, or a newer one. This is the time of the
    /// commit, unless the clock was set back after it.
    ms: u64,
}

/// What is known about the history of one branch. Oldest first: ids grow, and times never shrink.
#[derive(Default)]
struct Timeline {
    points: VecDeque<Point>,
    restores: BTreeSet<CommitId>,
    /// The next older commit, or `None` if there is none.
    next: Option<CommitNode>,
    floor_ms: u64,
    prune_epoch: u64,
}

/// One look at a branch.
struct Walk<'a> {
    store: &'a KvistStore,
    branch: BranchInfo,
    /// Changes with every reset and restore of the branch, and with changes to its schema.
    version: u64,
    floor_ms: u64,
    prune_epoch: u64,
    /// Commits that were walked to answer one question, in this look and the ones before.
    walked: &'a Cell<usize>,
    /// How far `walked` may go in this look.
    turn: usize,
}

/// Time travel cannot go back further than this: older commits may have been pruned. It moves
/// whenever history is pruned.
fn floor_ms(store: &KvistStore) -> u64 {
    // The store checks the time before it looks for the branch, so this does no work. No branch
    // has an empty name.
    match store.read_branch_as_of("", 0) {
        Err(StoreError::HistoryPruned { floor_ms, .. }) => floor_ms,
        _ => 0,
    }
}

fn is_restore(node: &CommitNode) -> bool {
    node.message.starts_with("restore ") || node.message.starts_with("reset ")
}

impl<'a> Walk<'a> {
    fn new(store: &'a KvistStore, name: &str, walked: &'a Cell<usize>) -> Option<Self> {
        // The version first: with one that is newer than the head, a reset would go unnoticed.
        let version = store.branch_info(name)?.catalog.get();
        Some(Self {
            store,
            branch: store.branch_info(name)?,
            version,
            floor_ms: floor_ms(store),
            prune_epoch: store.history_prune_epoch(),
            walked,
            turn: walked.get() + TURN,
        })
    }

    /// What the branch had before `node`, which is there from `ms` on.
    ///
    /// The store does not tell what a restore undid, only what the branch had at a time. So this
    /// leaves out what the restore undid that is not older than `ms`: commits of the same
    /// millisecond, or from before the clock was set back. No point in time leads to those.
    fn before(&self, node: &CommitNode, ms: u64) -> Walked<Option<CommitNode>> {
        if !is_restore(node) || ms <= self.floor_ms {
            let parent = node.parent.map(|p| self.store.commit_node(p));
            return Ok(parent.transpose()?);
        }
        let id = (self.store.read_branch_as_of(&self.branch.name, ms - 1)?).commit_id();
        // The answer is about the branch as it is now, which may not have `node` any more.
        let is_same = self.branch.catalog.get() == self.version
            && self.store.branch_id(&self.branch.name) == Some(self.branch.id);
        let found = self.store.commit_node(id)?;
        // Without a commit from back then, the store gives the oldest one.
        let is_older = found.timestamp_ms < ms;
        if !is_same || (is_older && id >= node.id) {
            return Err(Stop::Moved);
        }
        Ok(is_older.then_some(found))
    }

    fn describe(&self, id: CommitId) -> Walked<HistoryCommit> {
        let node = self.store.commit_node(id)?;
        let kind = if is_restore(&node) {
            CommitKind::Restore
        } else if match node.parent {
            Some(parent) => self.schema_differs(parent, id)?,
            None => false,
        } {
            CommitKind::Schema
        } else {
            CommitKind::Write
        };
        Ok(HistoryCommit {
            id,
            parent: node.parent,
            timestamp_ms: node.timestamp_ms,
            message: node.message,
            kind,
        })
    }

    fn schema_differs(&self, a: CommitId, b: CommitId) -> Walked<bool> {
        schema_differs(self.store, a, b).map_err(|e| match e {
            SqlError::Store(e) => Stop::Store(e),
            e => Stop::Store(StoreError::Serialization(e.to_string())),
        })
    }
}

impl Timeline {
    /// Take in what happened on the branch since the last time.
    fn sync(&mut self, walk: &Walk<'_>) -> Walked<()> {
        if self.prune_epoch != walk.prune_epoch {
            *self = Self {
                floor_ms: walk.floor_ms,
                prune_epoch: walk.prune_epoch,
                next: Some(walk.store.commit_node(walk.branch.head)?),
                ..Self::default()
            };
            return Ok(());
        }
        if self.floor_ms != walk.floor_ms {
            self.prune(walk)?;
        }
        let known = self.points.back().map(|p| p.id);
        let mut fresh = Self {
            floor_ms: walk.floor_ms,
            prune_epoch: walk.prune_epoch,
            next: Some(walk.store.commit_node(walk.branch.head)?),
            ..Self::default()
        };
        let Some(known) = known.filter(|id| *id <= walk.branch.head) else {
            *self = fresh;
            return Ok(());
        };
        while fresh.next.as_ref().is_some_and(|node| node.id > known) {
            fresh.extend(walk)?;
        }
        if fresh.next.as_ref().is_none_or(|node| node.id != known) {
            // The branch was reset, so what is known is not its history any more.
            *self = fresh;
            return Ok(());
        }
        let start = fresh.points.front().map_or(u64::MAX, |p| p.ms);
        for point in self.points.iter_mut().rev().take_while(|p| p.ms > start) {
            point.ms = start;
        }
        self.points.append(&mut fresh.points);
        self.restores.append(&mut fresh.restores);
        Ok(())
    }

    /// History was pruned. Everything after the commit that the branch had at the new floor is
    /// still there, and what comes before that one may have changed.
    fn prune(&mut self, walk: &Walk<'_>) -> Walked<()> {
        let newer = self.points.partition_point(|p| p.ms <= walk.floor_ms);
        self.points.drain(..newer.saturating_sub(1));
        let Some(first) = self.points.front().copied() else {
            *self = Self::default();
            return Ok(());
        };
        let node = match walk.store.commit_node(first.id) {
            Ok(node) => node,
            // The branch was reset as well, and nothing else needs what it had.
            Err(StoreError::CommitNotFound(_)) => {
                *self = Self::default();
                return Ok(());
            }
            Err(e) => return Err(e.into()),
        };
        self.next = walk.before(&node, first.ms)?;
        self.restores = self.restores.split_off(&first.id);
        self.floor_ms = walk.floor_ms;
        Ok(())
    }

    /// Walk to the next older commit. False if there is none.
    fn extend(&mut self, walk: &Walk<'_>) -> Walked<bool> {
        let Some(node) = &self.next else {
            return Ok(false);
        };
        let after = self.points.front().map_or(u64::MAX, |p| p.ms);
        let ms = node.timestamp_ms.min(after);
        let next = walk.before(node, ms)?;
        if is_restore(node) {
            self.restores.insert(node.id);
        }
        self.points.push_front(Point { id: node.id, ms });
        self.next = next;
        Ok(true)
    }

    /// Walk until `enough`, or to the oldest commit.
    fn load(&mut self, walk: &Walk<'_>, enough: impl Fn(&Self) -> bool) -> Walked<()> {
        while !enough(self) {
            if walk.walked.get() == walk.turn {
                return Err(Stop::Paused);
            }
            if !self.extend(walk)? {
                break;
            }
            walk.walked.set(walk.walked.get() + 1);
        }
        Ok(())
    }

    fn starts_before(&self, ms: u64) -> bool {
        self.points.front().is_some_and(|p| p.ms < ms)
    }

    /// Positions of the known commits in `range`.
    fn find(&self, range: &HistoryRange) -> std::ops::Range<usize> {
        let end = self.points.partition_point(|p| {
            range.before_commit.is_none_or(|id| p.id < id)
                && range.before_ms.is_none_or(|ms| p.ms < ms)
        });
        let since = range.since_ms.unwrap_or(0);
        self.points.partition_point(|p| p.ms < since).min(end)..end
    }

    /// Walk until the newest `count` commits of `range` are known, if it has that many.
    fn load_range(&mut self, walk: &Walk<'_>, range: &HistoryRange, count: usize) -> Walked<()> {
        self.load(walk, |t| {
            t.starts_before(range.since_ms.unwrap_or(0)) || t.find(range).end >= count
        })
    }

    /// The newest known commit that the branch had at `ms`.
    fn at(&self, ms: u64) -> Option<CommitId> {
        let end = self.points.partition_point(|p| p.ms <= ms);
        Some(self.points[end.checked_sub(1)?].id)
    }

    fn position(&self, id: CommitId) -> Option<usize> {
        self.points.binary_search_by_key(&id, |p| p.id).ok()
    }

    /// Find the newest commits between two positions that changed the schema, newest first. Halves
    /// the stretch as long as the schema at its two ends differs.
    fn schema_changes(
        &self,
        walk: &Walk<'_>,
        (before, last): (usize, usize),
        found: &mut Vec<CommitId>,
    ) -> Walked<()> {
        if before == last || found.len() >= MAX_HIGHLIGHTS {
            return Ok(());
        }
        let (from, to) = (self.points[before].id, self.points[last].id);
        if !walk.schema_differs(from, to)? {
            return Ok(());
        }
        if last - before == 1 {
            found.push(to);
            return Ok(());
        }
        let middle = before + (last - before) / 2;
        self.schema_changes(walk, (middle, last), found)?;
        self.schema_changes(walk, (before, middle), found)
    }

    /// Describe the commits at `span`, which are `commits` that must not be empty.
    fn group(
        &self,
        walk: &Walk<'_>,
        start_ms: u64,
        span: std::ops::Range<usize>,
        marked: &BTreeSet<CommitId>,
    ) -> Walked<HistoryGroup> {
        let last = span.end - 1;
        let (oldest, newest) = (self.points[span.start].id, self.points[last].id);
        let mut found = Vec::new();
        self.schema_changes(walk, (span.start.saturating_sub(1), last), &mut found)?;
        found.extend((self.restores.range(oldest..=newest).rev()).take(MAX_HIGHLIGHTS));
        let marked = marked.range(oldest..=newest).rev();
        let marked = marked.filter(|id| self.position(**id).is_some());
        found.extend(marked.take(MAX_HIGHLIGHTS));
        found.sort_unstable_by(|a, b| b.cmp(a));
        found.dedup();
        Ok(HistoryGroup {
            start_ms,
            commits: span.len(),
            newest: walk.describe(newest)?,
            oldest,
            highlights: (found.into_iter())
                .map(|id| walk.describe(id))
                .collect::<Walked<_>>()?,
        })
    }
}

struct Slot {
    timeline: Arc<Mutex<Timeline>>,
    used: Instant,
}

/// The histories of the branches of one store. See the [module](self).
pub struct BranchHistory {
    store: KvistStore,
    /// By branch id, which is never reused.
    branches: Mutex<HashMap<u64, Slot>>,
}

impl BranchHistory {
    pub fn new(store: KvistStore) -> Self {
        Self {
            store,
            branches: Mutex::default(),
        }
    }

    /// The commit of every snapshot in the store, by the name of the snapshot.
    pub fn snapshots(&self) -> HashMap<String, CommitId> {
        let snapshots = self.store.list_snapshots().into_iter();
        snapshots.map(|s| (s.name, s.commit)).collect()
    }

    fn timeline(&self, branch_id: u64) -> Arc<Mutex<Timeline>> {
        let now = Instant::now();
        let mut branches = self.branches.lock();
        let slot = branches.entry(branch_id).or_insert_with(|| Slot {
            timeline: Arc::default(),
            used: now,
        });
        slot.used = now;
        Arc::clone(&slot.timeline)
    }

    /// Free the memory for branches that nobody looked at for a while. Call this now and then.
    pub fn forget_unused(&self) {
        let now = Instant::now();
        (self.branches.lock()).retain(|_, slot| now - slot.used < FORGET_AFTER);
    }

    /// Run `read` on the up-to-date timeline of a branch. It runs again after a pause, which costs
    /// little, as what was walked until then is known.
    fn read<T>(
        &self,
        branch: &str,
        read: impl Fn(&mut Timeline, &Walk<'_>) -> Walked<T>,
    ) -> Result<T> {
        let missing = || store_err(StoreError::BranchNotFound(branch.to_string()));
        let walked = Cell::new(0);
        let mut failures = 0;
        while failures < ATTEMPTS {
            let id = self.store.branch_id(branch).ok_or_else(missing)?;
            let timeline = self.timeline(id);
            let mut timeline = timeline.lock();
            // Only look at the branch now. While this waited, others may have read commits that
            // were not there before.
            let walk = Walk::new(&self.store, branch, &walked).ok_or_else(missing)?;
            if walk.branch.id != id {
                failures += 1;
                continue;
            }
            let before = walked.get();
            match (timeline.sync(&walk)).and_then(|()| read(&mut timeline, &walk)) {
                Ok(found) => return Ok(found),
                Err(Stop::Paused) => MutexGuard::unlock_fair(timeline),
                Err(Stop::Moved) if walked.get() > before => failures = 0,
                Err(Stop::Moved) => failures += 1,
                Err(Stop::Store(
                    StoreError::CommitNotFound(_) | StoreError::HistoryPruned { .. },
                )) => {
                    failures += 1;
                    // Pruned since the walk began. If not, what is known is wrong.
                    if timeline.floor_ms == floor_ms(&self.store)
                        && timeline.prune_epoch == self.store.history_prune_epoch()
                    {
                        *timeline = Timeline::default();
                    }
                }
                Err(Stop::Store(e)) => return Err(store_err(e)),
            }
        }
        Err(KvistError::Conflict(format!(
            "the history of '{branch}' is being rewritten; try again in a moment"
        )))
    }

    /// The newest `limit` commits of `range`.
    pub fn commits(&self, branch: &str, range: HistoryRange, limit: usize) -> Result<HistoryPage> {
        self.read(branch, |timeline, walk| {
            timeline.load_range(walk, &range, limit.saturating_add(1))?;
            let found = match limit {
                0 => 0..0,
                _ => timeline.find(&range),
            };
            let first = found.end.saturating_sub(limit).max(found.start);
            let commits = timeline.points.range(first..found.end).rev();
            Ok(HistoryPage {
                commits: commits
                    .map(|p| walk.describe(p.id))
                    .collect::<Walked<_>>()?,
                next: (first > found.start).then(|| timeline.points[first].id),
            })
        })
    }

    /// Like [`Self::commits`], but only those that are in `wanted`.
    pub fn commits_among(
        &self,
        branch: &str,
        range: HistoryRange,
        limit: usize,
        wanted: &BTreeSet<CommitId>,
    ) -> Result<HistoryPage> {
        self.read(branch, |timeline, walk| {
            let mut found = Vec::new();
            for id in wanted.iter().rev() {
                timeline.load(walk, |t| t.points.front().is_some_and(|p| p.id <= *id))?;
                let position = timeline.position(*id);
                if position.is_some_and(|at| timeline.find(&range).contains(&at)) {
                    found.push(*id);
                }
                // One more than asked for, to know if there is another page.
                if found.len() > limit {
                    break;
                }
            }
            let has_more = found.len() > limit;
            found.truncate(limit);
            Ok(HistoryPage {
                next: found.last().copied().filter(|_| has_more),
                commits: (found.into_iter())
                    .map(|id| walk.describe(id))
                    .collect::<Walked<_>>()?,
            })
        })
    }

    /// The commits of `range` in groups of `bucket_ms`, and the newest `limit` of those groups.
    /// Commits in `marked` are always among the highlights.
    pub fn groups(
        &self,
        branch: &str,
        range: HistoryRange,
        bucket_ms: u64,
        limit: usize,
        marked: &BTreeSet<CommitId>,
    ) -> Result<HistoryGroups> {
        let since = range.since_ms.unwrap_or(0);
        self.read(branch, |timeline, walk| {
            timeline.load_range(walk, &range, 1)?;
            // Positions change with every commit that is loaded, but not when counted from the end.
            let mut newer = timeline.points.len() - timeline.find(&range).end;
            let mut out = HistoryGroups {
                groups: Vec::new(),
                next: None,
            };
            loop {
                timeline.load(walk, |t| t.points.len() > newer)?;
                let end = timeline.points.len() - newer;
                let Some(newest) = end.checked_sub(1).map(|last| timeline.points[last]) else {
                    return Ok(out);
                };
                if newest.ms < since {
                    return Ok(out);
                }
                let start_ms = newest.ms - newest.ms % bucket_ms;
                let from = start_ms.max(since);
                let is_tired = walk.walked.get() > MAX_WALK && !timeline.starts_before(from);
                if out.groups.len() == limit || (is_tired && !out.groups.is_empty()) {
                    out.next = out.groups.last().map(|group| group.oldest);
                    return Ok(out);
                }
                // One more than the group, to compare its first commit with.
                timeline.load(walk, |t| t.starts_before(from))?;
                let end = timeline.points.len() - newer;
                let start = timeline.points.partition_point(|p| p.ms < from);
                out.groups
                    .push(timeline.group(walk, start_ms, start..end, marked)?);
                newer += end - start;
            }
        })
    }

    /// The commit that recovering the branch at `at_ms` leads to: the newest one from then or
    /// before. `None` if the history does not go back that far.
    pub fn commit_at(&self, branch: &str, at_ms: u64) -> Result<Option<HistoryCommit>> {
        self.read(branch, |timeline, walk| {
            if at_ms < walk.floor_ms {
                return Ok(None);
            }
            timeline.load(walk, |t| t.starts_before(at_ms.saturating_add(1)))?;
            timeline.at(at_ms).map(|id| walk.describe(id)).transpose()
        })
    }

    /// The earliest time that [`Self::commit_at`] has an answer for. Does not look at what is
    /// before `not_before_ms`, which is the answer if the history goes back further.
    pub fn earliest_ms(&self, branch: &str, not_before_ms: u64) -> Result<Option<u64>> {
        self.read(branch, |timeline, walk| {
            let bound = walk.floor_ms.max(not_before_ms);
            timeline.load(walk, |t| t.starts_before(bound.saturating_add(1)))?;
            // Commits of old versions can be without a time.
            let first = timeline.points.partition_point(|p| p.ms == 0);
            Ok(timeline.points.get(first).map(|p| p.ms.max(bound)))
        })
    }

    /// Where the branch is, and how many commits it is ahead of `since`.
    pub fn head(&self, branch: &str, since: Option<CommitId>) -> Result<HistoryHead> {
        self.read(branch, |timeline, walk| {
            let head = walk.store.commit_node(walk.branch.head)?;
            let newer = match since {
                Some(since) => {
                    timeline.load(walk, |t| t.points.front().is_some_and(|p| p.id <= since))?;
                    timeline.points.len() - timeline.points.partition_point(|p| p.id <= since)
                }
                None => 0,
            };
            Ok(HistoryHead {
                commit: head.id,
                timestamp_ms: head.timestamp_ms,
                newer,
            })
        })
    }
}
