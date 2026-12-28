use std::collections::{BTreeMap, BinaryHeap, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::error::{Result, StoreError};
use crate::page::PageId;

/// One resolution tier in a [`TieredRetention`] policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetentionTier {
    /// Commits up to this age are covered by this tier (unless covered by `full_window` or a
    /// younger tier).
    pub max_age: Duration,
    /// Target spacing between kept recovery points inside this tier.
    pub interval: Duration,
}

/// Tiered PITR recovery-point retention policy.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TieredRetention {
    /// Keep every reachable commit newer than this age at full resolution.
    pub full_window: Duration,
    /// Progressively coarser recovery-point tiers for commits older than `full_window`.
    pub tiers: Vec<RetentionTier>,
    /// Keep DDL / schema-change commits within the retention window even outside `full_window`.
    pub preserve_ddl: bool,
}

impl TieredRetention {
    const DEFAULT_FULL_WINDOW: Duration = Duration::from_secs(5 * 60);
    const ONE_MINUTE: Duration = Duration::from_secs(60);
    const ONE_HOUR: Duration = Duration::from_secs(3600);
    const ONE_DAY: Duration = Duration::from_secs(24 * 3600);
    const SEVEN_DAYS: Duration = Duration::from_secs(7 * 24 * 3600);

    /// Default PITR tiered retention:
    /// - Full resolution for the last 5 minutes
    /// - 1-minute resolution from 5 minutes up to 24 hours
    /// - 1-hour resolution from 24 hours up to 7 days
    /// - Preserve DDL commits within the 7-day window
    pub fn default_pitr() -> Self {
        Self::for_window(Self::SEVEN_DAYS)
    }

    /// Scale a tiered retention policy cleanly to any maximum retention window:
    /// - `max_age <= 5 min`: full resolution up to `max_age`
    /// - `5 min < max_age <= 24 h`: full for 5 min, 1-minute resolution up to `max_age`
    /// - `max_age > 24 h`: full for 5 min, 1-minute up to 24 h, 1-hour resolution up to `max_age`
    pub fn for_window(max_age: Duration) -> Self {
        if max_age <= Self::DEFAULT_FULL_WINDOW {
            Self {
                full_window: max_age,
                tiers: Vec::new(),
                preserve_ddl: true,
            }
        } else if max_age <= Self::ONE_DAY {
            Self {
                full_window: Self::DEFAULT_FULL_WINDOW,
                tiers: vec![RetentionTier {
                    max_age,
                    interval: Self::ONE_MINUTE,
                }],
                preserve_ddl: true,
            }
        } else {
            Self {
                full_window: Self::DEFAULT_FULL_WINDOW,
                tiers: vec![
                    RetentionTier {
                        max_age: Self::ONE_DAY,
                        interval: Self::ONE_MINUTE,
                    },
                    RetentionTier {
                        max_age,
                        interval: Self::ONE_HOUR,
                    },
                ],
                preserve_ddl: true,
            }
        }
    }

    /// The maximum commit age retained by this policy.
    pub fn max_age(&self) -> Duration {
        self.tiers
            .iter()
            .map(|t| t.max_age)
            .max()
            .unwrap_or(Duration::ZERO)
            .max(self.full_window)
    }

    /// Normalized `(full_window_ms, sorted_tiers_ms, max_age_ms)` where each tier is
    /// `(tier_max_age_ms, tier_interval_ms)` sorted by strictly increasing `tier_max_age_ms`
    /// with all `tier_max_age_ms > full_window_ms`.
    pub(crate) fn normalized_ms(&self) -> (u64, Vec<(u64, u64)>, u64) {
        let to_ms = |d: Duration| u64::try_from(d.as_millis()).unwrap_or(u64::MAX);
        let full_ms = to_ms(self.full_window);
        let mut tiers: Vec<(u64, u64)> = self
            .tiers
            .iter()
            .map(|t| (to_ms(t.max_age), to_ms(t.interval)))
            .filter(|&(max_age, _)| max_age > full_ms)
            .collect();
        tiers.sort_unstable();
        tiers.dedup_by_key(|t| t.0);
        let max_age_ms = tiers.last().map_or(full_ms, |&(m, _)| m);
        (full_ms, tiers, max_age_ms)
    }
}

/// History retention policy applied by [`crate::KvistStore::vacuum`].
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum HistoryPolicy {
    /// Keep all reachable history forever (still reclaims unreachable deleted branches).
    #[default]
    KeepAll,
    /// Flat retention window: keep every reachable commit within this age.
    Window(Duration),
    /// Tiered recovery-point retention: full resolution for recent commits, progressively
    /// coarser recovery points for older commits.
    Tiered(TieredRetention),
}

/// Returns `true` when a commit message represents a DDL / schema-change commit.
pub fn is_ddl_message(message: &str) -> bool {
    let trimmed = message.trim_start();
    if trimmed.len() >= 4 && trimmed[..4].eq_ignore_ascii_case("DDL:") {
        return true;
    }
    let Some(first) = trimmed.split_ascii_whitespace().next() else {
        return false;
    };
    first.eq_ignore_ascii_case("CREATE")
        || first.eq_ignore_ascii_case("ALTER")
        || first.eq_ignore_ascii_case("DROP")
        || first.eq_ignore_ascii_case("TRUNCATE")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct CommitId(pub u64);

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommitNode {
    pub id: CommitId,
    pub parent: Option<CommitId>,
    pub second_parent: Option<CommitId>,
    pub root_page: PageId,
    pub timestamp_ms: u64,
    pub message: String,
}

/// Version of the schemas on one branch, shared by everyone who holds a clone. Only kept in memory.
///
/// No two branches and no two states of a branch ever have the same version, not even after the
/// branch was deleted and another one took its name. So equal versions mean equal schemas.
#[derive(Debug, Clone)]
pub struct CatalogVersion(Arc<AtomicU64>);

impl CatalogVersion {
    fn next() -> u64 {
        // 0 is left to those who have no version.
        static NEXT: AtomicU64 = AtomicU64::new(1);
        NEXT.fetch_add(1, Ordering::Relaxed)
    }

    #[inline]
    pub fn get(&self) -> u64 {
        self.0.load(Ordering::Acquire)
    }

    pub(crate) fn bump(&self) {
        self.0.store(Self::next(), Ordering::Release);
    }
}

impl Default for CatalogVersion {
    fn default() -> Self {
        Self(Arc::new(AtomicU64::new(Self::next())))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BranchInfo {
    pub name: String,
    pub head: CommitId,
    pub created_at_ms: u64,
    /// Never reused, so it tells a branch apart from a later one with the same name.
    pub id: u64,
    /// Changes with every DDL write, reset, restore and merge into this branch.
    #[serde(skip)]
    pub catalog: CatalogVersion,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SnapshotInfo {
    pub name: String,
    pub commit: CommitId,
    pub created_at_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MergeStrategy {
    AbortOnConflict,
    SourceWins,
    TargetWins,
}

/// 64-bit Commit / Branch / Snapshot DAG + Free-page allocator state.
/// Persisted atomically on checkpoint as a linked chain of `PageKind::Meta` pages.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DagState {
    pub default_branch: String,
    pub next_commit_id: u64,
    pub next_branch_id: u64,
    pub commits: BTreeMap<u64, CommitNode>,
    pub branches: BTreeMap<String, BranchInfo>,
    pub snapshots: BTreeMap<String, SnapshotInfo>,
    pub free_pages: Vec<PageId>,
    /// Commits before this time may have been pruned, so time travel cannot go back further.
    pub history_floor_ms: u64,
    /// Durable high-water mark for implicit row IDs allocated to keyless tables.
    #[serde(default)]
    pub next_implicit_rowid: u64,
    /// For each restore: the head of the branch right before it. Not a parent, as merges must not
    /// take what was undone for merged. Time travel and pruning do follow it.
    #[serde(default)]
    pub undone: BTreeMap<CommitId, CommitId>,
}

fn put_str(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(&(s.len() as u32).to_le_bytes());
    out.extend_from_slice(s.as_bytes());
}

impl DagState {
    pub fn initial(now_ms: u64) -> Self {
        let root_commit = CommitNode {
            id: CommitId(1),
            parent: None,
            second_parent: None,
            root_page: 0,
            timestamp_ms: now_ms,
            message: "initial commit".into(),
        };
        let mut commits = BTreeMap::new();
        commits.insert(1, root_commit);
        let mut branches = BTreeMap::new();
        branches.insert(
            "main".into(),
            BranchInfo {
                name: "main".into(),
                head: CommitId(1),
                created_at_ms: now_ms,
                id: 1,
                catalog: CatalogVersion::default(),
            },
        );
        Self {
            default_branch: "main".into(),
            next_commit_id: 2,
            next_branch_id: 2,
            commits,
            branches,
            snapshots: BTreeMap::new(),
            free_pages: Vec::new(),
            history_floor_ms: 0,
            next_implicit_rowid: 0,
            undone: BTreeMap::new(),
        }
    }

    pub fn branch(&self, name: &str) -> Result<&BranchInfo> {
        self.branches
            .get(name)
            .ok_or_else(|| StoreError::BranchNotFound(name.to_string()))
    }

    pub fn commit(&self, id: CommitId) -> Result<&CommitNode> {
        self.commits
            .get(&id.0)
            .ok_or(StoreError::CommitNotFound(id.0))
    }

    pub fn add_commit(
        &mut self,
        parent: Option<CommitId>,
        second_parent: Option<CommitId>,
        root_page: PageId,
        timestamp_ms: u64,
        message: String,
    ) -> CommitId {
        let id = CommitId(self.next_commit_id);
        debug_assert!(
            parent.max(second_parent) < Some(id),
            "parents must be older than the commit: find_lca relies on it"
        );
        self.next_commit_id += 1;
        self.commits.insert(
            id.0,
            CommitNode {
                id,
                parent,
                second_parent,
                root_page,
                timestamp_ms,
                message,
            },
        );
        id
    }

    /// Give `branch` the content of `commit` again, and remember what that undoes.
    pub fn add_restore(
        &mut self,
        branch: &str,
        commit: CommitId,
        timestamp_ms: u64,
        message: String,
    ) -> Result<CommitId> {
        let head = self.branch(branch)?.head;
        let root = self.commit(commit)?.root_page;
        let id = self.add_commit(Some(commit), None, root, timestamp_ms, message);
        self.undone.insert(id, head);
        let b = self.branches.get_mut(branch).unwrap();
        b.head = id;
        b.catalog.bump();
        Ok(id)
    }

    /// What was the head of the branch before `node`.
    fn previous(&self, node: &CommitNode) -> Option<CommitId> {
        self.undone.get(&node.id).copied().or(node.parent)
    }

    /// Find the Lowest Common Ancestor (LCA) of two commits in the Commit DAG: of all commits that
    /// both descend from, the one with the largest id.
    ///
    /// WAL replay repeats merges with this function, so its choice must never change.
    pub fn find_lca(&self, a: CommitId, b: CommitId) -> Result<CommitId> {
        self.walk_to_lca(a, b)
            .0
            .ok_or(StoreError::NoCommonAncestor(a.0, b.0))
    }

    /// Discover the fork-base commit for `branch` purely from the Commit DAG.
    ///
    /// - The default branch has no fork ancestor (`None`), so its CoW delta is its full live tree.
    /// - Any other branch returns the newest commit (`CommitId`) that is an ancestor of both
    ///   `branch` (including an optional pending merge `second_parent`) and at least one older
    ///   live branch (`other.id < branch.id`).
    /// - Because [`Self::prune_to_keep`] never drops branch heads or fork/LCA points, this stays
    ///   exact across restarts and history pruning/thinning.
    pub(crate) fn find_fork_base(
        &self,
        branch: &BranchInfo,
        second_parent: Option<CommitId>,
    ) -> Option<CommitId> {
        if branch.name == self.default_branch {
            return None;
        }
        const BOTH: u8 = 0b11;
        let mut queue = BinaryHeap::new();
        queue.push((branch.head, 0b01u8));
        if let Some(sp) = second_parent {
            queue.push((sp, 0b01u8));
        }
        let mut has_older = false;
        for other in self.branches.values() {
            if other.id < branch.id || other.name == self.default_branch {
                queue.push((other.head, 0b10u8));
                has_older = true;
            }
        }
        if !has_older {
            return None;
        }
        while let Some((id, mut from)) = queue.pop() {
            while let Some(&(_, side)) = queue.peek().filter(|(next, _)| *next == id) {
                from |= side;
                queue.pop();
            }
            if from == BOTH {
                return Some(id);
            }
            if let Some(node) = self.commits.get(&id.0) {
                let parents = [node.parent, node.second_parent].into_iter().flatten();
                queue.extend(parents.map(|p| (p, from)));
            }
        }
        None
    }

    /// The LCA, and how many commits it took to find it.
    ///
    /// Commit ids only grow along parent links. So walking both histories together, largest id
    /// first, sees every descendant of a commit before the commit itself, and the first one
    /// reached from both sides is the largest shared one. Nothing older than it is looked at.
    fn walk_to_lca(&self, a: CommitId, b: CommitId) -> (Option<CommitId>, usize) {
        const BOTH: u8 = 0b11;
        let mut queue = BinaryHeap::from([(a, 0b01), (b, 0b10)]);
        let mut visited = 0;
        while let Some((id, mut from)) = queue.pop() {
            // A commit is queued once for every child: join them, so that it is visited once.
            while let Some(&(_, side)) = queue.peek().filter(|(next, _)| *next == id) {
                from |= side;
                queue.pop();
            }
            visited += 1;
            if from == BOTH {
                return (Some(id), visited);
            }
            if let Some(node) = self.commits.get(&id.0) {
                let parents = [node.parent, node.second_parent].into_iter().flatten();
                queue.extend(parents.map(|p| (p, from)));
            }
        }
        (None, visited)
    }

    /// Zero-replay PITR: find the newest commit on `branch`'s lineage with `timestamp_ms <= target_ms`.
    /// Fails for times whose commits may have been pruned.
    pub fn commit_at(&self, branch: &str, target_ms: u64) -> Result<CommitId> {
        if target_ms < self.history_floor_ms {
            return Err(StoreError::HistoryPruned {
                target_ms,
                floor_ms: self.history_floor_ms,
            });
        }
        let mut cur = Some(self.branch(branch)?.head);
        let mut oldest = self.branch(branch)?.head;
        while let Some(cid) = cur {
            let node = self.commit(cid)?;
            oldest = cid;
            if node.timestamp_ms <= target_ms {
                return Ok(cid);
            }
            cur = self.previous(node);
        }
        Ok(oldest)
    }

    fn extend_undone(&self, live: &mut HashSet<CommitId>, min_restore_ms: Option<u64>) {
        // Newest first: what a restore undid can contain older restores.
        for (restore, head) in self.undone.iter().rev() {
            if live.contains(restore)
                && !live.contains(head)
                && min_restore_ms.is_none_or(|min_ms| {
                    self.commits
                        .get(&restore.0)
                        .is_some_and(|n| n.timestamp_ms > min_ms)
                })
            {
                live.extend(self.ancestors([*head]));
            }
        }
    }

    /// Return all commits reachable from live branches, snapshots, and `pinned`, along with the
    /// subset of `pinned` commits not already reachable from live branches and snapshots alone.
    pub(crate) fn reachable_and_pin_only(
        &self,
        pinned: &[CommitId],
        min_restore_ms: Option<u64>,
    ) -> (HashSet<CommitId>, Vec<CommitId>) {
        let mut live = self.ancestors(
            self.branches
                .values()
                .map(|b| b.head)
                .chain(self.snapshots.values().map(|s| s.commit)),
        );
        self.extend_undone(&mut live, min_restore_ms);
        let pin_only: Vec<CommitId> = pinned
            .iter()
            .copied()
            .filter(|c| !live.contains(c))
            .collect();
        if !pin_only.is_empty() {
            let extra = self.ancestors(pin_only.iter().copied());
            live.extend(extra);
            self.extend_undone(&mut live, min_restore_ms);
        }
        (live, pin_only)
    }

    /// Return all commits reachable from live branches, snapshots, and pinned reader commits.
    pub fn reachable_commits(&self, pinned: &[CommitId]) -> HashSet<CommitId> {
        self.reachable_and_pin_only(pinned, None).0
    }

    /// Return all commits reachable from live branches, snapshots, and pinned reader commits,
    /// following only `undone` edges whose restore commit is newer than `min_restore_ms`.
    #[cfg(test)]
    fn reachable_commits_after(
        &self,
        pinned: &[CommitId],
        min_restore_ms: u64,
    ) -> HashSet<CommitId> {
        self.reachable_and_pin_only(pinned, Some(min_restore_ms)).0
    }

    /// Forget history older than `cutoff_ms` and return how many commits were dropped.
    ///
    /// Kept are: all commits since the cutoff, every branch head, snapshot and pinned commit, the
    /// state of each branch *at* the cutoff, and the points where histories fork or join. The
    /// last group keeps [`Self::find_lca`] exact: a dropped commit always has one parent and one
    /// child, so whatever descends from it also descends from that child.
    pub fn prune_history(&mut self, cutoff_ms: u64, pinned: &[CommitId]) -> usize {
        self.prune_history_with_pin_deps(cutoff_ms, pinned).0
    }

    /// Like [`Self::prune_history`], also returning the subset of `pinned` commits that may have
    /// been kept solely because they were pinned (unreachable without pins or older than
    /// `cutoff_ms`).
    pub(crate) fn prune_history_with_pin_deps(
        &mut self,
        cutoff_ms: u64,
        pinned: &[CommitId],
    ) -> (usize, Vec<CommitId>) {
        // Exclude commits that no live branch, snapshot, or pinned reader can reach so deleted
        // branches reclaim space immediately instead of waiting for retention expiry (and a
        // damaged page in unreachable history never blocks GC).
        let reachable_before = self.reachable_commits(pinned);
        let undone_before_reachable = self
            .undone
            .keys()
            .filter(|r| reachable_before.contains(r))
            .count();
        let (reachable, pin_only) = self.reachable_and_pin_only(pinned, Some(cutoff_ms));
        let pin_dependent: Vec<CommitId> = pinned
            .iter()
            .copied()
            .filter(|p| {
                pin_only.contains(p)
                    || !self
                        .commits
                        .get(&p.0)
                        .is_some_and(|c| c.timestamp_ms >= cutoff_ms)
            })
            .collect();
        let mut keep: HashSet<CommitId> = self
            .commits
            .values()
            .filter(|c| c.timestamp_ms >= cutoff_ms && reachable.contains(&c.id))
            .map(|c| c.id)
            .chain(self.branches.values().map(|b| b.head))
            .chain(self.snapshots.values().map(|s| s.commit))
            .chain(pinned.iter().copied())
            .collect();

        self.keep_cutoff_anchors(cutoff_ms, &mut keep);
        let removed =
            self.prune_to_keep(cutoff_ms, &reachable_before, undone_before_reachable, &keep);
        (removed, pin_dependent)
    }

    /// Thin history according to a [`TieredRetention`] policy at `now_ms` and return how many
    /// commits were dropped.
    ///
    /// Always preserves:
    /// - Every live branch head, named snapshot, and pinned reader commit
    /// - `commit_at(branch, oldest_cutoff_ms)` for every branch (retaining the retention edge)
    /// - Every reachable commit inside `policy.full_window`
    /// - Every reachable DDL commit within the retention window when `policy.preserve_ddl` is set
    /// - Live restore (`undone`) endpoints within the retention window
    /// - The latest commit in each time bucket along every branch lineage for each tier
    /// - Fork and merge LCA points (via the linear-stretch collapse invariant)
    pub fn prune_history_tiered(
        &mut self,
        now_ms: u64,
        policy: &TieredRetention,
        pinned: &[CommitId],
    ) -> usize {
        self.prune_history_tiered_with_pin_deps(now_ms, policy, pinned)
            .0
    }

    /// Like [`Self::prune_history_tiered`], also returning the subset of `pinned` commits that
    /// may have been kept solely because they were pinned (unreachable without pins or older than
    /// `full_cutoff_ms`).
    pub(crate) fn prune_history_tiered_with_pin_deps(
        &mut self,
        now_ms: u64,
        policy: &TieredRetention,
        pinned: &[CommitId],
    ) -> (usize, Vec<CommitId>) {
        let (full_window_ms, tiers, max_age_ms) = policy.normalized_ms();
        let oldest_cutoff_ms = now_ms.saturating_sub(max_age_ms);
        let full_cutoff_ms = now_ms.saturating_sub(full_window_ms);

        let reachable_before = self.reachable_commits(pinned);
        let undone_before_reachable = self
            .undone
            .keys()
            .filter(|r| reachable_before.contains(r))
            .count();
        let (reachable, pin_only) = self.reachable_and_pin_only(pinned, Some(oldest_cutoff_ms));
        let pin_dependent: Vec<CommitId> = pinned
            .iter()
            .copied()
            .filter(|p| {
                pin_only.contains(p)
                    || !self
                        .commits
                        .get(&p.0)
                        .is_some_and(|c| c.timestamp_ms >= full_cutoff_ms)
            })
            .collect();

        let mut keep: HashSet<CommitId> = self
            .commits
            .values()
            .filter(|c| c.timestamp_ms >= full_cutoff_ms && reachable.contains(&c.id))
            .map(|c| c.id)
            .chain(self.branches.values().map(|b| b.head))
            .chain(self.snapshots.values().map(|s| s.commit))
            .chain(pinned.iter().copied())
            .collect();

        if policy.preserve_ddl {
            for c in self.commits.values() {
                if c.timestamp_ms >= oldest_cutoff_ms
                    && reachable.contains(&c.id)
                    && is_ddl_message(&c.message)
                {
                    keep.insert(c.id);
                }
            }
        }

        // Keep live restore edges within the retention window so time travel across a restore
        // never silently breaks when the restore and its pre-restore head share a tier bucket.
        for (&restore, &head) in &self.undone {
            if reachable.contains(&restore)
                && self
                    .commits
                    .get(&restore.0)
                    .is_some_and(|n| n.timestamp_ms > oldest_cutoff_ms)
            {
                keep.insert(restore);
                if reachable.contains(&head) {
                    keep.insert(head);
                }
            }
        }

        // Keep `commit_at(branch, oldest_cutoff_ms)` for every branch.
        self.keep_cutoff_anchors(oldest_cutoff_ms, &mut keep);

        // Tier bucketing: along each branch lineage, keep the latest commit in each tier bucket.
        // When timestamps along `previous` are monotonic (the normal case), deduplicate shared
        // ancestry across branches via `visited_clean` so many branches sharing a long history
        // stay O(unique commits) under `dag.write()`.
        if !tiers.is_empty() {
            let is_monotonic = self.commits.values().all(|c| {
                self.previous(c)
                    .and_then(|p| self.commits.get(&p.0))
                    .is_none_or(|parent| parent.timestamp_ms <= c.timestamp_ms)
            });
            let mut visited_empty: HashSet<CommitId> = HashSet::new();
            let mut visited_clean: HashSet<CommitId> = HashSet::new();
            for b in self.branches.values() {
                let mut buckets: HashMap<(usize, u64), (u64, CommitId)> = HashMap::new();
                let mut cur = Some(b.head);
                while let Some(node) = cur.and_then(|c| self.commits.get(&c.0)) {
                    if node.timestamp_ms <= oldest_cutoff_ms {
                        break;
                    }
                    // When `buckets` is still empty (e.g. inside `full_window`), the remaining
                    // suffix along `previous` is deterministic even with non-monotonic timestamps.
                    if buckets.is_empty() && !visited_empty.insert(node.id) {
                        break;
                    }
                    if is_monotonic && visited_clean.contains(&node.id) {
                        break;
                    }
                    if node.timestamp_ms < full_cutoff_ms {
                        let age_ms = now_ms.saturating_sub(node.timestamp_ms);
                        let tier_idx =
                            tiers.partition_point(|&(tier_max_age_ms, _)| age_ms > tier_max_age_ms);
                        if let Some(&(_, interval_ms)) = tiers.get(tier_idx) {
                            let Some(bucket) = node.timestamp_ms.checked_div(interval_ms) else {
                                keep.insert(node.id);
                                if is_monotonic {
                                    visited_clean.insert(node.id);
                                }
                                cur = self.previous(node);
                                continue;
                            };
                            let key = (tier_idx, bucket);
                            let candidate = (node.timestamp_ms, node.id);
                            let is_new_bucket = !buckets.contains_key(&key);
                            buckets
                                .entry(key)
                                .and_modify(|best| {
                                    if candidate > *best {
                                        *best = candidate;
                                    }
                                })
                                .or_insert(candidate);
                            if is_monotonic && is_new_bucket {
                                visited_clean.insert(node.id);
                            }
                        }
                    }
                    cur = self.previous(node);
                }
                keep.extend(buckets.values().map(|&(_, id)| id));
            }
        }

        let removed = self.prune_to_keep(
            oldest_cutoff_ms,
            &reachable_before,
            undone_before_reachable,
            &keep,
        );
        (removed, pin_dependent)
    }

    /// Earliest wall-clock `future_now > now_ms` at which any surviving commit or `undone` edge
    /// could cross a tier or retention boundary under `policy` (assuming no new commits).
    pub(crate) fn next_tiered_expiry_ms(&self, now_ms: u64, policy: &TieredRetention) -> u64 {
        let (full_window_ms, tiers, max_age_ms) = policy.normalized_ms();
        let mut next = u64::MAX;
        let mut consider = |t: u64| {
            if t > now_ms && t < next {
                next = t;
            }
        };
        for c in self.commits.values() {
            let ts = c.timestamp_ms;
            consider(ts.saturating_add(full_window_ms).saturating_add(1));
            for &(tier_max_age_ms, _) in &tiers {
                consider(ts.saturating_add(tier_max_age_ms).saturating_add(1));
            }
            // Branch anchors (`ts <= oldest_cutoff_ms`) and `undone` edges (`ts > oldest_cutoff_ms`)
            // flip at `ts + max_age_ms`.
            consider(ts.saturating_add(max_age_ms));
            consider(ts.saturating_add(max_age_ms).saturating_add(1));
        }
        next
    }

    /// Insert `commit_at(branch, cutoff_ms)` for every branch into `keep`.
    fn keep_cutoff_anchors(&self, cutoff_ms: u64, keep: &mut HashSet<CommitId>) {
        let mut walked = HashSet::new();
        for b in self.branches.values() {
            let mut cur = Some(b.head);
            let mut last = None;
            let mut hit_walked = false;
            while let Some(node) = cur.and_then(|c| self.commits.get(&c.0)) {
                if !walked.insert(node.id) {
                    hit_walked = true;
                    break;
                }
                last = Some(node.id);
                if node.timestamp_ms <= cutoff_ms {
                    break;
                }
                cur = self.previous(node);
            }
            if !hit_walked && let Some(anchor) = last {
                keep.insert(anchor);
            }
        }
    }

    /// Retain `keep` (plus ancestors needed for LCA/merge validity), collapse linear stretches of
    /// non-kept commits, prune expired `undone` edges, and advance `history_floor_ms` when
    /// reachable history before `oldest_cutoff_ms` was pruned.
    fn prune_to_keep(
        &mut self,
        oldest_cutoff_ms: u64,
        reachable: &HashSet<CommitId>,
        undone_before_reachable: usize,
        keep: &HashSet<CommitId>,
    ) -> usize {
        let before = self.commits.len();
        let reachable_before_cutoff = reachable
            .iter()
            .filter(|id| {
                self.commits
                    .get(&id.0)
                    .is_some_and(|c| c.timestamp_ms < oldest_cutoff_ms)
            })
            .count();

        let live = self.ancestors(keep.iter().copied());
        self.commits.retain(|id, _| live.contains(&CommitId(*id)));

        // Collapse linear stretches. That can turn a fork and its merge into a new linear stretch,
        // so repeat until nothing changes.
        loop {
            let mut children: HashMap<CommitId, u32> = HashMap::new();
            for c in self.commits.values_mut() {
                if c.second_parent == c.parent {
                    c.second_parent = None;
                }
                for p in [c.parent, c.second_parent].into_iter().flatten() {
                    *children.entry(p).or_default() += 1;
                }
            }
            // Dropped commit -> its nearest surviving ancestor. Parents have smaller ids, so they
            // are always resolved first.
            let mut dropped: HashMap<CommitId, Option<CommitId>> = HashMap::new();
            let resolve = |dropped: &HashMap<CommitId, Option<CommitId>>, p: Option<CommitId>| {
                p.and_then(|p| dropped.get(&p).copied().unwrap_or(Some(p)))
            };
            for c in self.commits.values() {
                if !keep.contains(&c.id)
                    && c.second_parent.is_none()
                    && children.get(&c.id) == Some(&1)
                {
                    dropped.insert(c.id, resolve(&dropped, c.parent));
                }
            }
            if dropped.is_empty() {
                break;
            }
            self.commits
                .retain(|id, _| !dropped.contains_key(&CommitId(*id)));
            for c in self.commits.values_mut() {
                c.parent = resolve(&dropped, c.parent);
                c.second_parent = resolve(&dropped, c.second_parent);
                if c.parent.is_none() {
                    c.parent = c.second_parent.take();
                }
            }
        }

        let commits = &self.commits;
        self.undone.retain(|restore, head| {
            let node = commits.get(&restore.0);
            node.is_some_and(|n| n.timestamp_ms > oldest_cutoff_ms) && commits.contains_key(&head.0)
        });

        let kept_before_cutoff = self
            .commits
            .values()
            .filter(|c| c.timestamp_ms < oldest_cutoff_ms)
            .count();
        let removed = before - self.commits.len();
        // Only advance `history_floor_ms` when reachable history older than `oldest_cutoff_ms`
        // (or a reachable `undone` edge) was pruned, not when only unreachable deleted-branch
        // commits or in-window thinned commits were removed.
        if kept_before_cutoff < reachable_before_cutoff
            || self.undone.len() < undone_before_reachable
        {
            self.history_floor_ms = self.history_floor_ms.max(oldest_cutoff_ms);
        }
        removed
    }

    /// All commits reachable through parent links from `start`, including `start` itself.
    fn ancestors(&self, start: impl IntoIterator<Item = CommitId>) -> HashSet<CommitId> {
        let mut seen = HashSet::new();
        let mut stack: Vec<CommitId> = start.into_iter().collect();
        while let Some(cid) = stack.pop() {
            if seen.insert(cid)
                && let Some(node) = self.commits.get(&cid.0)
            {
                stack.extend([node.parent, node.second_parent].into_iter().flatten());
            }
        }
        seen
    }

    /// Compact binary encoding for the DAG state (stored in Meta pages on checkpoint).
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(512);
        self.encode_head(&mut out);
        self.encode_commits(0, usize::MAX, &mut out);
        self.encode_refs(&mut out);
        self.encode_tail(&self.free_pages, &mut out);
        out
    }

    // The parts of `encode`, in order. The commits may come in several pieces and in any order:
    // `decode` sorts them by id.

    /// Everything up to and including the number of commits.
    pub(crate) fn encode_head(&self, out: &mut Vec<u8>) {
        put_str(out, &self.default_branch);
        out.extend_from_slice(&self.next_commit_id.to_le_bytes());
        out.extend_from_slice(&(self.commits.len() as u32).to_le_bytes());
    }

    /// Up to `limit` commits with ids from `from` on. Returns how many, and the last id.
    pub(crate) fn encode_commits(
        &self,
        from: u64,
        limit: usize,
        out: &mut Vec<u8>,
    ) -> (usize, Option<u64>) {
        let (mut count, mut last) = (0, None);
        for c in self.commits.range(from..).map(|(_, c)| c).take(limit) {
            out.extend_from_slice(&c.id.0.to_le_bytes());
            out.extend_from_slice(&c.parent.map_or(0u64, |p| p.0).to_le_bytes());
            out.extend_from_slice(&c.second_parent.map_or(0u64, |p| p.0).to_le_bytes());
            out.extend_from_slice(&c.root_page.to_le_bytes());
            out.extend_from_slice(&c.timestamp_ms.to_le_bytes());
            put_str(out, &c.message);
            (count, last) = (count + 1, Some(c.id.0));
        }
        (count, last)
    }

    pub(crate) fn encode_refs(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&(self.branches.len() as u32).to_le_bytes());
        for b in self.branches.values() {
            put_str(out, &b.name);
            out.extend_from_slice(&b.head.0.to_le_bytes());
            out.extend_from_slice(&b.created_at_ms.to_le_bytes());
        }

        out.extend_from_slice(&(self.snapshots.len() as u32).to_le_bytes());
        for s in self.snapshots.values() {
            put_str(out, &s.name);
            out.extend_from_slice(&s.commit.0.to_le_bytes());
            out.extend_from_slice(&s.created_at_ms.to_le_bytes());
        }
    }

    pub(crate) fn encode_tail(&self, free_pages: &[PageId], out: &mut Vec<u8>) {
        out.extend_from_slice(&(free_pages.len() as u32).to_le_bytes());
        for &pid in free_pages {
            out.extend_from_slice(&pid.to_le_bytes());
        }

        // Added after the first release, so it goes last: older data simply ends before it.
        out.extend_from_slice(&self.next_branch_id.to_le_bytes());
        for b in self.branches.values() {
            out.extend_from_slice(&b.id.to_le_bytes());
        }
        out.extend_from_slice(&self.history_floor_ms.to_le_bytes());
        out.extend_from_slice(&self.next_implicit_rowid.to_le_bytes());

        let has = |id: &CommitId| self.commits.contains_key(&id.0);
        let undone = self.undone.iter().filter(|(r, h)| has(r) && has(h));
        let undone: Vec<_> = undone.collect();
        if !undone.is_empty() {
            out.extend_from_slice(&(undone.len() as u32).to_le_bytes());
            for (restore, head) in undone {
                out.extend_from_slice(&restore.0.to_le_bytes());
                out.extend_from_slice(&head.0.to_le_bytes());
            }
        }
    }

    pub fn decode(src: &[u8]) -> Result<Self> {
        let mut pos = 0usize;
        let read_u32 = |pos: &mut usize| -> Result<u32> {
            if *pos + 4 > src.len() {
                return Err(StoreError::Serialization("DAG EOF u32".into()));
            }
            let v = u32::from_le_bytes(src[*pos..*pos + 4].try_into().unwrap());
            *pos += 4;
            Ok(v)
        };
        let read_u64 = |pos: &mut usize| -> Result<u64> {
            if *pos + 8 > src.len() {
                return Err(StoreError::Serialization("DAG EOF u64".into()));
            }
            let v = u64::from_le_bytes(src[*pos..*pos + 8].try_into().unwrap());
            *pos += 8;
            Ok(v)
        };
        let read_str = |pos: &mut usize| -> Result<String> {
            let len = read_u32(pos)? as usize;
            if *pos + len > src.len() {
                return Err(StoreError::Serialization("DAG EOF str".into()));
            }
            let s = String::from_utf8(src[*pos..*pos + len].to_vec())
                .map_err(|e| StoreError::Serialization(e.to_string()))?;
            *pos += len;
            Ok(s)
        };

        let default_branch = read_str(&mut pos)?;
        let next_commit_id = read_u64(&mut pos)?;

        let n_commits = read_u32(&mut pos)? as usize;
        let mut commits = BTreeMap::new();
        for _ in 0..n_commits {
            let id = CommitId(read_u64(&mut pos)?);
            let p1 = read_u64(&mut pos)?;
            let p2 = read_u64(&mut pos)?;
            let root_page = read_u64(&mut pos)?;
            let timestamp_ms = read_u64(&mut pos)?;
            let message = read_str(&mut pos)?;
            commits.insert(
                id.0,
                CommitNode {
                    id,
                    parent: if p1 == 0 { None } else { Some(CommitId(p1)) },
                    second_parent: if p2 == 0 { None } else { Some(CommitId(p2)) },
                    root_page,
                    timestamp_ms,
                    message,
                },
            );
        }

        let n_branches = read_u32(&mut pos)? as usize;
        let mut branches = BTreeMap::new();
        for _ in 0..n_branches {
            let name = read_str(&mut pos)?;
            let head = CommitId(read_u64(&mut pos)?);
            let created_at_ms = read_u64(&mut pos)?;
            branches.insert(
                name.clone(),
                BranchInfo {
                    name,
                    head,
                    created_at_ms,
                    id: 0,
                    catalog: CatalogVersion::default(),
                },
            );
        }

        let n_snaps = read_u32(&mut pos)? as usize;
        let mut snapshots = BTreeMap::new();
        for _ in 0..n_snaps {
            let name = read_str(&mut pos)?;
            let commit = CommitId(read_u64(&mut pos)?);
            let created_at_ms = read_u64(&mut pos)?;
            snapshots.insert(
                name.clone(),
                SnapshotInfo {
                    name,
                    commit,
                    created_at_ms,
                },
            );
        }

        let n_free = read_u32(&mut pos)? as usize;
        let mut free_pages = Vec::with_capacity(n_free.min(src.len() / 8));
        for _ in 0..n_free {
            free_pages.push(read_u64(&mut pos)?);
        }
        let mut next_branch_id = 1 + branches.len() as u64;
        if pos < src.len() {
            next_branch_id = read_u64(&mut pos)?;
            for b in branches.values_mut() {
                b.id = read_u64(&mut pos)?;
            }
        } else {
            for (b, id) in branches.values_mut().zip(1..) {
                b.id = id;
            }
        }
        // Absent in databases written before pruning existed.
        let history_floor_ms = if pos < src.len() {
            read_u64(&mut pos)?
        } else {
            0
        };
        // Absent in databases written before implicit rowid watermarks were persisted.
        let next_implicit_rowid = if pos < src.len() {
            read_u64(&mut pos)?
        } else {
            0
        };

        // Absent if no branch was restored.
        let mut undone = BTreeMap::new();
        if pos < src.len() {
            for _ in 0..read_u32(&mut pos)? {
                let restore = CommitId(read_u64(&mut pos)?);
                undone.insert(restore, CommitId(read_u64(&mut pos)?));
            }
        }
        // The next checkpoint would lose what a newer version added.
        if pos < src.len() {
            return Err(StoreError::Serialization(format!(
                "{} unknown bytes after the DAG, maybe of a newer version",
                src.len() - pos
            )));
        }

        Ok(Self {
            default_branch,
            next_commit_id,
            next_branch_id,
            commits,
            branches,
            snapshots,
            free_pages,
            history_floor_ms,
            next_implicit_rowid,
            undone,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_states_written_before_pruning_existed() {
        let mut dag = DagState::initial(5);
        dag.free_pages = vec![7, 9];
        dag.history_floor_ms = 42;
        dag.next_implicit_rowid = 99;
        let bytes = dag.encode();
        let decoded = DagState::decode(&bytes).unwrap();
        assert_eq!(
            (decoded.history_floor_ms, decoded.next_implicit_rowid),
            (42, 99)
        );
        // Without next_implicit_rowid (8 trailing bytes).
        let no_rowid = DagState::decode(&bytes[..bytes.len() - 8]).unwrap();
        assert_eq!(
            (no_rowid.history_floor_ms, no_rowid.next_implicit_rowid),
            (42, 0)
        );
        // Without history_floor_ms or next_implicit_rowid (16 trailing bytes).
        let old = DagState::decode(&bytes[..bytes.len() - 16]).unwrap();
        assert_eq!((old.history_floor_ms, old.free_pages), (0, vec![7, 9]));
    }

    /// What `find_lca` did before it stopped early: collect both histories, take the largest
    /// shared id.
    fn lca_by_full_walk(dag: &DagState, a: CommitId, b: CommitId) -> Option<CommitId> {
        let of_a = dag.ancestors([a]);
        let of_b = dag.ancestors([b]);
        of_a.intersection(&of_b).max().copied()
    }

    fn assert_same_lca(dag: &DagState, a: CommitId, b: CommitId, what: &str) {
        let expected = lca_by_full_walk(dag, a, b);
        for (a, b) in [(a, b), (b, a)] {
            assert_eq!(dag.find_lca(a, b).ok(), expected, "{what}: {a:?} {b:?}");
        }
    }

    fn assert_parents_are_older(dag: &DagState, what: &str) {
        for c in dag.commits.values() {
            assert!(c.parent.max(c.second_parent) < Some(c.id), "{what}: {c:?}");
        }
    }

    /// Commits, branches from old commits, merges both ways (so also criss-cross), resets,
    /// restores, deletes, backups without any history, pruning, garbage collection and restarts.
    #[test]
    fn lca_is_the_same_as_with_a_full_walk_on_random_histories() {
        use rand::{Rng, SeedableRng, rngs::StdRng, seq::IteratorRandom};
        let (mut pairs, mut criss_cross, mut unrelated) = (0, 0, 0);
        for seed in 0..300 {
            let mut rng = StdRng::seed_from_u64(seed);
            let mut dag = DagState::initial(0);
            let mut names = 0;
            for t in 1..rng.random_range(20..250) {
                let what = format!("seed {seed} step {t}");
                let any_commit = CommitId(*dag.commits.keys().choose(&mut rng).unwrap());
                let mut pick = || dag.branches.values().choose(&mut rng).unwrap().clone();
                let (x, y) = (pick(), pick());
                let new_head = match rng.random_range(0..100) {
                    0..42 => Some(dag.add_commit(Some(x.head), None, 0, t, String::new())),
                    42..43 => Some(dag.add_commit(None, None, 0, t, String::new())),
                    43..45 => {
                        names += 1;
                        let name = format!("b{names}");
                        let branch = BranchInfo {
                            name: name.clone(),
                            head: dag.add_commit(None, None, 0, t, String::new()),
                            ..x.clone()
                        };
                        dag.branches.insert(name, branch);
                        None
                    }
                    // Also merges that change nothing, or a branch with itself.
                    45..75 => Some(dag.add_commit(Some(x.head), Some(y.head), 0, t, String::new())),
                    75..78 => Some(any_commit),
                    78..82 => {
                        let restored = dag.add_restore(&x.name, any_commit, t, String::new());
                        Some(restored.unwrap())
                    }
                    82..92 => {
                        names += 1;
                        let name = format!("b{names}");
                        let branch = BranchInfo {
                            name: name.clone(),
                            head: any_commit,
                            ..x.clone()
                        };
                        dag.branches.insert(name, branch);
                        None
                    }
                    92..94 => {
                        if x.name != "main" {
                            dag.branches.remove(&x.name);
                        }
                        None
                    }
                    94..97 => {
                        let heads: Vec<CommitId> = dag.branches.values().map(|b| b.head).collect();
                        let bases = |dag: &DagState| -> Vec<Option<CommitId>> {
                            (heads.iter().flat_map(|a| heads.iter().map(move |b| (a, b))))
                                .map(|(a, b)| dag.find_lca(*a, *b).ok())
                                .collect()
                        };
                        let before = bases(&dag);
                        dag.prune_history(rng.random_range(0..=t), &[any_commit]);
                        assert_eq!(before, bases(&dag), "{what}: pruning moved a merge base");
                        None
                    }
                    97..98 => {
                        let live = dag.reachable_commits(&[]);
                        dag.commits.retain(|id, _| live.contains(&CommitId(*id)));
                        None
                    }
                    _ => {
                        dag = DagState::decode(&dag.encode()).unwrap();
                        None
                    }
                };
                if let Some(head) = new_head {
                    dag.branches.get_mut(&x.name).unwrap().head = head;
                }
                assert_parents_are_older(&dag, &what);
                assert_same_lca(&dag, x.head, y.head, &what);
            }

            let what = format!("seed {seed}");
            let ids: Vec<CommitId> = dag.commits.keys().map(|id| CommitId(*id)).collect();
            for _ in 0..100 {
                let a = *ids.iter().choose(&mut rng).unwrap();
                let b = *ids.iter().choose(&mut rng).unwrap();
                assert_same_lca(&dag, a, b, &what);
                pairs += 1;
                // Several lowest common ancestors: shared commits no other shared one descends from.
                let shared = &dag.ancestors([a]) & &dag.ancestors([b]);
                let older = dag.ancestors(shared.iter().flat_map(|c| {
                    let node = &dag.commits[&c.0];
                    [node.parent, node.second_parent].into_iter().flatten()
                }));
                criss_cross += usize::from((&shared - &older).len() > 1);
                unrelated += usize::from(shared.is_empty());
            }
            // Dangling parents, which the store never makes.
            for _ in 0..ids.len() / 5 {
                let gone = ids.iter().choose(&mut rng).unwrap();
                dag.commits.remove(&gone.0);
            }
            for _ in 0..100 {
                let a = *ids.iter().choose(&mut rng).unwrap();
                let b = *ids.iter().choose(&mut rng).unwrap();
                assert_same_lca(&dag, a, b, &what);
            }
        }
        assert!(criss_cross > pairs / 50, "{criss_cross} of {pairs}");
        assert!(unrelated > pairs / 50, "{unrelated} of {pairs}");
    }

    #[test]
    fn lca_of_criss_cross_merges_is_the_newest_candidate() {
        let mut dag = DagState::initial(0);
        let mut commit = |p, q: Option<CommitId>| dag.add_commit(Some(p), q, 0, 1, String::new());
        let a = commit(CommitId(1), None);
        let b = commit(CommitId(1), None);
        let a_with_b = commit(a, Some(b));
        let b_with_a = commit(b, Some(a));
        // `a` and `b` are both lowest common ancestors.
        assert_eq!(dag.find_lca(a_with_b, b_with_a).unwrap(), b);
        assert_eq!(dag.find_lca(b_with_a, a_with_b).unwrap(), b);
        assert_eq!(dag.find_lca(a_with_b, a).unwrap(), a);
        assert_eq!(dag.find_lca(a, a).unwrap(), a);
    }

    #[test]
    fn lca_visits_only_commits_since_the_fork() {
        for history in [10, 1_000, 100_000] {
            let mut dag = DagState::initial(0);
            let grow = |dag: &mut DagState, mut head, n| {
                for _ in 0..n {
                    head = dag.add_commit(Some(head), None, 0, 1, String::new());
                }
                head
            };
            let fork = grow(&mut dag, CommitId(1), history);
            assert_eq!(dag.walk_to_lca(fork, fork), (Some(fork), 1));
            let main = grow(&mut dag, fork, 5);
            let agent = grow(&mut dag, fork, 3);
            assert_eq!(dag.walk_to_lca(main, agent), (Some(fork), 9));
            // After a merge, only what is newer than the merged commit counts.
            let merged = dag.add_commit(Some(main), Some(agent), 0, 1, String::new());
            let main = grow(&mut dag, merged, 2);
            let next = grow(&mut dag, agent, 2);
            let (lca, visited) = dag.walk_to_lca(main, next);
            assert_eq!(lca, Some(agent));
            assert_eq!(visited, 2 + 2 + 1 + 1);
        }

        // Every commit has two children and two parents: visiting per path would never end.
        let mut dag = DagState::initial(0);
        let (mut a, mut b) = (CommitId(1), CommitId(1));
        for _ in 0..1_000 {
            let next = dag.add_commit(Some(a), Some(b), 0, 1, String::new());
            b = dag.add_commit(Some(b), Some(a), 0, 1, String::new());
            a = next;
        }
        let other = dag.add_commit(Some(CommitId(1)), None, 0, 1, String::new());
        assert_eq!(dag.walk_to_lca(a, other).0, Some(CommitId(1)));
        assert!(dag.walk_to_lca(a, other).1 <= dag.commits.len());
    }

    #[test]
    fn what_a_restore_undid_stays_until_it_is_too_old() {
        let mut dag = DagState::initial(0);
        let commit = |dag: &mut DagState, t| {
            let head = dag.branches["main"].head;
            let id = dag.add_commit(Some(head), None, 0, t, String::new());
            dag.branches.get_mut("main").unwrap().head = id;
            id
        };
        let start = commit(&mut dag, 10);
        let first = commit(&mut dag, 20);
        let restored = dag.add_restore("main", start, 30, String::new()).unwrap();
        let second = commit(&mut dag, 40);
        // This undoes the first restore too.
        let again = dag.add_restore("main", first, 50, String::new()).unwrap();
        assert_eq!(dag.find_lca(again, second).unwrap(), start);

        let bytes = dag.encode();
        let mut dag = DagState::decode(&bytes).unwrap();
        assert_eq!(dag.undone.len(), 2);
        assert_eq!(dag.reachable_commits(&[]).len(), dag.commits.len());
        let history = |dag: &DagState| {
            let times = [10, 20, 30, 40, 50];
            times.map(|t| dag.commit_at("main", t).ok())
        };
        let all = [start, first, restored, second, again].map(Some);
        assert_eq!(history(&dag), all);

        dag.prune_history(35, &[]);
        assert_eq!(history(&dag), [None, None, None, all[3], all[4]]);
        assert_eq!(dag.commit_at("main", 35).unwrap(), restored);
        assert_eq!(dag.undone.len(), 1);
        dag.prune_history(50, &[]);
        assert_eq!((dag.undone.len(), dag.commits.len()), (0, 1));
        assert_eq!(dag.commit_at("main", 50).unwrap(), again);
    }

    #[test]
    fn repeated_merges_collapse() {
        let mut dag = DagState::initial(0);
        let mut head = CommitId(1);
        for t in 1..50 {
            let side = dag.add_commit(Some(head), None, 0, t, String::new());
            let other = dag.add_commit(Some(head), None, 0, t, String::new());
            head = dag.add_commit(Some(other), Some(side), 0, t, String::new());
        }
        dag.branches.get_mut("main").unwrap().head = head;
        dag.prune_history(1_000, &[]);
        assert_eq!(dag.commits.len(), 1);
        assert_eq!(dag.commit(head).unwrap().parent, None);
    }

    #[test]
    fn branch_ids_survive_encoding_and_are_assigned_to_older_data() {
        let mut dag = DagState::initial(5);
        dag.branches.insert(
            "agent".into(),
            BranchInfo {
                name: "agent".into(),
                head: CommitId(1),
                created_at_ms: 5,
                id: 7,
                catalog: CatalogVersion::default(),
            },
        );
        dag.next_branch_id = 8;
        let bytes = dag.encode();
        let back = DagState::decode(&bytes).unwrap();
        assert_eq!((back.branches["agent"].id, back.next_branch_id), (7, 8));

        // Data written before branch ids existed ends 8 bytes per branch + 24 bytes earlier.
        let old = DagState::decode(&bytes[..bytes.len() - 40]).unwrap();
        assert_eq!(old.branches["agent"].id, 1);
        assert_eq!(old.branches["main"].id, 2);
        assert_eq!(old.next_branch_id, 3);
    }

    #[test]
    fn pruning_only_deleted_branch_does_not_advance_history_floor() {
        let mut dag = DagState::initial(100);
        // Ephemeral branch gets a commit and is deleted; `main` still has full history from 100.
        let eph = dag.add_commit(Some(CommitId(1)), None, 0, 1_000, String::new());
        assert_eq!(dag.commits.len(), 2);
        let removed = dag.prune_history(800, &[]);
        assert_eq!(removed, 1);
        assert!(!dag.commits.contains_key(&eph.0));
        assert_eq!(
            dag.history_floor_ms, 0,
            "pruning unreachable deleted-branch commits must not advance history_floor_ms"
        );
        assert_eq!(dag.commit_at("main", 500).unwrap(), CommitId(1));

        // Dropping a reachable `undone` edge whose target survives on another branch MUST advance
        // `history_floor_ms`, because `commit_at("main", ...)` can no longer traverse it.
        let c2 = dag.add_commit(Some(CommitId(1)), None, 0, 200, String::new());
        dag.branches.get_mut("main").unwrap().head = c2;
        dag.branches.insert(
            "keep".into(),
            BranchInfo {
                name: "keep".into(),
                head: c2,
                created_at_ms: 200,
                id: 2,
                catalog: CatalogVersion::default(),
            },
        );
        dag.add_restore("main", CommitId(1), 300, String::new())
            .unwrap();
        assert_eq!(dag.undone.len(), 1);
        let removed = dag.prune_history(300, &[]);
        assert_eq!(removed, 0);
        assert!(dag.undone.is_empty());
        assert_eq!(dag.history_floor_ms, 300);
    }

    #[test]
    fn tiered_retention_for_window_scales_cleanly() {
        let min = Duration::from_secs(60);
        let hour = Duration::from_secs(3600);
        let day = Duration::from_secs(24 * 3600);

        let zero = TieredRetention::for_window(Duration::ZERO);
        assert_eq!(zero.full_window, Duration::ZERO);
        assert!(zero.tiers.is_empty());
        assert_eq!(zero.max_age(), Duration::ZERO);

        let short = TieredRetention::for_window(Duration::from_secs(120));
        assert_eq!(short.full_window, Duration::from_secs(120));
        assert!(short.tiers.is_empty());
        assert_eq!(short.max_age(), Duration::from_secs(120));

        let mid = TieredRetention::for_window(6 * hour);
        assert_eq!(mid.full_window, 5 * min);
        assert_eq!(mid.tiers.len(), 1);
        assert_eq!(mid.tiers[0].max_age, 6 * hour);
        assert_eq!(mid.tiers[0].interval, min);
        assert_eq!(mid.max_age(), 6 * hour);

        let def = TieredRetention::default_pitr();
        assert_eq!(def.full_window, 5 * min);
        assert_eq!(def.tiers.len(), 2);
        assert_eq!(
            def.tiers[0],
            RetentionTier {
                max_age: day,
                interval: min
            }
        );
        assert_eq!(
            def.tiers[1],
            RetentionTier {
                max_age: 7 * day,
                interval: hour,
            }
        );
        assert!(def.preserve_ddl);
        assert_eq!(def.max_age(), 7 * day);

        // Unsorted and duplicate tiers normalize deterministically, keeping the finest interval.
        let messy = TieredRetention {
            full_window: 5 * min,
            tiers: vec![
                RetentionTier {
                    max_age: 7 * day,
                    interval: hour,
                },
                RetentionTier {
                    max_age: 2 * min,
                    interval: Duration::from_secs(10),
                },
                RetentionTier {
                    max_age: day,
                    interval: 5 * min,
                },
                RetentionTier {
                    max_age: day,
                    interval: min,
                },
            ],
            preserve_ddl: true,
        };
        let (full_ms, tiers, max_ms) = messy.normalized_ms();
        assert_eq!(full_ms, 5 * 60_000);
        assert_eq!(
            tiers,
            vec![(24 * 3_600_000, 60_000), (7 * 24 * 3_600_000, 3_600_000)]
        );
        assert_eq!(max_ms, 7 * 24 * 3_600_000);
    }

    #[test]
    fn is_ddl_message_identifies_schema_changes() {
        for ddl in [
            "CREATE TABLE public.orders",
            "ALTER TABLE orders",
            "ALTER TYPE",
            "DROP INDEX idx_orders",
            "DROP SEQUENCE",
            "TRUNCATE TABLE",
            "DDL: custom migration",
            "  create view v",
        ] {
            assert!(is_ddl_message(ddl), "expected DDL: {ddl}");
        }
        for non_ddl in [
            "",
            "INSERT",
            "INSERT INTO orders",
            "UPDATE",
            "DELETE FROM orders",
            "COMMIT",
            "initial commit",
            "restore main",
            "reset main",
            "merge dev into main",
            "sequences",
        ] {
            assert!(!is_ddl_message(non_ddl), "expected non-DDL: {non_ddl}");
        }
    }

    #[test]
    fn prune_history_tiered_exact_thinning_and_preservations() {
        const SEC: u64 = 1_000;
        const MIN: u64 = 60 * SEC;
        const HOUR: u64 = 60 * MIN;
        const DAY: u64 = 24 * HOUR;

        // Place `now_ms` at an exact hour boundary 10 days after epoch base.
        let base = 1_700_000_000_000u64 - (1_700_000_000_000u64 % HOUR);
        let now_ms = base + 10 * DAY;
        let mut dag = DagState::initial(base);
        let add = |dag: &mut DagState, head: &mut CommitId, ts: u64, msg: &str| {
            let id = dag.add_commit(Some(*head), None, 0, ts, msg.to_string());
            *head = id;
            id
        };
        let mut head = CommitId(1);

        // 1. Days 0..8 (10d ago .. 2d ago): 1 commit per hour (192 commits).
        let mut snapshot_commit = CommitId(1);
        let mut pinned_commit = CommitId(1);
        let mut feat_fork = CommitId(1);
        for h in 1..=(8 * 24) {
            let ts = base + h * HOUR;
            let id = add(&mut dag, &mut head, ts, "INSERT");
            if h == 24 {
                // 9 days old -> pinned reader
                pinned_commit = id;
            }
            if h == 48 {
                // 8 days old -> named snapshot
                snapshot_commit = id;
            }
            if h == 7 * 24 {
                // 3 days old -> branch fork LCA
                feat_fork = id;
            }
        }

        // Insert a DDL commit inside the 1h tier (2 days + 15 min ago, mid-bucket).
        let ddl_ts = now_ms - 2 * DAY + 15 * MIN;
        let ddl_commit = add(&mut dag, &mut head, ddl_ts, "CREATE TABLE public.audit_log");

        // 2. Last 48 hours (48h ago .. 10m ago): 1 commit per minute.
        let mut restore_target = CommitId(1);
        let mut restore_id = CommitId(1);
        let mut restore_undone = CommitId(1);
        for m in 1..(48 * 60 - 10) {
            let ts = (now_ms - 48 * HOUR) + m * MIN;
            if ts <= ddl_ts {
                continue;
            }
            let id = add(&mut dag, &mut head, ts, "UPDATE");
            if m == 35 * 60 {
                restore_target = id;
            }
            if m == 36 * 60 {
                // 12 hours ago: restore `main` back to `restore_target`.
                dag.branches.get_mut("main").unwrap().head = id;
                restore_undone = id;
                restore_id = dag
                    .add_restore("main", restore_target, ts + 500, "restore main".into())
                    .unwrap();
                head = restore_id;
            }
        }

        // 3. Last 10 minutes: 1 commit per second (600 commits).
        for s in 1..=600 {
            let ts = (now_ms - 10 * MIN) + s * SEC;
            add(&mut dag, &mut head, ts, "INSERT");
        }
        let main_head = head;
        dag.branches.get_mut("main").unwrap().head = main_head;

        // Add snapshot, secondary branch `feat` with its own commits in the 1h tier, and an
        // unreachable deleted-branch commit inside `full_window`.
        dag.snapshots.insert(
            "old_snap".into(),
            SnapshotInfo {
                name: "old_snap".into(),
                commit: snapshot_commit,
                created_at_ms: base + 48 * HOUR,
            },
        );
        let feat_c1 = dag.add_commit(
            Some(feat_fork),
            None,
            0,
            now_ms - 2 * DAY + 5 * MIN,
            "INSERT".into(),
        );
        let feat_c2 = dag.add_commit(
            Some(feat_c1),
            None,
            0,
            now_ms - 2 * DAY + 40 * MIN,
            "INSERT".into(),
        );
        let feat_head = dag.add_commit(Some(feat_c2), None, 0, now_ms - 30 * HOUR, "INSERT".into());
        dag.branches.insert(
            "feat".into(),
            BranchInfo {
                name: "feat".into(),
                head: feat_head,
                created_at_ms: now_ms - 3 * DAY,
                id: 2,
                catalog: CatalogVersion::default(),
            },
        );
        let unreachable_recent =
            dag.add_commit(Some(main_head), None, 0, now_ms - 10 * SEC, "INSERT".into());

        let policy = TieredRetention::default_pitr();
        let oldest_cutoff = now_ms - 7 * DAY;
        let expected_anchor = dag.commit_at("main", oldest_cutoff).unwrap();
        let lca_before = dag.find_lca(main_head, feat_head).unwrap();
        assert_eq!(lca_before, feat_fork);

        let before_count = dag.commits.len();
        let removed = dag.prune_history_tiered(now_ms, &policy, &[pinned_commit]);
        assert!(
            removed > 1_500,
            "expected heavy thinning, removed {removed} of {before_count}"
        );

        // Must immediately drop unreachable commits even inside `full_window`.
        assert!(!dag.commits.contains_key(&unreachable_recent.0));

        // Always-kept invariants:
        assert!(dag.commits.contains_key(&main_head.0));
        assert!(dag.commits.contains_key(&feat_head.0));
        assert!(dag.commits.contains_key(&snapshot_commit.0));
        assert!(dag.commits.contains_key(&pinned_commit.0));
        assert!(dag.commits.contains_key(&feat_fork.0));
        assert!(dag.commits.contains_key(&ddl_commit.0));
        assert!(dag.commits.contains_key(&restore_id.0));
        assert!(dag.commits.contains_key(&restore_undone.0));
        assert!(dag.commits.contains_key(&expected_anchor.0));
        assert_eq!(
            dag.commit_at("main", oldest_cutoff).unwrap(),
            expected_anchor
        );
        assert_eq!(dag.find_lca(main_head, feat_head).unwrap(), lca_before);
        assert_eq!(dag.history_floor_ms, oldest_cutoff);

        // Verify per-zone commit counts on `main`:
        let main_ts: Vec<u64> = dag
            .commits
            .values()
            .filter(|c| c.id != feat_c2 && c.id != feat_head)
            .map(|c| c.timestamp_ms)
            .collect();
        let full_window_count = main_ts.iter().filter(|&&t| t >= now_ms - 5 * MIN).count();
        let tier_1m_count = main_ts
            .iter()
            .filter(|&&t| t >= now_ms - DAY && t < now_ms - 5 * MIN)
            .count();
        let tier_1h_count = main_ts
            .iter()
            .filter(|&&t| t >= now_ms - 7 * DAY && t < now_ms - DAY)
            .count();
        let expired_count = main_ts.iter().filter(|&&t| t < now_ms - 7 * DAY).count();

        // Full window: all 301 commits from [now - 5m ..= now].
        assert_eq!(full_window_count, 301);
        // 1-minute tier (5m .. 24h): ~1,435 minutes (+1 for restore/undone pair).
        assert!(
            (1_430..=1_445).contains(&tier_1m_count),
            "tier_1m_count={tier_1m_count}"
        );
        // 1-hour tier (24h .. 7d): 6 * 24 = 144 hours (+DDL + LCA + anchor).
        assert!(
            (143..=150).contains(&tier_1h_count),
            "tier_1h_count={tier_1h_count}"
        );
        // Beyond 7d: only snapshot + pinned (anchor is at exact 7d boundary).
        assert_eq!(expired_count, 2, "only snapshot + pinned should remain >7d");

        // Idempotence: a second run at the same `now_ms` removes 0 commits.
        assert_eq!(
            dag.prune_history_tiered(now_ms, &policy, &[pinned_commit]),
            0
        );

        // When `preserve_ddl = false`, the mid-bucket DDL commit IS thinned out.
        let mut no_ddl_policy = policy.clone();
        no_ddl_policy.preserve_ddl = false;
        dag.prune_history_tiered(now_ms, &no_ddl_policy, &[pinned_commit]);
        assert!(!dag.commits.contains_key(&ddl_commit.0));
    }

    #[test]
    fn prune_history_tiered_randomized_dag_invariants() {
        use rand::{Rng, SeedableRng, rngs::StdRng, seq::IteratorRandom};

        for seed in 0..200 {
            let mut rng = StdRng::seed_from_u64(seed ^ 0x5EED_71E2);
            let mut dag = DagState::initial(1_000);
            let mut now_ms = 1_000u64;
            let mut names = 0u32;
            let mut snap_n = 0u32;

            for step in 1..rng.random_range(40..220) {
                let what = format!("seed {seed} step {step}");
                // Advance time mostly forward (sometimes small steps, sometimes big jumps), with
                // occasional backwards clock skew.
                match rng.random_range(0..20) {
                    0 => now_ms = now_ms.saturating_sub(rng.random_range(1..15)),
                    1..4 => now_ms += rng.random_range(20..80),
                    _ => now_ms += rng.random_range(0..6),
                }

                let any_commit = CommitId(*dag.commits.keys().choose(&mut rng).unwrap());
                let mut pick = || dag.branches.values().choose(&mut rng).unwrap().clone();
                let (x, y) = (pick(), pick());
                let msg = if rng.random_bool(0.08) {
                    "CREATE TABLE t".to_string()
                } else {
                    "INSERT".to_string()
                };

                let new_head = match rng.random_range(0..100) {
                    0..45 => Some(dag.add_commit(Some(x.head), None, 0, now_ms, msg)),
                    45..62 => Some(dag.add_commit(Some(x.head), Some(y.head), 0, now_ms, msg)),
                    62..66 => {
                        let restored =
                            dag.add_restore(&x.name, any_commit, now_ms, "restore".into());
                        Some(restored.unwrap())
                    }
                    66..74 => {
                        names += 1;
                        let name = format!("b{names}");
                        dag.branches.insert(
                            name.clone(),
                            BranchInfo {
                                name,
                                head: any_commit,
                                created_at_ms: now_ms,
                                id: u64::from(names) + 1,
                                catalog: CatalogVersion::default(),
                            },
                        );
                        None
                    }
                    74..78 => {
                        if x.name != "main" {
                            dag.branches.remove(&x.name);
                        }
                        None
                    }
                    78..82 => {
                        snap_n += 1;
                        let sname = format!("s{snap_n}");
                        dag.snapshots.insert(
                            sname.clone(),
                            SnapshotInfo {
                                name: sname,
                                commit: any_commit,
                                created_at_ms: now_ms,
                            },
                        );
                        None
                    }
                    82..84 => {
                        if let Some(k) = dag.snapshots.keys().choose(&mut rng).cloned() {
                            dag.snapshots.remove(&k);
                        }
                        None
                    }
                    84..96 => {
                        let policy = TieredRetention {
                            full_window: Duration::from_millis(rng.random_range(0..=30)),
                            tiers: vec![
                                RetentionTier {
                                    max_age: Duration::from_millis(rng.random_range(10..=120)),
                                    interval: Duration::from_millis(rng.random_range(5..=25)),
                                },
                                RetentionTier {
                                    max_age: Duration::from_millis(rng.random_range(60..=300)),
                                    interval: Duration::from_millis(rng.random_range(20..=60)),
                                },
                            ],
                            preserve_ddl: rng.random_bool(0.5),
                        };
                        let pinned = vec![any_commit];
                        let heads: Vec<CommitId> = dag.branches.values().map(|b| b.head).collect();
                        let bases = |d: &DagState| -> Vec<Option<CommitId>> {
                            heads
                                .iter()
                                .flat_map(|a| heads.iter().map(move |b| (a, b)))
                                .map(|(a, b)| d.find_lca(*a, *b).ok())
                                .collect()
                        };
                        let lca_before = bases(&dag);

                        dag.prune_history_tiered(now_ms, &policy, &pinned);

                        assert_eq!(lca_before, bases(&dag), "{what}: tiered prune moved LCA");
                        assert_parents_are_older(&dag, &what);

                        // Every branch head, snapshot, and pinned commit must survive.
                        for b in dag.branches.values() {
                            assert!(dag.commits.contains_key(&b.head.0), "{what}: missing head");
                        }
                        for s in dag.snapshots.values() {
                            assert!(
                                dag.commits.contains_key(&s.commit.0),
                                "{what}: missing snapshot"
                            );
                        }
                        for p in &pinned {
                            assert!(dag.commits.contains_key(&p.0), "{what}: missing pinned");
                        }
                        // No dangling parent or undone links.
                        for c in dag.commits.values() {
                            if let Some(p) = c.parent {
                                assert!(dag.commits.contains_key(&p.0), "{what}: dangling parent");
                            }
                            if let Some(p2) = c.second_parent {
                                assert!(
                                    dag.commits.contains_key(&p2.0),
                                    "{what}: dangling second_parent"
                                );
                            }
                        }
                        for (r, h) in &dag.undone {
                            assert!(
                                dag.commits.contains_key(&r.0) && dag.commits.contains_key(&h.0),
                                "{what}: dangling undone"
                            );
                        }

                        // Idempotence at the same `now_ms`.
                        let undone_len = dag.undone.len();
                        let second = dag.prune_history_tiered(now_ms, &policy, &pinned);
                        assert_eq!(second, 0, "{what}: not idempotent");
                        assert_eq!(
                            dag.undone.len(),
                            undone_len,
                            "{what}: undone not idempotent"
                        );

                        // Soundness of `next_tiered_expiry_ms`: advancing to any time strictly
                        // before `next_expiry` must remove 0 commits and 0 undone edges!
                        let next_expiry = dag.next_tiered_expiry_ms(now_ms, &policy);
                        if next_expiry > now_ms + 1 && next_expiry < u64::MAX {
                            let probe = next_expiry - 1;
                            let mut cloned = dag.clone();
                            let probe_removed =
                                cloned.prune_history_tiered(probe, &policy, &pinned);
                            assert_eq!(
                                probe_removed, 0,
                                "{what}: next_tiered_expiry_ms={next_expiry} unsound at {probe} (now={now_ms})"
                            );
                            assert_eq!(
                                cloned.undone.len(),
                                dag.undone.len(),
                                "{what}: undone dropped before next_tiered_expiry_ms={next_expiry} at {probe}"
                            );
                        }
                        None
                    }
                    _ => {
                        dag = DagState::decode(&dag.encode()).unwrap();
                        None
                    }
                };
                if let Some(head) = new_head {
                    dag.branches.get_mut(&x.name).unwrap().head = head;
                }
                assert_parents_are_older(&dag, &what);
            }
        }
    }

    #[test]
    fn prune_history_tiered_deduplicated_multi_branch_matches_exact_buckets() {
        const SEC: u64 = 1_000;
        const MIN: u64 = 60 * SEC;

        let base = 1_700_000_000_000u64 - (1_700_000_000_000u64 % MIN);
        let mut dag = DagState::initial(base);
        let mut head = CommitId(1);
        // 60 minutes of shared monotonic history (4 commits per minute = 240 commits).
        let mut fork_mid_bucket = CommitId(1);
        for m in 0..60u64 {
            for q in 0..4u64 {
                let ts = base + m * MIN + q * 15 * SEC;
                head = dag.add_commit(Some(head), None, 0, ts, "INSERT".into());
                if m == 20 && q == 1 {
                    fork_mid_bucket = head;
                }
            }
        }
        dag.branches.get_mut("main").unwrap().head = head;

        // Fork 60 preview branches from both the shared tip and a mid-bucket commit.
        for i in 0..60u64 {
            let parent = if i % 2 == 0 { head } else { fork_mid_bucket };
            let b_head = dag.add_commit(
                Some(parent),
                None,
                0,
                base + 60 * MIN + i * SEC,
                "INSERT".into(),
            );
            let name = format!("preview_{i:02}");
            dag.branches.insert(
                name.clone(),
                BranchInfo {
                    name,
                    head: b_head,
                    created_at_ms: base + 60 * MIN,
                    id: i + 2,
                    catalog: CatalogVersion::default(),
                },
            );
        }

        let now_ms = base + 90 * MIN;
        let policy = TieredRetention {
            full_window: Duration::from_secs(5 * 60),
            tiers: vec![RetentionTier {
                max_age: Duration::from_secs(24 * 3600),
                interval: Duration::from_secs(60),
            }],
            preserve_ddl: true,
        };

        let removed = dag.prune_history_tiered(now_ms, &policy, &[]);
        assert!(
            removed >= 170,
            "expected shared linear history thinned: {removed}"
        );
        // Fork point + all 61 branch heads + 1 winner per minute on shared prefix survive.
        assert!(dag.commits.contains_key(&fork_mid_bucket.0));
        for b in dag.branches.values() {
            assert!(dag.commits.contains_key(&b.head.0));
        }
        // Idempotent on second call.
        assert_eq!(dag.prune_history_tiered(now_ms, &policy, &[]), 0);
    }

    /// Reference implementation of `prune_history_tiered` without `visited_clean` deduplication.
    fn prune_history_tiered_reference(
        dag: &mut DagState,
        now_ms: u64,
        policy: &TieredRetention,
        pinned: &[CommitId],
    ) -> usize {
        let (full_window_ms, tiers, max_age_ms) = policy.normalized_ms();
        let oldest_cutoff_ms = now_ms.saturating_sub(max_age_ms);
        let full_cutoff_ms = now_ms.saturating_sub(full_window_ms);

        let reachable_before = dag.reachable_commits(pinned);
        let undone_before_reachable = dag
            .undone
            .keys()
            .filter(|r| reachable_before.contains(r))
            .count();
        let reachable = dag.reachable_commits_after(pinned, oldest_cutoff_ms);

        let mut keep: HashSet<CommitId> = dag
            .commits
            .values()
            .filter(|c| c.timestamp_ms >= full_cutoff_ms && reachable.contains(&c.id))
            .map(|c| c.id)
            .chain(dag.branches.values().map(|b| b.head))
            .chain(dag.snapshots.values().map(|s| s.commit))
            .chain(pinned.iter().copied())
            .collect();

        if policy.preserve_ddl {
            for c in dag.commits.values() {
                if c.timestamp_ms >= oldest_cutoff_ms
                    && reachable.contains(&c.id)
                    && is_ddl_message(&c.message)
                {
                    keep.insert(c.id);
                }
            }
        }
        for (&restore, &head) in &dag.undone {
            if reachable.contains(&restore)
                && dag
                    .commits
                    .get(&restore.0)
                    .is_some_and(|n| n.timestamp_ms > oldest_cutoff_ms)
            {
                keep.insert(restore);
                if reachable.contains(&head) {
                    keep.insert(head);
                }
            }
        }
        dag.keep_cutoff_anchors(oldest_cutoff_ms, &mut keep);

        if !tiers.is_empty() {
            for b in dag.branches.values() {
                let mut buckets: HashMap<(usize, u64), (u64, CommitId)> = HashMap::new();
                let mut cur = Some(b.head);
                while let Some(node) = cur.and_then(|c| dag.commits.get(&c.0)) {
                    if node.timestamp_ms <= oldest_cutoff_ms {
                        break;
                    }
                    if node.timestamp_ms < full_cutoff_ms {
                        let age_ms = now_ms.saturating_sub(node.timestamp_ms);
                        let tier_idx =
                            tiers.partition_point(|&(tier_max_age_ms, _)| age_ms > tier_max_age_ms);
                        if let Some(&(_, interval_ms)) = tiers.get(tier_idx) {
                            let Some(bucket) = node.timestamp_ms.checked_div(interval_ms) else {
                                keep.insert(node.id);
                                cur = dag.previous(node);
                                continue;
                            };
                            let candidate = (node.timestamp_ms, node.id);
                            buckets
                                .entry((tier_idx, bucket))
                                .and_modify(|best| {
                                    if candidate > *best {
                                        *best = candidate;
                                    }
                                })
                                .or_insert(candidate);
                        }
                    }
                    cur = dag.previous(node);
                }
                keep.extend(buckets.values().map(|&(_, id)| id));
            }
        }

        dag.prune_to_keep(
            oldest_cutoff_ms,
            &reachable_before,
            undone_before_reachable,
            &keep,
        )
    }

    #[test]
    fn prune_history_tiered_matches_naive_reference_on_random_dags() {
        use rand::{Rng, SeedableRng, rngs::StdRng, seq::IteratorRandom};

        for allow_backwards in [false, true] {
            for seed in 0..80u64 {
                let mut rng = StdRng::seed_from_u64(
                    seed ^ if allow_backwards {
                        0xBAD_C10C
                    } else {
                        0x600D_C10C
                    },
                );
                let mut dag = DagState::initial(1_000);
                let mut now_ms = 1_000u64;
                let mut names = 0u32;

                for step in 1..rng.random_range(40..180) {
                    if allow_backwards && rng.random_bool(0.15) {
                        now_ms = now_ms.saturating_sub(rng.random_range(1..20));
                    } else if rng.random_bool(0.15) {
                        now_ms += rng.random_range(15..60);
                    } else {
                        now_ms += rng.random_range(0..6);
                    }

                    let any = CommitId(*dag.commits.keys().choose(&mut rng).unwrap());
                    let mut pick = || dag.branches.values().choose(&mut rng).unwrap().clone();
                    let (x, y) = (pick(), pick());
                    let msg = if rng.random_bool(0.05) {
                        "ALTER TABLE t ADD COLUMN x INT".to_string()
                    } else {
                        String::new()
                    };

                    match rng.random_range(0..100) {
                        0..45 => {
                            let h = dag.add_commit(Some(x.head), None, 0, now_ms, msg);
                            dag.branches.get_mut(&x.name).unwrap().head = h;
                        }
                        45..58 => {
                            let h = dag.add_commit(Some(x.head), Some(y.head), 0, now_ms, msg);
                            dag.branches.get_mut(&x.name).unwrap().head = h;
                        }
                        58..63 => {
                            let _ = dag.add_restore(&x.name, any, now_ms, "restore".into());
                        }
                        63..82 => {
                            names += 1;
                            let name = format!("b{names}");
                            let fork_head = dag.add_commit(Some(any), None, 0, now_ms, msg);
                            dag.branches.insert(
                                name.clone(),
                                BranchInfo {
                                    name,
                                    head: fork_head,
                                    created_at_ms: now_ms,
                                    id: u64::from(names) + 1,
                                    catalog: CatalogVersion::default(),
                                },
                            );
                        }
                        82..87 if x.name != "main" => {
                            dag.branches.remove(&x.name);
                        }
                        _ => {
                            let policy = TieredRetention {
                                full_window: Duration::from_millis(rng.random_range(0..=40)),
                                tiers: vec![
                                    RetentionTier {
                                        max_age: Duration::from_millis(rng.random_range(10..=120)),
                                        interval: Duration::from_millis(rng.random_range(5..=20)),
                                    },
                                    RetentionTier {
                                        max_age: Duration::from_millis(rng.random_range(60..=300)),
                                        interval: Duration::from_millis(rng.random_range(15..=50)),
                                    },
                                ],
                                preserve_ddl: rng.random_bool(0.5),
                            };
                            let pinned = vec![any];
                            let mut expected = dag.clone();
                            let r_actual = dag.prune_history_tiered(now_ms, &policy, &pinned);
                            let r_expected = prune_history_tiered_reference(
                                &mut expected,
                                now_ms,
                                &policy,
                                &pinned,
                            );
                            assert_eq!(
                                r_actual, r_expected,
                                "backwards={allow_backwards} seed={seed} step={step}: removed count"
                            );
                            let actual_shape: Vec<_> = dag
                                .commits
                                .values()
                                .map(|c| (c.id, c.parent, c.second_parent))
                                .collect();
                            let expected_shape: Vec<_> = expected
                                .commits
                                .values()
                                .map(|c| (c.id, c.parent, c.second_parent))
                                .collect();
                            assert_eq!(
                                actual_shape, expected_shape,
                                "backwards={allow_backwards} seed={seed} step={step}: commits differ"
                            );
                            assert_eq!(dag.undone, expected.undone);
                            assert_eq!(dag.history_floor_ms, expected.history_floor_ms);
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn prune_history_tiered_many_branches_in_full_window_matches_reference() {
        const SEC: u64 = 1_000;
        let base = 1_700_000_000_000u64;
        let mut dag = DagState::initial(base);
        let mut head = CommitId(1);
        let mut ids = vec![head];
        for i in 1..=2_000u64 {
            head = dag.add_commit(Some(head), None, 0, base + i * 10, String::new());
            ids.push(head);
        }
        dag.branches.get_mut("main").unwrap().head = head;
        // 500 branches forked across the shared history, all within `full_window`.
        for b in 0..500usize {
            let fork = ids[(b * 4).min(ids.len() - 1)];
            let bh = dag.add_commit(Some(fork), None, 0, base + 20_000 + b as u64, String::new());
            let name = format!("br_{b:04}");
            dag.branches.insert(
                name.clone(),
                BranchInfo {
                    name,
                    head: bh,
                    created_at_ms: base + 20_000,
                    id: b as u64 + 2,
                    catalog: CatalogVersion::default(),
                },
            );
        }
        let policy = TieredRetention::default_pitr();
        let now_ms = base + 30 * SEC; // All commits inside 5m full_window
        let mut expected = dag.clone();
        assert_eq!(dag.prune_history_tiered(now_ms, &policy, &[]), 0);
        assert_eq!(
            prune_history_tiered_reference(&mut expected, now_ms, &policy, &[]),
            0
        );
        assert_eq!(dag.commits.len(), expected.commits.len());
    }
}
