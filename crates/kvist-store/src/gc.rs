//! What GC remembers from one run to the next, so that it only has to look at what changed.
//!
//! Trees share most of their pages, and a page never changes once it belongs to a commit. So the
//! number of places that refer to each page is all it takes to know which pages a dropped commit
//! leaves behind: reading the pages of new commits and those that become unused is enough.

use std::panic::resume_unwind;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering::Relaxed};

use crate::btree::linked_pages;
use crate::cache::{FxHashMap, PageCache};
use crate::dag::{CommitId, TieredRetention};
use crate::error::{Result, StoreError};
use crate::io::StorageIo;
use crate::memory;
use crate::page::PageId;

/// Which commits to forget.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Prune {
    Nothing,
    /// Those that no branch, snapshot or reader can reach.
    Unreachable,
    /// Those before `cutoff_ms`, evaluated at wall-clock `now_ms`.
    /// See [`crate::dag::DagState::prune_history`].
    Before {
        cutoff_ms: u64,
        now_ms: u64,
    },
    /// Tiered recovery-point thinning at `now_ms`. See [`crate::dag::DagState::prune_history_tiered`].
    Tiered {
        now_ms: u64,
        policy: TieredRetention,
    },
}

/// Snapshot of write-side state used to decide whether a prune can be skipped without walking.
pub(crate) struct PruneCheck<'a> {
    pub lsn: u64,
    /// Incremented on any DAG mutation other than a monotonic linear `CommitBatch`.
    pub prune_epoch: u64,
    /// Minimum timestamp of commits added (and their parents) since the last full prune, or
    /// `u64::MAX` if no commits were added.
    pub min_commit_ts: u64,
    /// Maximum timestamp of commits added since the last full prune, or `0` if none.
    pub max_commit_ts: u64,
    pub pinned: &'a FxHashMap<CommitId, usize>,
}

/// The state after the last time that commits were pruned.
pub(crate) struct Pruned {
    pub how: Prune,
    /// Every change of a branch, snapshot or commit is in the WAL.
    pub lsn: u64,
    /// `WriteState::prune_epoch` when this prune ran.
    pub prune_epoch: u64,
    /// Commits that may only have been kept because someone was reading them.
    pub pinned: Vec<CommitId>,
    /// For [`Prune::Before`]: the time of the oldest commit that was too young.
    /// For [`Prune::Tiered`]: the earliest wall-clock `now_ms` at which any surviving commit
    /// could cross a tier or retention boundary.
    pub next_expiry_ms: u64,
}

impl Pruned {
    /// Whether pruning again is sure to remove nothing.
    fn covers(&self, how: &Prune, check: &PruneCheck<'_>) -> bool {
        if self.prune_epoch != check.prune_epoch
            || !self.pinned.iter().all(|c| check.pinned.contains_key(c))
        {
            return false;
        }
        let no_new_commits = check.lsn == self.lsn;
        match (&self.how, how) {
            (
                Prune::Unreachable | Prune::Before { .. } | Prune::Tiered { .. },
                Prune::Unreachable,
            ) => true,
            (
                Prune::Before {
                    cutoff_ms: last_cutoff,
                    now_ms: last_now,
                },
                Prune::Before { cutoff_ms, now_ms },
            ) => {
                if *cutoff_ms < *last_cutoff || *now_ms < *last_now {
                    return false;
                }
                let old_safe = *cutoff_ms == *last_cutoff || *cutoff_ms < self.next_expiry_ms;
                if no_new_commits {
                    old_safe
                } else {
                    old_safe && check.min_commit_ts > *cutoff_ms && check.max_commit_ts <= *now_ms
                }
            }
            (
                Prune::Tiered {
                    now_ms: last_now,
                    policy: last_policy,
                },
                Prune::Tiered { now_ms, policy },
            ) => {
                if last_policy != policy || *now_ms < *last_now {
                    return false;
                }
                let old_safe = *now_ms == *last_now || *now_ms < self.next_expiry_ms;
                if no_new_commits {
                    old_safe
                } else {
                    let (full_window_ms, _, _) = policy.normalized_ms();
                    let full_cutoff_ms = now_ms.saturating_sub(full_window_ms);
                    old_safe
                        && full_window_ms > 0
                        && check.min_commit_ts > full_cutoff_ms
                        && check.max_commit_ts <= *now_ms
                }
            }
            _ => false,
        }
    }
}

/// Maximum off-lock prune planning attempts per `collect_garbage` call before deferring.
pub(crate) const MAX_PLAN_RETRIES: usize = 3;

/// Number of consecutive deferred vacuums before falling back to a locked prune walk so vacuum
/// cannot starve indefinitely under adversarial pin/root churn.
pub(crate) const MAX_CONSECUTIVE_ABORTED_VACUUMS: u32 = 10;

/// Only in memory. The first GC after opening a store looks at everything.
#[derive(Default)]
pub(crate) struct GcState {
    /// `None` if any page could be unused without us knowing.
    pub refs: Option<PageRefs>,
    /// The commits before this one are part of `refs`, unless they were pruned.
    pub counted_until: u64,
    pub pruned: Option<Pruned>,
    /// The last change that was on disk when GC had nothing to do.
    pub durable_lsn: u64,
    /// Consecutive vacuums that gave up after [`MAX_PLAN_RETRIES`] conflicted off-lock plans.
    pub consecutive_aborted_vacuums: u32,
    /// Total deferred vacuums since open (for diagnostics and tests).
    pub aborted_vacuums_total: u64,
}

impl GcState {
    pub fn can_skip(&self, how: &Prune, check: &PruneCheck<'_>) -> bool {
        *how == Prune::Nothing || (self.pruned.as_ref()).is_some_and(|last| last.covers(how, check))
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Pages<'a> {
    pub io: &'a dyn StorageIo,
    pub cache: &'a PageCache,
}

/// How many commits and pages refer to each page.
#[derive(Default)]
pub(crate) struct PageRefs {
    counts: Vec<AtomicU32>,
    /// Number of pages in use.
    used: AtomicUsize,
}

impl PageRefs {
    pub fn is_used(&self, pid: PageId) -> bool {
        (self.counts.get(pid as usize)).is_some_and(|n| n.load(Relaxed) > 0)
    }

    /// Look at the trees of all commits. Pages before `end` are allocated.
    pub fn of_all(pages: Pages<'_>, commits: &[(u64, PageId)], end: PageId) -> Result<Self> {
        let mut refs = Self::default();
        refs.counts.resize_with(end as usize, Default::default);
        let roots: Vec<PageId> = commits.iter().map(|c| c.1).collect();
        refs.for_each(pages, &roots, |refs, pages, root| {
            refs.add(pages, root)?;
            Ok(true)
        })?;
        Ok(refs)
    }

    /// Add the commits from `counted_until` on, and take away those that were dropped. `None` if
    /// starting over is faster, or if something is wrong.
    ///
    /// Commits that came and went in the meantime do not matter: nothing refers to their pages.
    pub fn update(
        mut self,
        pages: Pages<'_>,
        counted_until: u64,
        kept: &[(u64, PageId)],
        dropped: &[(u64, PageId)],
        end: PageId,
    ) -> Option<Self> {
        // Pages that were cut off the end of the file had no references.
        self.counts.resize_with(end as usize, Default::default);
        let is_new = |c: &&(u64, PageId)| c.0 >= counted_until;
        let added: Vec<PageId> = kept.iter().filter(is_new).map(|c| c.1).collect();
        self.for_each(pages, &added, |refs, pages, root| {
            refs.add(pages, root)?;
            Ok(true)
        })
        .ok()?;

        let removed = dropped.iter().filter(|c| !is_new(c));
        let removed: Vec<PageId> = removed.map(|c| c.1).collect();
        let before = self.used.load(Relaxed);
        let finished = self.for_each(pages, &removed, |refs, pages, root| {
            refs.remove(pages, root)?;
            // Otherwise fewer pages stay than we have read already.
            Ok(refs.used.load(Relaxed) >= before / 2)
        });
        finished.ok()?.then_some(self)
    }

    /// Call `f` for all roots, on a few threads if there are many. Stops early, and returns
    /// `false`, when `f` does.
    fn for_each(
        &self,
        pages: Pages<'_>,
        roots: &[PageId],
        f: impl Fn(&Self, Pages<'_>, PageId) -> Result<bool> + Sync,
    ) -> Result<bool> {
        // Neighbours share a lot, and their new pages are next to each other.
        const CHUNK: usize = 64;
        // Leave some for queries. Checksums take most of the time.
        let cores = memory::cores().unwrap_or(1);
        let threads = (cores / 2).clamp(1, 4).min(roots.len().div_ceil(CHUNK));
        let (next, stop) = (AtomicUsize::new(0), AtomicBool::new(false));
        let work = || -> Result<()> {
            while let Some(chunk) = roots.chunks(CHUNK).nth(next.fetch_add(1, Relaxed)) {
                for &root in chunk {
                    if stop.load(Relaxed) {
                        return Ok(());
                    }
                    let res = f(self, pages, root);
                    if !matches!(res, Ok(true)) {
                        stop.store(true, Relaxed);
                        res?;
                    }
                }
            }
            Ok(())
        };
        crate::worker_guard::check_blocking_allowed("gc")?;
        std::thread::scope(|scope| {
            let others: Vec<_> = (1..threads).map(|_| scope.spawn(work)).collect();
            let mut res = work();
            for thread in others {
                let other = thread.join().unwrap_or_else(|e| resume_unwind(e));
                res = res.and(other);
            }
            res
        })?;
        Ok(!stop.into_inner())
    }

    fn count(&self, pid: PageId) -> Result<&AtomicU32> {
        self.counts
            .get(pid as usize)
            .ok_or_else(|| StoreError::CorruptPage {
                page_id: pid,
                reason: "a page in use was never allocated".into(),
            })
    }

    /// Reads the pages that were not in use before.
    fn add(&self, pages: Pages<'_>, root: PageId) -> Result<()> {
        let mut todo = vec![root];
        while let Some(pid) = todo.pop() {
            if pid != 0 && self.count(pid)?.fetch_add(1, Relaxed) == 0 {
                self.used.fetch_add(1, Relaxed);
                linked_pages(&*pages.cache.get_without_caching(pages.io, pid)?, |p| {
                    todo.push(p)
                });
            }
        }
        Ok(())
    }

    /// Reads the pages that are no longer in use.
    fn remove(&self, pages: Pages<'_>, root: PageId) -> Result<()> {
        let mut todo = vec![root];
        while let Some(pid) = todo.pop() {
            if pid == 0 {
                continue;
            }
            match self.count(pid)?.fetch_sub(1, Relaxed) {
                0 => {
                    return Err(StoreError::CorruptPage {
                        page_id: pid,
                        reason: "an unused page is still referred to".into(),
                    });
                }
                1 => {
                    self.used.fetch_sub(1, Relaxed);
                    linked_pages(&*pages.cache.get_without_caching(pages.io, pid)?, |p| {
                        todo.push(p)
                    });
                }
                _ => {}
            }
        }
        Ok(())
    }
}
