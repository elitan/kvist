//! Locks on whole tables, with the modes and conflicts of PostgreSQL.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::{Condvar, Mutex};

use crate::cache::FxHashMap;
use crate::error::StoreError;
use crate::locks::{LOCK_POLL, LockKey, LockTable, WaitsFor};

/// From the weakest to the strongest. Locks of the same owner never conflict.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub enum TableLockMode {
    AccessShare,
    RowShare,
    /// What every write takes.
    RowExclusive,
    ShareUpdateExclusive,
    Share,
    ShareRowExclusive,
    Exclusive,
    AccessExclusive,
}

impl TableLockMode {
    pub fn from_u8(byte: u8) -> Option<Self> {
        Some(match byte {
            0 => Self::AccessShare,
            1 => Self::RowShare,
            2 => Self::RowExclusive,
            3 => Self::ShareUpdateExclusive,
            4 => Self::Share,
            5 => Self::ShareRowExclusive,
            6 => Self::Exclusive,
            7 => Self::AccessExclusive,
            _ => return None,
        })
    }

    pub fn pg_name(self) -> &'static str {
        match self {
            Self::AccessShare => "AccessShareLock",
            Self::RowShare => "RowShareLock",
            Self::RowExclusive => "RowExclusiveLock",
            Self::ShareUpdateExclusive => "ShareUpdateExclusiveLock",
            Self::Share => "ShareLock",
            Self::ShareRowExclusive => "ShareRowExclusiveLock",
            Self::Exclusive => "ExclusiveLock",
            Self::AccessExclusive => "AccessExclusiveLock",
        }
    }

    pub fn conflicts_with(self, other: Self) -> bool {
        /// A bit for every mode, the weakest first.
        const CONFLICTS: [u8; 8] = [
            0b1000_0000,
            0b1100_0000,
            0b1111_0000,
            0b1111_1000,
            0b1110_1100,
            0b1111_1100,
            0b1111_1110,
            0b1111_1111,
        ];
        CONFLICTS[self as usize] & (1 << other as u8) != 0
    }
}

/// Someone who waits for a table.
#[derive(Clone)]
pub(crate) struct TableRequest {
    key: LockKey,
    owner: u64,
    mode: TableLockMode,
    /// Whoever came earlier has a smaller one.
    ticket: u64,
}

impl TableRequest {
    pub(crate) fn key(&self) -> &LockKey {
        &self.key
    }

    pub(crate) fn mode(&self) -> TableLockMode {
        self.mode
    }
}

#[derive(Default)]
struct TableEntry {
    held: Vec<(u64, TableLockMode)>,
    waiting: Vec<TableRequest>,
}

impl TableEntry {
    /// Those that `request` has to wait for. It does not overtake others, unless it has a lock on
    /// the table that they may be waiting for.
    fn blockers<'a>(&'a self, request: &'a TableRequest) -> impl Iterator<Item = u64> + 'a {
        let conflicts = |owner: u64, mode: TableLockMode| {
            owner != request.owner && mode.conflicts_with(request.mode)
        };
        let queues = !self.held.iter().any(|(owner, _)| *owner == request.owner);
        let holders = (self.held.iter())
            .filter(move |(owner, mode)| conflicts(*owner, *mode))
            .map(|(owner, _)| *owner);
        let earlier = (self.waiting.iter())
            .filter(move |w| queues && w.ticket < request.ticket && conflicts(w.owner, w.mode))
            .map(|w| w.owner);
        holders.chain(earlier)
    }
}

/// The locks of all tables that someone holds or waits for.
#[derive(Default)]
pub(crate) struct TableLocks {
    entries: Mutex<FxHashMap<LockKey, TableEntry>>,
    freed: Condvar,
}

impl TableLocks {
    /// Whether `request` was granted.
    fn try_grant(&self, request: &TableRequest) -> bool {
        let mut entries = self.entries.lock();
        let entry = entries.entry(request.key.clone()).or_default();
        if entry.blockers(request).next().is_some() {
            return false;
        }
        entry.held.push((request.owner, request.mode));
        true
    }

    pub fn blockers(&self, request: &TableRequest) -> Vec<u64> {
        let entries = self.entries.lock();
        let entry = entries.get(&request.key);
        entry.map_or_else(Vec::new, |e| e.blockers(request).collect())
    }

    /// Snapshot all granted table locks on `branch_id` without holding any other lock.
    pub fn held_on_branch(&self, branch_id: u64) -> Vec<(u64, Vec<u8>, TableLockMode)> {
        let entries = self.entries.lock();
        let mut out = Vec::new();
        for (key, entry) in entries.iter() {
            let Some(raw) = key.key_for_branch(branch_id) else {
                continue;
            };
            for &(owner, mode) in &entry.held {
                out.push((owner, raw.to_vec(), mode));
            }
        }
        out
    }

    fn change(&self, key: &LockKey, f: impl FnOnce(&mut TableEntry)) {
        let mut entries = self.entries.lock();
        let Some(entry) = entries.get_mut(key) else {
            return;
        };
        f(entry);
        if !entry.waiting.is_empty() {
            self.freed.notify_all();
        } else if entry.held.is_empty() {
            entries.remove(key);
        }
    }
}

/// A place in the queue of a table.
struct Waiting<'a> {
    table: &'a LockTable,
    request: &'a TableRequest,
}

impl<'a> Waiting<'a> {
    fn start(table: &'a LockTable, request: &'a TableRequest) -> Self {
        let mut entries = table.tables.entries.lock();
        let entry = entries.entry(request.key.clone()).or_default();
        entry.waiting.push(request.clone());
        drop(entries);
        table.start_waiting(request.owner, WaitsFor::Table(request.clone()));
        Self { table, request }
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        let TableRequest {
            key, owner, ticket, ..
        } = self.request;
        self.table.stop_waiting(*owner);
        let tables = &self.table.tables;
        tables.change(key, |e| e.waiting.retain(|w| w.ticket != *ticket));
    }
}

impl LockTable {
    /// Lock a table unless that takes waiting.
    pub fn try_lock_table(
        self: &Arc<Self>,
        key: LockKey,
        owner: u64,
        mode: TableLockMode,
    ) -> Option<TableLockGuard> {
        let request = TableRequest {
            key,
            owner,
            mode,
            ticket: u64::MAX,
        };
        (self.tables.try_grant(&request)).then(|| TableLockGuard::new(self, request))
    }

    pub fn lock_table<E: From<StoreError>>(
        self: &Arc<Self>,
        key: LockKey,
        owner: u64,
        mode: TableLockMode,
        mut keep_waiting: impl FnMut() -> std::result::Result<(), E>,
    ) -> std::result::Result<TableLockGuard, E> {
        static NEXT_TICKET: AtomicU64 = AtomicU64::new(0);
        let request = TableRequest {
            key,
            owner,
            mode,
            ticket: NEXT_TICKET.fetch_add(1, Ordering::Relaxed),
        };
        crate::worker_guard::disarm_offload_demote();
        if self.tables.try_grant(&request) {
            return Ok(TableLockGuard::new(self, request));
        }
        crate::worker_guard::check_blocking_allowed("table_lock")?;
        let waiting = Waiting::start(self, &request);
        let mut suspected = false;
        while !self.tables.try_grant(&request) {
            keep_waiting()?;
            self.check_deadlock(owner, &mut suspected)?;
            let mut entries = self.tables.entries.lock();
            let is_blocked =
                (entries.get(&request.key)).is_some_and(|e| e.blockers(&request).next().is_some());
            if is_blocked {
                self.tables.freed.wait_for(&mut entries, LOCK_POLL);
            }
        }
        drop(waiting);
        Ok(TableLockGuard::new(self, request))
    }
}

/// A lock on a table, held until this is dropped.
pub struct TableLockGuard {
    table: Arc<LockTable>,
    request: TableRequest,
}

impl TableLockGuard {
    fn new(table: &Arc<LockTable>, request: TableRequest) -> Self {
        Self {
            table: Arc::clone(table),
            request,
        }
    }
}

impl Drop for TableLockGuard {
    fn drop(&mut self) {
        let TableRequest {
            key, owner, mode, ..
        } = &self.request;
        self.table.tables.change(key, |entry| {
            if let Some(i) = entry.held.iter().position(|h| *h == (*owner, *mode)) {
                entry.held.swap_remove(i);
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::TableLockMode::*;
    use super::*;

    #[test]
    fn conflicts_are_mutual() {
        let modes = [
            AccessShare,
            RowShare,
            RowExclusive,
            ShareUpdateExclusive,
            Share,
            ShareRowExclusive,
            Exclusive,
            AccessExclusive,
        ];
        for a in modes {
            for b in modes {
                assert_eq!(a.conflicts_with(b), b.conflicts_with(a), "{a:?} and {b:?}");
            }
            assert!(a.conflicts_with(AccessExclusive));
        }
        assert!(!Share.conflicts_with(Share));
        assert!(ShareUpdateExclusive.conflicts_with(ShareUpdateExclusive));
        assert!(!RowExclusive.conflicts_with(RowExclusive));
        assert!(!Exclusive.conflicts_with(AccessShare));
    }

    #[test]
    fn locks_queue_and_leave_nothing_behind() {
        let locks = Arc::new(LockTable::new());
        let key = || LockKey::new(1, b"t");
        let writer = locks.try_lock_table(key(), 1, RowExclusive).unwrap();
        assert!(locks.try_lock_table(key(), 2, Share).is_none());
        // It already has a lock, so nobody is in its way.
        let own = locks.try_lock_table(key(), 1, AccessExclusive).unwrap();
        drop(own);
        std::thread::scope(|s| {
            let waiter = s.spawn(|| {
                let lock = locks.lock_table(key(), 2, Exclusive, || Ok::<_, StoreError>(()));
                drop(lock.unwrap());
            });
            // The second writer has to queue behind it, but not the first one.
            while locks.try_lock_table(key(), 3, RowExclusive).is_some() {
                std::thread::yield_now();
            }
            assert!(locks.try_lock_table(key(), 1, RowExclusive).is_some());
            drop(writer);
            waiter.join().unwrap();
        });
        assert!(locks.tables.entries.lock().is_empty());
    }
}
