//! Exclusive locks on single rows, and advisory locks. Those on tables are in `table_locks`.

use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::hash::{BuildHasher, Hash, Hasher};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU64, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use parking_lot::{Condvar, Mutex, RwLock};

use crate::cache::{FxBuildHasher, FxHashMap};
use crate::error::{Result, StoreError};
use crate::table_locks::{TableLockMode, TableLocks, TableRequest};

/// Current wall-clock timestamp in microseconds since the UNIX epoch.
#[inline]
pub(crate) fn now_unix_us() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_micros() as i64)
}

/// Allocate a unique positive `i32` backend PID for a SQL session.
pub(crate) fn next_backend_pid() -> i32 {
    static NEXT: AtomicI32 = AtomicI32::new(1000);
    NEXT.try_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
        Some(if !(1000..i32::MAX).contains(&cur) {
            1000
        } else {
            cur + 1
        })
    })
    .expect("try_update closure always returns Some")
}

const ROW_LOCK_SHARDS: usize = 64;

/// How often someone waiting for a row lock should look for deadlocks and for a reason to give up.
pub const LOCK_POLL: Duration = Duration::from_millis(20);

/// `branch id | key`, without a heap allocation for the usual integer primary keys.
#[derive(Clone, PartialEq, Eq)]
pub(crate) enum LockKey {
    Inline { len: u8, buf: [u8; 32] },
    Heap(Vec<u8>),
}

impl LockKey {
    pub fn new(branch_id: u64, key: &[u8]) -> Self {
        let branch = branch_id.to_be_bytes();
        let len = branch.len() + key.len();
        let mut buf = [0u8; 32];
        if len > buf.len() {
            return Self::Heap([&branch, key].concat());
        }
        buf[..branch.len()].copy_from_slice(&branch);
        buf[branch.len()..len].copy_from_slice(key);
        Self::Inline {
            len: len as u8,
            buf,
        }
    }

    fn as_bytes(&self) -> &[u8] {
        match self {
            Self::Inline { len, buf } => &buf[..*len as usize],
            Self::Heap(v) => v,
        }
    }

    pub(crate) fn key_for_branch(&self, branch_id: u64) -> Option<&[u8]> {
        self.as_bytes().strip_prefix(&branch_id.to_be_bytes())
    }
}

impl Hash for LockKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write(self.as_bytes());
    }
}

#[derive(Default)]
struct LockEntry {
    /// `None` while the lock is on its way from one holder to the next.
    owner: Option<u64>,
    /// The owner is changing the row, and does not only keep others from doing so.
    is_changing: bool,
    /// Waiting futures by `(waiter_id, owner, waker)`, first come first served.
    waiters: VecDeque<(u64, u64, Waker)>,
}

/// An advisory lock: every database of every branch has its own.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct AdvisoryKey {
    pub branch_id: u64,
    pub database: String,
    /// `key` is a pair of 32-bit keys, which never equals a single 64-bit key.
    pub is_pair: bool,
    pub key: i64,
}

struct AdvisoryLock {
    owner: u64,
    /// How many times the owner took it for the session, and for the transaction.
    session: u32,
    tx: u32,
}

/// What a blocked owner waits for.
#[derive(Clone)]
pub(crate) enum WaitsFor {
    Row(LockKey),
    Advisory(AdvisoryKey),
    Table(TableRequest),
}

impl WaitsFor {
    fn is_on_branch(&self, branch_id: u64) -> bool {
        match self {
            Self::Row(key) => key.key_for_branch(branch_id).is_some(),
            Self::Advisory(key) => key.branch_id == branch_id,
            Self::Table(req) => req.key().key_for_branch(branch_id).is_some(),
        }
    }
}

#[derive(Clone)]
struct WaitEntry {
    lock: WaitsFor,
    waitstart_us: i64,
}

/// Read-only snapshot of a granted row lock on a branch.
#[derive(Clone, Debug)]
pub struct HeldRowLock {
    pub owner: u64,
    pub key: Vec<u8>,
    pub is_changing: bool,
}

/// Read-only snapshot of a granted table lock on a branch.
#[derive(Clone, Debug)]
pub struct HeldTableLock {
    pub owner: u64,
    pub key: Vec<u8>,
    pub mode: TableLockMode,
}

/// Read-only snapshot of a granted advisory lock on a branch.
#[derive(Clone, Debug)]
pub struct HeldAdvisoryLock {
    pub owner: u64,
    pub key: AdvisoryKey,
    pub session_count: u32,
    pub tx_count: u32,
}

/// Details of an ungranted lock wait on a branch.
#[derive(Clone, Debug)]
pub enum LockWaitKind {
    Row {
        key: Vec<u8>,
        holder: Option<u64>,
        ahead_waiters: Vec<u64>,
    },
    Table {
        key: Vec<u8>,
        mode: TableLockMode,
        blockers: Vec<u64>,
    },
    Advisory {
        key: AdvisoryKey,
        holder: Option<u64>,
    },
}

/// Read-only snapshot of a blocked lock waiter on a branch.
#[derive(Clone, Debug)]
pub struct LockWaitSnapshot {
    pub waiter: u64,
    pub waitstart_us: i64,
    pub kind: LockWaitKind,
}

/// Read-only snapshot of all held locks and active lock waits on a single branch.
#[derive(Clone, Debug, Default)]
pub struct BranchLocksSnapshot {
    pub rows: Vec<HeldRowLock>,
    pub tables: Vec<HeldTableLock>,
    pub advisories: Vec<HeldAdvisoryLock>,
    pub waits: Vec<LockWaitSnapshot>,
}

#[repr(align(64))]
struct RowLockShard(Mutex<FxHashMap<LockKey, LockEntry>>);

/// Row locks for PostgreSQL-style `READ COMMITTED` updates without false `40001` aborts, and
/// re-entrant advisory locks. Waiters that block each other in a cycle get SQLSTATE `40P01`.
pub(crate) struct LockTable {
    shards: [RowLockShard; ROW_LOCK_SHARDS],
    advisory: Mutex<HashMap<AdvisoryKey, AdvisoryLock>>,
    advisory_freed: Condvar,
    /// Advisory locks were taken for a transaction since the store was opened. Lets a commit that
    /// has nothing to release skip `advisory`.
    used_by_tx: AtomicBool,
    waiting: Mutex<HashMap<u64, WaitEntry>>,
    pub(crate) tables: TableLocks,
}

impl LockTable {
    pub fn new() -> Self {
        Self {
            shards: std::array::from_fn(|_| RowLockShard(Mutex::default())),
            advisory: Mutex::default(),
            advisory_freed: Condvar::new(),
            used_by_tx: AtomicBool::new(false),
            waiting: Mutex::default(),
            tables: TableLocks::default(),
        }
    }

    fn shard(&self, key: &LockKey) -> &Mutex<FxHashMap<LockKey, LockEntry>> {
        &self.shards[(FxBuildHasher.hash_one(key) as usize) % ROW_LOCK_SHARDS].0
    }

    pub fn try_lock(self: &Arc<Self>, key: &LockKey, owner: u64) -> Option<RowLockGuard> {
        let mut shard = self.shard(key).lock();
        match shard.get_mut(key) {
            Some(LockEntry { owner: Some(_), .. }) => return None,
            Some(entry) => entry.owner = Some(owner),
            None => {
                let entry = LockEntry {
                    owner: Some(owner),
                    ..LockEntry::default()
                };
                shard.insert(key.clone(), entry);
            }
        }
        Some(RowLockGuard {
            table: Arc::clone(self),
            key: key.clone(),
        })
    }

    /// Whether `owner`, if it holds the lock, is changing the row.
    pub fn set_changing(&self, key: &LockKey, owner: u64, is_changing: bool) {
        if let Some(entry) = self.shard(key).lock().get_mut(key)
            && entry.owner == Some(owner)
        {
            entry.is_changing = is_changing;
        }
    }

    pub fn is_changed_by_other(&self, key: &LockKey, owner: u64) -> bool {
        (self.shard(key).lock().get(key))
            .is_some_and(|e| e.is_changing && e.owner.is_some_and(|o| o != owner))
    }

    /// Keys of all rows of a branch that someone other than `owner` has locked.
    pub fn locked_by_others(&self, branch_id: u64, owner: u64) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        for shard in &self.shards {
            for (key, entry) in shard.0.lock().iter() {
                if entry.owner.is_some_and(|o| o != owner)
                    && let Some(key) = key.as_bytes().strip_prefix(&branch_id.to_be_bytes())
                {
                    out.push(key.to_vec());
                }
            }
        }
        out
    }

    pub fn lock<E: From<StoreError>>(
        self: &Arc<Self>,
        key: LockKey,
        owner: u64,
        mut keep_waiting: impl FnMut() -> std::result::Result<(), E>,
    ) -> std::result::Result<RowLockGuard, E> {
        crate::worker_guard::disarm_offload_demote();
        if let Some(guard) = self.try_lock(&key, owner) {
            return Ok(guard);
        }
        crate::worker_guard::check_blocking_allowed("row_lock")?;
        struct Unpark(std::thread::Thread);
        impl Wake for Unpark {
            fn wake(self: Arc<Self>) {
                self.0.unpark();
            }
        }
        let waker = Waker::from(Arc::new(Unpark(std::thread::current())));
        let mut cx = Context::from_waker(&waker);
        let mut lock = RowLockFuture::new(Arc::clone(self), key, owner);
        loop {
            if let Poll::Ready(guard) = Pin::new(&mut lock).poll(&mut cx) {
                return Ok(guard);
            }
            keep_waiting()?;
            lock.check_deadlock()?;
            std::thread::park_timeout(LOCK_POLL);
        }
    }

    /// The lock of `key` is free: hand it to the next in line, or forget it.
    fn pass_on(&self, key: &LockKey) {
        let next = {
            let mut shard = self.shard(key).lock();
            let Some(entry) = shard.get_mut(key).filter(|e| e.owner.is_none()) else {
                return;
            };
            let next = entry.waiters.pop_front();
            if next.is_none() {
                shard.remove(key);
            }
            next
        };
        if let Some((_, _, waker)) = next {
            waker.wake();
        }
    }

    pub(crate) fn start_waiting(&self, owner: u64, lock: WaitsFor) {
        self.waiting.lock().insert(
            owner,
            WaitEntry {
                lock,
                waitstart_us: now_unix_us(),
            },
        );
    }

    pub(crate) fn stop_waiting(&self, owner: u64) {
        self.waiting.lock().remove(&owner);
    }

    /// Snapshot all active lock waits on `branch_id` without holding multiple locks at once.
    pub fn branch_waits(&self, branch_id: u64) -> Vec<LockWaitSnapshot> {
        let raw_waits: Vec<(u64, WaitEntry)> = {
            let waiting = self.waiting.lock();
            waiting
                .iter()
                .filter(|(_, entry)| entry.lock.is_on_branch(branch_id))
                .map(|(&waiter, entry)| (waiter, entry.clone()))
                .collect()
        };
        let mut out = Vec::with_capacity(raw_waits.len());
        for (waiter, entry) in raw_waits {
            let kind = match entry.lock {
                WaitsFor::Row(key) => {
                    let Some(raw_key) = key.key_for_branch(branch_id).map(|k| k.to_vec()) else {
                        continue;
                    };
                    let (holder, ahead_waiters) = {
                        let shard = self.shard(&key).lock();
                        match shard.get(&key) {
                            Some(le) => {
                                let mut ahead = Vec::new();
                                if let Some(pos) =
                                    le.waiters.iter().position(|&(_, o, _)| o == waiter)
                                {
                                    for &(_, w_owner, _) in le.waiters.iter().take(pos) {
                                        if Some(w_owner) != le.owner && !ahead.contains(&w_owner) {
                                            ahead.push(w_owner);
                                        }
                                    }
                                }
                                (le.owner, ahead)
                            }
                            None => (None, Vec::new()),
                        }
                    };
                    LockWaitKind::Row {
                        key: raw_key,
                        holder,
                        ahead_waiters,
                    }
                }
                WaitsFor::Table(req) => {
                    let Some(raw_key) = req.key().key_for_branch(branch_id).map(|k| k.to_vec())
                    else {
                        continue;
                    };
                    let blockers = self.tables.blockers(&req);
                    LockWaitKind::Table {
                        key: raw_key,
                        mode: req.mode(),
                        blockers,
                    }
                }
                WaitsFor::Advisory(key) => {
                    let holder = self.advisory.lock().get(&key).map(|l| l.owner);
                    LockWaitKind::Advisory { key, holder }
                }
            };
            out.push(LockWaitSnapshot {
                waiter,
                waitstart_us: entry.waitstart_us,
                kind,
            });
        }
        out
    }

    /// Snapshot all held locks and active waits on `branch_id` without holding two locks at once.
    pub fn branch_snapshot(&self, branch_id: u64) -> BranchLocksSnapshot {
        let mut rows = Vec::new();
        for shard in &self.shards {
            let guard = shard.0.lock();
            for (key, entry) in guard.iter() {
                if let Some(owner) = entry.owner
                    && let Some(raw_key) = key.key_for_branch(branch_id)
                {
                    rows.push(HeldRowLock {
                        owner,
                        key: raw_key.to_vec(),
                        is_changing: entry.is_changing,
                    });
                }
            }
        }
        let tables = self
            .tables
            .held_on_branch(branch_id)
            .into_iter()
            .map(|(owner, key, mode)| HeldTableLock { owner, key, mode })
            .collect();
        let advisories = {
            let locks = self.advisory.lock();
            locks
                .iter()
                .filter(|(k, l)| k.branch_id == branch_id && (l.session + l.tx) > 0)
                .map(|(key, l)| HeldAdvisoryLock {
                    owner: l.owner,
                    key: key.clone(),
                    session_count: l.session,
                    tx_count: l.tx,
                })
                .collect()
        };
        let waits = self.branch_waits(branch_id);
        BranchLocksSnapshot {
            rows,
            tables,
            advisories,
            waits,
        }
    }

    /// Lock owners currently blocking `owner` on `branch_id` (hard blockers + earlier queued soft
    /// blockers, deduplicated and never containing `owner` itself).
    pub fn blocking_owners(&self, branch_id: u64, owner: u64) -> Vec<u64> {
        let Some(entry) = self
            .waiting
            .lock()
            .get(&owner)
            .filter(|e| e.lock.is_on_branch(branch_id))
            .cloned()
        else {
            return Vec::new();
        };
        let mut blockers = Vec::new();
        match entry.lock {
            WaitsFor::Row(key) => {
                let shard = self.shard(&key).lock();
                if let Some(le) = shard.get(&key) {
                    if let Some(h) = le.owner
                        && h != owner
                    {
                        blockers.push(h);
                    }
                    if let Some(pos) = le.waiters.iter().position(|&(_, o, _)| o == owner) {
                        for &(_, w_owner, _) in le.waiters.iter().take(pos) {
                            if w_owner != owner && !blockers.contains(&w_owner) {
                                blockers.push(w_owner);
                            }
                        }
                    }
                }
            }
            WaitsFor::Table(req) => {
                for b in self.tables.blockers(&req) {
                    if b != owner && !blockers.contains(&b) {
                        blockers.push(b);
                    }
                }
            }
            WaitsFor::Advisory(key) => {
                if let Some(h) = self.advisory.lock().get(&key).map(|l| l.owner)
                    && h != owner
                {
                    blockers.push(h);
                }
            }
        }
        blockers
    }

    pub(crate) fn check_deadlock(&self, owner: u64, suspected: &mut bool) -> Result<()> {
        // The lookups are not atomic, so only believe a cycle that is seen twice.
        let cycle = self.is_deadlock_victim(owner);
        if cycle && *suspected {
            return Err(StoreError::Deadlock);
        }
        *suspected = cycle;
        Ok(())
    }

    /// Is `owner` part of a cycle of waiting owners, and the one that has to give up?
    fn is_deadlock_victim(&self, owner: u64) -> bool {
        let mut seen = HashSet::new();
        let mut next = vec![owner];
        while let Some(cur) = next.pop() {
            let Some(lock) = self.waiting.lock().get(&cur).map(|e| e.lock.clone()) else {
                continue;
            };
            let holders = match &lock {
                WaitsFor::Row(key) => {
                    let holder = self.shard(key).lock().get(key).and_then(|e| e.owner);
                    holder.into_iter().collect()
                }
                WaitsFor::Advisory(key) => {
                    let holder = self.advisory.lock().get(key).map(|l| l.owner);
                    holder.into_iter().collect()
                }
                WaitsFor::Table(request) => self.tables.blockers(request),
            };
            for holder in holders {
                if holder == owner {
                    return true;
                }
                // Only the youngest gives up, not every member.
                if holder < owner && seen.insert(holder) {
                    next.push(holder);
                }
            }
        }
        false
    }
}

impl LockTable {
    /// Take an advisory lock unless someone else has it.
    pub fn try_lock_advisory(&self, key: &AdvisoryKey, owner: u64, for_tx: bool) -> bool {
        let mut locks = self.advisory.lock();
        let lock = locks.entry(key.clone()).or_insert(AdvisoryLock {
            owner,
            session: 0,
            tx: 0,
        });
        if lock.owner != owner {
            return false;
        }
        if for_tx {
            self.used_by_tx.store(true, Ordering::Relaxed);
            lock.tx += 1;
        } else {
            lock.session += 1;
        }
        true
    }

    pub fn lock_advisory<E: From<StoreError>>(
        &self,
        key: &AdvisoryKey,
        owner: u64,
        for_tx: bool,
        mut keep_waiting: impl FnMut() -> std::result::Result<(), E>,
    ) -> std::result::Result<(), E> {
        crate::worker_guard::disarm_offload_demote();
        if self.try_lock_advisory(key, owner, for_tx) {
            return Ok(());
        }
        crate::worker_guard::check_blocking_allowed("advisory_lock")?;
        struct Waiting<'a>(&'a LockTable, u64);
        impl Drop for Waiting<'_> {
            fn drop(&mut self) {
                self.0.waiting.lock().remove(&self.1);
            }
        }
        (self.waiting.lock()).insert(
            owner,
            WaitEntry {
                lock: WaitsFor::Advisory(key.clone()),
                waitstart_us: now_unix_us(),
            },
        );
        let _waiting = Waiting(self, owner);
        let mut suspected = false;
        while !self.try_lock_advisory(key, owner, for_tx) {
            keep_waiting()?;
            self.check_deadlock(owner, &mut suspected)?;
            let mut locks = self.advisory.lock();
            if locks.contains_key(key) {
                self.advisory_freed.wait_for(&mut locks, LOCK_POLL);
            }
        }
        Ok(())
    }

    /// Returns whether `owner` had the lock for its session.
    pub fn unlock_advisory(&self, key: &AdvisoryKey, owner: u64) -> bool {
        let had = (self.advisory.lock().get_mut(key))
            .filter(|l| l.owner == owner && l.session > 0)
            .map(|l| l.session -= 1);
        if had.is_some() {
            self.free_advisory(|_, _| {}, owner);
        }
        had.is_some()
    }

    pub fn unlock_advisory_session(&self, owner: u64) {
        self.free_advisory(|_, l| l.session = 0, owner);
    }

    /// The advisory locks that `owner` took for its transaction, and how often.
    pub fn advisory_of_tx(&self, owner: u64) -> Vec<(AdvisoryKey, u32)> {
        // The owner itself set this if it has any.
        if !self.used_by_tx.load(Ordering::Relaxed) {
            return Vec::new();
        }
        let locks = self.advisory.lock();
        (locks.iter())
            .filter(|(_, l)| l.owner == owner && l.tx > 0)
            .map(|(key, l)| (key.clone(), l.tx))
            .collect()
    }

    /// Release what `owner` took for its transaction since `advisory_of_tx` returned `keep`.
    pub fn unlock_advisory_tx(&self, owner: u64, keep: &[(AdvisoryKey, u32)]) {
        if self.used_by_tx.load(Ordering::Relaxed) {
            let kept =
                |key: &AdvisoryKey| keep.iter().find(|(k, _)| k == key).map_or(0, |(_, n)| *n);
            self.free_advisory(|key, l| l.tx = kept(key), owner);
        }
    }

    /// Apply `release` to all locks of `owner` and remove those that it does not hold any more.
    fn free_advisory(&self, release: impl Fn(&AdvisoryKey, &mut AdvisoryLock), owner: u64) {
        let mut locks = self.advisory.lock();
        let before = locks.len();
        locks.retain(|key, l| {
            if l.owner == owner {
                release(key, l);
            }
            l.session + l.tx > 0
        });
        if locks.len() < before {
            self.advisory_freed.notify_all();
        }
    }
}

/// Waits for a row lock without blocking the thread. May be dropped at any time.
///
/// Waiting can go on forever: call [`Self::check_deadlock`] every [`LOCK_POLL`].
pub struct RowLockFuture {
    table: Arc<LockTable>,
    key: LockKey,
    owner: u64,
    id: u64,
    /// `poll` has returned `Pending`, so the lock may be passed on to us.
    waiting: bool,
    suspected: bool,
}

impl RowLockFuture {
    pub(crate) fn new(table: Arc<LockTable>, key: LockKey, owner: u64) -> Self {
        static NEXT_ID: AtomicU64 = AtomicU64::new(0);
        Self {
            table,
            key,
            owner,
            id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
            waiting: false,
            suspected: false,
        }
    }

    /// Fails with [`StoreError::Deadlock`] if waiting on is pointless.
    pub fn check_deadlock(&mut self) -> Result<()> {
        self.table.check_deadlock(self.owner, &mut self.suspected)
    }
}

impl Future for RowLockFuture {
    type Output = RowLockGuard;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<RowLockGuard> {
        let this = self.get_mut();
        {
            let mut shard = this.table.shard(&this.key).lock();
            let entry = shard.entry(this.key.clone()).or_default();
            let place = entry.waiters.iter().position(|(id, _, _)| *id == this.id);
            if entry.owner.is_some() {
                match place {
                    Some(i) => entry.waiters[i].2.clone_from(cx.waker()),
                    // It was our turn, but someone else was faster: stay first in line.
                    None if this.waiting => {
                        entry
                            .waiters
                            .push_front((this.id, this.owner, cx.waker().clone()));
                    }
                    None => entry
                        .waiters
                        .push_back((this.id, this.owner, cx.waker().clone())),
                }
                drop(shard);
                if !this.waiting {
                    this.waiting = true;
                    let mut waiting = this.table.waiting.lock();
                    waiting.insert(
                        this.owner,
                        WaitEntry {
                            lock: WaitsFor::Row(this.key.clone()),
                            waitstart_us: now_unix_us(),
                        },
                    );
                }
                return Poll::Pending;
            }
            entry.owner = Some(this.owner);
            if let Some(i) = place {
                entry.waiters.remove(i);
            }
        }
        if std::mem::take(&mut this.waiting) {
            this.table.waiting.lock().remove(&this.owner);
        }
        Poll::Ready(RowLockGuard {
            table: Arc::clone(&this.table),
            key: this.key.clone(),
        })
    }
}

impl Drop for RowLockFuture {
    fn drop(&mut self) {
        if !self.waiting {
            return;
        }
        self.table.waiting.lock().remove(&self.owner);
        if let Some(entry) = self.table.shard(&self.key).lock().get_mut(&self.key) {
            entry.waiters.retain(|(id, _, _)| *id != self.id);
        }
        // The lock may already have been passed on to us.
        self.table.pass_on(&self.key);
    }
}

/// RAII exclusive per-row lock held by a `READ COMMITTED` transaction until `COMMIT`/`ROLLBACK`.
pub struct RowLockGuard {
    table: Arc<LockTable>,
    key: LockKey,
}

impl Drop for RowLockGuard {
    fn drop(&mut self) {
        if let Some(entry) = self.table.shard(&self.key).lock().get_mut(&self.key) {
            entry.owner = None;
            entry.is_changing = false;
        }
        self.table.pass_on(&self.key);
    }
}

/// Maximum bytes of SQL query text retained per session for `pg_stat_activity.query`.
const MAX_ACTIVITY_QUERY_BYTES: usize = 4096;

fn truncate_query_slice(sql: &str) -> &str {
    if sql.len() <= MAX_ACTIVITY_QUERY_BYTES {
        return sql;
    }
    let mut end = MAX_ACTIVITY_QUERY_BYTES;
    while end > 0 && !sql.is_char_boundary(end) {
        end -= 1;
    }
    &sql[..end]
}

fn empty_query_arc() -> Arc<str> {
    static EMPTY: std::sync::OnceLock<Arc<str>> = std::sync::OnceLock::new();
    Arc::clone(EMPTY.get_or_init(|| Arc::from("")))
}

/// Activity state of a SQL session, matching PostgreSQL `pg_stat_activity.state`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SessionActivityState {
    Active,
    #[default]
    Idle,
    IdleInTransaction,
    IdleInTransactionAborted,
}

impl SessionActivityState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Idle => "idle",
            Self::IdleInTransaction => "idle in transaction",
            Self::IdleInTransactionAborted => "idle in transaction (aborted)",
        }
    }
}

/// Mutable per-session metadata updated on statement/transaction boundaries.
/// Guarded by a per-session leaf mutex so concurrent sessions never contend with each other.
struct SessionLive {
    datname: String,
    usename: String,
    application_name: String,
    client_addr: Option<String>,
    client_port: Option<i32>,
    xact_start_us: Option<i64>,
    query_start_us: Option<i64>,
    state_change_us: i64,
    state: SessionActivityState,
    backend_xid: Option<u32>,
    backend_xmin: Option<u32>,
    vxid_seq: u64,
    query: Arc<str>,
}

struct SessionEntry {
    pid: AtomicI32,
    lock_owner: u64,
    branch_id: u64,
    backend_start_us: i64,
    live: Mutex<SessionLive>,
}

/// Read-only snapshot of an active SQL session on a branch.
#[derive(Clone, Debug)]
pub struct SessionSnapshot {
    pub pid: i32,
    pub lock_owner: u64,
    pub branch_id: u64,
    pub datname: String,
    pub usename: String,
    pub application_name: String,
    pub client_addr: Option<String>,
    pub client_port: Option<i32>,
    pub backend_start_us: i64,
    pub xact_start_us: Option<i64>,
    pub query_start_us: Option<i64>,
    pub state_change_us: i64,
    pub state: SessionActivityState,
    pub backend_xid: Option<u32>,
    pub backend_xmin: Option<u32>,
    pub vxid_seq: u64,
    pub query: String,
    pub backend_type: &'static str,
}

impl SessionEntry {
    fn snapshot(&self) -> SessionSnapshot {
        let live = self.live.lock();
        SessionSnapshot {
            pid: self.pid.load(Ordering::Relaxed),
            lock_owner: self.lock_owner,
            branch_id: self.branch_id,
            datname: live.datname.clone(),
            usename: live.usename.clone(),
            application_name: live.application_name.clone(),
            client_addr: live.client_addr.clone(),
            client_port: live.client_port,
            backend_start_us: self.backend_start_us,
            xact_start_us: live.xact_start_us,
            query_start_us: live.query_start_us,
            state_change_us: live.state_change_us,
            state: live.state,
            backend_xid: live.backend_xid,
            backend_xmin: live.backend_xmin,
            vxid_seq: live.vxid_seq,
            query: live.query.to_string(),
            backend_type: "client backend",
        }
    }
}

/// Branch-scoped registry of live SQL sessions on a [`crate::KvistStore`] (Level 10 leaf lock).
///
/// Entries are strictly partitioned by immutable `branch_id` so one branch can never observe
/// another branch's sessions, PIDs, queries, or locks.
#[derive(Default)]
pub(crate) struct SessionRegistry {
    by_branch: RwLock<FxHashMap<u64, FxHashMap<i32, Arc<SessionEntry>>>>,
}

impl SessionRegistry {
    pub fn register(
        self: &Arc<Self>,
        branch_id: u64,
        pid: i32,
        lock_owner: u64,
        datname: &str,
        usename: &str,
        application_name: &str,
    ) -> SessionRegistration {
        let now = now_unix_us();
        let entry = Arc::new(SessionEntry {
            pid: AtomicI32::new(pid),
            lock_owner,
            branch_id,
            backend_start_us: now,
            live: Mutex::new(SessionLive {
                datname: datname.to_string(),
                usename: usename.to_string(),
                application_name: application_name.to_string(),
                client_addr: None,
                client_port: None,
                xact_start_us: None,
                query_start_us: None,
                state_change_us: now,
                state: SessionActivityState::Idle,
                backend_xid: None,
                backend_xmin: None,
                vxid_seq: 1,
                query: empty_query_arc(),
            }),
        });
        self.by_branch
            .write()
            .entry(branch_id)
            .or_default()
            .insert(pid, Arc::clone(&entry));
        SessionRegistration {
            registry: Arc::clone(self),
            branch_id,
            pid,
            entry,
        }
    }

    /// Snapshot all active sessions on `branch_id`, ordered by `(backend_start_us, pid)`.
    /// Never acquires any per-session lock while holding `by_branch`.
    pub fn branch_sessions(&self, branch_id: u64) -> Vec<SessionSnapshot> {
        let entries: Vec<Arc<SessionEntry>> = {
            let map = self.by_branch.read();
            map.get(&branch_id)
                .map(|m| m.values().cloned().collect())
                .unwrap_or_default()
        };
        let mut out: Vec<SessionSnapshot> = entries.iter().map(|e| e.snapshot()).collect();
        out.sort_by_key(|s| (s.backend_start_us, s.pid));
        out
    }

    /// Look up the `lock_owner` for `pid` on `branch_id`, returning `None` if `pid` does not
    /// exist or belongs to a different branch.
    pub fn session_lock_owner_on_branch(&self, branch_id: u64, pid: i32) -> Option<u64> {
        let map = self.by_branch.read();
        map.get(&branch_id)?.get(&pid).map(|e| e.lock_owner)
    }
}

/// RAII handle keeping a SQL session registered in [`SessionRegistry`] until dropped.
pub struct SessionRegistration {
    registry: Arc<SessionRegistry>,
    branch_id: u64,
    pid: i32,
    entry: Arc<SessionEntry>,
}

impl SessionRegistration {
    pub fn pid(&self) -> i32 {
        self.pid
    }

    /// Update the registered backend PID (e.g. if assigned externally), atomically rekeying the
    /// branch map without leaking stale entries.
    pub fn rekey_pid(&mut self, new_pid: i32) {
        if self.pid == new_pid {
            return;
        }
        let mut map = self.registry.by_branch.write();
        if let Some(branch) = map.get_mut(&self.branch_id) {
            if branch
                .get(&self.pid)
                .is_some_and(|e| Arc::ptr_eq(e, &self.entry))
            {
                branch.remove(&self.pid);
            }
            self.entry.pid.store(new_pid, Ordering::Relaxed);
            branch.insert(new_pid, Arc::clone(&self.entry));
        }
        self.pid = new_pid;
    }

    pub fn set_client_info(
        &self,
        usename: &str,
        client_addr: Option<String>,
        client_port: Option<i32>,
        application_name: &str,
    ) {
        let mut live = self.entry.live.lock();
        live.usename.clear();
        live.usename.push_str(usename);
        live.client_addr = client_addr;
        live.client_port = client_port;
        live.application_name.clear();
        live.application_name.push_str(application_name);
    }

    pub fn set_application_name(&self, application_name: &str) {
        let mut live = self.entry.live.lock();
        if live.application_name != application_name {
            live.application_name.clear();
            live.application_name.push_str(application_name);
        }
    }

    pub fn begin_query(&self, query: &str, in_tx: bool, backend_xmin: Option<u32>) {
        let now = now_unix_us();
        let truncated = truncate_query_slice(query);
        let mut live = self.entry.live.lock();
        live.state = SessionActivityState::Active;
        live.query_start_us = Some(now);
        live.state_change_us = now;
        if in_tx && live.xact_start_us.is_none() {
            live.xact_start_us = Some(now);
        }
        if backend_xmin.is_some() {
            live.backend_xmin = backend_xmin;
        }
        if &*live.query != truncated {
            live.query = Arc::from(truncated);
        }
    }

    /// Zero-allocation fast path for callers (such as prepared statements in `kvist-wire`) that
    /// already hold a pre-truncated `Arc<str>`.
    pub fn begin_query_arc(&self, query: &Arc<str>, in_tx: bool, backend_xmin: Option<u32>) {
        let now = now_unix_us();
        let mut live = self.entry.live.lock();
        live.state = SessionActivityState::Active;
        live.query_start_us = Some(now);
        live.state_change_us = now;
        if in_tx && live.xact_start_us.is_none() {
            live.xact_start_us = Some(now);
        }
        if backend_xmin.is_some() {
            live.backend_xmin = backend_xmin;
        }
        if !Arc::ptr_eq(&live.query, query) {
            live.query = Arc::clone(query);
        }
    }

    pub fn mark_active(&self, in_tx: bool, backend_xmin: Option<u32>) {
        let now = now_unix_us();
        let mut live = self.entry.live.lock();
        live.state = SessionActivityState::Active;
        live.query_start_us = Some(now);
        live.state_change_us = now;
        if in_tx && live.xact_start_us.is_none() {
            live.xact_start_us = Some(now);
        }
        if backend_xmin.is_some() {
            live.backend_xmin = backend_xmin;
        }
    }

    pub fn finish_query(
        &self,
        state: SessionActivityState,
        backend_xid: Option<u32>,
        backend_xmin: Option<u32>,
        application_name: &str,
    ) {
        let now = now_unix_us();
        let mut live = self.entry.live.lock();
        if live.state != state {
            live.state = state;
            live.state_change_us = now;
        }
        if state == SessionActivityState::Idle {
            live.xact_start_us = None;
            live.backend_xid = None;
            live.backend_xmin = None;
        } else {
            if live.xact_start_us.is_none() {
                live.xact_start_us = live.query_start_us.or(Some(now));
            }
            live.backend_xid = backend_xid;
            live.backend_xmin = backend_xmin;
        }
        if live.application_name != application_name {
            live.application_name.clear();
            live.application_name.push_str(application_name);
        }
    }

    pub fn begin_transaction(&self, backend_xmin: Option<u32>) {
        let now = now_unix_us();
        let mut live = self.entry.live.lock();
        live.xact_start_us = Some(now);
        live.backend_xid = None;
        live.backend_xmin = backend_xmin;
        live.vxid_seq = live.vxid_seq.wrapping_add(1).max(1);
    }

    pub fn end_transaction(&self) {
        let mut live = self.entry.live.lock();
        live.xact_start_us = None;
        live.backend_xid = None;
        live.backend_xmin = None;
    }

    pub fn set_backend_xid(&self, xid: Option<u32>) {
        let mut live = self.entry.live.lock();
        live.backend_xid = xid;
    }
}

impl Drop for SessionRegistration {
    fn drop(&mut self) {
        let mut map = self.registry.by_branch.write();
        if let Some(branch) = map.get_mut(&self.branch_id) {
            if branch
                .get(&self.pid)
                .is_some_and(|e| Arc::ptr_eq(e, &self.entry))
            {
                branch.remove(&self.pid);
            }
            if branch.is_empty() {
                map.remove(&self.branch_id);
            }
        }
    }
}
