//! Steps the wire server takes itself for prepared single-row statements, without parsing or
//! planning, and without blocking its thread while it waits.
//!
//! Everything here ends up in the same commit checks as other statements.

use kvist_store::{RowLockFuture, RowLockGuard, WalSyncFuture};

use super::*;
use crate::commit::Guard;
use crate::interrupt::check_branch;
use crate::types::patch_row_i64;

/// `UPDATE t SET c = value` or `SET c = c + value`, for the row with an integer primary key.
pub struct PkUpdate<'a> {
    pub table_id: u32,
    pub pk: i64,
    pub column: usize,
    pub data_type: &'a DataType,
    pub value: i64,
    pub is_add: bool,
    pub negate: bool,
}

/// The table a prepared statement was compiled for.
pub struct CompiledFor<'a> {
    pub catalog_key: &'a [u8],
    pub catalog_ver: u64,
}

/// Waiting for a row lock, within the timeouts of the session.
pub struct RowLockWait {
    pub lock: RowLockFuture,
    interrupt: Arc<Interrupt>,
    since: Instant,
    store: KvistStore,
    branch: (String, u64),
}

impl RowLockWait {
    /// Call this every [`kvist_store::LOCK_POLL`]. Fails once the statement has to give up.
    pub fn check(&mut self) -> SqlResult<()> {
        check_branch(&self.store, &self.branch.0, self.branch.1)?;
        self.interrupt.check_waiting(self.since)?;
        Ok(self.lock.check_deadlock()?)
    }
}

impl Drop for RowLockWait {
    fn drop(&mut self) {
        self.interrupt.finish();
    }
}

impl Session {
    /// Version of the catalog that the session's schemas come from. An open transaction may still
    /// use an older one than the newest.
    pub fn visible_catalog_version(&self) -> u64 {
        match &self.tx {
            Some(tx) => tx.cat_ver,
            None => (self.statement.borrow().cat_ver).unwrap_or_else(|| self.catalog_version()),
        }
    }

    /// `execute_typed` for a statement that returns rows, unless `check` fails. That runs before
    /// every attempt: once a statement has waited for a row, the tables may be others.
    pub fn execute_checked(
        &mut self,
        stmt: &Statement,
        params: &[Value],
        types: Vec<Option<DataType>>,
        check: impl Fn(&Session) -> SqlResult<()>,
    ) -> SqlResult<QueryResult> {
        *self.param_types.get_mut() = types;
        self.channel_actions.clear();
        self.run_statement(|s| {
            s.check_tables(&check)?;
            s.execute_offering(stmt, params, None, None)
        })
    }

    /// [`Self::execute_checked`] reusing a per-prepared-statement [`StatementCheckCache`].
    pub fn execute_checked_cached(
        &mut self,
        stmt: &Statement,
        params: &[Value],
        types: &[Option<DataType>],
        cache: &StatementCheckCache,
        check: impl Fn(&Session) -> SqlResult<()>,
    ) -> SqlResult<QueryResult> {
        self.set_param_types(types);
        self.channel_actions.clear();
        self.run_statement(|s| {
            s.check_tables(&check)?;
            s.execute_offering(stmt, params, None, Some(cache))
        })
    }

    pub(super) fn check_tables(
        &mut self,
        check: impl Fn(&Session) -> SqlResult<()>,
    ) -> SqlResult<()> {
        if self.tx.is_none() && !self.is_as_of_pinned() {
            // The attempt fails if it gets to see other tables than the check.
            self.statement.get_mut().cat_ver = Some(self.catalog_version());
        }
        check(self)
    }

    /// `execute_checked` for a write outside of a transaction block. It only commits if `accept`
    /// allows the result.
    pub fn execute_write_checked(
        &mut self,
        stmt: &Statement,
        params: &[Value],
        types: Vec<Option<DataType>>,
        check: impl Fn(&Session) -> SqlResult<()>,
        accept: impl FnMut(&Session, &QueryResult) -> SqlResult<()>,
    ) -> SqlResult<QueryResult> {
        *self.param_types.get_mut() = types;
        self.execute_write_checked_inner(stmt, params, None, check, accept)
    }

    /// [`Self::execute_write_checked`] reusing a per-prepared-statement [`StatementCheckCache`].
    pub fn execute_write_checked_cached(
        &mut self,
        stmt: &Statement,
        params: &[Value],
        types: &[Option<DataType>],
        cache: &StatementCheckCache,
        check: impl Fn(&Session) -> SqlResult<()>,
        accept: impl FnMut(&Session, &QueryResult) -> SqlResult<()>,
    ) -> SqlResult<QueryResult> {
        self.set_param_types(types);
        self.execute_write_checked_inner(stmt, params, Some(cache), check, accept)
    }

    fn execute_write_checked_inner(
        &mut self,
        stmt: &Statement,
        params: &[Value],
        check_cache: Option<&StatementCheckCache>,
        check: impl Fn(&Session) -> SqlResult<()>,
        mut accept: impl FnMut(&Session, &QueryResult) -> SqlResult<()>,
    ) -> SqlResult<QueryResult> {
        self.channel_actions.clear();
        self.run_statement(|s| {
            s.check_tables(&check)?;
            // What `set_config` in the statement has changed.
            let (mut local, mut all) = (Vec::new(), Vec::new());
            let res = s.run_atomic_stmt("sql write", |s| {
                let res = (s.execute_offering(stmt, params, None, check_cache))
                    .and_then(|qr| accept(s, &qr).map(|()| qr));
                if let Some(tx) = &mut s.tx {
                    local = std::mem::take(&mut tx.local_settings);
                    all = std::mem::take(&mut tx.rollback_settings);
                }
                res
            });
            s.restore_setting_entries(if res.is_ok() { local } else { all });
            res
        })
    }

    /// Let an open transaction see schema changes that its next statement will
    /// see, so that the columns described before that statement match its result.
    pub fn refresh_catalog(&mut self) {
        if (self.tx.as_ref()).is_some_and(|tx| tx.cat_ver != self.catalog_version()) {
            // If this fails, so will the statement, and it reports the error.
            let _ = self.refresh_snapshot();
        }
    }

    /// May prepared statements skip `execute_stmt`?
    pub fn allows_fast_path(&self) -> bool {
        let plain_tx = self.tx.as_ref().is_none_or(|tx| {
            !tx.aborted
                && tx.isolation == IsolationLevel::ReadCommitted
                && !tx.track_reads
                && !tx.overlay.has_deleted_ranges()
        });
        plain_tx
            && !self.is_historical_read()
            && !self.is_tracking_reads()
            && !self.has_staged_ddl()
            && !(self.tx.is_none() && self.has_unsaved_sequences())
    }

    /// May fast-path writes run without falling back to `execute_stmt`?
    pub fn allows_fast_write(&self) -> bool {
        self.allows_fast_path() && self.is_default_database() && !self.is_read_only_tx()
    }

    /// Point read of the newest version of a row, or the one written by the open transaction.
    /// `Ok(None)` if the schema has changed since `catalog_ver`. Requires `allows_fast_path`.
    pub fn fast_read<R>(
        &mut self,
        key: &[u8],
        catalog_ver: u64,
        f: impl FnOnce(&[u8]) -> R,
    ) -> SqlResult<Option<Option<R>>> {
        self.check_transaction_timeout()?;
        let prev_used = self.tx.as_ref().map(|tx| tx.used);
        if let Some(tx) = &mut self.tx {
            tx.used = true;
        }
        let mut stack_key = [0u8; 64];
        let heap_key;
        let physical_key: &[u8] = if self.db_prefix.is_empty() {
            key
        } else if self.db_prefix.len() + key.len() <= stack_key.len() {
            let p = self.db_prefix.len();
            stack_key[..p].copy_from_slice(&self.db_prefix);
            stack_key[p..p + key.len()].copy_from_slice(key);
            &stack_key[..p + key.len()]
        } else {
            heap_key = self.scope_physical_key(key);
            &heap_key
        };
        let row = match self.tx.as_ref().map(|tx| tx.overlay.lookup(physical_key)) {
            Some(OverlayLookup::Put(written)) => Some(f(written)),
            Some(OverlayLookup::Deleted) => None,
            Some(OverlayLookup::Unchanged) | None => {
                match self.store.get_with(&self.branch, physical_key, f) {
                    Ok(row) => row,
                    Err(StoreError::NeedsOffload) => {
                        if let (Some(tx), Some(used)) = (&mut self.tx, prev_used) {
                            tx.used = used;
                        }
                        return Err(StoreError::NeedsOffload.into());
                    }
                    Err(e) => {
                        self.fail_transaction();
                        return Err(e.into());
                    }
                }
            }
        };
        // Checked last: a reader never sees a new schema's rows with the old version.
        let row = (self.catalog_version() == catalog_ver).then_some(row);
        if row.is_none()
            && let (Some(tx), Some(used)) = (&mut self.tx, prev_used)
        {
            tx.used = used;
        }
        self.on_own_branch(Ok(row))
    }

    /// Fast empty result (e.g. `LIMIT 0` or `OFFSET >= 1` on a single-row lookup).
    /// Returns `Ok(false)` if the schema has changed since `catalog_ver`.
    pub fn fast_no_rows(&mut self, catalog_ver: u64) -> SqlResult<bool> {
        self.check_transaction_timeout()?;
        let prev_used = self.tx.as_ref().map(|tx| tx.used);
        if let Some(tx) = &mut self.tx {
            tx.used = true;
        }
        let ok = self.catalog_version() == catalog_ver;
        if !ok && let (Some(tx), Some(used)) = (&mut self.tx, prev_used) {
            tx.used = used;
        }
        self.on_own_branch(Ok(ok))
    }

    /// Lock a row for the next `fast_update`. Returns what to wait for if it is taken.
    pub fn fast_lock(&mut self, key: &[u8]) -> SqlResult<Option<RowLockWait>> {
        if self.holds_lock(key) {
            return Ok(None);
        }
        if let Some(guard) = self.locker().try_lock(key) {
            self.keep_lock(key.to_vec(), guard);
            return Ok(None);
        }
        self.start_interrupt()?;
        let branch_id = self.branch_id.unwrap_or(0);
        Ok(Some(RowLockWait {
            lock: (self.store).lock_row_async(branch_id, key, self.lock_owner),
            interrupt: self.interrupt(),
            since: Instant::now(),
            store: self.store.clone(),
            branch: (self.branch.clone(), branch_id),
        }))
    }

    pub fn adopt_lock(&mut self, key: &[u8], guard: RowLockGuard) {
        self.keep_lock(key.to_vec(), Arc::new(guard));
    }

    /// Hold a lock until the end of the transaction, or of the statement if there is none.
    pub(super) fn keep_lock(&mut self, key: Vec<u8>, guard: Guard) {
        if crate::commit::table_lock_table_id(&key).is_none() {
            let _ = self.xid();
        }
        match &mut self.tx {
            Some(tx) => tx.held_locks.insert(key, guard),
            None => self.statement_locks.insert(key, guard),
        }
    }

    /// Returns the number of updated rows, or `None` if this takes the general executor.
    /// Requires `allows_fast_path`.
    pub fn fast_update(
        &mut self,
        table: &CompiledFor<'_>,
        upd: &PkUpdate<'_>,
    ) -> SqlResult<Option<u64>> {
        if !self.try_lock_changed_table(upd.table_id)? {
            return Ok(None);
        }
        let key = encode_row_key_i64_stack(upd.table_id, upd.pk);
        self.fast_write(table, |s| {
            let Some(old) = s.with_view(|v| v.kv_get(&key))? else {
                return Ok(Some(None));
            };
            let Some(mut row) = patch_row_i64(
                &old,
                upd.column,
                upd.value,
                upd.is_add,
                upd.negate,
                upd.data_type,
            )?
            else {
                return Ok(None);
            };
            if row != old {
                let Ok(len) = crate::types::row_payload_len(&row) else {
                    return Ok(None);
                };
                row.truncate(len);
                crate::types::append_xmin(&mut row, s.xid());
            }
            Ok(Some(Some((key.to_vec(), row, "UPDATE"))))
        })
    }

    /// Insert an encoded row into a table without a primary key, indexes or constraints.
    /// Same result as `fast_update`.
    pub fn fast_insert(
        &mut self,
        table: &CompiledFor<'_>,
        table_id: u32,
        row: &[u8],
    ) -> SqlResult<Option<u64>> {
        if !self.try_lock_changed_table(table_id)? {
            return Ok(None);
        }
        let key = encode_row_key_i64_stack(table_id, self.store.next_implicit_rowid() as i64);
        self.fast_write(table, |s| {
            let mut raw = row.to_vec();
            crate::types::append_xmin(&mut raw, s.xid());
            Ok(Some(Some((key.to_vec(), raw, "INSERT"))))
        })
    }

    /// `make_row` returns the row to write, `Some(None)` for nothing to do, or `None` to give up.
    #[allow(clippy::type_complexity)]
    fn fast_write(
        &mut self,
        table: &CompiledFor<'_>,
        make_row: impl Fn(&Self) -> SqlResult<Option<Option<(Vec<u8>, Vec<u8>, &'static str)>>>,
    ) -> SqlResult<Option<u64>> {
        self.run_statement(|s| {
            if s.is_read_only_tx() {
                return Err(read_only_error());
            }
            if let Some(tx) = &mut s.tx {
                tx.used = true;
            }
            let cat_ver = s.read_catalog_version()?;
            if cat_ver != table.catalog_ver {
                return Ok(None);
            }
            let Some(row) = make_row(s)? else {
                return Ok(None);
            };
            let Some((key, row, message)) = row else {
                return Ok(Some(0));
            };
            let mut wb = WriteBatch::new(&s.branch).with_message(message);
            wb.put(key, row);
            let effects = Effects {
                catalog: vec![table.catalog_key.to_vec()],
                ..Effects::default()
            };
            if s.tx.is_some() {
                s.stage_fast_in_tx(wb, effects)?;
            } else {
                s.commit_or_stage(wb, effects)?;
            }
            Ok(Some(1))
        })
    }

    /// `COMMIT`, but without waiting for the disk: the client may only be told about the success
    /// once the returned future resolves.
    pub fn stage_commit(&mut self) -> SqlResult<(&'static str, Option<WalSyncFuture>)> {
        if self.tx.is_some() || self.has_unsaved_sequences() || self.commit_writes_wal() {
            crate::interrupt::before_side_effect("stage_commit")?;
        }
        // Before `SET LOCAL` timeouts are undone: this can wait for row locks.
        let started = self.start_interrupt();
        self.interrupt.ignore_client();
        let res = match self.tx.take() {
            None => Ok(("COMMIT", None)),
            Some(tx) if tx.aborted => {
                let checked = started.and_then(|_| self.interrupt.check());
                self.restore_tx_settings(tx, true);
                let _ = self.save_unsaved_sequences(false);
                checked.map(|()| ("ROLLBACK", None))
            }
            Some(mut tx) => {
                let local_settings = std::mem::take(&mut tx.local_settings);
                let rollback_settings = std::mem::take(&mut tx.rollback_settings);
                let channel_actions = std::mem::take(&mut tx.channel_actions);
                let r = started
                    .and_then(|interrupt_gen| {
                        self.interrupt.check()?;
                        self.with_query_memory(interrupt_gen, |s| {
                            s.commit_state(&mut tx, "sql tx commit", None)
                        })
                    })
                    .map(|staged| ("COMMIT", staged));
                if r.is_ok() {
                    self.restore_setting_entries(local_settings);
                    self.channel_actions = channel_actions;
                } else {
                    self.restore_setting_entries(rollback_settings);
                    let _ = self.save_unsaved_sequences(false);
                }
                r
            }
        };
        self.interrupt.finish();
        // Of rows that a deferred constraint had to wait for.
        self.earlier_locks.get_mut().clear();
        self.store.advisory_unlock_xact(self.lock_owner, &[]);
        self.transaction_id.take();
        if let Some(reg) = &self.registration {
            reg.end_transaction();
        }
        self.on_own_branch(res)
    }

    /// May `stage_commit` keep its thread for longer than a few small writes take?
    pub fn commit_may_block(&self) -> bool {
        const MAX_INLINE_COMMIT_OVERLAY_BYTES: usize = 64 * 1024;
        if self.commit_writes_wal() {
            let write_tier = match self.limits.tier {
                BranchTier::Protected => kvist_store::WriteTier::Protected,
                BranchTier::Standard => kvist_store::WriteTier::Standard,
            };
            if self
                .store
                .would_throttle_for_branch(self.branch_id, write_tier)
            {
                return true;
            }
        }
        self.tx.as_ref().is_some_and(|tx| {
            // The other levels lock their rows now, `READ COMMITTED` did it earlier.
            tx.isolation != IsolationLevel::ReadCommitted
                || tx.overlay.len() > 64
                || tx.overlay.has_deleted_ranges()
                || tx.overlay.pending_bytes() > MAX_INLINE_COMMIT_OVERLAY_BYTES
                || !tx.deferred_unique.is_empty()
                || !tx.deferred_fks.is_empty()
        })
    }

    /// Whether `stage_commit` may stage WAL records (writes or unsaved sequences) and must
    /// therefore run off the Tokio worker thread.
    pub fn commit_writes_wal(&self) -> bool {
        self.tx
            .as_ref()
            .is_some_and(|tx| !tx.aborted && (!tx.staged.is_empty() || !tx.overlay.is_empty()))
            || self.has_unsaved_sequences()
    }
}
