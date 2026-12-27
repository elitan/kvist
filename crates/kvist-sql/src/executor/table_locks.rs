//! `LOCK TABLE`, and the locks on tables that other statements take.
//!
//! As in PostgreSQL, a statement that changes a table takes `ROW EXCLUSIVE` on it, and `SELECT ...
//! FOR UPDATE` takes `ROW SHARE`, both until the transaction ends. Reads take nothing: they see a
//! snapshot, so they never have to wait, not even for `ACCESS EXCLUSIVE`. No lock is ever waited for
//! under the write lock of the store.

use kvist_store::TableLockMode;

use super::*;
use crate::ast::LockTablesStmt;
use crate::catalog::row_key_table_id;
use crate::commit::table_lock_key;

impl Session {
    pub(super) fn exec_lock_tables(&mut self, lock: &LockTablesStmt) -> SqlResult<QueryResult> {
        if self.tx.is_none() {
            return Err(SqlError::Pg {
                code: "25P01",
                message: "LOCK TABLE can only be used in transaction blocks".into(),
            });
        }
        let find = |s: &Self| -> SqlResult<Vec<(u32, String)>> {
            let tables = lock.tables.iter();
            let find = |(schema, name): &(Option<String>, String)| {
                let id = s.table_to_lock(schema.as_deref(), name)?;
                Ok((id, name.clone()))
            };
            tables.map(find).collect()
        };
        let mut tables = find(self)?;
        loop {
            for (id, name) in &tables {
                self.lock_table(&self.db_prefix.clone(), *id, lock.mode, !lock.nowait)?
                    .ok_or_else(|| not_available(name))?;
            }
            self.see_newest()?;
            // Someone could have replaced a table before we got the lock.
            let now = find(self)?;
            if now == tables {
                return Ok(QueryResult::empty("LOCK TABLE"));
            }
            tables = now;
        }
    }

    fn table_to_lock(&self, schema: Option<&str>, name: &str) -> SqlResult<u32> {
        if let Some(table) = self.resolve_table_cached(schema, name)? {
            return Ok(table.id);
        }
        let is_view = self.with_view(|v| {
            for s in self.schemas_of(schema) {
                if load_view_in_schema(v, &s, name)?.is_some() {
                    return Ok(true);
                }
            }
            Ok(false)
        })?;
        Err(match is_view {
            true => SqlError::feature_not_supported("LOCK TABLE of a view")
                .with_hint("Lock the tables that it reads."),
            false => SqlError::undefined_table(name),
        })
    }

    /// After waiting for a lock, go on with what the others have committed. `REPEATABLE READ` only
    /// can as long as it has read nothing.
    fn see_newest(&mut self) -> SqlResult<()> {
        self.refresh_read_committed()?;
        let is_fresh = (self.tx.as_ref()).is_some_and(|tx| {
            !tx.used && !tx.track_reads && tx.isolation != IsolationLevel::ReadCommitted
        });
        if is_fresh && !self.is_as_of_pinned() {
            let (snapshot, cat_ver) = self.open_read_snapshot()?;
            if let Some(tx) = &mut self.tx {
                (tx.snapshot, tx.cat_ver) = (snapshot, cat_ver);
            }
        }
        Ok(())
    }

    /// Lock a table for the open transaction, or else for the statement. The result says whether
    /// it had to wait. It is `None` if that is not allowed, but needed.
    fn lock_table(
        &mut self,
        db_prefix: &[u8],
        id: u32,
        mode: TableLockMode,
        may_wait: bool,
    ) -> SqlResult<Option<bool>> {
        let key = table_lock_key(db_prefix, id, mode);
        if self.holds_lock(&key) {
            return Ok(Some(false));
        }
        let Some((guard, waited)) = self.locker().lock_table(&key, mode, may_wait)? else {
            return Ok(None);
        };
        self.keep_lock(key, guard);
        Ok(Some(waited))
    }

    /// Whether the running statement reads the newest rows if it starts again.
    fn has_fixed_snapshot(&self) -> bool {
        (self.tx.as_ref())
            .is_some_and(|tx| tx.isolation != IsolationLevel::ReadCommitted || tx.track_reads)
    }

    /// What the statement has read could be out of date after it waited for a lock.
    fn restart_after_waiting(&self) -> SqlResult<()> {
        if self.has_fixed_snapshot() {
            return Ok(());
        }
        self.retry.set(true);
        Err(SqlError::serialization_failure())
    }

    /// Lock tables that the running statement is going to change.
    #[inline(never)]
    pub(super) fn lock_changed_tables(&mut self, db_prefix: &[u8], ids: &[u32]) -> SqlResult<()> {
        let mut waited = false;
        for id in ids {
            let mode = TableLockMode::RowExclusive;
            waited |= self.lock_table(db_prefix, *id, mode, true)? == Some(true);
        }
        if waited {
            self.see_newest()?;
            self.restart_after_waiting()?;
        }
        Ok(())
    }

    /// Lock target table(s) of a write statement before scanning, so even 0-row DML and empty
    /// `TRUNCATE` wait for conflicting `LOCK TABLE` holders and see their committed rows.
    #[inline(never)]
    pub(super) fn lock_target_tables(&mut self, ids: &[u32]) -> SqlResult<()> {
        if self.is_as_of_pinned() || self.is_read_only_tx() {
            return Ok(());
        }
        let mut ids: Vec<u32> = ids.iter().copied().filter(|&id| id != 0).collect();
        if ids.is_empty() {
            return Ok(());
        }
        ids.sort_unstable();
        ids.dedup();
        let db_prefix = self.db_prefix.clone();
        self.lock_changed_tables(&db_prefix, &ids)
    }

    /// The same for one table, without waiting. Returns whether that was possible.
    pub fn try_lock_changed_table(&mut self, id: u32) -> SqlResult<bool> {
        let prefix = self.db_prefix.clone();
        let mode = TableLockMode::RowExclusive;
        Ok(self.lock_table(&prefix, id, mode, false)?.is_some())
    }

    /// Lock the tables of `SELECT ... FOR UPDATE`.
    #[inline(never)]
    pub(super) fn lock_read_tables(
        &self,
        tables: &[(String, Arc<TableSchema>, Vec<String>)],
        may_wait: bool,
    ) -> SqlResult<()> {
        let mode = TableLockMode::RowShare;
        let mut waited = false;
        for (_, table, _) in tables {
            let key = table_lock_key(&self.db_prefix, table.id, mode);
            if self.holds_lock(&key) {
                continue;
            }
            let (guard, has_waited) = (self.locker().lock_table(&key, mode, may_wait)?)
                .ok_or_else(|| not_available(&table.name))?;
            waited |= has_waited;
            let mut guards = LockSet::default();
            guards.insert(key, guard);
            self.share_locks(&guards);
            self.pending_locks.borrow_mut().guards.extend(guards);
        }
        match waited {
            true => self.restart_after_waiting(),
            false => Ok(()),
        }
    }
}

fn not_available(table: &str) -> SqlError {
    SqlError::Pg {
        code: "55P03",
        message: format!("could not obtain lock on relation \"{table}\""),
    }
}

/// Ids of the tables that a write changes. `batch` holds complete keys.
pub(super) fn changed_tables(batch: &WriteBatch, effects: &Effects) -> Vec<u32> {
    let mut ids = effects.scanned.clone();
    for op in batch.ops() {
        let (KvOp::Put { key, .. } | KvOp::Delete { key }) = op;
        if let Some(id) = row_key_table_id(strip_db_namespace(key))
            && ids.last() != Some(&id)
            && !ids.contains(&id)
        {
            ids.push(id);
        }
    }
    // In the same order everywhere, so that two statements do not wait for each other.
    ids.sort_unstable();
    ids
}
