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

/// How often `CREATE INDEX CONCURRENTLY` tries without a lock that others would have to wait for.
const TRIES_WITHOUT_LOCK: usize = 2;

impl Session {
    pub(super) fn exec_lock_tables(&mut self, lock: &LockTablesStmt) -> SqlResult<QueryResult> {
        if self.tx.is_none() {
            return Err(SqlError::Pg {
                code: "25P01",
                message: "LOCK TABLE can only be used in transaction blocks".into(),
            });
        }
        if !matches!(
            lock.mode,
            TableLockMode::AccessShare | TableLockMode::RowShare
        ) {
            if self.is_as_of_pinned() {
                return Err(pinned_error());
            }
            if self.is_read_only_tx() {
                return Err(read_only_error());
            }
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
            // Go on with what the others have committed.
            self.refresh_snapshot()?;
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
    pub(super) fn has_fixed_snapshot(&self) -> bool {
        (self.tx.as_ref())
            .is_some_and(|tx| tx.isolation != IsolationLevel::ReadCommitted || tx.track_reads)
    }

    /// What the statement has read could be out of date after it waited for a lock.
    fn restart_after_waiting(&self) -> SqlResult<()> {
        if self.has_fixed_snapshot() {
            return Ok(());
        }
        self.restart()
    }

    /// Run the statement again if it then reads something newer, or fail.
    pub(super) fn restart<T>(&self) -> SqlResult<T> {
        self.retry.set(!self.has_fixed_snapshot());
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
            self.refresh_snapshot()?;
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

    /// Let nobody else write to a table until the running statement is done, which reads all of it
    /// and changes its definition. Otherwise it starts again whenever others have changed a row in
    /// the meantime. Call this before reading rows.
    ///
    /// This is stricter than the `SHARE` of `CREATE INDEX` in PostgreSQL: only one of two such
    /// statements could commit, so the other one waits instead of doing its work for nothing.
    ///
    /// With `concurrently`, others can go on writing, as long as there is hope to finish anyway.
    pub(super) fn keep_out_writers(&mut self, id: u32, concurrently: bool) -> SqlResult<()> {
        if self.is_as_of_pinned()
            || self.is_read_only_tx()
            || concurrently && self.attempt <= TRIES_WITHOUT_LOCK
        {
            return Ok(());
        }
        let mode = TableLockMode::ShareRowExclusive;
        let key = table_lock_key(&self.db_prefix, id, mode);
        let is_new = !self.holds_lock(&key) && !self.earlier_locks.get_mut().contains_key(&key);
        let prefix = self.db_prefix.clone();
        let waited = self.lock_table(&prefix, id, mode, true)? == Some(true);
        if !is_new {
            return Ok(());
        }
        if let Some(tx) = &mut self.tx {
            // Then it can still take a new snapshot, whatever its isolation level.
            tx.used = !self.is_first_in_tx;
        }
        // Someone may have changed the table, or its definition, just before.
        let read = match &self.tx {
            Some(tx) if !tx.sees_new_commits() => None,
            Some(tx) => Some(tx.snapshot.commit_id()),
            None => Some(self.statement_snapshot()?.0.commit_id()),
        };
        if let Some(read) = read
            && self.store.read_branch(&self.branch)?.commit_id() != read
        {
            self.retry.set(true);
            return Err(SqlError::serialization_failure());
        }
        if let Some(tx) = &mut self.tx {
            tx.used = true;
        }
        match waited {
            true => self.restart_after_waiting(),
            false => Ok(()),
        }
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
        let key = match op {
            KvOp::Put { key, .. } | KvOp::Delete { key } => key,
            KvOp::DeleteRange { start, .. } => start,
        };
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

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use kvist_store::{SimIo, StoreConfig, SystemClock};

    use super::*;

    fn sessions<const N: usize>(setup: &str) -> [Session; N] {
        let io = || Arc::new(SimIo::new());
        let config = StoreConfig::default();
        let store = KvistStore::open_with_io(io(), io(), Arc::new(SystemClock), config).unwrap();
        Session::new(store.clone(), "main")
            .execute_sql(setup)
            .unwrap();
        [(); N].map(|()| Session::new(store.clone(), "main"))
    }

    const SETUP: &str = "CREATE TABLE t (id INT PRIMARY KEY, a INT); CREATE INDEX t_id ON t (id);
        INSERT INTO t SELECT i, i FROM generate_series(1, 100) i";

    /// Whoever waited reads the table once after that, not once for nothing.
    #[test]
    fn an_index_is_built_once() {
        for sql in [
            "CREATE INDEX t_a ON t (a)",
            "DROP INDEX t_id",
            "ALTER TABLE t ADD CONSTRAINT t_u UNIQUE (a)",
        ] {
            let [mut a] = sessions(SETUP);
            a.execute_sql(sql).unwrap();
            assert_eq!(a.attempt, 1, "{sql}: nobody else writes");

            let [mut a, mut b] = sessions(SETUP);
            a.execute_sql("BEGIN; UPDATE t SET a = 1000 WHERE id = 5")
                .unwrap();
            let waiter = std::thread::spawn(move || {
                b.execute_sql(sql).unwrap();
                b.attempt
            });
            std::thread::sleep(Duration::from_millis(100));
            a.execute_sql("COMMIT").unwrap();
            assert_eq!(waiter.join().unwrap(), 2, "{sql}: wait, then do it");
        }
    }

    /// A commit elsewhere between the snapshot and the lock costs one new start, before any work.
    #[test]
    fn writes_to_other_tables_cost_one_more_try_at_most() {
        let [mut a, mut b] = sessions(SETUP);
        a.execute_sql(
            "CREATE TABLE other (id INT PRIMARY KEY, n INT); INSERT INTO other VALUES (1, 0)",
        )
        .unwrap();
        let done = std::sync::atomic::AtomicBool::new(false);
        std::thread::scope(|s| {
            s.spawn(|| {
                while !done.load(std::sync::atomic::Ordering::Relaxed) {
                    b.execute_sql("UPDATE other SET n = n + 1").unwrap();
                }
            });
            let mut most = 0;
            for _ in 0..30 {
                for sql in ["CREATE INDEX t_a ON t (a)", "DROP INDEX t_a"] {
                    a.execute_sql(sql).unwrap();
                    most = most.max(a.attempt);
                }
            }
            done.store(true, std::sync::atomic::Ordering::Relaxed);
            assert!(most <= 2, "{most} tries");
        });
    }

    /// The table can change between the snapshot of a statement and its lock.
    #[test]
    fn what_was_read_before_the_lock_may_be_old() {
        let [mut a, mut b] = sessions(SETUP);
        let id = a.require_table(None, "t").unwrap().id;
        let mut attempts = 0;
        a.run_statement(|s| {
            attempts += 1;
            s.statement_snapshot()?;
            if attempts == 1 {
                b.execute_sql("INSERT INTO t VALUES (101, 101)").unwrap();
            }
            s.keep_out_writers(id, false)?;
            assert_eq!(attempts, 2);
            // It keeps the lock, and what happens elsewhere does not matter.
            b.execute_sql("CREATE TABLE other (id INT)").unwrap();
            s.keep_out_writers(id, false)
        })
        .unwrap();
        assert_eq!(attempts, 2);
        // Only the third time, it does not count on being faster than others.
        let mut locked = Vec::new();
        a.run_statement(|s| {
            s.keep_out_writers(id, true)?;
            locked.push(!s.statement_locks.is_empty());
            match locked.len() {
                3 => Ok(()),
                _ => s.restart(),
            }
        })
        .unwrap();
        assert_eq!(locked, [false, false, true]);
        assert!(a.statement_locks.is_empty());
    }
}
