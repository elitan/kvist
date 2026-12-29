//! Rows that a statement writes, along with their indexes and foreign keys.

use super::columns::RowRules;
use super::triggers::RowChange;
use super::*;
use crate::foreign_keys::{Cascade, ChildRow, cascade};

pub(super) type Row = Vec<Value>;

/// What a statement has written to one table so far.
pub(super) struct Writes<'a> {
    pub schema: &'a TableSchema,
    rules: &'a RowRules,
    params: &'a [Value],
    branch: String,
    pub message: String,
    pub batch: WriteBatch,
    pub effects: Effects,
    pub affected: u64,
    /// Rows for `RETURNING`, if there is one.
    pub returned: Option<Vec<Row>>,
    /// Rows with new values in foreign keys.
    pub written: Vec<Row>,
    /// Rows whose keys other tables may reference.
    pub changes: Vec<ParentChange>,
    /// All of them with their new keys instead, if somebody asks.
    pub all_changes: Option<Vec<(Vec<u8>, ParentChange)>>,
    /// Rows that `ON CONFLICT DO UPDATE` may not change again.
    pub touched: Option<HashSet<Vec<u8>>>,
    /// Rows that `AFTER` triggers want to know about.
    pub fired: Option<Vec<RowChange>>,
    /// Deferrable unique/PK checks collected during this statement.
    pub pending_unique: Vec<DeferredUniqueCheck>,
    /// Statement-scoped HNSW graph cache for multi-row DML without row triggers.
    hnsw: Option<Box<HnswBatch>>,
    /// Whether the target table has RLS enabled.
    rls_enabled: bool,
    /// Number of RLS checks run directly before allocating `WriteRls`.
    rls_checks: u8,
    /// Per-statement RLS check cache (allocated lazily after `RLS_PREPARE_AFTER` checks).
    rls: Option<Box<super::rls::WriteRls>>,
}

/// What to do with a row of `INSERT`.
pub(super) enum Step {
    Insert { key: Vec<u8>, row: Row },
    Update { key: Vec<u8>, old: Row, new: Row },
}

/// `ON CONFLICT`
pub(super) struct Upsert {
    pub arbiter: Option<Arbiter>,
    /// `DO UPDATE`
    pub update: Option<DoUpdate>,
}

pub(super) struct DoUpdate {
    /// The columns of the old row, and those of `excluded`.
    pub names: Vec<(Option<String>, String)>,
    pub types: Vec<DataType>,
    pub assignments: Vec<(String, Expr)>,
    pub condition: Option<Expr>,
}

impl<'a> Writes<'a> {
    pub fn new(
        (schema, rules): (&'a TableSchema, &'a RowRules),
        params: &'a [Value],
        branch: &str,
        message: &str,
    ) -> Self {
        let message = format!("{message} {}", schema.name);
        Self {
            schema,
            rules,
            params,
            branch: branch.to_string(),
            batch: WriteBatch::new(branch).with_message(&message),
            message,
            effects: Effects::on(schema),
            affected: 0,
            returned: None,
            written: Vec::new(),
            changes: Vec::new(),
            all_changes: None,
            touched: None,
            fired: None,
            pending_unique: Vec::new(),
            hnsw: None,
            rls_enabled: schema.row_security_enabled,
            rls_checks: 0,
            rls: None,
        }
    }

    /// Enables statement-scoped HNSW graph batching when writing multiple rows to a table with
    /// HNSW indexes (and no row-level triggers or test oracle override).
    pub fn enable_hnsw_batch(&mut self, session: &Session, expected_rows: usize) -> SqlResult<()> {
        if expected_rows <= 1
            || hnsw_force_graph_insert()
            || !self
                .schema
                .indexes
                .iter()
                .any(|i| i.method == IndexMethod::Hnsw)
        {
            return Ok(());
        }
        let work_mem = session.enforced_work_mem_bytes()?;
        self.hnsw = Some(Box::new(HnswBatch::new(work_mem)));
        Ok(())
    }

    pub fn has_pending_hnsw(&self) -> bool {
        self.hnsw.as_ref().is_some_and(|h| !h.is_empty())
    }

    /// Flushes any buffered HNSW graph changes directly into `self.batch` at statement end.
    pub fn flush_hnsw(&mut self, interrupt: &Interrupt) -> SqlResult<()> {
        if let Some(hnsw) = &mut self.hnsw {
            hnsw.flush_to_batch(&mut self.batch, interrupt)?;
        }
        Ok(())
    }

    /// Drains buffered HNSW graph changes into both `ov` and `self.batch` (with in-place
    /// deduplication), used when spilling under `work_mem` or before foreign-key cascades.
    pub fn flush_hnsw_to_overlay(
        &mut self,
        ov: &mut OverlayView<'_>,
        interrupt: &Interrupt,
    ) -> SqlResult<()> {
        let Some(hnsw) = &mut self.hnsw else {
            return Ok(());
        };
        if hnsw.is_empty() {
            return Ok(());
        }
        let step = hnsw.drain_into_step(&self.branch, interrupt)?;
        if !step.is_empty() {
            ov.apply_batch(&step);
            self.batch.enable_lookup_index();
            move_ops(step, &mut self.batch);
        }
        Ok(())
    }

    fn maybe_spill_hnsw(
        &mut self,
        ov: &mut OverlayView<'_>,
        interrupt: &Interrupt,
    ) -> SqlResult<()> {
        let Some(hnsw) = self.hnsw.as_deref_mut() else {
            return Ok(());
        };
        if !hnsw.note_row() {
            return Ok(());
        }
        let should_spill = hnsw.needs_spill() || !hnsw.try_sync_reservation();
        if should_spill {
            self.flush_hnsw_to_overlay(ov, interrupt)?;
            #[cfg(test)]
            record_hnsw_batch_spill();
            if self
                .hnsw
                .as_deref_mut()
                .is_some_and(HnswBatch::record_spill_and_check_fallback)
            {
                self.hnsw = None;
            }
        }
        Ok(())
    }

    pub(super) fn enforce_rls_with_check(
        &mut self,
        session: &Session,
        cmd: super::rls::RlsCommand,
        row: &[Value],
        returning: bool,
    ) -> SqlResult<()> {
        if !self.rls_enabled {
            return Ok(());
        }
        if self.rls.is_none() {
            if usize::from(self.rls_checks) < super::rls::RLS_PREPARE_AFTER {
                self.rls_checks += 1;
                return session.enforce_rls_with_check(
                    self.schema,
                    cmd,
                    row,
                    self.params,
                    returning,
                );
            }
            self.rls = Some(Box::default());
        }
        self.rls
            .as_mut()
            .expect("allocated above")
            .enforce_with_check(session, self.schema, cmd, row, self.params, returning)
    }

    pub(super) fn enforce_rls_using(
        &mut self,
        session: &Session,
        cmd: super::rls::RlsCommand,
        check_select: bool,
        row: &[Value],
    ) -> SqlResult<()> {
        if !self.rls_enabled {
            return Ok(());
        }
        if self.rls.is_none() {
            if usize::from(self.rls_checks) < super::rls::RLS_PREPARE_AFTER {
                self.rls_checks += 1;
                return session.enforce_rls_using(self.schema, cmd, check_select, row, self.params);
            }
            self.rls = Some(Box::default());
        }
        self.rls.as_mut().expect("allocated above").enforce_using(
            session,
            self.schema,
            cmd,
            check_select,
            row,
            self.params,
        )
    }

    fn changed(&mut self, key: Vec<u8>, change: ParentChange) {
        match &mut self.all_changes {
            Some(all) => all.push((key, change)),
            None => self.changes.push(change),
        }
    }

    pub fn apply(
        &mut self,
        ov: &mut OverlayView<'_>,
        step: Step,
        session: &Session,
    ) -> SqlResult<()> {
        match step {
            Step::Insert { key, row } => self.insert(ov, key, row, session),
            Step::Update { key, old, new } => {
                let result = self.update(ov, &key, old, new, session);
                session.of_newest_row(&key, result)
            }
        }
    }

    /// `row` has been checked already.
    fn insert(
        &mut self,
        ov: &mut OverlayView<'_>,
        key: Vec<u8>,
        row: Row,
        session: &Session,
    ) -> SqlResult<()> {
        if self.returned.is_some() {
            self.enforce_rls_using(session, super::rls::RlsCommand::Select, false, &row)?;
        }
        let mut step = WriteBatch::new(&session.branch);
        step.put(key.clone(), encode_row(&row));
        insert_all_indexes(
            session,
            ov,
            &mut step,
            self.schema,
            &key,
            &row,
            self.hnsw.as_deref_mut(),
        )?;
        ov.apply_batch(&step);
        copy_ops(&step, &mut self.batch);
        self.maybe_spill_hnsw(ov, &session.interrupt)?;
        self.affected += 1;
        if let Some(touched) = &mut self.touched {
            touched.insert(key);
        }
        if let Some(returned) = &mut self.returned {
            returned.push(row.clone());
        }
        if let Some(fired) = &mut self.fired {
            fired.push(RowChange {
                old: None,
                new: Some(row.clone()),
            });
        }
        if !self.schema.foreign_keys.is_empty() {
            self.written.push(row);
        }
        Ok(())
    }

    /// `values` are the old row, and what `FROM` has added to it.
    pub fn update(
        &mut self,
        ov: &mut OverlayView<'_>,
        key: &[u8],
        mut values: Row,
        mut new: Row,
        session: &Session,
    ) -> SqlResult<()> {
        let schema = self.schema;
        let old = &values[..schema.columns.len()];
        store_as_column_types(schema, &mut new);
        self.rules.apply(session, schema, Some(old), &mut new)?;
        validate_row(session, schema, &new, self.params)?;
        self.enforce_rls_with_check(
            session,
            super::rls::RlsCommand::Update,
            &new,
            self.returned.is_some(),
        )?;
        let (batch, effects, pending, hnsw) = (
            &mut self.batch,
            &mut self.effects,
            &mut self.pending_unique,
            self.hnsw.as_deref_mut(),
        );
        let new_key = replace_row(
            session,
            ov,
            batch,
            effects,
            schema,
            (key, old),
            &new,
            Some(pending),
            hnsw,
        )?;
        self.maybe_spill_hnsw(ov, &session.interrupt)?;
        self.affected += 1;
        if let Some(returned) = &mut self.returned {
            returned.push([&new, &values[schema.columns.len()..]].concat());
        }
        if (schema.foreign_keys.iter()).any(|fk| fk.columns.iter().any(|&c| old[c] != new[c])) {
            self.written.push(new.clone());
        }
        if let Some(fired) = &mut self.fired {
            fired.push(RowChange {
                old: Some(old.to_vec()),
                new: Some(new.clone()),
            });
        }
        if let Some(touched) = &mut self.touched {
            touched.insert(new_key.clone());
        }
        if self.all_changes.is_some() || unique_key_changed(schema, old, &new) {
            values.truncate(schema.columns.len());
            let change = ParentChange {
                old: values,
                new: Some(new),
            };
            self.changed(new_key, change);
        }
        Ok(())
    }

    /// `values` are the row, and what `USING` has added to it.
    pub fn delete(
        &mut self,
        ov: &mut OverlayView<'_>,
        key: Vec<u8>,
        mut values: Row,
        session: &Session,
    ) -> SqlResult<()> {
        if let Some(returned) = &mut self.returned {
            returned.push(values.clone());
        }
        values.truncate(self.schema.columns.len());
        let mut step = WriteBatch::new(&session.branch);
        delete_all_indexes(
            session,
            ov,
            &mut step,
            self.schema,
            (&key, &values),
            &mut self.effects.old_keys,
            self.hnsw.as_deref_mut(),
        )?;
        step.delete(key.clone());
        ov.apply_batch(&step);
        copy_ops(&step, &mut self.batch);
        self.maybe_spill_hnsw(ov, &session.interrupt)?;
        self.affected += 1;
        if let Some(fired) = &mut self.fired {
            fired.push(RowChange {
                old: Some(values.clone()),
                new: None,
            });
        }
        let change = ParentChange {
            old: values,
            new: None,
        };
        self.changed(key, change);
        Ok(())
    }
}

impl Session {
    /// Check a row to insert, and find out whether it is in conflict with another one. `None` if it
    /// is left out because of that.
    pub(super) fn prepare_insert(
        &self,
        ov: &OverlayView<'_>,
        writes: &mut Writes<'_>,
        upsert: Option<&Upsert>,
        mut row: Row,
        ctes: &CteMap,
    ) -> SqlResult<Option<Step>> {
        let schema = writes.schema;
        writes.rules.apply(self, schema, None, &mut row)?;
        validate_row(self, schema, &row, writes.params)?;
        writes.enforce_rls_with_check(self, super::rls::RlsCommand::Insert, &row, false)?;

        // Compute row key (PK or implicit hidden rowid)
        let key = match primary_key_of(schema, &row) {
            Some(rk) => rk,
            None => encode_implicit_row_key(schema.id, self.store.next_implicit_rowid()),
        };

        // Detect PK or UNIQUE conflict
        let effects = &mut writes.effects;
        let conflict = match upsert {
            Some(upsert) => find_conflict(
                self,
                ov,
                schema,
                &key,
                &row,
                effects,
                upsert.arbiter.as_ref(),
                true,
            )?,
            None => None,
        };
        let Some(conflict) = conflict else {
            reject_conflict(
                self,
                ov,
                schema,
                &key,
                &row,
                effects,
                Some(&mut writes.pending_unique),
            )?;
            return Ok(Some(Step::Insert { key, row }));
        };
        let Some(update) = upsert.and_then(|u| u.update.as_ref()) else {
            self.settle_conflict(&conflict)?;
            return Ok(None);
        };
        let key = conflict.row_key;
        if writes.touched.as_ref().is_some_and(|t| t.contains(&key)) {
            return Err(SqlError::Pg {
                code: "21000",
                message: "ON CONFLICT DO UPDATE command cannot affect row a second time".into(),
            }
            .with_hint(
                "Ensure that no rows proposed for insertion within the same command have \
                 duplicate constrained values.",
            ));
        }
        let old = ov
            .kv_get(&key)?
            .ok_or_else(|| SqlError::internal("conflicting row vanished"))?;
        let old = schema.decode_row(&old)?;
        writes.enforce_rls_using(self, super::rls::RlsCommand::Update, true, &old)?;
        let values = [old.as_slice(), &row].concat();
        let env = RowEnv {
            col_names: &update.names,
            values: &values,
            types: &update.types,
            params: writes.params,
            active_branch: &self.branch,
            outer: &[],
        };
        let is_wanted = match &update.condition {
            Some(condition) => (self.eval_expr_full(condition, &env, ctes))
                .and_then(|value| Ok(value.as_bool()? == Some(true))),
            None => Ok(true),
        };
        if !self.of_newest_row(&key, is_wanted)? {
            // It stays locked, and this has to hold for its newest version.
            writes.effects.locked.push(key);
            return Ok(None);
        }
        let new = self.assign(schema, &old, &update.assignments, &env, ctes);
        let new = self.of_newest_row(&key, new)?;
        Ok(Some(Step::Update { key, old, new }))
    }

    /// Apply the actions of foreign keys to `writes`, and check them.
    pub(super) fn follow_keys(
        &self,
        ov: &mut OverlayView<'_>,
        writes: &mut Writes<'_>,
    ) -> SqlResult<()> {
        let changes = std::mem::take(&mut writes.changes);
        let referencing = self.referencing_tables();
        if !changes.is_empty()
            && writes.has_pending_hnsw()
            && !referencing(writes.schema)?.is_empty()
        {
            writes.flush_hnsw_to_overlay(ov, &self.interrupt)?;
        }
        let mut tables = InBatch {
            session: self,
            ov,
            batch: &mut writes.batch,
            pending_unique: &mut writes.pending_unique,
            referencing: &referencing,
        };
        cascade(&mut tables, &mut writes.effects, writes.schema, changes)?;
        check_references(
            ov,
            &mut writes.effects,
            writes.schema,
            &writes.written,
            &self.interrupt,
        )
    }
}

/// Changes child tables in the batch of a statement.
struct InBatch<'a, 'v> {
    session: &'a Session,
    ov: &'a mut OverlayView<'v>,
    batch: &'a mut WriteBatch,
    pending_unique: &'a mut Vec<DeferredUniqueCheck>,
    /// Finds the tables with a foreign key to a table.
    referencing: &'a dyn Fn(&TableSchema) -> SqlResult<Vec<Arc<TableSchema>>>,
}

impl Cascade for InBatch<'_, '_> {
    fn interrupt(&self) -> &Interrupt {
        &self.session.interrupt
    }

    fn read(&self, f: &mut dyn FnMut(&dyn KvView) -> SqlResult<()>) -> SqlResult<()> {
        f(&*self.ov)
    }

    fn children(&self, parent: &TableSchema) -> SqlResult<Vec<Arc<TableSchema>>> {
        (self.referencing)(parent)
    }

    fn default_value(&self, table: &TableSchema, column: usize) -> SqlResult<Value> {
        self.session.new_default(table, column, &[])
    }

    fn change(
        &mut self,
        child: &Arc<TableSchema>,
        _: &[usize],
        rows: Vec<ChildRow>,
        effects: &mut Effects,
    ) -> SqlResult<Vec<(Vec<u8>, ParentChange)>> {
        let session = self.session;
        let mut changes = Vec::with_capacity(rows.len());
        for ChildRow { key, old, new } in rows {
            session.interrupt.tick()?;
            let Some(mut new) = new else {
                let mut step = WriteBatch::new(&session.branch);
                delete_all_indexes(
                    session,
                    self.ov,
                    &mut step,
                    child,
                    (&key, &old),
                    &mut effects.old_keys,
                    None,
                )?;
                step.delete(key.clone());
                self.ov.apply_batch(&step);
                copy_ops(&step, self.batch);
                changes.push((key, ParentChange { old, new: None }));
                continue;
            };
            store_as_column_types(child, &mut new);
            compute_generated(session, child, [&mut new])?;
            validate_row(session, child, &new, &[])?;
            let row = (&key[..], &old[..]);
            let key = replace_row(
                session,
                self.ov,
                self.batch,
                effects,
                child,
                row,
                &new,
                Some(self.pending_unique),
                None,
            )?;
            let new = Some(new);
            changes.push((key, ParentChange { old, new }));
        }
        Ok(changes)
    }
}
