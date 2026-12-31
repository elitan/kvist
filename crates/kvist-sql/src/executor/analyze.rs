//! Real `ANALYZE` and `VACUUM ANALYZE` execution with bounded-memory reservoir sampling
//! and CoW-native `\x01cat/stat/<table_id>` storage.

use std::collections::HashSet;

use kvist_store::{CommitId, KvOp, StoreError, WriteBatch, next_prefix};

use super::*;
use crate::ast::AnalyzeTarget;
use crate::catalog::{
    RowDecoder, TableSchema, list_tables, load_sequence, load_view_in_schema, read_table,
    row_prefix, table_catalog_key_in_schema, table_stats_key, to_json,
};
use crate::stats::{
    DEFAULT_SAMPLE_SIZE, ReservoirSampler, SampledValue, TableStats, compute_column_stats_sampled,
    load_table_stats, save_table_stats_to_batch,
};

/// Number of rows fetched per B+Tree range step so `ANALYZE` stays strictly bounded-memory.
const ANALYZE_SCAN_CHUNK: usize = 1024;

impl Session {
    pub(super) fn exec_vacuum(
        &mut self,
        analyze: bool,
        verbose: bool,
        targets: &[AnalyzeTarget],
    ) -> SqlResult<QueryResult> {
        if self.tx.is_some() {
            return Err(SqlError::Pg {
                code: "25001",
                message: "VACUUM cannot run inside a transaction block".into(),
            });
        }
        if self.is_as_of_pinned() {
            return Err(pinned_error());
        }
        if self.is_read_only_tx() {
            return Err(read_only_error());
        }
        self.store.vacuum()?;
        if analyze {
            self.exec_analyze(verbose, targets)?;
        }
        Ok(QueryResult::empty("VACUUM"))
    }

    pub(super) fn exec_analyze(
        &mut self,
        _verbose: bool,
        targets: &[AnalyzeTarget],
    ) -> SqlResult<QueryResult> {
        // Resolve which (table, optional column subset) pairs to analyze.
        let plan: Vec<(TableSchema, Vec<String>)> = if targets.is_empty() {
            let mut tables = self.with_view(|v| list_tables(v))?;
            tables.retain(|t| !t.is_matview() || t.matview_populated);
            tables.into_iter().map(|t| (t, Vec::new())).collect()
        } else {
            let mut resolved: Vec<(TableSchema, Vec<String>)> = Vec::with_capacity(targets.len());
            for target in targets {
                match self.require_table(target.schema.as_deref(), &target.table) {
                    Ok(table) => {
                        if table.is_matview() && !table.matview_populated {
                            continue;
                        }
                        // Validate all requested columns up front (PostgreSQL reports 42703).
                        let mut cols = Vec::with_capacity(target.columns.len());
                        let mut seen = HashSet::new();
                        for col_name in &target.columns {
                            let idx = table.col_index(col_name).ok_or_else(|| {
                                SqlError::undefined_column_of(&table.name, col_name)
                            })?;
                            let canonical = table.columns[idx].name.clone();
                            if seen.insert(canonical.to_ascii_lowercase()) {
                                cols.push(canonical);
                            }
                        }
                        // Coalesce duplicate table targets in the same statement so e.g.
                        // `ANALYZE t (a), t (b)` analyzes both columns in a single scan and never
                        // clobbers earlier columns with stale pre-statement stats.
                        if let Some((_, existing_cols)) =
                            resolved.iter_mut().find(|(t, _)| t.id == table.id)
                        {
                            if existing_cols.is_empty() || cols.is_empty() {
                                existing_cols.clear();
                            } else {
                                for c in cols {
                                    if !existing_cols.iter().any(|e| e.eq_ignore_ascii_case(&c)) {
                                        existing_cols.push(c);
                                    }
                                }
                            }
                        } else {
                            resolved.push((table, cols));
                        }
                    }
                    Err(e) if e.sqlstate() == "42P01" => {
                        // PostgreSQL skips regular views and sequences (with a notice) rather than failing.
                        if self.is_skippable_relation(target.schema.as_deref(), &target.table)? {
                            continue;
                        }
                        return Err(e);
                    }
                    Err(e) => return Err(e),
                }
            }
            resolved
        };

        if plan.is_empty() {
            return Ok(QueryResult::empty("ANALYZE"));
        }

        let now_ms = self.now_us() / 1_000;
        let mut wb = WriteBatch::new(&self.branch).with_message("ANALYZE");
        for (table, cols) in &plan {
            let stats = self.analyze_one_table(table, cols, now_ms)?;
            save_table_stats_to_batch(&mut wb, table.id, &stats)?;
        }
        // Track analyzed table catalog keys in `effects.catalog` so explicit transactions detect
        // concurrent DDL (`DROP TABLE`, `ALTER TABLE`) on analyzed tables before committing stats.
        let effects = Effects {
            catalog: plan.iter().map(|(t, _)| t.catalog_key()).collect(),
            ..Effects::default()
        };
        self.commit_or_stage(wb, effects)?;
        Ok(QueryResult::empty("ANALYZE"))
    }

    fn is_skippable_relation(&self, schema: Option<&str>, name: &str) -> SqlResult<bool> {
        let schemas = self.search_path();
        self.with_view(|v| {
            if let Some(s) = schema {
                return Ok(load_view_in_schema(v, s, name)?.is_some()
                    || load_sequence(v, s, name)?.is_some());
            }
            for s in &schemas {
                if load_view_in_schema(v, s, name)?.is_some()
                    || load_sequence(v, s, name)?.is_some()
                {
                    return Ok(true);
                }
            }
            Ok(false)
        })
    }

    fn analyze_one_table(
        &self,
        table: &TableSchema,
        requested_cols: &[String],
        now_ms: i64,
    ) -> SqlResult<TableStats> {
        let target_indices: Vec<usize> = if requested_cols.is_empty() {
            (0..table.columns.len()).collect()
        } else {
            requested_cols
                .iter()
                .filter_map(|name| table.col_index(name))
                .collect()
        };

        let existing = if requested_cols.is_empty() {
            None
        } else {
            self.with_view(|v| load_table_stats(v, table.id))?
        };

        // Deterministic seed derived from table_id so tests and runs are reproducible.
        let seed = 0x517C_C1B7_2722_0A95u64 ^ u64::from(table.id);

        let prefix = row_prefix(table.id);
        let end = next_prefix(&prefix);
        let decoder = RowDecoder::new(table);
        let mut scratch = Vec::new();
        let project_row = |raw: &[u8], scratch: &mut Vec<u8>| -> SqlResult<Vec<SampledValue>> {
            let mut row = decoder.decode(raw)?;
            let mut projected = Vec::with_capacity(target_indices.len());
            for &col_idx in &target_indices {
                let val = if col_idx < row.len() {
                    std::mem::replace(&mut row[col_idx], Value::Null)
                } else {
                    Value::Null
                };
                projected.push(SampledValue::from_value(val, scratch));
            }
            Ok(projected)
        };

        // Fast path (autocommit `ANALYZE` and all background auto-`ANALYZE` passes):
        // scan-resistant O(sample_leaves) B+Tree sampling via `get_no_promote` + `Hit::Once`.
        let mut sampled_rows: Vec<Vec<SampledValue>> = Vec::new();
        let fast_stats = self.with_view(|view| {
            view.kv_sample_range(
                Some(&prefix),
                end.as_deref(),
                DEFAULT_SAMPLE_SIZE,
                seed,
                &mut |_, raw| {
                    self.interrupt.tick()?;
                    sampled_rows.push(project_row(raw, &mut scratch)?);
                    Ok(true)
                },
            )
        })?;

        let (row_count, ordered_rows) = match fast_stats {
            Some(stats) => (stats.estimated_rows, sampled_rows),
            None => {
                // Explicit transaction overlay / tracked read view fallback: exact overlay-aware
                // chunked scan with bounded-memory `SampledValue` reservoir.
                let mut sampler: ReservoirSampler<Vec<SampledValue>> =
                    ReservoirSampler::new(DEFAULT_SAMPLE_SIZE, seed);
                self.with_view(|view| {
                    let mut cursor: Option<Vec<u8>> = Some(prefix.clone());
                    loop {
                        self.interrupt.tick()?;
                        let chunk = view.kv_range_limit(
                            cursor.as_deref(),
                            end.as_deref(),
                            Some(ANALYZE_SCAN_CHUNK),
                        )?;
                        if chunk.is_empty() {
                            break;
                        }
                        let chunk_len = chunk.len();
                        let mut last_key = Vec::new();
                        for (i, (key, raw)) in chunk.into_iter().enumerate() {
                            self.interrupt.tick()?;
                            if i + 1 == chunk_len {
                                last_key = key;
                            }
                            if let Some((row_idx, slot)) = sampler.next_slot() {
                                sampler.put(row_idx, slot, project_row(&raw, &mut scratch)?);
                            }
                        }
                        if chunk_len < ANALYZE_SCAN_CHUNK {
                            break;
                        }
                        // `last_key || 0x00` is strictly the smallest byte string > `last_key`.
                        last_key.push(0x00);
                        cursor = Some(last_key);
                    }
                    Ok(())
                })?;
                sampler.into_ordered_samples()
            }
        };

        let sample_size = ordered_rows.len() as u64;

        if row_count == 0 || sample_size == 0 {
            return Ok(TableStats::empty(now_ms));
        }

        // Transpose row-major samples into column-major vectors by move (zero Value clones!).
        let mut columns_data: Vec<Vec<SampledValue>> = (0..target_indices.len())
            .map(|_| Vec::with_capacity(ordered_rows.len()))
            .collect();
        for row in ordered_rows {
            for (col_buf, val) in columns_data.iter_mut().zip(row) {
                col_buf.push(val);
            }
        }

        let mut updated_cols = Vec::with_capacity(target_indices.len());
        for (&col_idx, col_vals) in target_indices.iter().zip(columns_data) {
            self.interrupt.tick()?;
            let col_name = table.columns[col_idx].name.clone();
            updated_cols.push(compute_column_stats_sampled(col_name, &col_vals, row_count));
        }

        let live_columns: Vec<String> = table.columns.iter().map(|c| c.name.clone()).collect();
        Ok(TableStats::merge_columns(
            existing,
            row_count,
            sample_size,
            now_ms,
            updated_cols,
            &live_columns,
        ))
    }

    /// Sample statistics for a single table by `(schema, name, table_id)` without committing.
    ///
    /// Intended for background lazy auto-`ANALYZE`: runs inside a read-only statement snapshot
    /// with full interrupt support (`self.interrupt`), takes zero table/row locks, and returns
    /// `Ok(None)` if the store is in recovery, the branch was deleted/replaced (mismatching
    /// `expected_branch_id`), the table was dropped/recreated (different `table_id`), or the
    /// table is an unpopulated materialized view.
    ///
    /// On success, returns `Some((catalog_key, catalog_bytes, expected_stat_bytes, sample_est_rows, stats))`
    /// where `catalog_bytes` and `expected_stat_bytes` are passed to
    /// [`Self::commit_auto_analyze_stats`] so concurrent DDL, `TRUNCATE`, or manual `ANALYZE`
    /// cannot be overwritten by stale background stats.
    #[allow(clippy::type_complexity)]
    pub fn sample_table_stats_by_id(
        &mut self,
        schema: &str,
        name: &str,
        table_id: u32,
        expected_branch_id: Option<u64>,
    ) -> SqlResult<Option<(Vec<u8>, Vec<u8>, Option<Vec<u8>>, u64, TableStats)>> {
        if self.store.is_in_recovery() {
            return Ok(None);
        }
        let Some(actual_branch_id) = self.branch_id else {
            return Ok(None);
        };
        if expected_branch_id.is_some_and(|want| actual_branch_id != want) {
            return Ok(None);
        }
        let cat_key = table_catalog_key_in_schema(schema, name);
        let stat_key = table_stats_key(table_id);
        let row_pref = row_prefix(table_id);
        let row_end = next_prefix(&row_pref);
        self.run_statement(|sess| {
            if sess.store.is_in_recovery() {
                return Ok(None);
            }
            let Some(raw_cat) = sess.with_view(|v| v.kv_get(&cat_key))? else {
                return Ok(None);
            };
            let table = read_table(&raw_cat)?;
            if table.id != table_id || (table.is_matview() && !table.matview_populated) {
                return Ok(None);
            }
            let expected_stat = sess.with_view(|v| v.kv_get(&stat_key))?;
            let sample_est_rows =
                sess.with_view(|v| v.kv_rough_size(Some(&row_pref), row_end.as_deref()))?;
            let now_ms = sess.now_us() / 1_000;
            let stats = sess.analyze_one_table(&table, &[], now_ms)?;
            Ok(Some((
                cat_key.clone(),
                raw_cat,
                expected_stat,
                sample_est_rows,
                stats,
            )))
        })
    }

    /// Atomically commit a batch of background auto-`ANALYZE` [`TableStats`] into a single DAG
    /// commit on this session's `(branch, database)`.
    ///
    /// Each entry is `(table_id, catalog_key, expected_catalog_bytes, expected_stat_bytes, stats)`
    /// as produced by [`Self::sample_table_stats_by_id`]. Inside the store's commit validation
    /// closure, any table whose catalog entry OR existing stats entry changed concurrently
    /// (`DROP TABLE`, `ALTER TABLE`, `TRUNCATE`, or manual `ANALYZE`) is skipped rather than
    /// failing the whole batch or clobbering newer stats.
    ///
    /// Fails closed if the session's branch was deleted or replaced (`expected_branch_id`
    /// mismatch). Returns `Ok(Some((commit_id, committed_table_ids)))`, or `Ok(None)` if no
    /// tables remained valid (creating zero commits).
    #[allow(clippy::type_complexity)]
    pub fn commit_auto_analyze_stats(
        &mut self,
        entries: Vec<(u32, Vec<u8>, Vec<u8>, Option<Vec<u8>>, TableStats)>,
        expected_branch_id: Option<u64>,
    ) -> SqlResult<Option<(CommitId, Vec<u32>)>> {
        if entries.is_empty() || self.store.is_in_recovery() {
            return Ok(None);
        }
        let Some(actual_branch_id) = self.branch_id else {
            return Err(StoreError::BranchNotFound(self.branch.clone()).into());
        };
        if expected_branch_id.is_some_and(|want| actual_branch_id != want) {
            return Ok(None);
        }
        self.interrupt.check()?;

        struct ScopedCheck {
            table_id: u32,
            scoped_cat: Vec<u8>,
            expected_cat: Vec<u8>,
            scoped_stat: Vec<u8>,
            expected_stat: Option<Vec<u8>>,
        }

        let mut scoped_checks: Vec<ScopedCheck> = Vec::with_capacity(entries.len());
        let mut wb = WriteBatch::new(&self.branch)
            .for_branch_id(Some(actual_branch_id))
            .with_message("AUTO ANALYZE");
        for (table_id, cat_key, expected_cat, expected_stat, stats) in entries {
            let scoped_cat = self.scope_physical_key(&cat_key);
            let scoped_stat = self.scope_physical_key(&table_stats_key(table_id));
            wb.put(scoped_stat.clone(), to_json(&stats)?);
            scoped_checks.push(ScopedCheck {
                table_id,
                scoped_cat,
                expected_cat,
                scoped_stat,
                expected_stat,
            });
        }

        enum AutoCommitErr {
            Sql(SqlError),
            NothingToCommit,
        }
        impl From<StoreError> for AutoCommitErr {
            fn from(e: StoreError) -> Self {
                Self::Sql(SqlError::Store(e))
            }
        }

        let why = Arc::<StopReason>::default();
        let mut committed_ids: Vec<u32> = Vec::new();
        let res = self.store.stage_commit::<AutoCommitErr>(
            wb.stop_if(self.must_stop(&why)),
            |head, ops| {
                if self.store.is_in_recovery() {
                    return Err(AutoCommitErr::Sql(SqlError::Store(StoreError::ReadOnly)));
                }
                let mut valid_stat_keys: HashSet<Vec<u8>> =
                    HashSet::with_capacity(scoped_checks.len());
                for check in &scoped_checks {
                    let cat_ok = match head.kv_get(&check.scoped_cat) {
                        Ok(Some(cur)) => cur == check.expected_cat,
                        Ok(None) => false,
                        Err(e) => return Err(AutoCommitErr::Sql(e)),
                    };
                    if !cat_ok {
                        continue;
                    }
                    let stat_ok = match head.kv_get(&check.scoped_stat) {
                        Ok(cur) => cur == check.expected_stat,
                        Err(e) => return Err(AutoCommitErr::Sql(e)),
                    };
                    if stat_ok {
                        valid_stat_keys.insert(check.scoped_stat.clone());
                        committed_ids.push(check.table_id);
                    }
                }
                if valid_stat_keys.is_empty() {
                    return Err(AutoCommitErr::NothingToCommit);
                }
                ops.retain(|op| match op {
                    KvOp::Put { key, .. } => valid_stat_keys.contains(key),
                    _ => false,
                });
                if ops.is_empty() {
                    return Err(AutoCommitErr::NothingToCommit);
                }
                Ok(())
            },
            || {},
        );
        match res {
            Ok((commit_id, synced)) => {
                self.last_commit_id = Some(commit_id);
                synced.wait()?;
                Ok(Some((commit_id, committed_ids)))
            }
            Err(AutoCommitErr::NothingToCommit) => Ok(None),
            Err(AutoCommitErr::Sql(e)) => Err(why.lock().unwrap().take().unwrap_or(e)),
        }
    }

    /// Analyze and commit statistics for a single table by `(schema, name, table_id)`.
    pub fn analyze_table_by_id(
        &mut self,
        schema: &str,
        name: &str,
        table_id: u32,
    ) -> SqlResult<Option<(CommitId, TableStats)>> {
        let Some((cat_key, raw_cat, expected_stat, _, stats)) =
            self.sample_table_stats_by_id(schema, name, table_id, self.branch_id)?
        else {
            return Ok(None);
        };
        let stats_out = stats.clone();
        let Some((commit_id, _)) = self.commit_auto_analyze_stats(
            vec![(table_id, cat_key, raw_cat, expected_stat, stats)],
            self.branch_id,
        )?
        else {
            return Ok(None);
        };
        Ok(Some((commit_id, stats_out)))
    }
}
