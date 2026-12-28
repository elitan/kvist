//! Real `ANALYZE` and `VACUUM ANALYZE` execution with bounded-memory reservoir sampling
//! and CoW-native `\x01cat/stat/<table_id>` storage.

use std::collections::HashSet;

use kvist_store::{WriteBatch, next_prefix};

use super::*;
use crate::ast::AnalyzeTarget;
use crate::catalog::{
    RowDecoder, TableSchema, list_tables, load_sequence, load_view_in_schema, row_prefix,
};
use crate::stats::{
    DEFAULT_SAMPLE_SIZE, ReservoirSampler, TableStats, compute_column_stats, load_table_stats,
    save_table_stats_to_batch,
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
        let mut sampler: ReservoirSampler<Vec<Value>> =
            ReservoirSampler::new(DEFAULT_SAMPLE_SIZE, seed);

        let prefix = row_prefix(table.id);
        let end = next_prefix(&prefix);
        let decoder = RowDecoder::new(table);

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
                        let row = decoder.decode(&raw)?;
                        let mut projected = Vec::with_capacity(target_indices.len());
                        for &col_idx in &target_indices {
                            projected.push(row.get(col_idx).cloned().unwrap_or(Value::Null));
                        }
                        sampler.put(row_idx, slot, projected);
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

        let (row_count, ordered_rows) = sampler.into_ordered_samples();
        let sample_size = ordered_rows.len() as u64;

        if row_count == 0 {
            return Ok(TableStats::empty(now_ms));
        }

        let mut updated_cols = Vec::with_capacity(target_indices.len());
        for (pos, &col_idx) in target_indices.iter().enumerate() {
            self.interrupt.tick()?;
            let col_vals: Vec<Value> = ordered_rows.iter().map(|row| row[pos].clone()).collect();
            let col_name = table.columns[col_idx].name.clone();
            updated_cols.push(compute_column_stats(col_name, &col_vals, row_count));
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
}
