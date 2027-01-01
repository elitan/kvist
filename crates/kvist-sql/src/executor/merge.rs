//! PostgreSQL 15–18 `MERGE INTO` statement execution.

use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use super::joined_table::same_kind;
use super::joins::RowIndex;
use super::known_keys::OtherRows;
use super::select::for_each_child_mut;
use super::triggers::{Event, Meddling, Triggers, assigned_columns, updated_columns};
use super::writes::{Row, Step, Writes};
use super::*;
use crate::key_lookup::is_in_lookup_key;
use crate::plpgsql::{TriggerEvent, TriggerTime};
use crate::typing::resolve_assigned;

/// Below this target row count, a single range scan over 1-2 leaf pages beats planning + key lookups.
const MIN_INDEXED_MERGE_TARGET_ROWS: u64 = FEW_LOOKUPS * SCANNED_ROWS_PER_LOOKUP;

type TargetRows = Vec<(Vec<u8>, Row)>;

enum PreparedAction {
    Update {
        assignments: Vec<(String, Expr)>,
    },
    Delete,
    Insert {
        target_cols: Vec<usize>,
        overriding: Option<Overriding>,
        values: Option<Vec<Expr>>,
    },
    DoNothing,
}

struct PreparedClause {
    match_kind: MergeMatchKind,
    condition: Option<Expr>,
    action: PreparedAction,
}

struct MergeScopes<'a> {
    target_names: &'a [(Option<String>, String)],
    target_types: &'a [DataType],
    source_names: &'a [(Option<String>, String)],
    source_types: &'a [DataType],
    both_names: &'a [(Option<String>, String)],
    both_types: &'a [DataType],
    with_ctid: bool,
    has_returning: bool,
    null_source: Vec<Value>,
    target_len: usize,
}

/// Cardinality error raised when a single target row would be updated or deleted more than once
/// within the same `MERGE` command (PostgreSQL SQLSTATE `21000`).
fn merge_cardinality_error() -> SqlError {
    SqlError::Pg {
        code: "21000",
        message: "MERGE command cannot affect row a second time".into(),
    }
    .with_hint("Ensure that not more than one source row matches any one target row.")
}

/// Replace valid zero-argument `merge_action()` calls in `RETURNING` with a hidden placeholder
/// column reference while preserving default column naming (`merge_action`).
fn rewrite_returning_merge_action(
    items: &[SelectItem],
    placeholder_col: &str,
) -> SqlResult<Vec<SelectItem>> {
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        match item {
            SelectItem::Wildcard | SelectItem::QualifiedWildcard(_) => out.push(item.clone()),
            SelectItem::Expr { expr, alias } => {
                let mut cloned = expr.clone();
                let mut replaced = false;
                rewrite_expr_merge_action(&mut cloned, placeholder_col, &mut replaced)?;
                let alias = match (alias, replaced) {
                    (Some(a), _) => Some(a.clone()),
                    (None, true) => Some(default_expr_name(expr)),
                    (None, false) => None,
                };
                out.push(SelectItem::Expr {
                    expr: cloned,
                    alias,
                });
            }
        }
    }
    Ok(out)
}

fn rewrite_expr_merge_action(
    expr: &mut Expr,
    placeholder_col: &str,
    replaced: &mut bool,
) -> SqlResult<()> {
    if let Expr::Function {
        name,
        args,
        distinct,
        over,
        filter,
        order_by,
        ..
    } = expr
        && name.eq_ignore_ascii_case("merge_action")
    {
        if !args.is_empty()
            || *distinct
            || over.is_some()
            || filter.is_some()
            || !order_by.is_empty()
        {
            return Err(SqlError::syntax("MERGE_ACTION() takes no arguments"));
        }
        *expr = Expr::Identifier(placeholder_col.to_string());
        *replaced = true;
        return Ok(());
    }
    let mut err: Option<SqlError> = None;
    for_each_child_mut(expr, &mut |child| {
        if err.is_none()
            && let Err(e) = rewrite_expr_merge_action(child, placeholder_col, replaced)
        {
            err = Some(e);
        }
    });
    if let Some(e) = err {
        return Err(e);
    }
    match expr {
        Expr::Subquery(q)
        | Expr::Exists { subquery: q, .. }
        | Expr::InSubquery { subquery: q, .. } => {
            rewrite_query_merge_action(q, placeholder_col, replaced)?;
        }
        _ => {}
    }
    Ok(())
}

fn rewrite_query_merge_action(
    query: &mut Query,
    placeholder_col: &str,
    replaced: &mut bool,
) -> SqlResult<()> {
    for cte in &mut query.with {
        if let CteBody::Query(q) = &mut cte.body {
            rewrite_query_merge_action(q, placeholder_col, replaced)?;
        }
    }
    rewrite_set_expr_merge_action(&mut query.body, placeholder_col, replaced)?;
    for ob in &mut query.order_by {
        rewrite_expr_merge_action(&mut ob.expr, placeholder_col, replaced)?;
    }
    if let Some(e) = &mut query.limit {
        rewrite_expr_merge_action(e, placeholder_col, replaced)?;
    }
    if let Some(e) = &mut query.offset {
        rewrite_expr_merge_action(e, placeholder_col, replaced)?;
    }
    Ok(())
}

fn rewrite_set_expr_merge_action(
    body: &mut SetExpr,
    placeholder_col: &str,
    replaced: &mut bool,
) -> SqlResult<()> {
    match body {
        SetExpr::Select(sel) => {
            for item in &mut sel.projection {
                if let SelectItem::Expr { expr, .. } = item {
                    rewrite_expr_merge_action(expr, placeholder_col, replaced)?;
                }
            }
            for e in sel
                .distinct_on
                .iter_mut()
                .chain(&mut sel.where_clause)
                .chain(&mut sel.having)
            {
                rewrite_expr_merge_action(e, placeholder_col, replaced)?;
            }
            sel.try_for_each_group_expr_mut(&mut |e| {
                rewrite_expr_merge_action(e, placeholder_col, replaced)
            })?;
            for join in &mut sel.joins {
                if let Some(e) = &mut join.on {
                    rewrite_expr_merge_action(e, placeholder_col, replaced)?;
                }
            }
        }
        SetExpr::Query(q) => rewrite_query_merge_action(q, placeholder_col, replaced)?,
        SetExpr::Union { left, right, .. }
        | SetExpr::Intersect { left, right, .. }
        | SetExpr::Except { left, right, .. } => {
            rewrite_set_expr_merge_action(left, placeholder_col, replaced)?;
            rewrite_set_expr_merge_action(right, placeholder_col, replaced)?;
        }
        SetExpr::Values(rows) => {
            for row in rows {
                for e in row {
                    rewrite_expr_merge_action(e, placeholder_col, replaced)?;
                }
            }
        }
    }
    Ok(())
}

fn clauses_have_subquery(merge: &MergeStmt) -> bool {
    if has_subquery(&merge.returning) || contains_subquery(&merge.on) {
        return true;
    }
    merge.clauses.iter().any(|c| {
        c.condition.as_ref().is_some_and(contains_subquery)
            || match &c.action {
                MergeAction::Update { assignments } => {
                    assignments.iter().any(|(_, e)| contains_subquery(e))
                }
                MergeAction::Insert {
                    values: Some(vals), ..
                } => vals.iter().any(contains_subquery),
                MergeAction::Insert { values: None, .. }
                | MergeAction::Delete
                | MergeAction::DoNothing => false,
            }
    })
}

impl Session {
    pub(super) fn exec_merge(
        &mut self,
        merge: &MergeStmt,
        params: &[Value],
    ) -> SqlResult<QueryResult> {
        self.run_atomic_stmt("MERGE", |s| {
            s.run_with_ctes(&merge.with, merge.recursive, params, |s, ctes| {
                s.merge_with_ctes(merge, params, ctes)
            })
        })
    }

    fn resolve_merge_target(&self, merge: &MergeStmt) -> SqlResult<Arc<TableSchema>> {
        if let Some(table) = self.resolve_table_cached(merge.schema.as_deref(), &merge.table)? {
            if table.is_matview() {
                return Err(SqlError::cannot_change_matview(&table.name));
            }
            return Ok(table);
        }
        if let Some(view) = self.find_view(merge.schema.as_deref(), &merge.table)? {
            return Err(SqlError::Pg {
                code: "42809",
                message: format!("cannot execute MERGE on relation \"{}\"", view.name),
            }
            .with_detail("This operation is not supported for views."));
        }
        if self
            .lookup_sequence(merge.schema.as_deref(), &merge.table)?
            .is_some()
        {
            return Err(SqlError::Pg {
                code: "42809",
                message: format!("cannot execute MERGE on relation \"{}\"", merge.table),
            }
            .with_detail("This operation is not supported for sequences."));
        }
        Err(SqlError::undefined_table(&merge.table))
    }

    fn merge_with_ctes(
        &mut self,
        merge: &MergeStmt,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<QueryResult> {
        if clauses_have_subquery(merge) {
            self.hide_own_changes();
        }
        let schema = self.resolve_merge_target(merge)?;
        self.lock_target_tables(&[schema.id])?;
        // Check `row_security = off` before firing any BEFORE STATEMENT triggers.
        let _ = self.rls_enforced(&schema)?;

        let target_qual = merge.alias.as_deref().unwrap_or(&schema.name);
        let with_ctid = self.needs_ctid.get();

        let mut target_names = column_bindings(&schema, target_qual);
        let mut target_types = column_types(&schema);
        if with_ctid {
            system_columns::bind(&mut target_names, &mut target_types, target_qual);
        }

        // Materialize data source once before any modifications.
        let source_slice = std::slice::from_ref(&merge.source);
        let (source_names, source_types, source_rows) =
            self.scan_from_and_joins(source_slice, &[], params, ctes)?;

        // Reject duplicate table/alias name between target and source (PostgreSQL 42712).
        if source_names.iter().any(|(q, _)| {
            q.as_deref()
                .is_some_and(|q| q.eq_ignore_ascii_case(target_qual))
        }) {
            return Err(SqlError::Pg {
                code: "42712",
                message: format!("name \"{target_qual}\" specified more than once"),
            });
        }

        let mut both_names = target_names.clone();
        both_names.extend(source_names.iter().cloned());
        let mut both_types = target_types.clone();
        both_types.extend(source_types.iter().cloned());

        // Validate and resolve ON condition.
        select::check_unambiguous(&merge.on, &both_names)?;
        let on_enum = self.dml_with_enum_order(
            &merge.on,
            &schema,
            &[target_qual],
            (source_slice, &[]),
            params,
            ctes,
        )?;
        let on_expr = self
            .resolve_condition(&on_enum, "ON", &both_names, &both_types, ctes)?
            .into_owned();

        // Pre-validate and resolve all WHEN clauses (even if 0 rows match).
        let prepared = self.prepare_merge_clauses(
            merge,
            &schema,
            target_qual,
            source_slice,
            (&target_names, &target_types),
            (&source_names, &source_types),
            (&both_names, &both_types),
            params,
            ctes,
        )?;

        // Pre-validate RETURNING (including merge_action()).
        let action_col = select::placeholder("merge_action", 0);
        let mut ret_names = both_names.clone();
        let mut ret_types = both_types.clone();
        ret_names.push((None, action_col.clone()));
        ret_types.push(DataType::Text);

        let resolved_returning = if merge.returning.is_empty() {
            Vec::new()
        } else {
            let rewritten = rewrite_returning_merge_action(&merge.returning, &action_col)?;
            check_returning(&rewritten, &ret_names)?;
            let with_enums = self.dml_with_enum_order(
                &rewritten[..],
                &schema,
                &[target_qual],
                (source_slice, &[]),
                params,
                ctes,
            )?;
            self.resolve_items(&with_enums, &ret_names, &ret_types, ctes)?
                .into_owned()
        };

        // Commit any writes made by volatile functions in USING before firing triggers or scanning.
        self.end_functions_on(&schema, &[])?;

        // Collect trigger events across all WHEN clauses and fire BEFORE STATEMENT triggers
        // before scanning the target table (matching PostgreSQL ExecModifyTable).
        let events = collect_merge_events(&schema, &prepared);
        let triggers = self.triggers_for(&schema, &events)?;
        let has_row_triggers = triggers.as_ref().is_some_and(|t| t.fires_by_row(&events));

        let mut meddling = Meddling::default();
        meddling.skip(self);
        if let Some(triggers) = &triggers {
            for event in &events {
                self.fire_statement(triggers, TriggerTime::Before, event)?;
            }
            meddling.look(self, &schema)?;
        }

        // Scan target table snapshot BEFORE any MERGE row mutations (newly inserted rows are never
        // matched by the same MERGE command, while BEFORE STATEMENT changes are visible).
        let needs_unmatched_target = prepared
            .iter()
            .any(|c| c.match_kind == MergeMatchKind::NotMatchedBySource);
        let target_rows = self.scan_merge_target_rows(
            &schema,
            target_qual,
            &on_expr,
            &target_names,
            &source_names,
            &source_types,
            &source_rows,
            needs_unmatched_target,
            with_ctid,
            params,
            ctes,
        )?;
        // Reset meddling baseline after BEFORE STATEMENT so BEFORE ROW checks only catch
        // changes made after target_rows was scanned.
        let mut meddling = Meddling::default();
        meddling.skip(self);

        // Build optional hash index on target rows for equi-join conjuncts in ON.
        let target_index = self.build_merge_target_index(
            &on_expr,
            &source_names,
            &target_names,
            &source_rows,
            &target_rows,
        )?;

        let rules = self.row_rules(&schema)?;
        let branch = self.branch.clone();
        let mut writes = Writes::new((&schema, &rules), params, &branch, "MERGE");
        writes.returned = (!merge.returning.is_empty()).then(Vec::new);
        writes.fired = triggers
            .as_ref()
            .is_some_and(|t| t.needs_rows(&events))
            .then(Vec::new);

        let scopes = MergeScopes {
            target_names: &target_names,
            target_types: &target_types,
            source_names: &source_names,
            source_types: &source_types,
            both_names: &both_names,
            both_types: &both_types,
            with_ctid,
            has_returning: !merge.returning.is_empty(),
            null_source: vec![Value::Null; source_names.len()],
            target_len: target_rows.len(),
        };

        let mut target_matched = vec![false; target_rows.len()];
        let mut modified_targets: HashSet<usize> = HashSet::new();
        let mut sequences: HashMap<usize, Option<SequenceSchema>> = HashMap::new();
        let mut merge_returned: Vec<Row> = Vec::new();
        let has_not_matched_by_source = prepared
            .iter()
            .any(|c| c.match_kind == MergeMatchKind::NotMatchedBySource);
        if !has_row_triggers {
            let expected = source_rows.len().max(if has_not_matched_by_source {
                target_rows.len()
            } else {
                0
            });
            writes.enable_hnsw_batch(self, expected)?;
        }

        {
            let mut ctx = MergeExecState {
                schema: &schema,
                scopes: &scopes,
                triggers: triggers.as_deref(),
                params,
                ctes,
                writes: &mut writes,
                modified_targets: &mut modified_targets,
                sequences: &mut sequences,
                merge_returned: &mut merge_returned,
                meddling: &mut meddling,
            };

            if has_row_triggers {
                self.run_merge_loop_with_triggers(
                    &on_expr,
                    &prepared,
                    &source_rows,
                    &target_rows,
                    target_index.as_ref(),
                    has_not_matched_by_source,
                    &mut target_matched,
                    &mut ctx,
                )?;
            } else {
                let base = self.base_view()?;
                let mut ov = OverlayView::new(&base);
                self.run_merge_loop_in_overlay(
                    &mut ov,
                    &on_expr,
                    &prepared,
                    &source_rows,
                    &target_rows,
                    target_index.as_ref(),
                    has_not_matched_by_source,
                    &mut target_matched,
                    &mut ctx,
                )?;
                if triggers.is_none() && !self.cascades_to_triggers(ctx.writes)? {
                    self.follow_keys(&mut ov, ctx.writes)?;
                }
            }
        }

        self.end_functions(Ok(()))?;

        if triggers.is_some() || !writes.changes.is_empty() {
            self.finish_with_triggers(&mut writes)?;
        }

        self.settle_pending_unique(&mut writes)?;
        self.settle_pending_fks(&mut writes);
        if functions::any_user_call(&resolved_returning) {
            self.flush(&mut writes)?;
        }

        let mut result = affected_rows("MERGE", writes.affected);
        if !resolved_returning.is_empty() {
            (result.columns, result.rows) = self.project_rows(
                &resolved_returning,
                &ret_names,
                &ret_types,
                merge_returned.into(),
                None,
                params,
                ctes,
            )?;
        }
        self.flush(&mut writes)?;
        self.fire_later(&triggers, events, writes.fired.take());
        Ok(result)
    }

    #[allow(clippy::too_many_arguments)]
    fn prepare_merge_clauses(
        &self,
        merge: &MergeStmt,
        schema: &TableSchema,
        target_qual: &str,
        source_slice: &[TableFactor],
        (target_names, target_types): (&[(Option<String>, String)], &[DataType]),
        (source_names, source_types): (&[(Option<String>, String)], &[DataType]),
        (both_names, both_types): (&[(Option<String>, String)], &[DataType]),
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Vec<PreparedClause>> {
        let mut prepared = Vec::with_capacity(merge.clauses.len());
        for clause in &merge.clauses {
            let (scope_names, scope_types) = match clause.match_kind {
                MergeMatchKind::Matched => (both_names, both_types),
                MergeMatchKind::NotMatchedByTarget => (source_names, source_types),
                MergeMatchKind::NotMatchedBySource => (target_names, target_types),
            };
            let enum_targets: &[&str] = match clause.match_kind {
                MergeMatchKind::Matched | MergeMatchKind::NotMatchedBySource => &[target_qual],
                MergeMatchKind::NotMatchedByTarget => &[],
            };
            let enum_sources: &[TableFactor] = match clause.match_kind {
                MergeMatchKind::Matched | MergeMatchKind::NotMatchedByTarget => source_slice,
                MergeMatchKind::NotMatchedBySource => &[],
            };

            let condition = match &clause.condition {
                Some(cond) => {
                    select::check_unambiguous(cond, scope_names)?;
                    let cond = self.dml_with_enum_order(
                        cond,
                        schema,
                        enum_targets,
                        (enum_sources, &[]),
                        params,
                        ctes,
                    )?;
                    Some(
                        self.resolve_condition(&cond, "WHEN", scope_names, scope_types, ctes)?
                            .into_owned(),
                    )
                }
                None => None,
            };

            let action = match &clause.action {
                MergeAction::DoNothing => PreparedAction::DoNothing,
                MergeAction::Delete => PreparedAction::Delete,
                MergeAction::Update { assignments } => {
                    for (_, e) in assignments {
                        select::check_unambiguous(e, scope_names)?;
                    }
                    let with_enums = self.dml_with_enum_order(
                        &assignments[..],
                        schema,
                        enum_targets,
                        (enum_sources, &[]),
                        params,
                        ctes,
                    )?;
                    let resolved = self.resolve_assignments(
                        &with_enums,
                        schema,
                        scope_names,
                        scope_types,
                        ctes,
                    )?;
                    PreparedAction::Update {
                        assignments: resolved,
                    }
                }
                MergeAction::Insert {
                    columns,
                    overriding,
                    values,
                } => {
                    let mut target_cols = match columns {
                        Some(cols) => insert_columns(schema, cols)?,
                        None => (0..schema.columns.len()).collect(),
                    };
                    let resolved_values = match values {
                        None => None,
                        Some(vals) => {
                            if columns.is_none() {
                                target_cols.truncate(vals.len());
                            }
                            check_width(target_cols.len(), vals.len())?;
                            let mut out = Vec::with_capacity(vals.len());
                            for (&cidx, expr) in target_cols.iter().zip(vals.iter()) {
                                let col = &schema.columns[cidx];
                                let ignored =
                                    *overriding == Some(Overriding::User) && col.identity.is_some();
                                let may_be_given = col.generated_expr.is_none()
                                    && (ignored || *overriding == Some(Overriding::System));
                                if columns::is_always_generated(col)
                                    && !may_be_given
                                    && !matches!(expr, Expr::Default)
                                {
                                    return Err(columns::write_to_generated(col));
                                }
                                if matches!(expr, Expr::Default) {
                                    out.push(Expr::Default);
                                    continue;
                                }
                                select::check_unambiguous(expr, source_names)?;
                                let expr = self.dml_with_enum_order(
                                    expr,
                                    schema,
                                    &[],
                                    (source_slice, &[]),
                                    params,
                                    ctes,
                                )?;
                                let mut expr = expr.into_owned();
                                self.with_types(source_names, source_types, ctes, |env| {
                                    resolve_assigned(&mut expr, env, &col.data_type, &col.name)
                                })?;
                                out.push(expr);
                            }
                            Some(out)
                        }
                    };
                    PreparedAction::Insert {
                        target_cols,
                        overriding: *overriding,
                        values: resolved_values,
                    }
                }
            };

            prepared.push(PreparedClause {
                match_kind: clause.match_kind,
                condition,
                action,
            });
        }
        Ok(prepared)
    }

    #[allow(clippy::too_many_arguments)]
    fn scan_merge_target_rows(
        &self,
        schema: &TableSchema,
        target_qual: &str,
        on_expr: &Expr,
        target_names: &[(Option<String>, String)],
        source_names: &[(Option<String>, String)],
        source_types: &[DataType],
        source_rows: &[Row],
        has_not_matched_by_source: bool,
        with_ctid: bool,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<TargetRows> {
        let rls_pred =
            self.rls_using_predicate(schema, &schema.name, super::rls::RlsCommand::Select)?;
        if !has_not_matched_by_source && rls_pred.is_none() && source_rows.is_empty() {
            return Ok(Vec::new());
        }
        let before = self.overlay_before();
        let mut base = self.base_view()?;
        if let (BaseSource::Tx(tx), Some(before)) = (&mut base.source, &before) {
            tx.overlay = before;
        }

        if !has_not_matched_by_source
            && rls_pred.is_none()
            && !self.has_positional_ctid(schema, target_qual)
            && let Some(mut rows) = self.scan_merge_target_by_key(
                schema,
                target_qual,
                &base,
                on_expr,
                target_names,
                source_names,
                source_types,
                source_rows,
                params,
                ctes,
            )?
        {
            if with_ctid {
                for (i, (rk, row)) in rows.iter_mut().enumerate() {
                    self.append_system_columns(&base, schema, rk, i, row)?;
                }
            }
            return Ok(rows);
        }
        let pref = row_prefix(schema.id);
        let end = next_prefix(&pref);
        let raw_rows = base.kv_range(Some(&pref), end.as_deref())?;
        let mut out = Vec::with_capacity(raw_rows.len());
        if let Some(pred) = &rls_pred
            && !raw_rows.is_empty()
        {
            if raw_rows.len() <= super::rls::RLS_PREPARE_AFTER {
                for (i, (rk, raw)) in raw_rows.into_iter().enumerate() {
                    self.interrupt.tick()?;
                    let mut row = schema.decode_row(&raw)?;
                    if !self.eval_rls_row(schema, &schema.name, pred, &row, params)? {
                        continue;
                    }
                    if with_ctid {
                        self.append_system_columns(&base, schema, &rk, i, &mut row)?;
                    }
                    out.push((rk, row));
                }
            } else {
                let mut iter = raw_rows.into_iter().enumerate();
                for (i, (rk, raw)) in iter.by_ref().take(super::rls::RLS_PREPARE_AFTER) {
                    self.interrupt.tick()?;
                    let mut row = schema.decode_row(&raw)?;
                    if !self.eval_rls_row(schema, &schema.name, pred, &row, params)? {
                        continue;
                    }
                    if with_ctid {
                        self.append_system_columns(&base, schema, &rk, i, &mut row)?;
                    }
                    out.push((rk, row));
                }
                let mut check = super::rls::PreparedRlsCheck::new(schema, &schema.name, pred);
                let _guard = check.begin_loop(self, params)?;
                for (i, (rk, raw)) in iter {
                    self.interrupt.tick()?;
                    let mut row = schema.decode_row(&raw)?;
                    if !check.check_row_in_loop(self, &row, params)? {
                        continue;
                    }
                    if with_ctid {
                        self.append_system_columns(&base, schema, &rk, i, &mut row)?;
                    }
                    out.push((rk, row));
                }
            }
        } else {
            for (i, (rk, raw)) in raw_rows.into_iter().enumerate() {
                self.interrupt.tick()?;
                let mut row = schema.decode_row(&raw)?;
                if with_ctid {
                    self.append_system_columns(&base, schema, &rk, i, &mut row)?;
                }
                out.push((rk, row));
            }
        }
        Ok(out)
    }

    /// Fetch only target rows that can match `source_rows` via primary key or index, reusing
    /// `plan_known_keys` + `rows_by_key` (same path as `UPDATE ... FROM`). Returns `None` to fall
    /// back to a full target scan when no indexed equality applies or a scan is cheaper.
    #[allow(clippy::too_many_arguments)]
    fn scan_merge_target_by_key(
        &self,
        schema: &TableSchema,
        target_qual: &str,
        base: &dyn KvView,
        on_expr: &Expr,
        target_names: &[(Option<String>, String)],
        source_names: &[(Option<String>, String)],
        source_types: &[DataType],
        source_rows: &[Row],
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Option<TargetRows>> {
        let mut conjuncts = Vec::new();
        split_and_conjuncts(on_expr, &mut conjuncts);
        let equal: Vec<(usize, usize)> = conjuncts
            .iter()
            .filter_map(|c| match c {
                Expr::Binary {
                    left,
                    op: BinaryOp::Eq,
                    right,
                } => resolve_equi_join_cols(target_names, source_names, left, right),
                _ => None,
            })
            .collect();
        let has_indexed_eq = equal.iter().any(|&(tgt_col, src_col)| {
            tgt_col < schema.columns.len()
                && is_in_lookup_key(schema, tgt_col)
                && same_kind(&source_types[src_col], &schema.columns[tgt_col].data_type)
        });
        if !has_indexed_eq {
            return Ok(None);
        }
        if self.rough_rows(schema)? <= MIN_INDEXED_MERGE_TARGET_ROWS {
            return Ok(None);
        }
        let others = OtherRows {
            types: source_types,
            rows: source_rows,
            equal: &equal,
        };
        let Some((plan, keys)) = self.plan_known_keys(
            (schema, target_qual),
            None,
            Some(on_expr),
            Some(others),
            None,
            params,
            ctes,
        )?
        else {
            return Ok(None);
        };
        match self.rows_by_key(plan, base, (schema, target_qual), Some(&keys), params) {
            Ok(rows) => Ok(Some(rows)),
            Err(e) => self.if_retry_may_help(e).map(|()| None),
        }
    }

    fn build_merge_target_index(
        &self,
        on_expr: &Expr,
        source_names: &[(Option<String>, String)],
        target_names: &[(Option<String>, String)],
        source_rows: &[Row],
        target_rows: &[(Vec<u8>, Row)],
    ) -> SqlResult<Option<RowIndex>> {
        if source_rows.is_empty() || target_rows.is_empty() {
            return Ok(None);
        }
        let mut conjuncts = Vec::new();
        split_and_conjuncts(on_expr, &mut conjuncts);
        let equal: Vec<(usize, usize)> = conjuncts
            .iter()
            .filter_map(|c| match c {
                Expr::Binary {
                    left,
                    op: BinaryOp::Eq,
                    right,
                } => resolve_equi_join_cols(source_names, target_names, left, right),
                _ => None,
            })
            .collect();
        if equal.is_empty() {
            return Ok(None);
        }
        let add = |all, value: &Value| Ok::<u32, SqlError>(all | kinds(value.loaded()?));
        let mut keys = Vec::with_capacity(equal.len());
        for &(src_col, tgt_col) in &equal {
            let src_kinds = source_rows
                .iter()
                .try_fold(0, |all, r| add(all, &r[src_col]))?;
            let tgt_kinds = target_rows
                .iter()
                .try_fold(0, |all, (_, r)| add(all, &r[tgt_col]))?;
            keys.push((src_col, tgt_col, JoinKeys::for_kinds(src_kinds, tgt_kinds)));
        }
        let tgt_vals: Vec<Row> = target_rows.iter().map(|(_, r)| r.clone()).collect();
        RowIndex::new(keys, &tgt_vals, &self.interrupt)
    }

    #[allow(clippy::too_many_arguments)]
    fn run_merge_loop_in_overlay(
        &self,
        ov: &mut OverlayView<'_>,
        on_expr: &Expr,
        prepared: &[PreparedClause],
        source_rows: &[Row],
        target_rows: &[(Vec<u8>, Row)],
        target_index: Option<&RowIndex>,
        has_not_matched_by_source: bool,
        target_matched: &mut [bool],
        ctx: &mut MergeExecState<'_, '_>,
    ) -> SqlResult<()> {
        let mut both_buf =
            Vec::with_capacity(ctx.scopes.target_names.len() + ctx.scopes.source_names.len());
        for src in source_rows {
            self.interrupt.tick()?;
            let mut matched_any = false;
            let candidates: CandidateIter<'_> = match target_index {
                Some(idx) => CandidateIter::Indexed(idx.matches(src).iter().copied()),
                None => CandidateIter::All(0..target_rows.len()),
            };
            for ti in candidates {
                self.interrupt.tick()?;
                let (rk, tgt) = &target_rows[ti];
                both_buf.clear();
                both_buf.extend_from_slice(tgt);
                both_buf.extend_from_slice(src);
                if !self.eval_merge_cond(
                    on_expr,
                    ctx.scopes.both_names,
                    &both_buf,
                    ctx.scopes.both_types,
                    ctx.params,
                    ctx.ctes,
                )? {
                    continue;
                }
                matched_any = true;
                target_matched[ti] = true;
                self.apply_matched_no_triggers(ov, prepared, ti, rk, &both_buf, src, ctx)?;
            }
            if !matched_any {
                self.apply_not_matched_by_target_no_triggers(ov, prepared, src, ctx)?;
            }
        }
        if has_not_matched_by_source {
            for (ti, (rk, tgt)) in target_rows.iter().enumerate() {
                if target_matched[ti] {
                    continue;
                }
                self.interrupt.tick()?;
                self.apply_not_matched_by_source_no_triggers(ov, prepared, ti, rk, tgt, ctx)?;
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn run_merge_loop_with_triggers(
        &mut self,
        on_expr: &Expr,
        prepared: &[PreparedClause],
        source_rows: &[Row],
        target_rows: &[(Vec<u8>, Row)],
        target_index: Option<&RowIndex>,
        has_not_matched_by_source: bool,
        target_matched: &mut [bool],
        ctx: &mut MergeExecState<'_, '_>,
    ) -> SqlResult<()> {
        let mut both_buf =
            Vec::with_capacity(ctx.scopes.target_names.len() + ctx.scopes.source_names.len());
        for src in source_rows {
            self.interrupt.tick()?;
            let mut matched_any = false;
            let candidates: Vec<usize> = match target_index {
                Some(idx) => idx.matches(src).to_vec(),
                None => (0..target_rows.len()).collect(),
            };
            for ti in candidates {
                self.interrupt.tick()?;
                let (rk, tgt) = &target_rows[ti];
                both_buf.clear();
                both_buf.extend_from_slice(tgt);
                both_buf.extend_from_slice(src);
                if !self.eval_merge_cond(
                    on_expr,
                    ctx.scopes.both_names,
                    &both_buf,
                    ctx.scopes.both_types,
                    ctx.params,
                    ctx.ctes,
                )? {
                    continue;
                }
                matched_any = true;
                target_matched[ti] = true;
                self.apply_matched_with_triggers(prepared, ti, rk, &both_buf, src, ctx)?;
            }
            if !matched_any {
                self.apply_not_matched_by_target_with_triggers(prepared, src, ctx)?;
            }
        }
        if has_not_matched_by_source {
            for (ti, (rk, tgt)) in target_rows.iter().enumerate() {
                if target_matched[ti] {
                    continue;
                }
                self.interrupt.tick()?;
                self.apply_not_matched_by_source_with_triggers(prepared, ti, rk, tgt, ctx)?;
            }
        }
        Ok(())
    }

    fn eval_merge_cond(
        &self,
        expr: &Expr,
        names: &[(Option<String>, String)],
        values: &[Value],
        types: &[DataType],
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<bool> {
        let env = RowEnv {
            col_names: names,
            values,
            types,
            params,
            active_branch: &self.branch,
            outer: &[],
        };
        Ok(self.eval_expr_full(expr, &env, ctes)?.as_bool()? == Some(true))
    }

    #[allow(clippy::too_many_arguments)]
    fn first_matching_clause<'c>(
        &self,
        prepared: &'c [PreparedClause],
        kind: MergeMatchKind,
        names: &[(Option<String>, String)],
        values: &[Value],
        types: &[DataType],
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Option<&'c PreparedClause>> {
        for clause in prepared {
            if clause.match_kind != kind {
                continue;
            }
            let ok = match &clause.condition {
                Some(cond) => self.eval_merge_cond(cond, names, values, types, params, ctes)?,
                None => true,
            };
            if ok {
                return Ok(Some(clause));
            }
        }
        Ok(None)
    }

    #[allow(clippy::too_many_arguments)]
    fn build_insert_row(
        &self,
        schema: &TableSchema,
        target_cols: &[usize],
        overriding: Option<Overriding>,
        values: Option<&[Expr]>,
        src: &[Value],
        scopes: &MergeScopes<'_>,
        params: &[Value],
        ctes: &CteMap,
        sequences: &mut HashMap<usize, Option<SequenceSchema>>,
    ) -> SqlResult<Row> {
        let mut row = vec![Value::Null; schema.columns.len()];
        let mut provided = vec![false; schema.columns.len()];
        if let Some(exprs) = values {
            let env = RowEnv {
                col_names: scopes.source_names,
                values: src,
                types: scopes.source_types,
                params,
                active_branch: &self.branch,
                outer: &[],
            };
            for (&cidx, expr) in target_cols.iter().zip(exprs.iter()) {
                let col = &schema.columns[cidx];
                let ignored = overriding == Some(Overriding::User) && col.identity.is_some();
                if ignored || matches!(expr, Expr::Default) {
                    continue;
                }
                let val = self.eval_expr_full(expr, &env, ctes)?;
                row[cidx] = coerce_column_value(val, col)?;
                provided[cidx] = true;
            }
        }
        for (cidx, col) in schema.columns.iter().enumerate() {
            if !provided[cidx] {
                let sequence = match sequences.entry(cidx) {
                    Entry::Occupied(e) => e.into_mut(),
                    Entry::Vacant(e) => e.insert(self.default_sequence(schema, cidx)?),
                };
                row[cidx] = match sequence {
                    Some(seq) => coerce_column_value(Value::Int64(self.next_value(seq)?), col)?,
                    None => self.default_value(col, params)?,
                };
            }
        }
        Ok(row)
    }

    fn exec_insert_step(
        &self,
        ov: &mut OverlayView<'_>,
        row: Row,
        src: &[Value],
        ctx: &mut MergeExecState<'_, '_>,
    ) -> SqlResult<()> {
        let Some(step) = self.prepare_insert(ov, ctx.writes, None, row, ctx.ctes)? else {
            return Ok(());
        };
        let key_for_ctid = match &step {
            Step::Insert { key, .. } => ctx.scopes.with_ctid.then(|| key.clone()),
            Step::Update { .. } => None,
        };
        ctx.writes.apply(ov, step, self)?;
        if ctx.scopes.has_returning {
            let target_row = ctx
                .writes
                .returned
                .as_mut()
                .and_then(Vec::pop)
                .ok_or_else(|| SqlError::internal("missing inserted row for RETURNING"))?;
            push_returning_row(
                ctx.schema,
                ctx.scopes,
                target_row,
                key_for_ctid.as_deref(),
                ctx.scopes.target_len + ctx.merge_returned.len(),
                src,
                "INSERT",
                ctx.merge_returned,
            );
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn exec_update_step(
        &self,
        ov: &mut OverlayView<'_>,
        ti: usize,
        rk: &[u8],
        old_target: &[Value],
        new_row: Row,
        src: &[Value],
        ctx: &mut MergeExecState<'_, '_>,
    ) -> SqlResult<()> {
        let width = ctx.schema.columns.len();
        let old_cols = old_target[..width].to_vec();
        ctx.writes
            .enforce_rls_using(self, super::rls::RlsCommand::Update, false, &old_cols)?;
        ctx.writes.update(ov, rk, old_cols, new_row, self)?;
        ctx.modified_targets.insert(ti);
        if ctx.scopes.has_returning {
            let target_row = ctx
                .writes
                .returned
                .as_mut()
                .and_then(Vec::pop)
                .ok_or_else(|| SqlError::internal("missing updated row for RETURNING"))?;
            let new_key = ctx
                .scopes
                .with_ctid
                .then(|| primary_key_of(ctx.schema, &target_row).unwrap_or_else(|| rk.to_vec()));
            push_returning_row(
                ctx.schema,
                ctx.scopes,
                target_row,
                new_key.as_deref(),
                ti,
                src,
                "UPDATE",
                ctx.merge_returned,
            );
        }
        Ok(())
    }

    fn exec_delete_step(
        &self,
        ov: &mut OverlayView<'_>,
        ti: usize,
        rk: &[u8],
        old_target: &[Value],
        src: &[Value],
        ctx: &mut MergeExecState<'_, '_>,
    ) -> SqlResult<()> {
        let width = ctx.schema.columns.len();
        ctx.writes.enforce_rls_using(
            self,
            super::rls::RlsCommand::Delete,
            false,
            &old_target[..width],
        )?;
        ctx.writes
            .delete(ov, rk.to_vec(), old_target.to_vec(), self)?;
        ctx.modified_targets.insert(ti);
        if ctx.scopes.has_returning {
            let target_row = ctx
                .writes
                .returned
                .as_mut()
                .and_then(Vec::pop)
                .ok_or_else(|| SqlError::internal("missing deleted row for RETURNING"))?;
            push_returning_row(
                ctx.schema,
                ctx.scopes,
                target_row,
                ctx.scopes.with_ctid.then_some(rk),
                ti,
                src,
                "DELETE",
                ctx.merge_returned,
            );
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_matched_no_triggers(
        &self,
        ov: &mut OverlayView<'_>,
        prepared: &[PreparedClause],
        ti: usize,
        rk: &[u8],
        both_vals: &[Value],
        src: &[Value],
        ctx: &mut MergeExecState<'_, '_>,
    ) -> SqlResult<()> {
        let Some(clause) = self.first_matching_clause(
            prepared,
            MergeMatchKind::Matched,
            ctx.scopes.both_names,
            both_vals,
            ctx.scopes.both_types,
            ctx.params,
            ctx.ctes,
        )?
        else {
            return Ok(());
        };
        let width = ctx.schema.columns.len();
        match &clause.action {
            PreparedAction::DoNothing => Ok(()),
            PreparedAction::Update { assignments } => {
                if ctx.modified_targets.contains(&ti) {
                    return Err(merge_cardinality_error());
                }
                ctx.writes.enforce_rls_using(
                    self,
                    super::rls::RlsCommand::Update,
                    false,
                    &both_vals[..width],
                )?;
                let env = RowEnv {
                    col_names: ctx.scopes.both_names,
                    values: both_vals,
                    types: ctx.scopes.both_types,
                    params: ctx.params,
                    active_branch: &self.branch,
                    outer: &[],
                };
                let new_row =
                    self.assign(ctx.schema, &both_vals[..width], assignments, &env, ctx.ctes)?;
                self.exec_update_step(ov, ti, rk, &both_vals[..width], new_row, src, ctx)
            }
            PreparedAction::Delete => {
                if ctx.modified_targets.contains(&ti) {
                    return Err(merge_cardinality_error());
                }
                self.exec_delete_step(ov, ti, rk, &both_vals[..width], src, ctx)
            }
            PreparedAction::Insert { .. } => Err(SqlError::internal("INSERT in WHEN MATCHED")),
        }
    }

    fn apply_not_matched_by_target_no_triggers(
        &self,
        ov: &mut OverlayView<'_>,
        prepared: &[PreparedClause],
        src: &[Value],
        ctx: &mut MergeExecState<'_, '_>,
    ) -> SqlResult<()> {
        let Some(clause) = self.first_matching_clause(
            prepared,
            MergeMatchKind::NotMatchedByTarget,
            ctx.scopes.source_names,
            src,
            ctx.scopes.source_types,
            ctx.params,
            ctx.ctes,
        )?
        else {
            return Ok(());
        };
        match &clause.action {
            PreparedAction::DoNothing => Ok(()),
            PreparedAction::Insert {
                target_cols,
                overriding,
                values,
            } => {
                let row = self.build_insert_row(
                    ctx.schema,
                    target_cols,
                    *overriding,
                    values.as_deref(),
                    src,
                    ctx.scopes,
                    ctx.params,
                    ctx.ctes,
                    ctx.sequences,
                )?;
                self.exec_insert_step(ov, row, src, ctx)
            }
            PreparedAction::Update { .. } | PreparedAction::Delete => Err(SqlError::internal(
                "UPDATE/DELETE in WHEN NOT MATCHED BY TARGET",
            )),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_not_matched_by_source_no_triggers(
        &self,
        ov: &mut OverlayView<'_>,
        prepared: &[PreparedClause],
        ti: usize,
        rk: &[u8],
        tgt: &[Value],
        ctx: &mut MergeExecState<'_, '_>,
    ) -> SqlResult<()> {
        let Some(clause) = self.first_matching_clause(
            prepared,
            MergeMatchKind::NotMatchedBySource,
            ctx.scopes.target_names,
            tgt,
            ctx.scopes.target_types,
            ctx.params,
            ctx.ctes,
        )?
        else {
            return Ok(());
        };
        let width = ctx.schema.columns.len();
        let null_src = ctx.scopes.null_source.clone();
        match &clause.action {
            PreparedAction::DoNothing => Ok(()),
            PreparedAction::Update { assignments } => {
                if ctx.modified_targets.contains(&ti) {
                    return Err(merge_cardinality_error());
                }
                ctx.writes.enforce_rls_using(
                    self,
                    super::rls::RlsCommand::Update,
                    false,
                    &tgt[..width],
                )?;
                let env = RowEnv {
                    col_names: ctx.scopes.target_names,
                    values: tgt,
                    types: ctx.scopes.target_types,
                    params: ctx.params,
                    active_branch: &self.branch,
                    outer: &[],
                };
                let new_row =
                    self.assign(ctx.schema, &tgt[..width], assignments, &env, ctx.ctes)?;
                self.exec_update_step(ov, ti, rk, &tgt[..width], new_row, &null_src, ctx)
            }
            PreparedAction::Delete => {
                if ctx.modified_targets.contains(&ti) {
                    return Err(merge_cardinality_error());
                }
                self.exec_delete_step(ov, ti, rk, &tgt[..width], &null_src, ctx)
            }
            PreparedAction::Insert { .. } => {
                Err(SqlError::internal("INSERT in WHEN NOT MATCHED BY SOURCE"))
            }
        }
    }

    // ---- Row-trigger path (flushes each row so BEFORE triggers see prior MERGE writes) ----

    fn apply_matched_with_triggers(
        &mut self,
        prepared: &[PreparedClause],
        ti: usize,
        rk: &[u8],
        both_vals: &[Value],
        src: &[Value],
        ctx: &mut MergeExecState<'_, '_>,
    ) -> SqlResult<()> {
        let Some(clause) = self.first_matching_clause(
            prepared,
            MergeMatchKind::Matched,
            ctx.scopes.both_names,
            both_vals,
            ctx.scopes.both_types,
            ctx.params,
            ctx.ctes,
        )?
        else {
            return Ok(());
        };
        let width = ctx.schema.columns.len();
        let triggers = ctx.triggers.expect("row triggers present");
        match &clause.action {
            PreparedAction::DoNothing => Ok(()),
            PreparedAction::Update { assignments } => {
                if ctx.modified_targets.contains(&ti) {
                    return Err(merge_cardinality_error());
                }
                ctx.writes.enforce_rls_using(
                    self,
                    super::rls::RlsCommand::Update,
                    false,
                    &both_vals[..width],
                )?;
                let env = RowEnv {
                    col_names: ctx.scopes.both_names,
                    values: both_vals,
                    types: ctx.scopes.both_types,
                    params: ctx.params,
                    active_branch: &self.branch,
                    outer: &[],
                };
                let new_row =
                    self.assign(ctx.schema, &both_vals[..width], assignments, &env, ctx.ctes)?;
                let event = (
                    TriggerEvent::Update,
                    assigned_columns(ctx.schema, assignments),
                );
                let Some(new_row) =
                    self.fire_row(triggers, &event, Some(&both_vals[..width]), Some(new_row))?
                else {
                    ctx.meddling.look(self, ctx.schema)?;
                    return Ok(());
                };
                ctx.meddling.look(self, ctx.schema)?;
                ctx.meddling.check(self, rk, TriggerEvent::Update)?;
                {
                    let base = self.base_view()?;
                    let mut ov = OverlayView::new(&base);
                    self.exec_update_step(&mut ov, ti, rk, &both_vals[..width], new_row, src, ctx)?;
                }
                self.flush(ctx.writes)?;
                ctx.meddling.skip(self);
                Ok(())
            }
            PreparedAction::Delete => {
                if ctx.modified_targets.contains(&ti) {
                    return Err(merge_cardinality_error());
                }
                ctx.writes.enforce_rls_using(
                    self,
                    super::rls::RlsCommand::Delete,
                    false,
                    &both_vals[..width],
                )?;
                let event = (TriggerEvent::Delete, Vec::new());
                if self
                    .fire_row(triggers, &event, Some(&both_vals[..width]), None)?
                    .is_none()
                {
                    ctx.meddling.look(self, ctx.schema)?;
                    return Ok(());
                }
                ctx.meddling.look(self, ctx.schema)?;
                ctx.meddling.check(self, rk, TriggerEvent::Delete)?;
                {
                    let base = self.base_view()?;
                    let mut ov = OverlayView::new(&base);
                    self.exec_delete_step(&mut ov, ti, rk, &both_vals[..width], src, ctx)?;
                }
                self.flush(ctx.writes)?;
                ctx.meddling.skip(self);
                Ok(())
            }
            PreparedAction::Insert { .. } => Err(SqlError::internal("INSERT in WHEN MATCHED")),
        }
    }

    fn apply_not_matched_by_target_with_triggers(
        &mut self,
        prepared: &[PreparedClause],
        src: &[Value],
        ctx: &mut MergeExecState<'_, '_>,
    ) -> SqlResult<()> {
        let Some(clause) = self.first_matching_clause(
            prepared,
            MergeMatchKind::NotMatchedByTarget,
            ctx.scopes.source_names,
            src,
            ctx.scopes.source_types,
            ctx.params,
            ctx.ctes,
        )?
        else {
            return Ok(());
        };
        let triggers = ctx.triggers.expect("row triggers present");
        match &clause.action {
            PreparedAction::DoNothing => Ok(()),
            PreparedAction::Insert {
                target_cols,
                overriding,
                values,
            } => {
                let row = self.build_insert_row(
                    ctx.schema,
                    target_cols,
                    *overriding,
                    values.as_deref(),
                    src,
                    ctx.scopes,
                    ctx.params,
                    ctx.ctes,
                    ctx.sequences,
                )?;
                let event = (TriggerEvent::Insert, Vec::new());
                let Some(row) = self.fire_row(triggers, &event, None, Some(row))? else {
                    ctx.meddling.look(self, ctx.schema)?;
                    return Ok(());
                };
                ctx.meddling.look(self, ctx.schema)?;
                {
                    let base = self.base_view()?;
                    let mut ov = OverlayView::new(&base);
                    self.exec_insert_step(&mut ov, row, src, ctx)?;
                }
                self.flush(ctx.writes)?;
                ctx.meddling.skip(self);
                Ok(())
            }
            PreparedAction::Update { .. } | PreparedAction::Delete => Err(SqlError::internal(
                "UPDATE/DELETE in WHEN NOT MATCHED BY TARGET",
            )),
        }
    }

    fn apply_not_matched_by_source_with_triggers(
        &mut self,
        prepared: &[PreparedClause],
        ti: usize,
        rk: &[u8],
        tgt: &[Value],
        ctx: &mut MergeExecState<'_, '_>,
    ) -> SqlResult<()> {
        let Some(clause) = self.first_matching_clause(
            prepared,
            MergeMatchKind::NotMatchedBySource,
            ctx.scopes.target_names,
            tgt,
            ctx.scopes.target_types,
            ctx.params,
            ctx.ctes,
        )?
        else {
            return Ok(());
        };
        let width = ctx.schema.columns.len();
        let triggers = ctx.triggers.expect("row triggers present");
        let null_src = ctx.scopes.null_source.clone();
        match &clause.action {
            PreparedAction::DoNothing => Ok(()),
            PreparedAction::Update { assignments } => {
                if ctx.modified_targets.contains(&ti) {
                    return Err(merge_cardinality_error());
                }
                ctx.writes.enforce_rls_using(
                    self,
                    super::rls::RlsCommand::Update,
                    false,
                    &tgt[..width],
                )?;
                let env = RowEnv {
                    col_names: ctx.scopes.target_names,
                    values: tgt,
                    types: ctx.scopes.target_types,
                    params: ctx.params,
                    active_branch: &self.branch,
                    outer: &[],
                };
                let new_row =
                    self.assign(ctx.schema, &tgt[..width], assignments, &env, ctx.ctes)?;
                let event = (
                    TriggerEvent::Update,
                    assigned_columns(ctx.schema, assignments),
                );
                let Some(new_row) =
                    self.fire_row(triggers, &event, Some(&tgt[..width]), Some(new_row))?
                else {
                    ctx.meddling.look(self, ctx.schema)?;
                    return Ok(());
                };
                ctx.meddling.look(self, ctx.schema)?;
                ctx.meddling.check(self, rk, TriggerEvent::Update)?;
                {
                    let base = self.base_view()?;
                    let mut ov = OverlayView::new(&base);
                    self.exec_update_step(&mut ov, ti, rk, &tgt[..width], new_row, &null_src, ctx)?;
                }
                self.flush(ctx.writes)?;
                ctx.meddling.skip(self);
                Ok(())
            }
            PreparedAction::Delete => {
                if ctx.modified_targets.contains(&ti) {
                    return Err(merge_cardinality_error());
                }
                ctx.writes.enforce_rls_using(
                    self,
                    super::rls::RlsCommand::Delete,
                    false,
                    &tgt[..width],
                )?;
                let event = (TriggerEvent::Delete, Vec::new());
                if self
                    .fire_row(triggers, &event, Some(&tgt[..width]), None)?
                    .is_none()
                {
                    ctx.meddling.look(self, ctx.schema)?;
                    return Ok(());
                }
                ctx.meddling.look(self, ctx.schema)?;
                ctx.meddling.check(self, rk, TriggerEvent::Delete)?;
                {
                    let base = self.base_view()?;
                    let mut ov = OverlayView::new(&base);
                    self.exec_delete_step(&mut ov, ti, rk, &tgt[..width], &null_src, ctx)?;
                }
                self.flush(ctx.writes)?;
                ctx.meddling.skip(self);
                Ok(())
            }
            PreparedAction::Insert { .. } => {
                Err(SqlError::internal("INSERT in WHEN NOT MATCHED BY SOURCE"))
            }
        }
    }
}

struct MergeExecState<'a, 'b> {
    schema: &'a TableSchema,
    scopes: &'a MergeScopes<'a>,
    triggers: Option<&'a Triggers>,
    params: &'a [Value],
    ctes: &'a CteMap,
    writes: &'b mut Writes<'a>,
    modified_targets: &'b mut HashSet<usize>,
    sequences: &'b mut HashMap<usize, Option<SequenceSchema>>,
    merge_returned: &'b mut Vec<Row>,
    meddling: &'b mut Meddling,
}

enum CandidateIter<'a> {
    Indexed(std::iter::Copied<std::slice::Iter<'a, usize>>),
    All(std::ops::Range<usize>),
}

impl Iterator for CandidateIter<'_> {
    type Item = usize;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Indexed(it) => it.next(),
            Self::All(it) => it.next(),
        }
    }
}

fn collect_merge_events(schema: &TableSchema, prepared: &[PreparedClause]) -> Vec<Event> {
    let mut has_insert = false;
    let mut has_update = false;
    let mut has_delete = false;
    let mut updated_cols: Vec<usize> = Vec::new();
    for clause in prepared {
        match &clause.action {
            PreparedAction::Insert { .. } => has_insert = true,
            PreparedAction::Update { assignments } => {
                has_update = true;
                for (name, _) in assignments {
                    if let Some(cidx) = schema.col_index(name)
                        && !updated_cols.contains(&cidx)
                    {
                        updated_cols.push(cidx);
                    }
                }
            }
            PreparedAction::Delete => has_delete = true,
            PreparedAction::DoNothing => {}
        }
    }
    let mut events = Vec::new();
    if has_insert {
        events.push((TriggerEvent::Insert, Vec::new()));
    }
    if has_update {
        events.push((TriggerEvent::Update, updated_columns(schema, updated_cols)));
    }
    if has_delete {
        events.push((TriggerEvent::Delete, Vec::new()));
    }
    events
}

#[allow(clippy::too_many_arguments)]
fn push_returning_row(
    schema: &TableSchema,
    scopes: &MergeScopes<'_>,
    mut target_row: Row,
    key_for_ctid: Option<&[u8]>,
    position: usize,
    src: &[Value],
    action: &str,
    out: &mut Vec<Row>,
) {
    if scopes.with_ctid {
        let ctid_val = key_for_ctid
            .map(|k| ctid(k, schema.has_implicit_rowid(), position))
            .unwrap_or(Value::Null);
        target_row[schema.columns.len()] = ctid_val;
    }
    target_row.extend_from_slice(src);
    target_row.push(Value::Text(action.into()));
    out.push(target_row);
}
