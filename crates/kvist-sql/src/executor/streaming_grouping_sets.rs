//! Streaming single-table `ROLLUP`, `CUBE`, `GROUPING SETS`, and `GROUP BY ()` aggregation.
//!
//! Avoids materializing all raw input rows into `Vec<Vec<Value>>`. When the expanded sets include
//! the full union of grouping expressions and all aggregates are associative/mergeable, scans the
//! table once in parallel to build the finest groups and rolls up coarser sets from those groups.
//! Otherwise, when there are at most 8 grouping sets, folds all sets in a single parallel scan.

use super::*;

/// Maximum number of grouping sets folded simultaneously in Strategy 2 (single multi-set pass).
const MAX_MULTI_SET_STREAM: usize = 8;

/// True if `ae` can be merged accurately from finest-level groups into coarser rollup sets
/// (associative, order-independent, non-DISTINCT, non-ordered-set).
fn is_rollup_mergeable(
    session: &Session,
    ae: &Expr,
    arg: Option<&stream::Check>,
    col_bindings: &[(Option<String>, String)],
    col_types: &[DataType],
    ctes: &CteMap,
) -> bool {
    let Expr::Function {
        name,
        distinct: false,
        filter: None,
        order_by,
        ..
    } = ae
    else {
        return false;
    };
    if !order_by.is_empty() || fraction_argument(ae).is_some() {
        return false;
    }
    let l = name.to_ascii_lowercase();
    match l.as_str() {
        "count" | "min" | "max" | "bool_and" | "bool_or" | "every" | "bit_and" | "bit_or"
        | "bit_xor" => true,
        "sum" | "avg" => {
            let ty = arg.and_then(|check| {
                session.with_types(col_bindings, col_types, ctes, |env| {
                    static_type(&check.1, env)
                })
            });
            matches!(
                ty,
                Some(DataType::Int2 | DataType::Int4 | DataType::Int8 | DataType::Numeric)
            )
        }
        _ => false,
    }
}

impl Session {
    #[allow(clippy::type_complexity)]
    pub(super) fn try_streaming_grouping_sets(
        &self,
        sel: &SelectStmt,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Option<(Vec<ColumnInfo>, Vec<Vec<Value>>)>> {
        #[cfg(test)]
        if streaming_agg_tests::DISABLE_STREAMING_AGG.get() {
            return Ok(None);
        }
        if !self.outer().is_empty()
            || self.read_all_columns.get()
            || self.is_tracking_reads()
            || self.needs_ctid.get()
            || !sel.distinct_on.is_empty()
            || sel.from.len() != 1
            || !sel.joins.is_empty()
            || self.select_may_contain_srf(sel)
        {
            return Ok(None);
        }
        let empty_env = RowEnv::empty(params, &self.branch);
        let check_expr = |expr: &Expr, allow_window: bool| -> bool {
            if (!allow_window && contains_window(expr)) || contains_srf(expr) {
                return false;
            }
            let mut aggs = Vec::new();
            collect_aggregates(expr, &mut aggs);
            for a in &aggs {
                if takes_pairs(a, &empty_env) {
                    return false;
                }
                if let Expr::Function {
                    name,
                    args,
                    distinct,
                    filter,
                    order_by,
                    ..
                } = a
                {
                    let l = name.to_ascii_lowercase();
                    if filter.is_some()
                        || matches!(
                            l.as_str(),
                            "json_agg" | "jsonb_agg" | "json_object_agg" | "jsonb_object_agg"
                        )
                    {
                        return false;
                    }
                    if !order_by.is_empty() {
                        let ok = match l.as_str() {
                            "percentile_cont" | "percentile_disc" => {
                                !*distinct && order_by.len() == 1 && args.len() == 2
                            }
                            "string_agg" | "array_agg" => {
                                *distinct && order_by.len() == 1 && !args.is_empty()
                            }
                            _ => false,
                        };
                        if !ok {
                            return false;
                        }
                    }
                }
            }
            true
        };
        for item in &sel.projection {
            match item {
                SelectItem::Expr { expr, .. } => {
                    if !check_expr(expr, true) {
                        return Ok(None);
                    }
                }
                _ => return Ok(None),
            }
        }
        if let Some(h) = &sel.having
            && !check_expr(h, false)
        {
            return Ok(None);
        }

        let TableFactor::Table {
            schema: of_schema,
            name: tbl_name,
            as_of: None,
            alias,
        } = &sel.from[0]
        else {
            return Ok(None);
        };
        let table = if of_schema.is_some() {
            self.plain_table(&sel.from[0], ctes)?
                .map(|(_, table)| table)
        } else if ctes.contains_key(&tbl_name.to_ascii_lowercase()) {
            None
        } else {
            self.load_table_cached(tbl_name)?
        };
        let Some(schema) = table else {
            return Ok(None);
        };
        if schema.is_unpopulated_matview() {
            return Ok(None);
        }

        let qual = alias.clone().unwrap_or_else(|| schema.name.clone());
        let rls_pred = self.rls_using_predicate(&schema, &qual, rls::RlsCommand::Select)?;
        let col_bindings: Vec<(Option<String>, String)> = schema
            .columns
            .iter()
            .map(|c| (Some(qual.clone()), c.name.clone()))
            .collect();
        let col_types: Vec<DataType> = schema.columns.iter().map(|c| c.data_type.clone()).collect();
        let view = self.base_view()?;
        let stats_lookup = self.stats_lookup();
        let planning = Planning {
            view: &view,
            env: &empty_env,
            interrupt: &self.interrupt,
            max_lookup_cost: u64::MAX,
            known_rows: &[],
            stats: Some(&stats_lookup),
        };
        let rls_split = if let Some(p) = &rls_pred {
            if rls::rls_needs_eval_row(p)
                || (rls::force_old_rls_eval() && sel.where_clause.is_some())
            {
                return Ok(None);
            }
            let in_subquery_budget = if sel.where_clause.as_ref().is_some_and(rls::has_in_subquery)
            {
                let empty_ctes = CteMap::new();
                let rls_res =
                    self.resolve_condition(p, "POLICY", &col_bindings, &col_types, &empty_ctes)?;
                self.rls_in_subquery_budget(
                    &planning,
                    &schema,
                    alias.as_deref(),
                    Some(&rls_res),
                    false,
                    params,
                    &[],
                )?
            } else {
                None
            };
            let ctx = rls::RlsSplitCtx {
                session: self,
                names: &col_bindings,
                types: &col_types,
                outer: &[],
                params,
                ctes: Some(ctes),
                allow_subquery_eval: true,
                in_subquery_budget,
            };
            let split = rls::split_where_for_rls(sel.where_clause.as_ref(), &ctx)?;
            if split.has_barrier_user {
                return Ok(None);
            }
            Some(split)
        } else {
            None
        };

        let resolved = self.resolve_select(sel, &col_bindings, &col_types, ctes)?;
        let sel = &*resolved;
        let Ok(expanded) = expand_grouping_sets(sel, &col_bindings) else {
            return Ok(None);
        };
        let common_exprs: Vec<Expr> = if expanded.sets.is_empty() {
            Vec::new()
        } else {
            (0..expanded.all_exprs.len())
                .filter(|idx| expanded.sets.iter().all(|set| set.contains(idx)))
                .map(|idx| expanded.all_exprs[idx].clone())
                .collect()
        };
        let mut grouping =
            Grouping::new_with_common(&expanded.all_exprs, &common_exprs, &col_bindings);
        grouping.add_table(&qual, &schema);
        if grouping.check_output(&sel.projection).is_err() {
            return Ok(None);
        }
        if let Some(h) = &sel.having
            && grouping.check(h).is_err()
        {
            return Ok(None);
        }
        if grouping.may_use_whole_row(&sel.projection)
            || sel
                .having
                .as_ref()
                .is_some_and(|h| grouping.expr_may_use_whole_row(h))
        {
            return Ok(None);
        }

        let mut agg_exprs: Vec<Expr> = Vec::new();
        let mut grouping_funcs: Vec<Expr> = Vec::new();
        let mut seen_gfuncs: HashSet<String> = HashSet::new();
        let mut add_gfuncs = |expr: &Expr| {
            let mut found = Vec::new();
            collect_groupings(expr, &mut found);
            for gf in found {
                if seen_gfuncs.insert(format!("{gf:?}")) {
                    grouping_funcs.push(gf);
                }
            }
        };
        for item in &sel.projection {
            if let SelectItem::Expr { expr, .. } = item {
                collect_aggregates(expr, &mut agg_exprs);
                add_gfuncs(expr);
            }
        }
        if let Some(h) = &sel.having {
            collect_aggregates(h, &mut agg_exprs);
            add_gfuncs(h);
        }

        let effective_user_where = match &rls_split {
            Some(split) => split.leakproof_user.as_ref(),
            None => sel.where_clause.as_ref(),
        };
        let (where_clause, barrier_prefix) = if let Some(pred) = rls_pred.as_ref() {
            let empty_ctes = CteMap::new();
            let rls_res =
                self.resolve_condition(pred, "POLICY", &col_bindings, &col_types, &empty_ctes)?;
            let rls_idx = self.condition_for_indexes((&schema, &qual), &rls_res, params);
            let rls_folded = self.fold_stable_session(&rls_idx, params).into_owned();
            let prefix = rls::count_and_conjuncts(&rls_folded);
            let user_folded = match effective_user_where {
                Some(wc) => {
                    let user_res =
                        self.resolve_condition(wc, "WHERE", &col_bindings, &col_types, ctes)?;
                    let user_idx = self.condition_for_indexes((&schema, &qual), &user_res, params);
                    Some(self.fold_stable_session(&user_idx, params).into_owned())
                }
                None => None,
            };
            (
                rls::combine_rls_and_where(Some(rls_folded), user_folded.as_ref()).map(Cow::Owned),
                prefix,
            )
        } else {
            let resolved_where = match effective_user_where {
                Some(wc) => {
                    Some(self.resolve_condition(wc, "WHERE", &col_bindings, &col_types, ctes)?)
                }
                None => None,
            };
            let folded = resolved_where.as_deref().map(|c| {
                let c = self.condition_for_indexes((&schema, &qual), c, params);
                match self.fold_stable_session(&c, params) {
                    Cow::Borrowed(_) => c.into_owned(),
                    Cow::Owned(folded) => folded,
                }
            });
            (folded.map(Cow::Owned), 0)
        };
        let filter = where_clause.as_deref();
        if filter.is_some_and(has_real_subquery) {
            return Ok(None);
        }
        let alias_ref = alias.as_deref();
        let Some(source) = self.plan_agg_source(&schema, alias_ref, filter, false, params)? else {
            return Ok(None);
        };
        if matches!(source, AggSource::IndexCount(_)) {
            return Ok(None);
        }

        let mut mask = vec![false; schema.columns.len()];
        let where_c = match where_clause.as_deref() {
            Some(wc) => {
                let mut conjuncts = Vec::new();
                split_and_conjuncts(wc, &mut conjuncts);
                let ordered = self.compile_conditions_guarded(
                    conjuncts,
                    &col_bindings,
                    params,
                    barrier_prefix,
                );
                let mut checks = Vec::with_capacity(ordered.len());
                for (_, c) in &ordered {
                    let Some(check) = join_groups::row_expr(c, &col_bindings, params) else {
                        return Ok(None);
                    };
                    stream::mark_columns(&check.1, &col_bindings, &mut mask);
                    checks.push(check);
                }
                let all_compiled = checks.iter().all(|c| c.0.is_some());
                if all_compiled
                    && let Some(combined) = checks
                        .iter()
                        .fold(None, |all, (_, c)| first_table::and(all, c.clone()))
                    && let Some(ce) = compile_expr(&combined, &col_bindings, params)
                {
                    StreamingWhere::Compiled(ce)
                } else {
                    StreamingWhere::Checks(checks)
                }
            }
            None => StreamingWhere::None,
        };

        let mut all_group_c = Vec::with_capacity(expanded.all_exprs.len());
        for ge in &expanded.all_exprs {
            let Some(c) = join_groups::row_expr(ge, &col_bindings, params) else {
                return Ok(None);
            };
            all_group_c.push(c);
        }
        let mut agg_args_c: Vec<Option<stream::Check>> = Vec::with_capacity(agg_exprs.len());
        for ae in &agg_exprs {
            if let Expr::Function {
                name,
                args,
                distinct,
                order_by,
                ..
            } = ae
            {
                let arg_expr = if !order_by.is_empty() {
                    let l = name.to_ascii_lowercase();
                    let Some(expr) =
                        streaming_ordered_arg(&l, *distinct, args, order_by, &col_bindings)
                    else {
                        return Ok(None);
                    };
                    if matches!(l.as_str(), "percentile_cont" | "percentile_disc") {
                        let Some(fraction) = fraction_argument(ae) else {
                            return Ok(None);
                        };
                        let mut has_col = false;
                        for_each_column(fraction, &mut |_, _| has_col = true);
                        if has_col
                            || contains_subquery(fraction)
                            || contains_volatile(fraction)
                            || eval_expr(fraction, &empty_env).is_err()
                        {
                            return Ok(None);
                        }
                    }
                    Some(expr)
                } else {
                    args.first().filter(|e| !matches!(e, Expr::Wildcard))
                };
                match arg_expr {
                    None => agg_args_c.push(None),
                    Some(expr) => {
                        let Some(c) = join_groups::row_expr(expr, &col_bindings, params) else {
                            return Ok(None);
                        };
                        agg_args_c.push(Some(c));
                    }
                }
            } else {
                return Ok(None);
            }
        }

        // Choose Strategy 1 (finest-set rollup) or Strategy 2 (multi-set single scan).
        let has_full_set = !expanded.all_exprs.is_empty()
            && expanded
                .sets
                .iter()
                .any(|s| s.len() == expanded.all_exprs.len());
        let all_rollup_mergeable = agg_exprs.iter().zip(agg_args_c.iter()).all(|(ae, ac)| {
            is_rollup_mergeable(self, ae, ac.as_ref(), &col_bindings, &col_types, ctes)
        });
        let use_rollup = has_full_set && all_rollup_mergeable;
        if !use_rollup && expanded.sets.len() > MAX_MULTI_SET_STREAM {
            return Ok(None);
        }

        // Non-column grouping expressions referencing table columns get placeholder `grp` slots.
        let mut non_col_exprs: Vec<(usize, usize)> = Vec::new();
        let mut expr_slots: Vec<(String, usize)> = Vec::new();
        for (expr_idx, gexpr) in expanded.all_exprs.iter().enumerate() {
            let mut has_col = false;
            for_each_column(gexpr, &mut |_, _| has_col = true);
            if has_col && column_of(gexpr, &col_bindings).is_none() {
                let slot = non_col_exprs.len();
                non_col_exprs.push((expr_idx, slot));
                expr_slots.push((expanded.all_canon[expr_idx].clone(), slot));
            }
        }

        // Extended schema: [table cols..., non-col grp slots..., gfunc slots..., agg slots...]
        let mut ext_names = col_bindings.clone();
        let mut ext_types = col_types.clone();
        let grp_offset = ext_names.len();
        for &(expr_idx, slot) in &non_col_exprs {
            let known = self.with_types(&col_bindings, &col_types, ctes, |env| {
                static_type(&expanded.all_exprs[expr_idx], env)
            });
            ext_names.push((None, placeholder("grp", slot)));
            ext_types.push(known.unwrap_or(DataType::Text));
        }
        for j in 0..grouping_funcs.len() {
            ext_names.push((None, placeholder("gfunc", j)));
            ext_types.push(DataType::Int4);
        }
        let agg_offset = ext_names.len();
        for (i, agg) in agg_exprs.iter().enumerate() {
            let known =
                self.with_types(&col_bindings, &col_types, ctes, |env| static_type(agg, env));
            ext_names.push((None, placeholder("agg", i)));
            ext_types.push(known.unwrap_or(DataType::Text));
        }

        let rewrite_expr = |e: &Expr| {
            let e = rewrite_aggregates(e, &agg_exprs);
            let e = rewrite_groupings(&e, &grouping_funcs);
            rewrite_grouping_exprs(&e, &expr_slots, &col_bindings)
        };
        let having = sel.having.as_ref().map(rewrite_expr);

        // Compute table columns kept per group (for active columns & non-column grouping exprs).
        let mut kept_used = vec![false; ext_names.len()];
        for item in &sel.projection {
            if let SelectItem::Expr { expr, .. } = item {
                stream::mark_columns(&rewrite_expr(expr), &ext_names, &mut kept_used);
            }
        }
        if let Some(h) = &having {
            stream::mark_columns(h, &ext_names, &mut kept_used);
        }
        for gc in &all_group_c {
            stream::mark_columns(&gc.1, &col_bindings, &mut kept_used[..col_bindings.len()]);
        }
        let kept: Vec<usize> = (0..schema.columns.len())
            .filter(|&c| kept_used[c])
            .collect();

        for gc in &all_group_c {
            stream::mark_columns(&gc.1, &col_bindings, &mut mask);
        }
        for ac in agg_args_c.iter().flatten() {
            stream::mark_columns(&ac.1, &col_bindings, &mut mask);
        }
        for &c in &kept {
            mask[c] = true;
        }

        let row_env = RowEnv {
            col_names: &col_bindings,
            types: &col_types,
            ..empty_env
        };
        let num_cols = schema.columns.len();
        let where_holds = |row: &[Value]| -> SqlResult<bool> {
            match &where_c {
                StreamingWhere::None => Ok(true),
                StreamingWhere::Compiled(ce) => ce.eval_bool(row),
                StreamingWhere::Checks(checks) => {
                    for wc in checks {
                        let ok = match &wc.0 {
                            Some(compiled) => compiled.eval_bool(row)?,
                            None => {
                                join_groups::value_of(wc, row, &row_env)?.as_bool()? == Some(true)
                            }
                        };
                        if !ok {
                            return Ok(false);
                        }
                    }
                    Ok(true)
                }
                StreamingWhere::SetChecks(_) => {
                    unreachable!("grouping sets do not build SetChecks")
                }
            }
        };

        let aggregates: Vec<join_groups::Aggregate> = agg_exprs
            .iter()
            .zip(agg_args_c.iter())
            .map(|(ae, ac)| {
                join_groups::streaming_aggregate_of(ae, ac.clone(), None, &col_types, &empty_env)
            })
            .collect();
        let has_interpreted = matches!(where_c, StreamingWhere::Checks(_))
            || all_group_c.iter().any(|c| c.0.is_none())
            || agg_args_c
                .iter()
                .any(|c| c.as_ref().is_some_and(|c| c.0.is_none()));
        let fixed_parts = !use_rollup
            && agg_exprs.iter().zip(agg_args_c.iter()).any(|(ae, ac)| {
                let Expr::Function { name, .. } = ae else {
                    return true;
                };
                if matches!(name.to_ascii_lowercase().as_str(), "sum" | "avg") {
                    let ty = ac.as_ref().and_then(|check| {
                        self.with_types(&col_bindings, &col_types, ctes, |env| {
                            static_type(&check.1, env)
                        })
                    });
                    !matches!(
                        ty,
                        Some(DataType::Int2 | DataType::Int4 | DataType::Int8 | DataType::Numeric)
                    )
                } else {
                    false
                }
            });
        let tracking = memory::is_tracking_active();
        let pk_tables = vec![(qual.clone(), Arc::clone(&schema))];
        let outer = self.outer();
        let width = kept.len();

        let make_gfunc_vals = |set_indices: &[usize]| -> Vec<Value> {
            grouping_funcs
                .iter()
                .map(|gf| {
                    let Expr::Grouping(args) = gf else {
                        return Value::Int64(0);
                    };
                    let mut mask: i64 = 0;
                    for arg in args {
                        let canon = canonical(arg, &col_bindings);
                        let active = set_indices
                            .iter()
                            .any(|&idx| expanded.all_canon[idx] == canon);
                        mask = (mask << 1) | i64::from(!active);
                    }
                    Value::Int64(mask)
                })
                .collect()
        };

        let mut ext_mem = MemoryReservation::new();
        let mut ext_rows: Vec<Vec<Value>> = Vec::new();

        let push_empty_set_row = |set_indices: &[usize],
                                  ext_rows: &mut Vec<Vec<Value>>,
                                  ext_mem: &mut MemoryReservation|
         -> SqlResult<()> {
            if !set_indices.is_empty() {
                return Ok(());
            }
            let gfunc_vals = make_gfunc_vals(set_indices);
            let mut row = Vec::with_capacity(ext_names.len());
            row.extend(std::iter::repeat_n(Value::Null, col_bindings.len()));
            row.extend(std::iter::repeat_n(Value::Null, non_col_exprs.len()));
            row.extend(gfunc_vals);
            for ae in &agg_exprs {
                row.push(make_streaming_agg_state(ae, &empty_env).finalize()?);
            }
            if let Some(h) = &having {
                let env = RowEnv {
                    col_names: &ext_names,
                    values: &row,
                    types: &ext_types,
                    params,
                    active_branch: &self.branch,
                    outer: &outer,
                };
                if self.eval_expr_full(h, &env, ctes)?.as_bool()? != Some(true) {
                    return Ok(());
                }
            }
            if tracking {
                ext_mem.try_grow_row(&row)?;
            }
            ext_rows.push(row);
            Ok(())
        };

        if use_rollup {
            let kind = join_groups::KeyKind::of(&all_group_c, &col_types);
            let by = join_groups::GroupBy::Values {
                exprs: all_group_c.clone(),
                kept: kept.clone(),
                kind,
            };
            let (mut finest, _finest_mem) = match self.fold_one_group_table(
                &schema,
                &source,
                &mask,
                has_interpreted,
                false,
                tracking,
                params,
                &by,
                &aggregates,
                &where_holds,
                &row_env,
            ) {
                Ok(res) => res,
                Err(e) => {
                    self.if_retry_may_help(e)?;
                    return Ok(None);
                }
            };

            // Materialize the compact finest-level groups (e.g. 16–1,000 groups, NOT raw rows).
            let finest_len = finest.len;
            let mut values = finest.take_values().into_iter();
            struct FinestGroup {
                kept_vals: Vec<Value>,
                all_gvals: Vec<Value>,
                all_ghashes: Vec<HashableValue>,
                states: Vec<AggState>,
            }
            let mut finest_groups = Vec::with_capacity(finest_len);
            let mut finest_vec_mem = MemoryReservation::new();
            let mut scratch_full = vec![Value::Null; num_cols];
            for g in 0..finest_len {
                self.interrupt.tick()?;
                let kept_vals: Vec<Value> = values.by_ref().take(width).collect();
                for (&c, v) in kept.iter().zip(&kept_vals) {
                    scratch_full[c] = v.clone();
                }
                let mut all_gvals = Vec::with_capacity(all_group_c.len());
                let mut all_ghashes = Vec::with_capacity(all_group_c.len());
                for gc in &all_group_c {
                    let v = join_groups::value_of(gc, &scratch_full, &row_env)?;
                    all_ghashes.push(HashableValue::from_value(&v));
                    all_gvals.push(v);
                }
                let states: Vec<AggState> = finest
                    .totals
                    .iter_mut()
                    .zip(&agg_exprs)
                    .map(|(totals, call)| totals.take(g, call))
                    .collect();
                if tracking {
                    let states_heap: usize = states.iter().map(AggState::allocated_bytes).sum();
                    finest_vec_mem.try_grow(
                        estimate_row_bytes(&kept_vals)
                            + estimate_row_bytes(&all_gvals)
                            + estimate_group_key_bytes(&all_ghashes)
                            + states.len() * std::mem::size_of::<AggState>()
                            + states_heap,
                    )?;
                }
                finest_groups.push(FinestGroup {
                    kept_vals,
                    all_gvals,
                    all_ghashes,
                    states,
                });
            }
            drop(finest);
            drop(_finest_mem);

            for set_indices in &expanded.sets {
                self.interrupt.tick()?;
                if finest_groups.is_empty() {
                    push_empty_set_row(set_indices, &mut ext_rows, &mut ext_mem)?;
                    continue;
                }
                let active_cols = active_columns_for_set(
                    &expanded.all_exprs,
                    set_indices,
                    &col_bindings,
                    &pk_tables,
                );
                let gfunc_vals = make_gfunc_vals(set_indices);
                if set_indices.len() == expanded.all_exprs.len() {
                    for fg in &finest_groups {
                        self.interrupt.tick()?;
                        let mut row = vec![Value::Null; ext_names.len()];
                        for (&c, v) in kept.iter().zip(&fg.kept_vals) {
                            if active_cols[c] {
                                row[c] = v.clone();
                            }
                        }
                        for &(expr_idx, slot) in &non_col_exprs {
                            if set_indices.contains(&expr_idx) {
                                row[grp_offset + slot] = fg.all_gvals[expr_idx].clone();
                            }
                        }
                        for (j, gv) in gfunc_vals.iter().enumerate() {
                            row[grp_offset + non_col_exprs.len() + j] = gv.clone();
                        }
                        for (i, st) in fg.states.iter().enumerate() {
                            row[agg_offset + i] = st.finalize_ref()?;
                        }
                        if let Some(h) = &having {
                            let env = RowEnv {
                                col_names: &ext_names,
                                values: &row,
                                types: &ext_types,
                                params,
                                active_branch: &self.branch,
                                outer: &outer,
                            };
                            if self.eval_expr_full(h, &env, ctes)?.as_bool()? != Some(true) {
                                continue;
                            }
                        }
                        if tracking {
                            ext_mem.try_grow_row(&row)?;
                        }
                        ext_rows.push(row);
                    }
                } else {
                    let mut rolled: HashMap<GroupKey, (usize, Vec<AggState>)> = HashMap::new();
                    let mut order: Vec<GroupKey> = Vec::new();
                    let mut rollup_mem = MemoryReservation::new();
                    let mut gkey_buf = Vec::with_capacity(set_indices.len());
                    for (fi, fg) in finest_groups.iter().enumerate() {
                        self.interrupt.tick()?;
                        gkey_buf.clear();
                        for &idx in set_indices {
                            gkey_buf.push(fg.all_ghashes[idx].clone());
                        }
                        let gkey = GroupKey(gkey_buf.clone());
                        match rolled.entry(gkey) {
                            Entry::Occupied(mut occ) => {
                                let before_heap: usize = if tracking {
                                    occ.get().1.iter().map(AggState::allocated_bytes).sum()
                                } else {
                                    0
                                };
                                for (dst, src) in occ.get_mut().1.iter_mut().zip(&fg.states) {
                                    dst.merge(src.clone())?;
                                }
                                if tracking {
                                    let after_heap: usize =
                                        occ.get().1.iter().map(AggState::allocated_bytes).sum();
                                    if after_heap > before_heap {
                                        rollup_mem.try_grow(after_heap - before_heap)?;
                                    }
                                }
                            }
                            Entry::Vacant(vac) => {
                                if tracking {
                                    let states_heap: usize =
                                        fg.states.iter().map(AggState::allocated_bytes).sum();
                                    rollup_mem.try_grow(
                                        2 * estimate_group_key_bytes(&vac.key().0)
                                            + agg_exprs.len() * std::mem::size_of::<AggState>()
                                            + states_heap
                                            + 32,
                                    )?;
                                }
                                order.push(vac.key().clone());
                                vac.insert((fi, fg.states.clone()));
                            }
                        }
                    }
                    for gkey in order {
                        let Some((fi, states)) = rolled.remove(&gkey) else {
                            continue;
                        };
                        let fg = &finest_groups[fi];
                        let mut row = vec![Value::Null; ext_names.len()];
                        for (&c, v) in kept.iter().zip(&fg.kept_vals) {
                            if active_cols[c] {
                                row[c] = v.clone();
                            }
                        }
                        for &(expr_idx, slot) in &non_col_exprs {
                            if set_indices.contains(&expr_idx) {
                                row[grp_offset + slot] = fg.all_gvals[expr_idx].clone();
                            }
                        }
                        for (j, gv) in gfunc_vals.iter().enumerate() {
                            row[grp_offset + non_col_exprs.len() + j] = gv.clone();
                        }
                        for (i, st) in states.into_iter().enumerate() {
                            row[agg_offset + i] = st.finalize()?;
                        }
                        if let Some(h) = &having {
                            let env = RowEnv {
                                col_names: &ext_names,
                                values: &row,
                                types: &ext_types,
                                params,
                                active_branch: &self.branch,
                                outer: &outer,
                            };
                            if self.eval_expr_full(h, &env, ctes)?.as_bool()? != Some(true) {
                                continue;
                            }
                        }
                        if tracking {
                            ext_mem.try_grow_row(&row)?;
                        }
                        ext_rows.push(row);
                    }
                }
            }
        } else {
            // Strategy 2: fold all grouping sets (`<= 8`) in one parallel scan pass.
            let set_bys: Vec<join_groups::GroupBy> = expanded
                .sets
                .iter()
                .map(|set_indices| {
                    if set_indices.is_empty() {
                        join_groups::GroupBy::All
                    } else {
                        let exprs: Vec<stream::Check> = set_indices
                            .iter()
                            .map(|&i| all_group_c[i].clone())
                            .collect();
                        let kind = join_groups::KeyKind::of(&exprs, &col_types);
                        join_groups::GroupBy::Values {
                            exprs,
                            kept: kept.clone(),
                            kind,
                        }
                    }
                })
                .collect();
            let (all_groups, _all_mems) = match self.fold_multi_group_tables(
                &schema,
                &source,
                &mask,
                has_interpreted,
                fixed_parts,
                tracking,
                params,
                &set_bys,
                &aggregates,
                &where_holds,
                &row_env,
            ) {
                Ok(res) => res,
                Err(e) => {
                    self.if_retry_may_help(e)?;
                    return Ok(None);
                }
            };
            let mut scratch_full = vec![Value::Null; num_cols];
            for (set_indices, mut groups) in expanded.sets.iter().zip(all_groups) {
                self.interrupt.tick()?;
                if groups.len == 0 {
                    push_empty_set_row(set_indices, &mut ext_rows, &mut ext_mem)?;
                    continue;
                }
                let active_cols = active_columns_for_set(
                    &expanded.all_exprs,
                    set_indices,
                    &col_bindings,
                    &pk_tables,
                );
                let gfunc_vals = make_gfunc_vals(set_indices);
                let mut values = groups.take_values().into_iter();
                for g in 0..groups.len {
                    self.interrupt.tick()?;
                    let mut row = vec![Value::Null; ext_names.len()];
                    if !set_indices.is_empty() {
                        let kept_vals: Vec<Value> = values.by_ref().take(width).collect();
                        for (&c, v) in kept.iter().zip(&kept_vals) {
                            scratch_full[c] = v.clone();
                            if active_cols[c] {
                                row[c] = v.clone();
                            }
                        }
                        for &(expr_idx, slot) in &non_col_exprs {
                            if set_indices.contains(&expr_idx) {
                                row[grp_offset + slot] = join_groups::value_of(
                                    &all_group_c[expr_idx],
                                    &scratch_full,
                                    &row_env,
                                )?;
                            }
                        }
                    }
                    for (j, gv) in gfunc_vals.iter().enumerate() {
                        row[grp_offset + non_col_exprs.len() + j] = gv.clone();
                    }
                    for (i, (totals, call)) in groups.totals.iter_mut().zip(&agg_exprs).enumerate()
                    {
                        row[agg_offset + i] = totals.take(g, call).finalize()?;
                    }
                    if let Some(h) = &having {
                        let env = RowEnv {
                            col_names: &ext_names,
                            values: &row,
                            types: &ext_types,
                            params,
                            active_branch: &self.branch,
                            outer: &outer,
                        };
                        if self.eval_expr_full(h, &env, ctes)?.as_bool()? != Some(true) {
                            continue;
                        }
                    }
                    if tracking {
                        ext_mem.try_grow_row(&row)?;
                    }
                    ext_rows.push(row);
                }
            }
        }

        for &(expr_idx, slot) in &non_col_exprs {
            if self
                .with_types(&col_bindings, &col_types, ctes, |env| {
                    static_type(&expanded.all_exprs[expr_idx], env)
                })
                .is_none()
            {
                let i = grp_offset + slot;
                if let Some(v) = ext_rows.iter().map(|r| &r[i]).find(|v| !v.is_null()) {
                    ext_types[i] = v.data_type();
                }
            }
        }
        for (i, agg) in agg_exprs.iter().enumerate() {
            if self
                .with_types(&col_bindings, &col_types, ctes, |env| static_type(agg, env))
                .is_none()
            {
                let col_i = agg_offset + i;
                if let Some(v) = ext_rows.iter().map(|r| &r[col_i]).find(|v| !v.is_null()) {
                    ext_types[col_i] = v.data_type();
                }
            }
        }

        let items: Vec<SelectItem> = (sel.projection.iter())
            .map(|item| match item {
                SelectItem::Expr { expr, alias } => SelectItem::Expr {
                    expr: rewrite_expr(expr),
                    alias: (alias.clone()).or_else(|| Some(default_expr_name(expr))),
                },
                other => other.clone(),
            })
            .collect();
        let (cols, out_rows) =
            self.project_items(&items, &ext_names, &ext_types, ext_rows, None, params, ctes)?;
        #[cfg(test)]
        streaming_agg_tests::STREAMING_AGG_HITS
            .set(streaming_agg_tests::STREAMING_AGG_HITS.get() + 1);
        Ok(Some((cols, apply_distinct(sel, out_rows)?)))
    }

    #[allow(clippy::too_many_arguments)]
    fn fold_one_group_table(
        &self,
        schema: &TableSchema,
        source: &AggSource,
        mask: &[bool],
        has_interpreted: bool,
        fixed_parts: bool,
        tracking: bool,
        params: &[Value],
        by: &join_groups::GroupBy,
        aggregates: &[join_groups::Aggregate],
        where_holds: &(impl Fn(&[Value]) -> SqlResult<bool> + Sync),
        row_env: &RowEnv<'_>,
    ) -> SqlResult<(join_groups::Groups, Option<join_groups::GroupMemory>)> {
        let (mut tables, mut mems) = self.fold_multi_group_tables(
            schema,
            source,
            mask,
            has_interpreted,
            fixed_parts,
            tracking,
            params,
            std::slice::from_ref(by),
            aggregates,
            where_holds,
            row_env,
        )?;
        Ok((tables.pop().unwrap(), mems.pop().flatten()))
    }

    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    fn fold_multi_group_tables(
        &self,
        schema: &TableSchema,
        source: &AggSource,
        mask: &[bool],
        has_interpreted: bool,
        fixed_parts: bool,
        tracking: bool,
        params: &[Value],
        bys: &[join_groups::GroupBy],
        aggregates: &[join_groups::Aggregate],
        where_holds: &(impl Fn(&[Value]) -> SqlResult<bool> + Sync),
        row_env: &RowEnv<'_>,
    ) -> SqlResult<(
        Vec<join_groups::Groups>,
        Vec<Option<join_groups::GroupMemory>>,
    )> {
        let num_cols = schema.columns.len();
        let columns = Columns::new(schema.id, mask.to_vec());
        let decoder = RowDecoder::new(schema);
        let max_col = mask.iter().rposition(|&b| b).map_or(0, |i| i + 1);
        let interrupt = &self.interrupt;

        struct MultiPart {
            scratch: Vec<Value>,
            groups: Vec<join_groups::Groups>,
            mems: Vec<join_groups::GroupMemory>,
        }
        let make_part = || MultiPart {
            scratch: row_not_loaded(schema.id, num_cols),
            groups: bys
                .iter()
                .map(|by| join_groups::Groups::new(by, aggregates))
                .collect(),
            mems: if tracking {
                (0..bys.len())
                    .map(|_| join_groups::GroupMemory::new())
                    .collect()
            } else {
                Vec::new()
            },
        };
        let fold_row = |part: &mut MultiPart| -> SqlResult<()> {
            if !where_holds(&part.scratch)? {
                return Ok(());
            }
            if !tracking {
                for (by, g) in bys.iter().zip(&mut part.groups) {
                    let grp = g.find_row(by, aggregates, &part.scratch, row_env)?;
                    g.add_row(grp, aggregates, &part.scratch, row_env)?;
                }
            } else {
                for ((by, g), mem) in bys.iter().zip(&mut part.groups).zip(&mut part.mems) {
                    let grp = g.find_row_tracked(by, aggregates, &part.scratch, row_env, mem)?;
                    g.add_row_tracked(grp, aggregates, &part.scratch, row_env, mem)?;
                }
            }
            Ok(())
        };
        let merge_parts = |dst: &mut MultiPart, src: MultiPart| -> SqlResult<()> {
            let MultiPart {
                groups: src_groups,
                mems: src_mems,
                ..
            } = src;
            for (dg, sg) in dst.groups.iter_mut().zip(src_groups) {
                dg.merge(sg, aggregates, interrupt, false)?;
            }
            drop(src_mems);
            if tracking {
                for (dg, mem) in dst.groups.iter().zip(&mut dst.mems) {
                    dg.sync_group_memory(mem)?;
                }
            }
            Ok(())
        };

        let merged = match source {
            AggSource::Scan(_, keys) => {
                let cost = if has_interpreted {
                    parallel_filter::ROW_COST
                } else {
                    1
                };
                if !fixed_parts {
                    if !has_interpreted {
                        self.fold_keyed_range_merged(
                            keys.clone(),
                            Some(&columns),
                            1,
                            make_part,
                            |acc, _, raw| {
                                decoder.decode_into_mask(raw, mask, max_col, &mut acc.scratch)?;
                                fold_row(acc)
                            },
                            merge_parts,
                        )?
                    } else {
                        let has_failed = std::sync::atomic::AtomicBool::new(false);
                        self.fold_keyed_range_merged(
                            keys.clone(),
                            Some(&columns),
                            cost,
                            make_part,
                            |acc, _, raw| {
                                if has_failed.load(std::sync::atomic::Ordering::Relaxed) {
                                    // Stop work without masking the real error (e.g. 53200/NeedsOffload)
                                    // returned by the failing worker.
                                    return Ok(());
                                }
                                let res = decoder
                                    .decode_into_mask(raw, mask, max_col, &mut acc.scratch)
                                    .and_then(|()| fold_row(acc));
                                if res.is_err() {
                                    has_failed.store(true, std::sync::atomic::Ordering::Relaxed);
                                }
                                res
                            },
                            merge_parts,
                        )?
                    }
                } else {
                    let parts = if !has_interpreted {
                        self.fold_key_range(keys.clone(), Some(&columns), make_part, |acc, raw| {
                            decoder.decode_into_mask(raw, mask, max_col, &mut acc.scratch)?;
                            fold_row(acc)
                        })?
                    } else {
                        let has_failed = std::sync::atomic::AtomicBool::new(false);
                        self.fold_keyed_range(
                            keys.clone(),
                            None,
                            Some(&columns),
                            cost,
                            make_part,
                            |acc, _, raw| {
                                if has_failed.load(std::sync::atomic::Ordering::Relaxed) {
                                    // Stop work without masking the real error (e.g. 53200/NeedsOffload)
                                    // returned by the failing worker.
                                    return Ok(());
                                }
                                let res = decoder
                                    .decode_into_mask(raw, mask, max_col, &mut acc.scratch)
                                    .and_then(|()| fold_row(acc));
                                if res.is_err() {
                                    has_failed.store(true, std::sync::atomic::Ordering::Relaxed);
                                }
                                res
                            },
                        )?
                    };
                    let mut iter = parts.into_iter();
                    match iter.next() {
                        Some(mut first) => {
                            if tracking {
                                for (g, mem) in first.groups.iter().zip(&mut first.mems) {
                                    g.sync_group_memory(mem)?;
                                }
                            }
                            for p in iter {
                                merge_parts(&mut first, p)?;
                            }
                            Some(first)
                        }
                        None => None,
                    }
                }
            }
            AggSource::Lookup(plan, filter) => {
                let view = self.base_view()?;
                let mut rows = run_table_scan(
                    plan.clone(),
                    &RowColumnsView::new(&view, schema, columns),
                    schema,
                    None,
                    Some(filter),
                    &[],
                    params,
                    &self.branch,
                    &self.interrupt,
                    &mut false,
                )?;
                rows.sort_unstable_by(|(a, _), (b, _)| a.cmp(b));
                let mut acc = make_part();
                for (_, found) in rows {
                    self.interrupt.tick()?;
                    acc.scratch = found;
                    fold_row(&mut acc)?;
                }
                if tracking {
                    for (g, mem) in acc.groups.iter().zip(&mut acc.mems) {
                        g.sync_group_memory(mem)?;
                    }
                }
                Some(acc)
            }
            AggSource::IndexCount(_) => unreachable!(),
        };

        match merged {
            Some(mut acc) => {
                if tracking {
                    for (g, mem) in acc.groups.iter().zip(&mut acc.mems) {
                        g.sync_group_memory(mem)?;
                    }
                }
                let mems = if tracking {
                    acc.mems.into_iter().map(Some).collect()
                } else {
                    (0..bys.len()).map(|_| None).collect()
                };
                Ok((acc.groups, mems))
            }
            None => Ok((
                bys.iter()
                    .map(|by| join_groups::Groups::new(by, aggregates))
                    .collect(),
                (0..bys.len()).map(|_| None).collect(),
            )),
        }
    }
}
