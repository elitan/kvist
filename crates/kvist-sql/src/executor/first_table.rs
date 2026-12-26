//! Applying `WHERE` to the first table of `FROM` before it is joined.

use super::select::{contains_ctid, for_each_child_mut};
use super::*;
use crate::parser::may_be_named;

/// Replace columns of enclosing queries by their values. Only names like `posts.id`, where `posts`
/// is no table of `sel`: any other name may be a column of one of those.
fn bind_outer_columns(expr: &mut Expr, sel: &SelectStmt, outer: &[OuterRow]) {
    if let Expr::CompoundIdent(parts) = expr {
        let mut tables = sel.from.iter().chain(sel.joins.iter().map(|j| &j.right));
        if let [qual, col] = parts.as_slice()
            && !tables.any(|t| may_be_named(t, qual))
            && let Some(value) = outer_value(outer, Some(qual), col)
        {
            *expr = Expr::Literal(value);
        }
        return;
    }
    for_each_child_mut(expr, &mut |e| bind_outer_columns(e, sel, outer));
}

/// The parts of a `WHERE` that can run before the joins of a query.
pub(super) struct EarlyFilter<'a> {
    sel: &'a SelectStmt,
    conjuncts: &'a [&'a Expr],
    outer: Arc<Vec<OuterRow>>,
    params: &'a [Value],
    ctes: &'a CteMap,
}

impl<'a> EarlyFilter<'a> {
    /// `None` if `WHERE` can only run at the end. RIGHT and FULL joins add rows with NULLs for the
    /// tables before them. And with a primary key, `ctid` is the position in a full scan.
    pub(super) fn new(
        sel: &'a SelectStmt,
        order_by: &[OrderByExpr],
        conjuncts: &'a [&'a Expr],
        outer: &Arc<Vec<OuterRow>>,
        params: &'a [Value],
        ctes: &'a CteMap,
    ) -> Option<Self> {
        let makes_rows = |j: &Join| matches!(j.join_type, JoinType::Right | JoinType::Full);
        if sel.joins.is_empty() || sel.joins.iter().any(makes_rows) {
            return None;
        }
        let items = sel.projection.iter().filter_map(|i| match i {
            SelectItem::Expr { expr, .. } => Some(expr),
            _ => None,
        });
        let uses_ctid = (items.chain(&sel.where_clause).chain(&sel.group_by))
            .chain(&sel.having)
            .chain(&sel.distinct_on)
            .chain(sel.joins.iter().filter_map(|j| j.on.as_ref()))
            .chain(order_by.iter().map(|o| &o.expr))
            .any(contains_ctid);
        if uses_ctid {
            return None;
        }
        Some(Self {
            sel,
            conjuncts,
            outer: Arc::clone(outer),
            params,
            ctes,
        })
    }

    /// `expr` with the values of enclosing queries, if it needs no columns other than `names`.
    fn compile(&self, expr: &Expr, names: &[(Option<String>, String)]) -> Option<CompiledExpr> {
        if self.outer.is_empty() {
            return compile_expr(expr, names, self.params);
        }
        let mut expr = expr.clone();
        bind_outer_columns(&mut expr, self.sel, &self.outer);
        compile_expr(&expr, names, self.params)
    }
}

impl Session {
    /// Read the first table of the query, without the rows that fail a condition on that table alone.
    /// Marks those conditions in `used`.
    pub(super) fn scan_first_table(
        &self,
        filter: &EarlyFilter<'_>,
        used: &mut [bool],
    ) -> SqlResult<Relation> {
        let (sel, params, ctes) = (filter.sel, filter.params, filter.ctes);
        let first = &sel.from[0];
        let has_lateral = sel.joins.iter().any(|j| is_lateral(&j.right));
        let mut condition: Option<Expr> = None;
        if let Some((qual, table)) = self.plain_table(first, ctes)? {
            let names = column_bindings(&table, qual);
            for c in filter.conjuncts {
                if filter.compile(c, &names).is_some() {
                    condition = and(condition, (*c).clone());
                }
            }
            // Many rows are faster to read from the table than through an index. For lateral joins,
            // reading them is the smaller part. (They may also use a `ctid`, which streaming scans
            // do not have.)
            if !has_lateral {
                let bound = (condition.as_ref())
                    .map(|c| bind_outer_refs(c, &table, Some(qual), &filter.outer));
                let plan = plan_table_scan(&table, Some(qual), bound.as_ref(), &[], None);
                if !finds_one_row(&plan, &table)
                    && let Some(rel) = self.try_streaming_filtered_scan(
                        first,
                        filter.conjuncts,
                        used,
                        params,
                        ctes,
                    )?
                {
                    return self.filter_rows(rel, filter, used);
                }
                if matches!(plan, ScanPlan::IndexRangeScan { index: Some(_), .. }) {
                    condition = None;
                }
            }
        }
        let rel = self.scan_table_factor(first, condition.as_ref(), &[], None, params, ctes)?;
        self.filter_rows(rel, filter, used)
    }

    /// Drop the rows that fail a condition that needs no other tables, and mark those in `used`.
    fn filter_rows(
        &self,
        (names, types, mut rows): Relation,
        filter: &EarlyFilter<'_>,
        used: &mut [bool],
    ) -> SqlResult<Relation> {
        let mut preds = Vec::new();
        for (c, used) in filter.conjuncts.iter().zip(used) {
            if *used || filter.compile(c, &names).is_none() {
                continue;
            }
            // The types of outer columns are only known before their values are filled in.
            let c = self.resolve_condition(c, "WHERE", &names, &types, filter.ctes)?;
            if let Some(pred) = filter.compile(&c, &names) {
                preds.push(pred);
                *used = true;
            }
        }
        if !preds.is_empty() {
            let mut kept = Vec::new();
            for row in rows {
                self.interrupt.tick()?;
                if matches_all(&preds, &row)? {
                    kept.push(row);
                }
            }
            rows = kept;
        }
        Ok((names, types, rows))
    }

    /// The table that `tf` names, if it is a plain table as of now, and the qualifier of its columns.
    fn plain_table<'a>(
        &self,
        tf: &'a TableFactor,
        ctes: &CteMap,
    ) -> SqlResult<Option<(&'a str, Arc<TableSchema>)>> {
        let TableFactor::Table {
            schema,
            name,
            as_of: None,
            alias,
        } = tf
        else {
            return Ok(None);
        };
        let schema = schema.as_deref();
        let is_system = match schema {
            Some(s) => {
                s.eq_ignore_ascii_case("pg_catalog") || s.eq_ignore_ascii_case("information_schema")
            }
            None => {
                ctes.contains_key(&name.to_ascii_lowercase())
                    || (name.get(..3)).is_some_and(|p| p.eq_ignore_ascii_case("pg_"))
            }
        };
        if is_system {
            return Ok(None);
        }
        // Views hide tables.
        let path = schema.map_or_else(|| self.search_path(), |s| vec![s.to_string()]);
        for s in &path {
            if self.with_view(|v| Ok(load_view_in_schema(v, s, name)?.is_some()))? {
                return Ok(None);
            }
        }
        let table = self.resolve_table_cached(schema, name)?;
        Ok(table.map(|t| (alias.as_deref().unwrap_or(name), t)))
    }
}

fn and(a: Option<Expr>, b: Expr) -> Option<Expr> {
    Some(match a {
        None => b,
        Some(a) => Expr::Binary {
            left: Box::new(a),
            op: BinaryOp::And,
            right: Box::new(b),
        },
    })
}

/// Does `plan` look up the primary key or a unique column of `table`?
fn finds_one_row(plan: &ScanPlan, table: &TableSchema) -> bool {
    match plan {
        ScanPlan::PkLookup { .. } => true,
        ScanPlan::IndexScan { index_id, .. } => (table.indexes.iter())
            .any(|i| i.id == *index_id && i.is_unique_key() && i.columns.len() == 1),
        _ => false,
    }
}
