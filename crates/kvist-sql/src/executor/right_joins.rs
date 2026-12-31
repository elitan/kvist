//! Rewrite `A RIGHT JOIN B` into `B LEFT JOIN A` so filters, index lookups, join ordering,
//! and streaming join aggregation work identically to `LEFT JOIN`.
//!
//! Runs right after [`Session::reduce_outer_joins`] (which already turns `FULL JOIN` with a
//! right-side filter into `RIGHT JOIN`), so both `RIGHT JOIN` and right-filtered `FULL JOIN`
//! benefit automatically while preserving:
//! - `*` column order (expanded before swapping),
//! - `USING` / `NATURAL` merged columns (which come from the right side of `RIGHT JOIN`,
//!   matching the left side of `LEFT JOIN` after swapping, with `NATURAL` materialized in the
//!   original left-side column order first),
//! - aliases, whole-row references (already marked by `optional_rows`), views, and prepared
//!   statements,
//! - multi-join chains (wrapping the left sub-join in parentheses, or flattening `RIGHT JOIN`
//!   chains when provably exact),
//! - `LATERAL` joins (left untouched).

use std::collections::HashSet;

use super::derived::Purity;
use super::describe::Describer;
use super::levels::for_each_column;
use super::select::{
    check_unambiguous, column_of, is_merged_qualifier, natural_common_columns, star_columns,
};
use super::*;
use crate::parser::may_be_named;

/// Minimum left-table row estimate required before swapping an unfiltered 2-table `A RIGHT JOIN B`
/// (ensuring `B LEFT JOIN A` can actually skip rows via key lookup / key filtering).
const MIN_UNFILTERED_SWAP_LEFT_ROWS: u64 = 64;

#[cfg(test)]
thread_local! {
    /// Test-only counter of queries whose `RIGHT JOIN` was normalized to `LEFT JOIN`.
    pub(crate) static RIGHT_JOIN_NORMALIZED: Cell<usize> = const { Cell::new(0) };
}

pub(super) fn has_right_join(from: &[TableFactor], joins: &[Join]) -> bool {
    from.iter().any(factor_has_right_join)
        || joins
            .iter()
            .any(|j| j.join_type == JoinType::Right || factor_has_right_join(&j.right))
}

fn factor_has_right_join(tf: &TableFactor) -> bool {
    tf.as_joins()
        .is_some_and(|(from, joins)| has_right_join(from, joins))
}

fn has_lateral_or_as_of(from: &[TableFactor], joins: &[Join]) -> bool {
    from.iter()
        .chain(joins.iter().map(|j| &j.right))
        .any(factor_has_lateral_or_as_of)
}

fn factor_has_lateral_or_as_of(tf: &TableFactor) -> bool {
    if is_lateral(tf) {
        return true;
    }
    if let Some((from, joins)) = tf.as_joins() {
        return has_lateral_or_as_of(from, joins);
    }
    matches!(tf, TableFactor::Table { as_of: Some(_), .. })
}

fn has_using_or_natural(from: &[TableFactor], joins: &[Join]) -> bool {
    from.iter().any(factor_has_using_or_natural)
        || joins
            .iter()
            .any(|j| j.has_using() || factor_has_using_or_natural(&j.right))
}

fn factor_has_using_or_natural(tf: &TableFactor) -> bool {
    tf.as_joins()
        .is_some_and(|(from, joins)| has_using_or_natural(from, joins))
}

/// Collect the qualifier of every leaf `TableFactor` in original `FROM` order.
/// Returns `None` if any leaf has no qualifier or if two leaves share the same qualifier
/// (case-insensitively), so rewriting can never introduce ambiguous qualifiers.
fn distinct_qualifiers(from: &[TableFactor], joins: &[Join]) -> Option<Vec<String>> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for tf in from.iter().chain(joins.iter().map(|j| &j.right)) {
        collect_qualifiers(tf, &mut out, &mut seen)?;
    }
    Some(out)
}

fn collect_qualifiers(
    tf: &TableFactor,
    out: &mut Vec<String>,
    seen: &mut HashSet<String>,
) -> Option<()> {
    if let Some((from, joins)) = tf.as_joins() {
        for inner in from.iter().chain(joins.iter().map(|j| &j.right)) {
            collect_qualifiers(inner, out, seen)?;
        }
        return Some(());
    }
    let qual = match tf {
        TableFactor::Table { name, alias, .. } => alias.as_deref().unwrap_or(name),
        TableFactor::Subquery { alias: Some(a), .. }
        | TableFactor::GenerateSeries { alias: Some(a), .. }
        | TableFactor::Unnest { alias: Some(a), .. } => a.as_str(),
        _ => return None,
    };
    if qual.is_empty() || !seen.insert(qual.to_ascii_lowercase()) {
        return None;
    }
    out.push(qual.to_string());
    Some(())
}

/// Wrap `(from, joins)` into a parenthesized join group (`TableFactor::as_joins()`).
fn wrap_as_joins(from: TableFactor, joins: Vec<Join>) -> TableFactor {
    TableFactor::Subquery {
        query: Box::new(Query {
            with: Vec::new(),
            recursive: false,
            body: SetExpr::Select(Box::new(SelectStmt {
                distinct: false,
                distinct_on: Vec::new(),
                projection: vec![SelectItem::Wildcard],
                from: vec![from],
                joins,
                where_clause: None,
                group_by: Vec::new(),
                group_by_distinct: false,
                having: None,
            })),
            order_by: Vec::new(),
            limit: None,
            offset: None,
            locking: None,
            id: QueryId::default(),
        }),
        alias: None,
        col_aliases: Vec::new(),
        lateral: false,
    }
}

/// True when `expr` contains no subqueries and no bare column references, and every qualified
/// column reference names either `left_tf` or `right_tf` (so `expr` does not depend on any other
/// table in a join chain or on an outer alias that a subquery could capture).
fn expr_only_uses_pair(expr: &Expr, left_tf: &TableFactor, right_tf: &TableFactor) -> bool {
    if contains_subquery(expr) {
        return false;
    }
    let mut ok = true;
    for_each_column(expr, &mut |table, _| {
        let Some(t) = table else {
            ok = false;
            return;
        };
        if !may_be_named(left_tf, t) && !may_be_named(right_tf, t) {
            ok = false;
        }
    });
    ok
}

/// Conservative strictness check: returns true if `expr` is guaranteed not to evaluate to `true`
/// whenever every column of `target` is `NULL` (used to flatten `(B LEFT JOIN A ON p_ab) RIGHT JOIN
/// C ON p_bc` into `C LEFT JOIN B ON p_bc LEFT JOIN A ON p_ab`).
fn expr_is_strict_on(expr: &Expr, target: &TableFactor) -> bool {
    match expr {
        Expr::Binary {
            left,
            op: BinaryOp::And,
            right,
        } => expr_is_strict_on(left, target) || expr_is_strict_on(right, target),
        Expr::Binary {
            left,
            op:
                BinaryOp::Eq
                | BinaryOp::Neq
                | BinaryOp::Lt
                | BinaryOp::Lte
                | BinaryOp::Gt
                | BinaryOp::Gte,
            right,
        } => is_col_of(left, target) || is_col_of(right, target),
        Expr::IsNull {
            expr,
            negated: true,
        } => is_col_of(expr, target),
        _ => false,
    }
}

fn is_col_of(expr: &Expr, target: &TableFactor) -> bool {
    match expr {
        Expr::CompoundIdent(parts) => match &parts[..] {
            [t, col] if col != "*" => may_be_named(target, t),
            _ => false,
        },
        Expr::Cast { expr, .. } => is_col_of(expr, target),
        _ => false,
    }
}

impl Session {
    /// For an unfiltered 2-table `A RIGHT JOIN B` (no `WHERE`, no outer correlated scope), check
    /// whether swapping to `B LEFT JOIN A` can actually reduce work on `A` (i.e. `A` is both
    /// non-tiny and at least twice as large as `B`, enabling key lookups or `key_filters`).
    /// Returns `true` for non-plain factors (subqueries/views) or when `A` is clearly larger.
    fn unfiltered_right_join_worth_swapping(
        &self,
        left_tf: &TableFactor,
        right_tf: &TableFactor,
        ctes: &CteMap,
    ) -> bool {
        let (
            TableFactor::Table {
                schema: ls,
                name: ln,
                as_of: None,
                ..
            },
            TableFactor::Table {
                schema: rs,
                name: rn,
                as_of: None,
                ..
            },
        ) = (left_tf, right_tf)
        else {
            return true;
        };
        if (ls.is_none() && ctes.contains_key(&ln.to_ascii_lowercase()))
            || (rs.is_none() && ctes.contains_key(&rn.to_ascii_lowercase()))
            || is_system_name(ls.as_deref(), ln)
            || is_system_name(rs.as_deref(), rn)
        {
            return true;
        }
        let left_tbl = match self.resolve_table_cached(ls.as_deref(), ln) {
            Ok(Some(t)) => t,
            Ok(None) => return true,
            Err(e) => {
                if e.is_needs_offload() {
                    kvist_store::mark_offload_triggered();
                }
                return false;
            }
        };
        let right_tbl = match self.resolve_table_cached(rs.as_deref(), rn) {
            Ok(Some(t)) => t,
            Ok(None) => return true,
            Err(e) => {
                if e.is_needs_offload() {
                    kvist_store::mark_offload_triggered();
                }
                return false;
            }
        };
        if left_tbl.is_unpopulated_matview() || right_tbl.is_unpopulated_matview() {
            return false;
        }
        let left_rows = match self.rough_rows(&left_tbl) {
            Ok(r) => r,
            Err(e) => {
                if e.is_needs_offload() {
                    kvist_store::mark_offload_triggered();
                }
                return false;
            }
        };
        let right_rows = match self.rough_rows(&right_tbl) {
            Ok(r) => r,
            Err(e) => {
                if e.is_needs_offload() {
                    kvist_store::mark_offload_triggered();
                }
                return false;
            }
        };
        left_rows > MIN_UNFILTERED_SWAP_LEFT_ROWS && left_rows >= right_rows.saturating_mul(2)
    }

    /// Rewrite any `RIGHT JOIN` in `sel` (including parenthesized join groups) into `LEFT JOIN`,
    /// returning `Some(rewritten)` if at least one `RIGHT JOIN` was normalized.
    ///
    /// Returns `None` without error if `sel` has no `RIGHT JOIN`, cannot be safely rewritten,
    /// or if `NeedsOffload` was triggered during catalog inspection (caller checks
    /// `kvist_store::offload_triggered()`).
    #[inline(never)]
    pub(super) fn normalize_right_joins(
        &self,
        sel: &SelectStmt,
        ctes: &CteMap,
    ) -> Option<Box<SelectStmt>> {
        if sel.from.len() != 1
            || !has_right_join(&sel.from, &sel.joins)
            || self.as_written.get()
            || self.needs_ctid.get()
            || !self.transitions.borrow().is_empty()
            || has_lateral_or_as_of(&sel.from, &sel.joins)
        {
            return None;
        }
        if sel.where_clause.is_none()
            && self.outer().is_empty()
            && sel.joins.len() == 1
            && sel.joins[0].join_type == JoinType::Right
            && sel.from[0].as_joins().is_none()
            && sel.joins[0].right.as_joins().is_none()
            && !self.unfiltered_right_join_worth_swapping(&sel.from[0], &sel.joins[0].right, ctes)
        {
            return None;
        }
        let qualifiers = distinct_qualifiers(&sel.from, &sel.joins)?;
        if !matches!(Purity::new(self).select(sel), Ok(true)) {
            return None;
        }

        let has_wildcard = sel
            .projection
            .iter()
            .any(|i| matches!(i, SelectItem::Wildcard));
        let has_using = has_using_or_natural(&sel.from, &sel.joins);

        let mut shared_describer = has_using.then(|| {
            let mut d = Describer::new(self, Some(ctes));
            d.check_types = true;
            d
        });

        // Expand `SELECT *` before swapping tables so column order stays identical.
        let mut new_sel = sel.clone();
        if has_wildcard {
            if !has_using {
                let mut proj = Vec::with_capacity(new_sel.projection.len() + qualifiers.len());
                for item in new_sel.projection {
                    if matches!(item, SelectItem::Wildcard) {
                        proj.extend(
                            qualifiers
                                .iter()
                                .cloned()
                                .map(SelectItem::QualifiedWildcard),
                        );
                    } else {
                        proj.push(item);
                    }
                }
                new_sel.projection = proj;
            } else {
                let describer = shared_describer.as_ref()?;
                let orig_rel = describer.from(&sel.from, &sel.joins, None);
                if kvist_store::offload_triggered()
                    || describer.is_unsure()
                    || describer.has_problem()
                {
                    return None;
                }
                let mut expanded = Vec::new();
                for i in star_columns(&orig_rel.0) {
                    let (ref qual, ref name) = orig_rel.0[i];
                    let expr = if is_merged_qualifier(qual.as_deref()) {
                        Expr::Identifier(name.clone())
                    } else if let Some(q) = qual {
                        Expr::CompoundIdent(vec![q.clone(), name.clone()])
                    } else {
                        return None;
                    };
                    if column_of(&expr, &orig_rel.0) != Some(i)
                        || check_unambiguous(&expr, &orig_rel.0).is_err()
                    {
                        return None;
                    }
                    expanded.push(SelectItem::Expr { expr, alias: None });
                }
                let mut proj = Vec::with_capacity(new_sel.projection.len() + expanded.len());
                for item in new_sel.projection {
                    if matches!(item, SelectItem::Wildcard) {
                        proj.extend(expanded.iter().cloned());
                    } else {
                        proj.push(item);
                    }
                }
                new_sel.projection = proj;
            }
        }

        // Materialize `NATURAL` -> `USING` (preserving original left-side column order) and verify
        // `USING` column names are unique on each side and types match on swapped `RIGHT JOIN`s.
        if let Some(describer) = shared_describer.take() {
            prepare_using_and_natural(&describer, &mut new_sel.from, &mut new_sel.joins)?;
            if kvist_store::offload_triggered() || describer.is_unsure() || describer.has_problem()
            {
                return None;
            }
        }

        let mut changed = false;
        let first = new_sel.from.remove(0);
        let joins = std::mem::take(&mut new_sel.joins);
        let (new_first, new_joins) = rewrite_join_chain(first, joins, &mut changed);
        new_sel.from.push(new_first);
        new_sel.joins = new_joins;

        if !changed {
            return None;
        }
        #[cfg(test)]
        RIGHT_JOIN_NORMALIZED.with(|c| c.set(c.get() + 1));
        Some(Box::new(new_sel))
    }
}

/// Recursively materialize `NATURAL` joins into explicit `USING` lists (or `ON true` when
/// there are no common columns) and validate that every `RIGHT JOIN ... USING` column has the
/// exact same static `DataType` on both sides.
fn prepare_using_and_natural(
    describer: &Describer<'_>,
    from: &mut [TableFactor],
    joins: &mut [Join],
) -> Option<()> {
    for tf in from.iter_mut() {
        prepare_factor_using(describer, tf)?;
    }
    for i in 0..joins.len() {
        prepare_factor_using(describer, &mut joins[i].right)?;
        if !joins[i].natural && joins[i].using.is_empty() {
            continue;
        }
        let left_rel = describer.from(from, &joins[..i], None);
        let right_rel = describer.factor(&joins[i].right, &left_rel, None);
        if kvist_store::offload_triggered() || describer.is_unsure() || describer.has_problem() {
            return None;
        }
        if joins[i].natural {
            let common = natural_common_columns(&left_rel.0, &right_rel.0).ok()?;
            joins[i].natural = false;
            if common.is_empty() {
                joins[i].using.clear();
                joins[i].on = Some(Expr::Literal(Value::Bool(true)));
            } else {
                joins[i].using = common;
                joins[i].on = None;
            }
        }
        for col in &joins[i].using {
            let ident = Expr::Identifier(col.clone());
            if check_unambiguous(&ident, &left_rel.0).is_err()
                || check_unambiguous(&ident, &right_rel.0).is_err()
            {
                return None;
            }
            if joins[i].join_type == JoinType::Right {
                let l_idx = left_rel
                    .0
                    .iter()
                    .position(|(_, n)| n.eq_ignore_ascii_case(col))?;
                let r_idx = right_rel
                    .0
                    .iter()
                    .position(|(_, n)| n.eq_ignore_ascii_case(col))?;
                let lt = left_rel.1.get(l_idx)?;
                let rt = right_rel.1.get(r_idx)?;
                if lt != rt {
                    return None;
                }
            }
        }
    }
    Some(())
}

fn prepare_factor_using(describer: &Describer<'_>, tf: &mut TableFactor) -> Option<()> {
    if tf.as_joins().is_none() {
        return Some(());
    }
    let TableFactor::Subquery { query, .. } = tf else {
        return Some(());
    };
    let SetExpr::Select(inner) = &mut query.body else {
        return Some(());
    };
    prepare_using_and_natural(describer, &mut inner.from, &mut inner.joins)
}

/// Rewrite a `TableFactor` if it is a parenthesized join group containing a `RIGHT JOIN`.
fn rewrite_factor(mut tf: TableFactor, changed: &mut bool) -> TableFactor {
    if tf.as_joins().is_none() {
        return tf;
    }
    if let TableFactor::Subquery { ref mut query, .. } = tf
        && let SetExpr::Select(ref mut inner) = query.body
        && inner.from.len() == 1
    {
        let first = inner.from.remove(0);
        let joins = std::mem::take(&mut inner.joins);
        let (new_first, new_joins) = rewrite_join_chain(first, joins, changed);
        inner.from.push(new_first);
        inner.joins = new_joins;
    }
    tf
}

/// Walk a left-associative join chain `(first, joins)`, converting every `RIGHT JOIN` into a
/// `LEFT JOIN`.
fn rewrite_join_chain(
    first: TableFactor,
    joins: Vec<Join>,
    changed: &mut bool,
) -> (TableFactor, Vec<Join>) {
    let mut cur_from = rewrite_factor(first, changed);
    let mut cur_joins: Vec<Join> = Vec::with_capacity(joins.len());

    for mut join in joins {
        join.right = rewrite_factor(join.right, changed);
        if join.join_type != JoinType::Right {
            cur_joins.push(join);
            continue;
        }
        *changed = true;
        if cur_joins.is_empty() {
            let old_left = std::mem::replace(&mut cur_from, join.right);
            cur_joins.push(Join {
                join_type: JoinType::Left,
                right: old_left,
                on: join.on,
                using: join.using,
                natural: false,
            });
            continue;
        }
        // Flatten `(B LEFT JOIN A ON p_ab) RIGHT JOIN C ON p_bc` into
        // `C LEFT JOIN B ON p_bc LEFT JOIN A ON p_ab` when `p_bc` only uses `{B, C}` and
        // `p_ab` only uses `{B, A}` and is strict on `B` (e.g. `orders RIGHT JOIN users RIGHT JOIN
        // accounts`). Requiring `expr_only_uses_pair(p_ab, B, A)` ensures `p_ab` cannot contain a
        // bare column name or outer-query alias that `C` would shadow or make ambiguous.
        let can_flatten = !join.has_using()
            && join
                .on
                .as_ref()
                .is_some_and(|p_bc| expr_only_uses_pair(p_bc, &cur_from, &join.right))
            && cur_joins.len() == 1
            && cur_joins[0].join_type == JoinType::Left
            && !cur_joins[0].has_using()
            && cur_joins[0].on.as_ref().is_some_and(|p_ab| {
                expr_only_uses_pair(p_ab, &cur_from, &cur_joins[0].right)
                    && expr_is_strict_on(p_ab, &cur_from)
            });
        if can_flatten {
            let inner_left = cur_joins.pop().unwrap();
            let old_b = std::mem::replace(&mut cur_from, join.right);
            cur_joins.push(Join {
                join_type: JoinType::Left,
                right: old_b,
                on: join.on,
                using: Vec::new(),
                natural: false,
            });
            cur_joins.push(inner_left);
        } else {
            let old_left = wrap_as_joins(cur_from, std::mem::take(&mut cur_joins));
            cur_from = join.right;
            cur_joins.push(Join {
                join_type: JoinType::Left,
                right: old_left,
                on: join.on,
                using: join.using,
                natural: false,
            });
        }
    }

    (cur_from, cur_joins)
}
