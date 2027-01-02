//! What the names in a `SELECT` refer to: output columns, grouping, joined columns.

use super::*;
use crate::composite::whole_row;
use crate::parser::optional_rows::row_of;

pub(super) type Bindings = [(Option<String>, String)];

fn pg_error(code: &'static str, message: String) -> SqlError {
    SqlError::Pg { code, message }
}

// ---- Expression trees ----

/// Call `f` for the direct operands of `expr`, without entering subqueries. Those of `FILTER`,
/// `ORDER BY` and `OVER` come after the arguments of a function.
pub(crate) fn for_each_child<'a>(expr: &'a Expr, f: &mut dyn FnMut(&'a Expr)) {
    match expr {
        Expr::Binary { left, right, .. } => {
            f(left);
            f(right);
        }
        Expr::Unary { expr, .. }
        | Expr::IsNull { expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::Field { expr, .. }
        | Expr::InSubquery { expr, .. } => f(expr),
        Expr::Between {
            expr, low, high, ..
        } => [expr, low, high].into_iter().for_each(|e| f(e)),
        Expr::InList { expr, list, .. } => {
            f(expr);
            list.iter().for_each(f);
        }
        Expr::AnyAll { expr, right, .. } => {
            f(expr);
            f(right);
        }
        Expr::Subscript { expr, index } => {
            f(expr);
            f(index);
        }
        Expr::Case {
            operand,
            when_then,
            else_expr,
        } => {
            operand.iter().for_each(|e| f(e));
            for (when, then) in when_then {
                f(when);
                f(then);
            }
            else_expr.iter().for_each(|e| f(e));
        }
        Expr::Function {
            args,
            filter,
            order_by,
            over,
            ..
        } => {
            args.iter().for_each(&mut *f);
            filter.iter().for_each(|e| f(e));
            order_by.iter().for_each(|ob| f(&ob.expr));
            if let Some(spec) = over {
                spec.partition_by.iter().for_each(&mut *f);
                spec.order_by.iter().for_each(|ob| f(&ob.expr));
                for b in spec.frame.iter().flat_map(|fr| [&fr.start, &fr.end]) {
                    if let FrameBound::Preceding(e) | FrameBound::Following(e) = b {
                        f(e);
                    }
                }
            }
        }
        Expr::ArrayLiteral(items) | Expr::Grouping(items) => items.iter().for_each(f),
        Expr::Literal(_)
        | Expr::Param(_)
        | Expr::Identifier(_)
        | Expr::CompoundIdent(_)
        | Expr::Exists { .. }
        | Expr::Subquery(_)
        | Expr::Wildcard
        | Expr::Default => {}
    }
}

pub(crate) fn for_each_child_mut(expr: &mut Expr, f: &mut dyn FnMut(&mut Expr)) {
    match expr {
        Expr::Binary { left, right, .. } => {
            f(left);
            f(right);
        }
        Expr::Unary { expr, .. }
        | Expr::IsNull { expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::Field { expr, .. }
        | Expr::InSubquery { expr, .. } => f(expr),
        Expr::Between {
            expr, low, high, ..
        } => [expr, low, high].into_iter().for_each(|e| f(e)),
        Expr::InList { expr, list, .. } => {
            f(expr);
            list.iter_mut().for_each(f);
        }
        Expr::AnyAll { expr, right, .. } => {
            f(expr);
            f(right);
        }
        Expr::Subscript { expr, index } => {
            f(expr);
            f(index);
        }
        Expr::Case {
            operand,
            when_then,
            else_expr,
        } => {
            operand.iter_mut().for_each(|e| f(e));
            for (when, then) in when_then {
                f(when);
                f(then);
            }
            else_expr.iter_mut().for_each(|e| f(e));
        }
        Expr::Function {
            args,
            filter,
            order_by,
            over,
            ..
        } => {
            args.iter_mut().for_each(&mut *f);
            filter.iter_mut().for_each(|e| f(e));
            order_by.iter_mut().for_each(|ob| f(&mut ob.expr));
            if let Some(spec) = over {
                spec.partition_by.iter_mut().for_each(&mut *f);
                spec.order_by.iter_mut().for_each(|ob| f(&mut ob.expr));
                for b in (spec.frame.iter_mut()).flat_map(|fr| [&mut fr.start, &mut fr.end]) {
                    if let FrameBound::Preceding(e) | FrameBound::Following(e) = b {
                        f(e);
                    }
                }
            }
        }
        Expr::ArrayLiteral(items) | Expr::Grouping(items) => items.iter_mut().for_each(f),
        Expr::Literal(_)
        | Expr::Param(_)
        | Expr::Identifier(_)
        | Expr::CompoundIdent(_)
        | Expr::Exists { .. }
        | Expr::Subquery(_)
        | Expr::Wildcard
        | Expr::Default => {}
    }
}

pub(crate) fn is_aggregate_call(expr: &Expr) -> bool {
    matches!(expr, Expr::Function { name, over: None, .. } if is_agg_name(name))
}

pub(crate) fn is_grouping_call(expr: &Expr) -> bool {
    matches!(expr, Expr::Grouping(_))
}

fn is_window_call(expr: &Expr) -> bool {
    matches!(expr, Expr::Function { over: Some(_), .. })
}

fn contains(expr: &Expr, what: fn(&Expr) -> bool) -> bool {
    let mut found = what(expr);
    for_each_child(expr, &mut |e| found = found || contains(e, what));
    found
}

fn collect(expr: &Expr, what: fn(&Expr) -> bool, out: &mut Vec<Expr>) {
    if what(expr) {
        out.push(expr.clone());
    } else {
        for_each_child(expr, &mut |e| collect(e, what, out));
    }
}

/// Replace each of `calls` with the column `placeholder(prefix, position)`.
fn replace_calls(expr: &Expr, calls: &[String], prefix: &str) -> Expr {
    fn replace(expr: &mut Expr, calls: &[String], prefix: &str) {
        let text = format!("{expr:?}");
        match calls.iter().position(|c| *c == text) {
            Some(i) => *expr = Expr::Identifier(placeholder(prefix, i)),
            None => for_each_child_mut(expr, &mut |e| replace(e, calls, prefix)),
        }
    }
    let mut expr = expr.clone();
    if !calls.is_empty() {
        replace(&mut expr, calls, prefix);
    }
    expr
}

pub(crate) fn contains_aggregate(expr: &Expr) -> bool {
    contains(expr, is_aggregate_call)
}

pub(crate) fn contains_grouping(expr: &Expr) -> bool {
    contains(expr, is_grouping_call)
}

/// Does this return one row per group, or one for all rows?
pub(crate) fn has_aggregates(sel: &SelectStmt) -> bool {
    !sel.group_by.is_empty()
        || sel.having.is_some()
        || (sel.projection.iter()).any(|item| {
            matches!(item, SelectItem::Expr { expr, .. }
                if contains_aggregate(expr) || contains_grouping(expr))
        })
}

/// Whether the query contains any `GROUPING(...)` expression in its projection or `HAVING`.
pub(super) fn has_grouping_funcs(sel: &SelectStmt) -> bool {
    sel.having.as_ref().is_some_and(contains_grouping)
        || (sel.projection.iter())
            .any(|item| matches!(item, SelectItem::Expr { expr, .. } if contains_grouping(expr)))
}

pub(crate) fn contains_window(expr: &Expr) -> bool {
    contains(expr, is_window_call)
}

/// Does it return several rows?
pub(super) fn is_srf_call(expr: &Expr) -> bool {
    matches!(expr, Expr::Function { name, over: None, .. }
        if ["unnest", "generate_series", "generate_subscripts"]
            .iter()
            .any(|n| name.eq_ignore_ascii_case(n))
            || super::srf::is_builtin_set_srf(name))
}

pub(crate) fn contains_srf(expr: &Expr) -> bool {
    contains(expr, is_srf_call)
}

pub(super) fn contains_srf_matching(expr: &Expr, is_srf: &dyn Fn(&Expr) -> bool) -> bool {
    if is_srf(expr) {
        return true;
    }
    let mut found = false;
    for_each_child(expr, &mut |e| {
        if !found && contains_srf_matching(e, is_srf) {
            found = true;
        }
    });
    found
}

/// Collect innermost (leaf) set-returning function calls whose arguments do not contain
/// another set-returning call. Calling in passes handles nested SRFs such as
/// `unnest(regexp_matches(...))` just like PostgreSQL's `ProjectSet` pipeline.
pub(super) fn collect_leaf_srfs_matching(
    expr: &Expr,
    is_srf: &dyn Fn(&Expr) -> bool,
    out: &mut Vec<Expr>,
) {
    fn walk(expr: &Expr, is_srf: &dyn Fn(&Expr) -> bool, out: &mut Vec<Expr>) -> bool {
        let mut child_has_srf = false;
        for_each_child(expr, &mut |child| {
            if walk(child, is_srf, out) {
                child_has_srf = true;
            }
        });
        if child_has_srf {
            return true;
        }
        if is_srf(expr) {
            out.push(expr.clone());
            return true;
        }
        false
    }
    walk(expr, is_srf, out);
}

/// Replace subexpressions whose canonical form (under `bindings`) matches an entry in `calls`
/// with `Expr::Identifier(placeholder(prefix, slot))`.
pub(super) fn rewrite_canonical_srfs(
    expr: &Expr,
    calls: &[(String, usize)],
    prefix: &str,
    bindings: &Bindings,
    skip_agg_and_grouping: bool,
) -> Expr {
    fn replace(
        expr: &mut Expr,
        calls: &[(String, usize)],
        prefix: &str,
        bindings: &Bindings,
        skip_agg_and_grouping: bool,
    ) {
        if skip_agg_and_grouping && (is_aggregate_call(expr) || matches!(expr, Expr::Grouping(_))) {
            return;
        }
        let canon = canonical(expr, bindings);
        if let Some(&(_, slot)) = calls.iter().find(|(c, _)| *c == canon) {
            *expr = Expr::Identifier(placeholder(prefix, slot));
            return;
        }
        for_each_child_mut(expr, &mut |e| {
            replace(e, calls, prefix, bindings, skip_agg_and_grouping)
        });
    }
    let mut expr = expr.clone();
    if !calls.is_empty() {
        replace(&mut expr, calls, prefix, bindings, skip_agg_and_grouping);
    }
    expr
}

pub(super) fn rewrite_srfs_at(expr: &Expr, calls: &[Expr], offset: usize) -> Expr {
    fn replace(expr: &mut Expr, calls: &[String], offset: usize) {
        let text = format!("{expr:?}");
        match calls.iter().position(|c| *c == text) {
            Some(i) => *expr = Expr::Identifier(placeholder("srf", offset + i)),
            None => for_each_child_mut(expr, &mut |e| replace(e, calls, offset)),
        }
    }
    let calls: Vec<String> = calls.iter().map(|c| format!("{c:?}")).collect();
    let mut expr = expr.clone();
    if !calls.is_empty() {
        replace(&mut expr, &calls, offset);
    }
    expr
}

pub(super) fn collect_aggregates(expr: &Expr, out: &mut Vec<Expr>) {
    collect(expr, is_aggregate_call, out);
}

pub(super) fn collect_groupings(expr: &Expr, out: &mut Vec<Expr>) {
    collect(expr, is_grouping_call, out);
}

pub(super) fn collect_windows(expr: &Expr, out: &mut Vec<Expr>) {
    collect(expr, is_window_call, out);
}

pub(super) fn rewrite_aggregates(expr: &Expr, aggs: &[Expr]) -> Expr {
    let calls: Vec<String> = aggs.iter().map(|a| format!("{a:?}")).collect();
    replace_calls(expr, &calls, "agg")
}

pub(super) fn rewrite_groupings(expr: &Expr, funcs: &[Expr]) -> Expr {
    let calls: Vec<String> = funcs.iter().map(|g| format!("{g:?}")).collect();
    replace_calls(expr, &calls, "gfunc")
}

/// Replace non-column grouping expressions (outside aggregates and `GROUPING(...)`)
/// with their placeholder column so rolled-up grouping sets see `NULL` while active
/// grouping sets see the computed group key value.
pub(super) fn rewrite_grouping_exprs(
    expr: &Expr,
    expr_slots: &[(String, usize)],
    bindings: &Bindings,
) -> Expr {
    fn replace(expr: &mut Expr, expr_slots: &[(String, usize)], bindings: &Bindings) {
        if is_aggregate_call(expr) || matches!(expr, Expr::Grouping(_)) {
            return;
        }
        let canon = canonical(expr, bindings);
        if let Some(&(_, slot)) = expr_slots.iter().find(|(c, _)| *c == canon) {
            *expr = Expr::Identifier(placeholder("grp", slot));
            return;
        }
        for_each_child_mut(expr, &mut |e| replace(e, expr_slots, bindings));
    }
    let mut expr = expr.clone();
    if !expr_slots.is_empty() {
        replace(&mut expr, expr_slots, bindings);
    }
    expr
}

pub(super) fn rewrite_windows(expr: &Expr, wins: &[Expr]) -> Expr {
    let calls: Vec<String> = wins.iter().map(|w| format!("{w:?}")).collect();
    replace_calls(expr, &calls, "win")
}

/// Starts the names of columns that stand for aggregates, window functions and set-returning
/// functions which were computed before the rest of the expression.
const PLACEHOLDER: char = '\0';

pub(super) fn placeholder(what: &str, i: usize) -> String {
    format!("{PLACEHOLDER}{what}{i}")
}

// ---- Columns merged by `JOIN ... USING` ----

/// Starts the qualifier of a merged column. The qualifiers of the columns it stands for follow, so
/// that `*` can leave those out. Different from the marks in [`crate::same_names`].
const MERGED: &str = "\0\0";

fn merged_qualifiers(qualifier: Option<&str>) -> Option<impl Iterator<Item = &str>> {
    Some(qualifier?.strip_prefix(MERGED)?.split(MERGED))
}

pub(super) fn is_merged_qualifier(qualifier: Option<&str>) -> bool {
    merged_qualifiers(qualifier).is_some()
}

/// Does the merged column stand for column `i`?
fn is_merged_into(bindings: &Bindings, merged: usize, i: usize) -> bool {
    let ((of, name), (qualifier, col)) = (&bindings[merged], &bindings[i]);
    merged_qualifiers(of.as_deref()).is_some_and(|mut quals| {
        name.eq_ignore_ascii_case(col)
            && quals.any(|q| q.eq_ignore_ascii_case(qualifier.as_deref().unwrap_or_default()))
    })
}

/// The columns that `*` stands for.
pub(super) fn star_columns(bindings: &Bindings) -> Vec<usize> {
    let merged: Vec<usize> = (0..bindings.len())
        .filter(|&i| merged_qualifiers(bindings[i].0.as_deref()).is_some())
        .collect();
    (0..bindings.len())
        .filter(|&i| {
            !crate::ctid::hidden(bindings, i)
                && !bindings[i].1.starts_with(PLACEHOLDER)
                && (merged_qualifiers(bindings[i].0.as_deref()).is_some()
                    || !merged.iter().any(|&m| is_merged_into(bindings, m, i)))
        })
        .collect()
}

/// Non-system visible column names shared by `left` and `right`, in left-table column order, for
/// `NATURAL JOIN`. Fails with `42702` if a common column appears more than once on either side.
pub(super) fn natural_common_columns(left: &Bindings, right: &Bindings) -> SqlResult<Vec<String>> {
    let left_vis = star_columns(left);
    let right_vis = star_columns(right);
    let mut left_counts: HashMap<String, usize> = HashMap::new();
    for &i in &left_vis {
        *left_counts
            .entry(left[i].1.to_ascii_lowercase())
            .or_default() += 1;
    }
    let mut right_counts: HashMap<String, usize> = HashMap::new();
    for &i in &right_vis {
        *right_counts
            .entry(right[i].1.to_ascii_lowercase())
            .or_default() += 1;
    }
    let mut common = Vec::new();
    for &i in &left_vis {
        let name = &left[i].1;
        let lower = name.to_ascii_lowercase();
        let Some(&rcount) = right_counts.get(&lower) else {
            continue;
        };
        if left_counts[&lower] > 1 {
            return Err(SqlError::Pg {
                code: "42702",
                message: format!(
                    "common column name \"{name}\" appears more than once in left table"
                ),
            });
        }
        if rcount > 1 {
            return Err(SqlError::Pg {
                code: "42702",
                message: format!(
                    "common column name \"{name}\" appears more than once in right table"
                ),
            });
        }
        common.push(name.clone());
    }
    Ok(common)
}

/// Put the columns of `JOIN ... USING` in front of the joined relation, as PostgreSQL does.
/// `left_width` is the number of columns from the left side.
pub(super) fn merge_using_columns(rel: Relation, join: &Join, left_width: usize) -> Relation {
    merge_using_columns_for(rel, join.join_type, &join.using, left_width)
}

pub(super) fn merge_using_columns_for(
    rel: Relation,
    join_type: JoinType,
    using: &[String],
    left_width: usize,
) -> Relation {
    let (names, types, rows) = rel;
    let find = |range: std::ops::Range<usize>, col: &str| {
        let mut range = range;
        range.find(|&i| names[i].1.eq_ignore_ascii_case(col))
    };
    let pairs: Vec<(usize, usize)> = (using.iter())
        .filter_map(|c| Some((find(0..left_width, c)?, find(left_width..names.len(), c)?)))
        .collect();
    let is_merged = |i: usize| merged_qualifiers(names[i].0.as_deref()).is_some();
    // Columns merged by an earlier join are replaced by the new ones.
    let kept: Vec<usize> = (0..names.len())
        .filter(|&i| !(is_merged(i) && pairs.iter().any(|&(l, r)| l == i || r == i)))
        .collect();

    let mut new_names = Vec::with_capacity(names.len() + pairs.len());
    for &(l, r) in &pairs {
        let part = |i: usize| match &names[i].0 {
            Some(q) if is_merged(i) => q.clone(),
            q => format!("{MERGED}{}", q.as_deref().unwrap_or_default()),
        };
        new_names.push((Some(part(l) + &part(r)), names[l].1.clone()));
    }
    new_names.extend(kept.iter().map(|&i| names[i].clone()));
    let mut new_types: Vec<DataType> = pairs.iter().map(|&(l, _)| types[l].clone()).collect();
    new_types.extend(kept.iter().map(|&i| types[i].clone()));
    let new_rows = rows
        .into_iter()
        .map(|row| {
            let value = |&(l, r): &(usize, usize)| match join_type {
                JoinType::Right => row[r].clone(),
                JoinType::Full if row[l].is_null() => row[r].clone(),
                _ => row[l].clone(),
            };
            let mut out: Vec<Value> = pairs.iter().map(value).collect();
            out.extend(kept.iter().map(|&i| row[i].clone()));
            out
        })
        .collect();
    (new_names, new_types, new_rows)
}

/// Position of the column that `expr` names.
pub(super) fn column_of(expr: &Expr, bindings: &Bindings) -> Option<usize> {
    match expr {
        Expr::Identifier(name) => bindings
            .iter()
            .position(|(_, c)| c.eq_ignore_ascii_case(name)),
        Expr::CompoundIdent(parts) => {
            let [q, name] = &parts[..] else { return None };
            bindings.iter().position(|(t, c)| {
                t.as_deref().is_some_and(|t| t.eq_ignore_ascii_case(q))
                    && c.eq_ignore_ascii_case(name)
            })
        }
        _ => None,
    }
}

/// Fails if `expr` has a column name that several tables share.
pub(super) fn check_unambiguous(expr: &Expr, bindings: &Bindings) -> SqlResult<()> {
    if let Expr::Identifier(name) = expr
        && let Some(first) = column_of(expr, bindings)
        && (first + 1..bindings.len()).any(|i| {
            bindings[i].1.eq_ignore_ascii_case(name) && !is_merged_into(bindings, first, i)
        })
    {
        let message = format!("column reference \"{name}\" is ambiguous");
        return Err(pg_error("42702", message));
    }
    let mut res = Ok(());
    for_each_child(expr, &mut |e| {
        if res.is_ok() {
            res = check_unambiguous(e, bindings);
        }
    });
    res
}

// ---- GROUP BY ----

pub(super) fn item_name(item: &SelectItem) -> Option<String> {
    match item {
        SelectItem::Expr { expr, alias } => {
            Some((alias.clone()).unwrap_or_else(|| default_expr_name(expr)))
        }
        _ => None,
    }
}

/// Maximum number of expanded grouping sets allowed per `GROUP BY` (matches PostgreSQL's 4096 cap).
pub(super) const MAX_GROUPING_SETS: usize = 4096;

fn grouping_sets_limit_exceeded() -> SqlError {
    pg_error(
        "54000",
        format!("number of grouping sets exceeds maximum ({MAX_GROUPING_SETS})"),
    )
}

fn resolve_group_expr(g: &Expr, sel: &SelectStmt, bindings: &Bindings) -> SqlResult<Expr> {
    let target = match g {
        Expr::Literal(Value::Int64(n)) => {
            let item = usize::try_from(*n)
                .ok()
                .and_then(|n| sel.projection.get(n.checked_sub(1)?));
            if sel.projection.iter().any(SelectItem::is_star) {
                return Err(SqlError::feature_not_supported(
                    "GROUP BY position with * in the select list",
                ));
            }
            match item {
                Some(SelectItem::Expr { expr, .. }) => expr,
                _ => {
                    let message = format!("GROUP BY position {n} is not in select list");
                    return Err(pg_error("42P10", message));
                }
            }
        }
        // Unlike in ORDER BY, columns of the tables come first.
        Expr::Identifier(name) if column_of(g, bindings).is_none() => {
            let mut matches = sel.projection.iter().filter_map(|i| match i {
                SelectItem::Expr { expr, .. }
                    if item_name(i).is_some_and(|n| n.eq_ignore_ascii_case(name)) =>
                {
                    Some(expr)
                }
                _ => None,
            });
            if let Some(first) = matches.next() {
                if matches.any(|other| canonical(other, bindings) != canonical(first, bindings)) {
                    return Err(pg_error(
                        "42702",
                        format!("GROUP BY \"{name}\" is ambiguous"),
                    ));
                }
                first
            } else {
                g
            }
        }
        _ => g,
    };
    if contains_aggregate(target) {
        let message = "aggregate functions are not allowed in GROUP BY".to_string();
        return Err(pg_error("42803", message));
    }
    if contains_grouping(target) {
        let message = "grouping operations are not allowed in GROUP BY".to_string();
        return Err(pg_error("42803", message));
    }
    Ok(target.clone())
}

/// The expressions to group by, with output positions and names replaced (for plain `GROUP BY`).
pub(super) fn resolve_group_by(sel: &SelectStmt, bindings: &Bindings) -> SqlResult<Vec<Expr>> {
    sel.group_by
        .iter()
        .map(|g| match g {
            GroupingElement::Expr(e) => resolve_group_expr(e, sel, bindings),
            GroupingElement::Set(_) => Err(SqlError::internal(
                "resolve_group_by called on structured grouping sets",
            )),
        })
        .collect()
}

/// Expanded `GROUP BY` clause with deduplicated grouping expressions and grouping sets.
pub(super) struct ExpandedGroupingSets {
    /// Deduplicated union of all resolved grouping expressions across all sets.
    pub(super) all_exprs: Vec<Expr>,
    /// Canonical strings corresponding 1-to-1 with `all_exprs`.
    pub(super) all_canon: Vec<String>,
    /// Each expanded grouping set as a deduplicated list of indices into `all_exprs`.
    pub(super) sets: Vec<Vec<usize>>,
}

/// Expand `GROUP BY [ALL | DISTINCT] ...` (including `ROLLUP`, `CUBE`, `GROUPING SETS`, `()`,
/// composite tuples, and Cartesian products) into concrete grouping sets.
pub(super) fn expand_grouping_sets(
    sel: &SelectStmt,
    bindings: &Bindings,
) -> SqlResult<ExpandedGroupingSets> {
    if sel.group_by.is_empty() {
        return Ok(ExpandedGroupingSets {
            all_exprs: Vec::new(),
            all_canon: Vec::new(),
            sets: vec![Vec::new()],
        });
    }

    struct Interner<'a> {
        sel: &'a SelectStmt,
        bindings: &'a Bindings,
        all_exprs: Vec<Expr>,
        all_canon: Vec<String>,
        canon_to_idx: HashMap<String, usize>,
    }

    impl Interner<'_> {
        fn intern(&mut self, expr: &Expr) -> SqlResult<usize> {
            let resolved = resolve_group_expr(expr, self.sel, self.bindings)?;
            let canon = canonical(&resolved, self.bindings);
            if let Some(&idx) = self.canon_to_idx.get(&canon) {
                return Ok(idx);
            }
            let idx = self.all_exprs.len();
            self.all_exprs.push(resolved);
            self.all_canon.push(canon.clone());
            self.canon_to_idx.insert(canon, idx);
            Ok(idx)
        }

        fn intern_item(&mut self, exprs: &[Expr]) -> SqlResult<Vec<usize>> {
            let mut out = Vec::with_capacity(exprs.len());
            for e in exprs {
                let idx = self.intern(e)?;
                if !out.contains(&idx) {
                    out.push(idx);
                }
            }
            Ok(out)
        }

        fn expand_elem(&mut self, elem: &GroupingElement) -> SqlResult<Vec<Vec<usize>>> {
            match elem {
                GroupingElement::Expr(e) => Ok(vec![vec![self.intern(e)?]]),
                GroupingElement::Set(GroupingSetExpr::Tuple(exprs)) => {
                    Ok(vec![self.intern_item(exprs)?])
                }
                GroupingElement::Set(GroupingSetExpr::Rollup(items)) => {
                    let resolved: Vec<Vec<usize>> = items
                        .iter()
                        .map(|it| self.intern_item(it))
                        .collect::<SqlResult<_>>()?;
                    let n = resolved.len();
                    if n + 1 > MAX_GROUPING_SETS {
                        return Err(grouping_sets_limit_exceeded());
                    }
                    let mut out = Vec::with_capacity(n + 1);
                    for k in (0..=n).rev() {
                        let mut set = Vec::new();
                        for part in &resolved[..k] {
                            for &idx in part {
                                if !set.contains(&idx) {
                                    set.push(idx);
                                }
                            }
                        }
                        out.push(set);
                    }
                    Ok(out)
                }
                GroupingElement::Set(GroupingSetExpr::Cube(items)) => {
                    let resolved: Vec<Vec<usize>> = items
                        .iter()
                        .map(|it| self.intern_item(it))
                        .collect::<SqlResult<_>>()?;
                    let n = resolved.len();
                    let count = 1usize.checked_shl(n as u32);
                    if n >= usize::BITS as usize || count.is_none_or(|c| c > MAX_GROUPING_SETS) {
                        return Err(grouping_sets_limit_exceeded());
                    }
                    let count = count.unwrap();
                    let mut out = Vec::with_capacity(count);
                    for mask in (0..count).rev() {
                        let mut set = Vec::new();
                        for (i, part) in resolved.iter().enumerate() {
                            if (mask >> (n - 1 - i)) & 1 == 1 {
                                for &idx in part {
                                    if !set.contains(&idx) {
                                        set.push(idx);
                                    }
                                }
                            }
                        }
                        out.push(set);
                    }
                    Ok(out)
                }
                GroupingElement::Set(GroupingSetExpr::GroupingSets(elems)) => {
                    let mut out = Vec::new();
                    for el in elems {
                        let sub = self.expand_elem(el)?;
                        if out
                            .len()
                            .checked_add(sub.len())
                            .is_none_or(|len| len > MAX_GROUPING_SETS)
                        {
                            return Err(grouping_sets_limit_exceeded());
                        }
                        out.extend(sub);
                    }
                    Ok(out)
                }
            }
        }
    }

    let mut interner = Interner {
        sel,
        bindings,
        all_exprs: Vec::new(),
        all_canon: Vec::new(),
        canon_to_idx: HashMap::new(),
    };

    let mut sets: Vec<Vec<usize>> = vec![Vec::new()];
    for elem in &sel.group_by {
        let elem_sets = interner.expand_elem(elem)?;
        let Some(total) = sets.len().checked_mul(elem_sets.len()) else {
            return Err(grouping_sets_limit_exceeded());
        };
        if total > MAX_GROUPING_SETS {
            return Err(grouping_sets_limit_exceeded());
        }
        let mut next = Vec::with_capacity(total);
        for s in &sets {
            for es in &elem_sets {
                let mut combined = Vec::with_capacity(s.len() + es.len());
                combined.extend_from_slice(s);
                for &idx in es {
                    if !combined.contains(&idx) {
                        combined.push(idx);
                    }
                }
                next.push(combined);
            }
        }
        sets = next;
    }

    if sel.group_by_distinct {
        let mut seen: HashSet<Vec<usize>> = HashSet::new();
        sets.retain(|s| {
            let mut key = s.clone();
            key.sort_unstable();
            key.dedup();
            seen.insert(key)
        });
    }

    Ok(ExpandedGroupingSets {
        all_exprs: interner.all_exprs,
        all_canon: interner.all_canon,
        sets,
    })
}

/// Which columns in `bindings` are active (not rolled up to NULL) for a grouping set `set_indices`.
pub(super) fn active_columns_for_set(
    all_exprs: &[Expr],
    set_indices: &[usize],
    bindings: &Bindings,
    pk_tables: &[(String, Arc<TableSchema>)],
) -> Vec<bool> {
    let mut active = vec![false; bindings.len()];
    let mut grouped_anywhere = vec![false; bindings.len()];
    for g in all_exprs {
        if let Some(i) = column_of(g, bindings) {
            grouped_anywhere[i] = true;
            for (j, g_any) in grouped_anywhere.iter_mut().enumerate() {
                *g_any |= is_merged_into(bindings, i, j) || is_merged_into(bindings, j, i);
            }
        }
    }
    for &idx in set_indices {
        if let Some(i) = column_of(&all_exprs[idx], bindings) {
            active[i] = true;
            for (j, a) in active.iter_mut().enumerate() {
                *a |= is_merged_into(bindings, i, j) || is_merged_into(bindings, j, i);
            }
        }
    }
    for (qualifier, schema) in pk_tables {
        let of_table = |i: usize| {
            (bindings[i].0.as_deref()).is_some_and(|q| q.eq_ignore_ascii_case(qualifier))
        };
        let is_active = |c: &usize| {
            let name = &schema.columns[*c].name;
            (0..active.len())
                .any(|i| active[i] && of_table(i) && bindings[i].1.eq_ignore_ascii_case(name))
        };
        if schema.has_pk_row_key() && schema.primary_key.iter().all(is_active) {
            for (i, a) in active.iter_mut().enumerate() {
                // Non-grouped columns functionally dependent on the PK stay active, while columns
                // that appear in other grouping sets remain NULL when rolled up in this set.
                if of_table(i) && !grouped_anywhere[i] {
                    *a = true;
                }
            }
        }
    }
    active
}

/// Text that is the same for expressions that mean the same.
pub(super) fn canonical(expr: &Expr, bindings: &Bindings) -> String {
    canonical_with_sole(expr, bindings, None)
}

type SoleTable<'a> = (Option<&'a str>, &'a str);

fn canonical_with_sole(
    expr: &Expr,
    bindings: &Bindings,
    sole_table: Option<SoleTable<'_>>,
) -> String {
    let mut expr = expr.clone();
    normalize_expr(&mut expr, bindings, sole_table);
    format!("{expr:?}")
}

fn sole_table_qualifier(sel: &SelectStmt) -> Option<SoleTable<'_>> {
    if sel.from.len() != 1 || !sel.joins.is_empty() {
        return None;
    }
    match &sel.from[0] {
        TableFactor::Table {
            schema,
            name,
            alias,
            ..
        } => match alias.as_deref() {
            Some(a) => Some((None, a)),
            None => Some((schema.as_deref(), name.as_str())),
        },
        TableFactor::Subquery { alias, .. }
        | TableFactor::GenerateSeries { alias, .. }
        | TableFactor::Unnest { alias, .. } => alias.as_deref().map(|a| (None, a)),
    }
}

fn normalize_expr(expr: &mut Expr, bindings: &Bindings, sole_table: Option<SoleTable<'_>>) {
    if let Some(i) = column_of(expr, bindings) {
        *expr = Expr::Identifier(format!("\0{i}"));
        return;
    }
    // `t.*` is the same row as `t`.
    if let Expr::CompoundIdent(_) = expr
        && let Some(table) = row_of(expr)
    {
        *expr = Expr::Identifier(table.to_ascii_lowercase());
        return;
    }
    if bindings.is_empty()
        && let Some((sole_schema, sole_qual)) = sole_table
        && let Expr::CompoundIdent(parts) = expr
    {
        let stripped = match parts.as_slice() {
            [q, col] if col != "*" && q.eq_ignore_ascii_case(sole_qual) => Some(col.clone()),
            [s, q, col]
                if col != "*"
                    && q.eq_ignore_ascii_case(sole_qual)
                    && sole_schema.is_some_and(|ss| ss.eq_ignore_ascii_case(s)) =>
            {
                Some(col.clone())
            }
            _ => None,
        };
        if let Some(col) = stripped {
            *expr = Expr::Identifier(col);
        }
    }
    match expr {
        // Shown or compared, it is the same value.
        Expr::Function { name, over, .. } => {
            if name.starts_with("__kvist_regclass") || name.starts_with("__kvist_regproc") {
                let end = name
                    .trim_end_matches("_text")
                    .trim_end_matches("_oid")
                    .len();
                name.truncate(end);
            }
            name.make_ascii_lowercase();
            if let Some(spec) = over
                && let Some(wname) = &mut spec.name
            {
                wname.make_ascii_lowercase();
            }
        }
        Expr::Identifier(name) => name.make_ascii_lowercase(),
        Expr::CompoundIdent(parts) => parts.iter_mut().for_each(|p| p.make_ascii_lowercase()),
        Expr::Field { name, .. } => name.make_ascii_lowercase(),
        Expr::Cast {
            type_name,
            implicit,
            ..
        } => {
            if let Some(tn) = type_name {
                tn.make_ascii_lowercase();
            }
            *implicit = false;
        }
        Expr::Subquery(q)
        | Expr::Exists { subquery: q, .. }
        | Expr::InSubquery { subquery: q, .. } => {
            normalize_query(q, bindings, sole_table);
        }
        _ => {}
    }
    for_each_child_mut(expr, &mut |e| normalize_expr(e, bindings, sole_table));
    // Fold `NOT (EXISTS (...))` and `NOT (x IN (SELECT ...))` so they match
    // `NOT EXISTS (...)` and `x NOT IN (SELECT ...)`.
    if let Expr::Unary {
        op: UnaryOp::Not,
        expr: inner,
    } = expr
    {
        match inner.as_mut() {
            Expr::Exists { negated, .. } | Expr::InSubquery { negated, .. } => {
                *negated = !*negated;
                let replacement = std::mem::replace(inner.as_mut(), Expr::Default);
                *expr = replacement;
            }
            _ => {}
        }
    }
}

fn normalize_ctes(ctes: &mut [Cte]) {
    for cte in ctes {
        cte.name.make_ascii_lowercase();
        cte.columns
            .iter_mut()
            .for_each(|c| c.make_ascii_lowercase());
        match &mut cte.body {
            CteBody::Query(q) => normalize_query(q, &[], None),
            CteBody::Insert(ins) => normalize_insert(ins),
            CteBody::Update(upd) => normalize_update(upd),
            CteBody::Delete(del) => normalize_delete(del),
        }
    }
}

fn normalize_select_item(
    item: &mut SelectItem,
    bindings: &Bindings,
    sole_table: Option<SoleTable<'_>>,
) {
    match item {
        SelectItem::Wildcard => {}
        SelectItem::QualifiedWildcard(q) => q.make_ascii_lowercase(),
        SelectItem::Expr { expr, alias } => {
            normalize_expr(expr, bindings, sole_table);
            if let Some(a) = alias {
                a.make_ascii_lowercase();
            }
        }
    }
}

fn normalize_table_factor(tf: &mut TableFactor) {
    match tf {
        TableFactor::Table {
            schema,
            name,
            alias,
            ..
        } => {
            if let Some(s) = schema {
                s.make_ascii_lowercase();
            }
            name.make_ascii_lowercase();
            if let Some(a) = alias {
                a.make_ascii_lowercase();
            }
        }
        TableFactor::Subquery {
            query,
            alias,
            col_aliases,
            ..
        } => {
            normalize_query(query, &[], None);
            if let Some(a) = alias {
                a.make_ascii_lowercase();
            }
            col_aliases
                .iter_mut()
                .for_each(|c| c.make_ascii_lowercase());
        }
        TableFactor::GenerateSeries {
            start,
            stop,
            step,
            alias,
            column,
            ..
        } => {
            normalize_expr(start, &[], None);
            normalize_expr(stop, &[], None);
            if let Some(s) = step {
                normalize_expr(s, &[], None);
            }
            if let Some(a) = alias {
                a.make_ascii_lowercase();
            }
            if let Some(c) = column {
                c.make_ascii_lowercase();
            }
        }
        TableFactor::Unnest {
            exprs,
            alias,
            col_aliases,
            col_defs,
            ..
        } => {
            for e in exprs {
                normalize_expr(e, &[], None);
            }
            if let Some(a) = alias {
                a.make_ascii_lowercase();
            }
            col_aliases
                .iter_mut()
                .for_each(|c| c.make_ascii_lowercase());
            for f in col_defs {
                f.name.make_ascii_lowercase();
            }
        }
    }
}

fn normalize_joins(joins: &mut [Join]) {
    for j in joins {
        normalize_table_factor(&mut j.right);
        if let Some(on) = &mut j.on {
            normalize_expr(on, &[], None);
        }
        j.using.iter_mut().for_each(|u| u.make_ascii_lowercase());
    }
}

fn normalize_set_expr(
    body: &mut SetExpr,
    outer_bindings: &Bindings,
    outer_sole: Option<SoleTable<'_>>,
) {
    match body {
        SetExpr::Select(sel) => {
            // Only forward outer column bindings / sole table when the subquery introduces no
            // FROM sources of its own (e.g. `(SELECT title)` vs `(SELECT events.title)`).
            let (inner_bindings, inner_sole) = if sel.from.is_empty() && sel.joins.is_empty() {
                (outer_bindings, outer_sole)
            } else {
                (&[][..], None)
            };
            for e in &mut sel.distinct_on {
                normalize_expr(e, inner_bindings, inner_sole);
            }
            for item in &mut sel.projection {
                normalize_select_item(item, inner_bindings, inner_sole);
            }
            for tf in &mut sel.from {
                normalize_table_factor(tf);
            }
            normalize_joins(&mut sel.joins);
            if let Some(w) = &mut sel.where_clause {
                normalize_expr(w, inner_bindings, inner_sole);
            }
            sel.for_each_group_expr_mut(&mut |e| normalize_expr(e, inner_bindings, inner_sole));
            if let Some(h) = &mut sel.having {
                normalize_expr(h, inner_bindings, inner_sole);
            }
        }
        SetExpr::Query(q) => normalize_query(q, outer_bindings, outer_sole),
        SetExpr::Union { left, right, .. }
        | SetExpr::Intersect { left, right, .. }
        | SetExpr::Except { left, right, .. } => {
            normalize_set_expr(left, &[], None);
            normalize_set_expr(right, &[], None);
        }
        SetExpr::Values(rows) => {
            for row in rows {
                for e in row {
                    normalize_expr(e, &[], None);
                }
            }
        }
    }
}

fn normalize_query(q: &mut Query, outer_bindings: &Bindings, outer_sole: Option<SoleTable<'_>>) {
    q.id = QueryId::ZERO;
    normalize_ctes(&mut q.with);
    let (body_bindings, body_sole) = if q.with.is_empty() {
        (outer_bindings, outer_sole)
    } else {
        (&[][..], None)
    };
    normalize_set_expr(&mut q.body, body_bindings, body_sole);
    for ob in &mut q.order_by {
        normalize_expr(&mut ob.expr, &[], None);
    }
    if let Some(lim) = &mut q.limit {
        normalize_expr(lim, &[], None);
    }
    if let Some(off) = &mut q.offset {
        normalize_expr(off, &[], None);
    }
    if let Some(locking) = &mut q.locking {
        locking
            .of_tables
            .iter_mut()
            .for_each(|t| t.make_ascii_lowercase());
    }
}

fn normalize_insert(ins: &mut InsertStmt) {
    normalize_ctes(&mut ins.with);
    if let Some(s) = &mut ins.schema {
        s.make_ascii_lowercase();
    }
    ins.table.make_ascii_lowercase();
    if let Some(a) = &mut ins.alias {
        a.make_ascii_lowercase();
    }
    if let Some(cols) = &mut ins.columns {
        cols.iter_mut().for_each(|c| c.make_ascii_lowercase());
    }
    match &mut ins.source {
        InsertSource::Values(rows) => {
            for row in rows {
                for e in row {
                    normalize_expr(e, &[], None);
                }
            }
        }
        InsertSource::Query(q) => normalize_query(q, &[], None),
        InsertSource::DefaultValues => {}
    }
    if let Some(oc) = &mut ins.on_conflict {
        if let Some(c) = &mut oc.constraint_name {
            c.make_ascii_lowercase();
        }
        oc.target_columns
            .iter_mut()
            .for_each(|c| c.make_ascii_lowercase());
        if let Some(w) = &mut oc.target_where {
            normalize_expr(w, &[], None);
        }
        if let OnConflictAction::DoUpdate {
            assignments,
            where_clause,
        } = &mut oc.action
        {
            for (col, e) in assignments {
                col.make_ascii_lowercase();
                normalize_expr(e, &[], None);
            }
            if let Some(w) = where_clause {
                normalize_expr(w, &[], None);
            }
        }
    }
    for item in &mut ins.returning {
        normalize_select_item(item, &[], None);
    }
}

fn normalize_update(upd: &mut UpdateStmt) {
    normalize_ctes(&mut upd.with);
    if let Some(s) = &mut upd.schema {
        s.make_ascii_lowercase();
    }
    upd.table.make_ascii_lowercase();
    if let Some(a) = &mut upd.alias {
        a.make_ascii_lowercase();
    }
    for (col, e) in &mut upd.assignments {
        col.make_ascii_lowercase();
        normalize_expr(e, &[], None);
    }
    for tf in &mut upd.from {
        normalize_table_factor(tf);
    }
    normalize_joins(&mut upd.from_joins);
    if let Some(w) = &mut upd.where_clause {
        normalize_expr(w, &[], None);
    }
    for item in &mut upd.returning {
        normalize_select_item(item, &[], None);
    }
}

fn normalize_delete(del: &mut DeleteStmt) {
    normalize_ctes(&mut del.with);
    if let Some(s) = &mut del.schema {
        s.make_ascii_lowercase();
    }
    del.table.make_ascii_lowercase();
    if let Some(a) = &mut del.alias {
        a.make_ascii_lowercase();
    }
    for tf in &mut del.using {
        normalize_table_factor(tf);
    }
    normalize_joins(&mut del.using_joins);
    if let Some(w) = &mut del.where_clause {
        normalize_expr(w, &[], None);
    }
    for item in &mut del.returning {
        normalize_select_item(item, &[], None);
    }
}

fn ungrouped(column: &str) -> SqlError {
    pg_error(
        "42803",
        format!(
            "column \"{column}\" must appear in the GROUP BY clause or be used in an aggregate function"
        ),
    )
}

/// What a query with `GROUP BY` or aggregates may use outside of aggregates.
pub(super) struct Grouping<'a> {
    bindings: &'a Bindings,
    groups: Vec<String>,
    /// Columns with one value per group (union across all grouping sets).
    fixed: Vec<bool>,
    /// Columns present in EVERY grouping set (intersection across all sets), used for
    /// primary-key functional dependency matching PostgreSQL 18 (`gset_common`).
    common_fixed: Vec<bool>,
}

impl<'a> Grouping<'a> {
    /// `group_by` as returned by `resolve_group_by` (single grouping set).
    pub(super) fn new(group_by: &[Expr], bindings: &'a Bindings) -> Self {
        Self::new_with_common(group_by, group_by, bindings)
    }

    /// `all_group_by`: union of grouping expressions across all grouping sets.
    /// `common_group_by`: expressions present in every grouping set (for PK functional dependency).
    pub(super) fn new_with_common(
        all_group_by: &[Expr],
        common_group_by: &[Expr],
        bindings: &'a Bindings,
    ) -> Self {
        let mark_cols = |exprs: &[Expr]| {
            let mut cols = vec![false; bindings.len()];
            for g in exprs {
                if let Some(i) = column_of(g, bindings) {
                    cols[i] = true;
                    // For an inner join, all columns merged into this one are the same. Otherwise
                    // this is more than PostgreSQL allows.
                    for (j, f) in cols.iter_mut().enumerate() {
                        *f |= is_merged_into(bindings, i, j) || is_merged_into(bindings, j, i);
                    }
                }
            }
            cols
        };
        Self {
            bindings,
            groups: all_group_by
                .iter()
                .map(|g| canonical(g, bindings))
                .collect(),
            fixed: mark_cols(all_group_by),
            common_fixed: mark_cols(common_group_by),
        }
    }

    /// If the whole primary key of the table is in every grouping set, so are its other columns.
    pub(super) fn add_table(&mut self, qualifier: &str, schema: &TableSchema) {
        let of_table = |i: usize| {
            (self.bindings[i].0.as_deref()).is_some_and(|q| q.eq_ignore_ascii_case(qualifier))
        };
        let is_common = |c: &usize| {
            let name = &schema.columns[*c].name;
            (0..self.common_fixed.len()).any(|i| {
                self.common_fixed[i] && of_table(i) && self.bindings[i].1.eq_ignore_ascii_case(name)
            })
        };
        if schema.has_pk_row_key() && schema.primary_key.iter().all(is_common) {
            let columns: Vec<usize> = (0..self.fixed.len()).filter(|&i| of_table(i)).collect();
            columns.into_iter().for_each(|i| self.fixed[i] = true);
        }
    }

    pub(super) fn check(&self, expr: &Expr) -> SqlResult<()> {
        if let Expr::Grouping(args) = expr {
            for arg in args {
                if !self.groups.contains(&canonical(arg, self.bindings)) {
                    return Err(pg_error(
                        "42803",
                        "arguments to GROUPING must be grouping expressions of the associated query level"
                            .into(),
                    ));
                }
            }
            return Ok(());
        }
        if is_aggregate_call(expr) {
            if contains_grouping(expr) {
                return Err(pg_error(
                    "42803",
                    "aggregate function calls cannot contain grouping function calls".into(),
                ));
            }
            return match fraction_argument(expr) {
                Some(fraction) => self.check(fraction).map_err(|e| {
                    e.with_detail(
                        "Direct arguments of an ordered-set aggregate must use only grouped \
                         columns.",
                    )
                }),
                None => Ok(()),
            };
        }
        if let Some(i) = column_of(expr, self.bindings) {
            return self.check_column(i);
        }
        if self.groups.contains(&canonical(expr, self.bindings)) {
            return Ok(());
        }
        if let Some(table) = row_of(expr) {
            let mut columns = whole_row(self.bindings, table);
            return match columns.any(|i| !self.fixed[i]) {
                true => Err(ungrouped(&format!("{table}.*"))),
                false => Ok(()),
            };
        }
        let mut res = Ok(());
        for_each_child(expr, &mut |e| {
            if res.is_ok() {
                res = self.check(e);
            }
        });
        res
    }

    fn check_column(&self, i: usize) -> SqlResult<()> {
        if self.fixed[i] {
            return Ok(());
        }
        let (qualifier, name) = &self.bindings[i];
        let table = match qualifier {
            Some(q) if !q.starts_with(MERGED) => format!("{q}."),
            _ => String::new(),
        };
        Err(ungrouped(&format!("{table}{name}")))
    }

    /// Whether `projection`, which passed `check_output`, may use more columns of a row than those
    /// in the groups. A subquery may refer to any of them, and so does the name of a table.
    pub(super) fn may_use_whole_row(&self, projection: &[SelectItem]) -> bool {
        projection.iter().any(|item| match item {
            SelectItem::Expr { expr, .. } => self.expr_may_use_whole_row(expr),
            SelectItem::Wildcard | SelectItem::QualifiedWildcard(_) => true,
        })
    }

    pub(super) fn expr_may_use_whole_row(&self, expr: &Expr) -> bool {
        if is_aggregate_call(expr)
            || column_of(expr, self.bindings).is_some()
            || (!has_real_subquery(expr) && self.groups.contains(&canonical(expr, self.bindings)))
        {
            return false;
        }
        let mut found = matches!(
            expr,
            Expr::Identifier(_)
                | Expr::CompoundIdent(_)
                | Expr::Wildcard
                | Expr::Subquery(_)
                | Expr::Exists { .. }
                | Expr::InSubquery { .. }
        );
        for_each_child(expr, &mut |e| {
            found = found || self.expr_may_use_whole_row(e)
        });
        found
    }

    /// `ORDER BY` only has columns of `projection`, see `OutputPlan`.
    pub(super) fn check_output(&self, projection: &[SelectItem]) -> SqlResult<()> {
        for item in projection {
            match item {
                SelectItem::Expr { expr, .. } => self.check(expr)?,
                SelectItem::Wildcard => {
                    for i in star_columns(self.bindings) {
                        self.check_column(i)?;
                    }
                }
                SelectItem::QualifiedWildcard(q) => {
                    for (i, (table, _)) in self.bindings.iter().enumerate() {
                        let named = table.as_deref().is_some_and(|t| t.eq_ignore_ascii_case(q));
                        if named && !crate::ctid::hidden(self.bindings, i) {
                            self.check_column(i)?;
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

// ---- ORDER BY and DISTINCT ON ----

/// Where the value of a sort key comes from.
#[derive(Clone, PartialEq)]
pub(super) enum SortKey {
    /// Output column, counted from 0.
    Column(usize),
    /// Computed along with the output, and removed again.
    Hidden(usize),
    /// Any other expression over the output columns and those of the tables.
    Expr,
}

/// How to sort the rows of a `SELECT` and drop duplicates.
#[derive(Default)]
pub(super) struct OutputPlan {
    pub(super) sort: Vec<SortKey>,
    pub(super) distinct_on: Vec<SortKey>,
    pub(super) hidden: Vec<Expr>,
}

impl OutputPlan {
    pub(super) fn new(body: &SetExpr, order_by: &[OrderByExpr]) -> SqlResult<Self> {
        let mut plan = Self::default();
        let sel = match body {
            SetExpr::Select(sel) => Some(&**sel),
            _ => None,
        };
        let projection = sel.map_or(&[][..], |s| &s.projection);
        let distinct_on = sel.map_or(&[][..], |s| &s.distinct_on);
        let distinct = sel.is_some_and(|s| s.distinct);
        let sole_table = sel.and_then(sole_table_qualifier);
        for e in distinct_on {
            let key = match output_column(e, projection, sole_table, "SELECT DISTINCT ON")? {
                Some(i) => SortKey::Column(i),
                None => plan.hide(resolve_star_alias(e, projection), sole_table),
            };
            plan.distinct_on.push(key);
        }
        for ob in order_by {
            let e = &ob.expr;
            let key = match output_column(e, projection, sole_table, "ORDER BY")? {
                Some(i) => SortKey::Column(i),
                None if distinct
                    && distinct_on.is_empty()
                    && projection.iter().all(|i| item_name(i).is_some()) =>
                {
                    return Err(pg_error(
                        "42P10",
                        "for SELECT DISTINCT, ORDER BY expressions must appear in select list"
                            .into(),
                    ));
                }
                None if distinct && distinct_on.is_empty() => SortKey::Expr,
                None if sel.is_some() => plan.hide(resolve_star_alias(e, projection), sole_table),
                None => SortKey::Expr,
            };
            plan.sort.push(key);
        }
        if !plan.distinct_on.is_empty()
            && !distinct_on_matches_order_by(&plan, projection, sole_table)
        {
            return Err(pg_error(
                "42P10",
                "SELECT DISTINCT ON expressions must match initial ORDER BY expressions".into(),
            ));
        }
        Ok(plan)
    }

    fn hide(&mut self, expr: &Expr, sole_table: Option<SoleTable<'_>>) -> SortKey {
        let text = canonical_with_sole(expr, &[], sole_table);
        let known = self
            .hidden
            .iter()
            .position(|h| canonical_with_sole(h, &[], sole_table) == text);
        SortKey::Hidden(known.unwrap_or_else(|| {
            self.hidden.push(expr.clone());
            self.hidden.len() - 1
        }))
    }

    /// The statement that also computes the hidden columns, if there is anything to change.
    pub(super) fn rewrite(&self, body: &SetExpr) -> Option<SetExpr> {
        let SetExpr::Select(sel) = body else {
            return None;
        };
        if self.hidden.is_empty() && self.distinct_on.is_empty() {
            return None;
        }
        let mut sel = sel.clone();
        if !self.distinct_on.is_empty() {
            sel.distinct = false;
            sel.distinct_on.clear();
        }
        (sel.projection).extend(self.hidden.iter().map(|e| SelectItem::Expr {
            expr: e.clone(),
            alias: Some(String::new()),
        }));
        Some(SetExpr::Select(sel))
    }

    /// `ORDER BY` in terms of the tables' columns, for a scan that can return its rows in order.
    /// `None` if that is not known.
    pub(super) fn scan_order(
        &self,
        body: &SetExpr,
        order_by: &[OrderByExpr],
    ) -> Option<Vec<OrderByExpr>> {
        let SetExpr::Select(sel) = body else {
            return order_by.is_empty().then(Vec::new);
        };
        let expr = |key: &SortKey| match key {
            SortKey::Column(i) => {
                let known = (sel.projection.iter()).map_while(|item| match item {
                    SelectItem::Expr { expr, .. } if !item.is_star() => Some(expr),
                    _ => None,
                });
                known.into_iter().nth(*i)
            }
            SortKey::Hidden(i) => self.hidden.get(*i),
            SortKey::Expr => None,
        };
        (self.sort.iter().zip(order_by))
            .map(|(key, ob)| {
                Some(OrderByExpr {
                    expr: expr(key)?.clone(),
                    ..ob.clone()
                })
            })
            .collect()
    }

    /// Fails if an output position is too high for `width` columns.
    pub(super) fn check_width(&self, width: usize) -> SqlResult<()> {
        let keys = (self.sort.iter().map(|k| (k, "ORDER BY")))
            .chain(self.distinct_on.iter().map(|k| (k, "SELECT DISTINCT ON")));
        for (key, clause) in keys {
            if let SortKey::Column(i) = key
                && *i >= width
            {
                return Err(bad_position(clause, *i as i64 + 1));
            }
        }
        Ok(())
    }
}

pub(super) fn bad_position(clause: &str, n: i64) -> SqlError {
    let message = format!("{clause} position {n} is not in select list");
    pg_error("42P10", message)
}

/// Expand a bare output alias that appears behind a `*` in the projection list.
fn resolve_star_alias<'a>(e: &'a Expr, projection: &'a [SelectItem]) -> &'a Expr {
    match e {
        Expr::Identifier(name) => projection
            .iter()
            .find_map(|i| match i {
                SelectItem::Expr {
                    expr,
                    alias: Some(alias),
                } if alias.eq_ignore_ascii_case(name) => Some(expr),
                _ => None,
            })
            .unwrap_or(e),
        _ => e,
    }
}

/// Identity of a `SortKey` when matching `DISTINCT ON` against initial `ORDER BY` expressions.
/// Comparing canonical expressions allows two projection items with the same underlying expression
/// (e.g. `expr AS a, expr AS b`) or different aliases/ordinals to match as PostgreSQL does.
#[derive(PartialEq, Eq)]
enum DistinctKeyId {
    Canon(String),
    Column(usize),
    Expr,
}

fn distinct_key_id(
    key: &SortKey,
    plan: &OutputPlan,
    projection: &[SelectItem],
    sole_table: Option<SoleTable<'_>>,
) -> DistinctKeyId {
    match key {
        SortKey::Column(i) => {
            let expr = projection
                .iter()
                .map_while(|item| match item {
                    SelectItem::Expr { expr, .. } if !item.is_star() => Some(expr),
                    _ => None,
                })
                .nth(*i);
            match expr {
                Some(e) => DistinctKeyId::Canon(canonical_with_sole(e, &[], sole_table)),
                None => DistinctKeyId::Column(*i),
            }
        }
        SortKey::Hidden(h) => {
            DistinctKeyId::Canon(canonical_with_sole(&plan.hidden[*h], &[], sole_table))
        }
        SortKey::Expr => DistinctKeyId::Expr,
    }
}

/// PostgreSQL's rule: the deduplicated leading `ORDER BY` expressions must be a subset of the
/// deduplicated `DISTINCT ON` set, and no non-`DISTINCT ON` expression may appear in `ORDER BY`
/// before every unique `DISTINCT ON` expression has been seen.
fn distinct_on_matches_order_by(
    plan: &OutputPlan,
    projection: &[SelectItem],
    sole_table: Option<SoleTable<'_>>,
) -> bool {
    let mut distinct_unique: Vec<DistinctKeyId> = Vec::with_capacity(plan.distinct_on.len());
    for k in &plan.distinct_on {
        let id = distinct_key_id(k, plan, projection, sole_table);
        if !distinct_unique.contains(&id) {
            distinct_unique.push(id);
        }
    }
    let mut matched: Vec<DistinctKeyId> = Vec::with_capacity(distinct_unique.len());
    for k in &plan.sort {
        let id = distinct_key_id(k, plan, projection, sole_table);
        if distinct_unique.contains(&id) {
            if !matched.contains(&id) {
                matched.push(id);
            }
        } else {
            return matched.len() == distinct_unique.len();
        }
    }
    true
}

/// The output column that a sort key refers to by position, by name, or by being the same
/// expression.
fn output_column(
    expr: &Expr,
    projection: &[SelectItem],
    sole_table: Option<SoleTable<'_>>,
    clause: &str,
) -> SqlResult<Option<usize>> {
    if let Expr::Literal(Value::Int64(n)) = expr {
        let i = usize::try_from(*n).ok().and_then(|n| n.checked_sub(1));
        return i.map(Some).ok_or_else(|| bad_position(clause, *n));
    }
    // Behind a `*`, the positions are not known.
    let items = || {
        let known = projection.iter().map_while(|i| match i {
            SelectItem::Expr { expr, .. } if !i.is_star() => Some(expr),
            _ => None,
        });
        known.enumerate()
    };
    if let Expr::Identifier(name) = expr {
        let is_named =
            |i: usize| item_name(&projection[i]).is_some_and(|n| n.eq_ignore_ascii_case(name));
        if let Some((i, _)) = items().find(|(i, _)| is_named(*i)) {
            return Ok(Some(i));
        }
    }
    let last_part = |e: &Expr| match e {
        Expr::Identifier(name) => Some((name.to_ascii_lowercase(), true)),
        Expr::CompoundIdent(parts) => Some((parts.last()?.to_ascii_lowercase(), false)),
        _ => None,
    };
    let expr_canon = canonical_with_sole(expr, &[], sole_table);
    let same = |e: &Expr| match (last_part(e), last_part(expr)) {
        // `id` and `t.id`: anything else would be ambiguous.
        (Some((a, a_bare)), Some((b, b_bare))) if a_bare != b_bare => a == b,
        _ => canonical_with_sole(e, &[], sole_table) == expr_canon,
    };
    Ok(items().find(|(_, e)| same(e)).map(|(i, _)| i))
}

/// How many rows of its only table are enough for `sel`, if its output may end after `limit` rows.
pub(super) fn scan_limit(sel: &SelectStmt, limit: Option<usize>) -> Option<usize> {
    rows_limit(sel, limit).filter(|_| sel.joins.is_empty())
}

/// How many rows that meet `WHERE` are enough for `sel`.
pub(super) fn rows_limit(sel: &SelectStmt, limit: Option<usize>) -> Option<usize> {
    // These need every matching row, or give none for some rows.
    let needs_all = |e: &Expr| {
        contains_aggregate(e) || contains_grouping(e) || contains_window(e) || contains_srf(e)
    };
    limit.filter(|_| {
        sel.group_by.is_empty()
            && sel.having.is_none()
            && !sel.distinct
            && !(sel.projection.iter())
                .any(|i| matches!(i, SelectItem::Expr { expr, .. } if needs_all(expr)))
    })
}

/// Where the joins of a `SELECT` may stop, if its output may end after some rows in any order.
#[derive(Clone, Copy, Default)]
pub(super) struct JoinLimit(Option<usize>);

impl JoinLimit {
    #[inline(never)]
    pub(super) fn new(sel: &SelectStmt, order_by: &[OrderByExpr], limit: Option<usize>) -> Self {
        Self(rows_limit(sel, limit).filter(|_| order_by.is_empty() && !sel.joins.is_empty()))
    }

    pub(super) fn is_none(self) -> bool {
        self.0.is_none()
    }

    /// How many rows are enough for the join before those in `later`. `used` tells which
    /// conditions of `WHERE` were applied: the others can still drop rows.
    pub(super) fn before(self, later: &[Join], used: &[bool]) -> Option<usize> {
        // These give one row or more for each one on the left, and keep their order.
        let keeps_rows = |j: &Join| j.join_type == JoinType::Left;
        (self.0).filter(|_| !used.contains(&false) && later.iter().all(keeps_rows))
    }
}

/// For `EXPLAIN`: the order and the limit that the scan of a `SELECT` gets to know, or its join.
pub(crate) fn explain_hints(
    body: &SetExpr,
    order_by: &[OrderByExpr],
    limit: Option<usize>,
) -> (Vec<OrderByExpr>, Option<usize>) {
    let Ok(plan) = OutputPlan::new(body, order_by) else {
        return (Vec::new(), None);
    };
    let rewritten = plan.rewrite(body);
    match (
        rewritten.as_ref().unwrap_or(body),
        plan.scan_order(body, order_by),
    ) {
        (SetExpr::Select(sel), Some(order)) if plan.distinct_on.is_empty() => {
            (order, rows_limit(sel, limit))
        }
        _ => (Vec::new(), None),
    }
}
