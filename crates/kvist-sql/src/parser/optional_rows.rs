//! Whole rows from the optional side of an outer join.
//!
//! Without a match, all columns of such a table are NULL, but `c` in `a LEFT JOIN c` is NULL rather
//! than a row of NULLs. That matters for `count(c)`, `to_jsonb(c)` and the like, so a whole row
//! turns into `CASE WHEN c IS NULL THEN NULL ELSE c END`. It is the same if `c` is a column.

use super::*;
use crate::executor::for_each_child_mut;

/// Do that for the whole rows in a query. It may have been done already.
pub(super) fn mark(query: &mut Query) {
    if let SetExpr::Select(select) = &query.body {
        let names = optional_tables_of(select);
        // `ORDER BY c` means the result with this name, if there is one.
        let is_result = |expr: &Expr| {
            let Expr::Identifier(name) = expr else {
                return false;
            };
            select.projection.iter().any(|item| {
                matches!(item, SelectItem::Expr { alias: Some(alias), .. }
                    if alias.eq_ignore_ascii_case(name))
            })
        };
        for item in &mut query.order_by {
            if !names.is_empty() && !is_result(&item.expr) {
                in_expr(&mut item.expr, &names);
            }
        }
    }
    mark_body(&mut query.body);
}

/// Do that for an `UPDATE` or `DELETE` with more tables, where `exprs` are all expressions outside of
/// `FROM`.
pub(super) fn mark_write<'e>(
    from: &mut [TableFactor],
    joins: &mut [Join],
    exprs: impl Iterator<Item = &'e mut Expr>,
) {
    let mut names = Vec::new();
    optional_tables(from, joins, false, &mut names);
    if !names.is_empty() {
        exprs.for_each(|e| in_expr(e, &names));
        in_from(from, joins, &names);
    }
}

/// The expressions in a select list or `RETURNING`.
pub(super) fn exprs_of(items: &mut [SelectItem]) -> impl Iterator<Item = &mut Expr> {
    items.iter_mut().filter_map(|item| match item {
        SelectItem::Expr { expr, .. } => Some(expr),
        _ => None,
    })
}

/// The row or column that `expr` stands for, if it was marked.
pub(crate) fn marked(expr: &Expr) -> Option<&Expr> {
    match expr {
        Expr::Case {
            operand: None,
            when_then,
            else_expr: Some(row),
        } if is_marked(when_then, row) => Some(row),
        _ => None,
    }
}

fn mark_body(body: &mut SetExpr) {
    match body {
        SetExpr::Select(select) => {
            let names = optional_tables_of(select);
            if !names.is_empty() {
                in_select(select, &names);
            }
        }
        SetExpr::Union { left, right, .. }
        | SetExpr::Intersect { left, right, .. }
        | SetExpr::Except { left, right, .. } => {
            mark_body(left);
            mark_body(right);
        }
        // These were parsed as queries.
        SetExpr::Query(_) | SetExpr::Values(_) => {}
    }
}

fn optional_tables_of(select: &SelectStmt) -> Vec<String> {
    let mut names = Vec::new();
    optional_tables(&select.from, &select.joins, false, &mut names);
    names
}

/// The names of tables that may have no row, or of all tables if `is_optional`.
fn optional_tables(
    from: &[TableFactor],
    joins: &[Join],
    is_optional: bool,
    names: &mut Vec<String>,
) {
    // Whether a later join makes the tables before it optional.
    let before = |i: usize| {
        let mut later = joins[i..].iter();
        is_optional || later.any(|j| matches!(j.join_type, JoinType::Right | JoinType::Full))
    };
    for table in from {
        optional_names(table, before(0), names);
    }
    for (i, join) in joins.iter().enumerate() {
        let is_optional = matches!(join.join_type, JoinType::Left | JoinType::Full);
        optional_names(&join.right, is_optional || before(i + 1), names);
    }
}

fn optional_names(table: &TableFactor, is_optional: bool, names: &mut Vec<String>) {
    if let Some((from, joins)) = table.as_joins() {
        optional_tables(from, joins, is_optional, names);
    } else if is_optional {
        names.extend(name_of(table).cloned());
    }
}

fn name_of(table: &TableFactor) -> Option<&String> {
    match table {
        TableFactor::Table { name, alias, .. } => Some(alias.as_ref().unwrap_or(name)),
        TableFactor::Subquery { alias, .. }
        | TableFactor::GenerateSeries { alias, .. }
        | TableFactor::Unnest { alias, .. } => alias.as_ref(),
    }
}

fn in_select(select: &mut SelectStmt, names: &[String]) {
    exprs_of(&mut select.projection).for_each(|e| in_expr(e, names));
    let others = (select.distinct_on.iter_mut())
        .chain(&mut select.where_clause)
        .chain(&mut select.having);
    others.for_each(|e| in_expr(e, names));
    select.for_each_group_expr_mut(&mut |e| in_expr(e, names));
    in_from(&mut select.from, &mut select.joins, names);
}

fn in_from(from: &mut [TableFactor], joins: &mut [Join], names: &[String]) {
    from.iter_mut().for_each(|table| in_table(table, names));
    for join in joins {
        in_table(&mut join.right, names);
        join.on.iter_mut().for_each(|e| in_expr(e, names));
    }
}

fn in_table(table: &mut TableFactor, names: &[String]) {
    match table {
        TableFactor::Table { .. } => {}
        // Without `LATERAL` it can only see tables further out, which may have the same names.
        TableFactor::Subquery { query, lateral, .. } => {
            if *lateral {
                in_query(query, names);
            }
        }
        TableFactor::GenerateSeries {
            start, stop, step, ..
        } => {
            [start, stop].into_iter().for_each(|e| in_expr(e, names));
            step.iter_mut().for_each(|e| in_expr(e, names));
        }
        TableFactor::Unnest { exprs, .. } => exprs.iter_mut().for_each(|e| in_expr(e, names)),
    }
}

fn in_query(query: &mut Query, names: &[String]) {
    for cte in &mut query.with {
        if let CteBody::Query(query) = &mut cte.body {
            in_query(query, names);
        }
    }
    in_body(&mut query.body, names);
    for item in &mut query.order_by {
        // A name alone is that of a result.
        if !matches!(item.expr, Expr::Identifier(_)) {
            in_expr(&mut item.expr, names);
        }
    }
    let limits = query.limit.iter_mut().chain(&mut query.offset);
    limits.for_each(|e| in_expr(e, names));
}

fn in_body(body: &mut SetExpr, names: &[String]) {
    match body {
        SetExpr::Select(select) => {
            let mut own = Vec::new();
            optional_tables(&select.from, &select.joins, true, &mut own);
            let is_hidden = |name: &String| own.iter().any(|o| o.eq_ignore_ascii_case(name));
            let names: Vec<String> = names.iter().filter(|n| !is_hidden(n)).cloned().collect();
            if !names.is_empty() {
                in_select(select, &names);
            }
        }
        SetExpr::Query(query) => in_query(query, names),
        SetExpr::Union { left, right, .. }
        | SetExpr::Intersect { left, right, .. }
        | SetExpr::Except { left, right, .. } => {
            in_body(left, names);
            in_body(right, names);
        }
        SetExpr::Values(rows) => {
            let exprs = rows.iter_mut().flatten();
            exprs.for_each(|e| in_expr(e, names));
        }
    }
}

/// The table whose rows `c` or `c.*` stands for. The first may also be a column.
pub(crate) fn row_of(expr: &Expr) -> Option<&String> {
    match expr {
        Expr::Identifier(name) => Some(name),
        Expr::CompoundIdent(parts) => match &parts[..] {
            [table, star] if star == "*" => Some(table),
            _ => None,
        },
        _ => None,
    }
}

fn in_expr(expr: &mut Expr, names: &[String]) {
    if let Some(name) = row_of(expr) {
        if names.iter().any(|n| n.eq_ignore_ascii_case(name)) {
            let row = std::mem::replace(expr, Expr::Default);
            let is_null = Expr::IsNull {
                expr: Box::new(row.clone()),
                negated: false,
            };
            *expr = Expr::Case {
                operand: None,
                when_then: vec![(is_null, Expr::Literal(Value::Null))],
                else_expr: Some(Box::new(row)),
            };
        }
        return;
    }
    if marked(expr).is_some() {
        return;
    }
    match expr {
        // For these, a row of NULLs is the same as NULL.
        Expr::IsNull { expr, .. } | Expr::Field { expr, .. } if row_of(expr).is_some() => {}
        // `ROW(c.*)` has all columns of `c`.
        Expr::Function { name, args, .. } if name == ROW => {
            let is_star = |e: &Expr| matches!(e, Expr::CompoundIdent(_));
            let args = args.iter_mut().filter(|e| !is_star(e));
            args.for_each(|e| in_expr(e, names));
        }
        _ => {
            match expr {
                Expr::Subquery(query)
                | Expr::Exists {
                    subquery: query, ..
                }
                | Expr::InSubquery {
                    subquery: query, ..
                } => in_query(query, names),
                _ => {}
            }
            for_each_child_mut(expr, &mut |e| in_expr(e, names));
        }
    }
}

fn is_marked(when_then: &[(Expr, Expr)], row: &Expr) -> bool {
    let [
        (
            Expr::IsNull {
                expr,
                negated: false,
            },
            Expr::Literal(Value::Null),
        ),
    ] = when_then
    else {
        return false;
    };
    let row = row_of(row);
    row.is_some() && row == row_of(expr)
}
