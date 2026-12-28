//! Whole rows from the optional side of an outer join.
//!
//! Without a match, all columns of such a table are NULL, but `c` in `a LEFT JOIN c` is NULL rather
//! than a row of NULLs. That matters for `count(c)`, `to_jsonb(c)` and the like, so a whole row
//! turns into `CASE WHEN c IS NULL THEN NULL ELSE c END`. It is the same if `c` is a column.

use super::*;
use crate::executor::for_each_child_mut;

/// Do that for the whole rows in a query. It may have been done already.
pub(super) fn mark(query: &mut Query) {
    let ctes: Vec<String> = query.with.iter().map(|c| c.name.clone()).collect();
    if let SetExpr::Select(select) = &query.body {
        let tables = tables_of(select, &ctes);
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
            if has_optional(&tables) && !is_result(&item.expr) {
                in_expr(&mut item.expr, &tables, &ctes);
            }
        }
    }
    mark_body(&mut query.body, &ctes);
}

/// Do that for an `UPDATE` or `DELETE` with more tables, where `exprs` are all expressions outside of
/// `FROM`.
pub(super) fn mark_write<'e>(
    from: &mut [TableFactor],
    joins: &mut [Join],
    exprs: impl Iterator<Item = &'e mut Expr>,
) {
    let mut tables = Vec::new();
    add_tables(from, joins, false, &[], &mut tables);
    if has_optional(&tables) {
        exprs.for_each(|e| in_expr(e, &tables, &[]));
        in_from(from, joins, &tables, &[]);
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

fn mark_body(body: &mut SetExpr, ctes: &[String]) {
    match body {
        SetExpr::Select(select) => {
            let tables = tables_of(select, ctes);
            if has_optional(&tables) {
                in_select(select, &tables, ctes);
            }
        }
        SetExpr::Union { left, right, .. }
        | SetExpr::Intersect { left, right, .. }
        | SetExpr::Except { left, right, .. } => {
            mark_body(left, ctes);
            mark_body(right, ctes);
        }
        // These were parsed as queries.
        SetExpr::Query(_) | SetExpr::Values(_) => {}
    }
}

/// A table that whole rows can be of.
#[derive(Clone)]
struct Source {
    /// The schema that is written, or `None` if it has an alias or is a CTE.
    schema: Option<String>,
    /// Cannot be referenced with a schema prefix (aliased, CTE, or non-table).
    no_schema: bool,
    name: String,
    /// Whether it may have no row.
    is_optional: bool,
}

/// Whether `expr` is a whole row of an optional table. The innermost tables come first.
fn is_optional_row(expr: &Expr, tables: &[Source]) -> bool {
    let Some(name) = row_of(expr) else {
        return false;
    };
    let mut named = tables.iter().filter(|t| t.name.eq_ignore_ascii_case(name));
    let schema = match expr {
        Expr::CompoundIdent(parts) => parts.len().checked_sub(3).map(|i| &parts[i]),
        _ => None,
    };
    let table = match schema {
        None => named.next(),
        Some(schema) => {
            let is_it = |t: &&Source| {
                let of = t.schema.as_ref();
                of.is_some_and(|of| of.eq_ignore_ascii_case(schema))
            };
            // Without a schema it may be the one.
            let mut unknown = named.clone().filter(|t| t.schema.is_none() && !t.no_schema);
            named.find(is_it).or_else(|| unknown.next())
        }
    };
    table.is_some_and(|t| t.is_optional)
}

fn has_optional(tables: &[Source]) -> bool {
    tables.iter().any(|t| t.is_optional)
}

fn tables_of(select: &SelectStmt, ctes: &[String]) -> Vec<Source> {
    let mut tables = Vec::new();
    add_tables(&select.from, &select.joins, false, ctes, &mut tables);
    tables
}

/// The tables of a `FROM`. They are all optional if `is_optional`.
fn add_tables(
    from: &[TableFactor],
    joins: &[Join],
    is_optional: bool,
    ctes: &[String],
    tables: &mut Vec<Source>,
) {
    // Whether a later join makes the tables before it optional.
    let before = |i: usize| {
        let mut later = joins[i..].iter();
        is_optional || later.any(|j| matches!(j.join_type, JoinType::Right | JoinType::Full))
    };
    for table in from {
        add_table(table, before(0), ctes, tables);
    }
    for (i, join) in joins.iter().enumerate() {
        let is_optional = matches!(join.join_type, JoinType::Left | JoinType::Full);
        add_table(&join.right, is_optional || before(i + 1), ctes, tables);
    }
}

fn add_table(table: &TableFactor, is_optional: bool, ctes: &[String], tables: &mut Vec<Source>) {
    if let Some((from, joins)) = table.as_joins() {
        return add_tables(from, joins, is_optional, ctes, tables);
    }
    let (schema, name, alias) = match table {
        TableFactor::Table {
            schema,
            name,
            alias,
            ..
        } => (schema.as_ref(), Some(name), alias),
        TableFactor::Subquery { alias, .. }
        | TableFactor::GenerateSeries { alias, .. }
        | TableFactor::Unnest { alias, .. } => (None, None, alias),
    };
    let is_cte =
        schema.is_none() && name.is_some_and(|n| ctes.iter().any(|c| c.eq_ignore_ascii_case(n)));
    if let Some(name) = alias.as_ref().or(name) {
        tables.push(Source {
            schema: schema.filter(|_| alias.is_none()).cloned(),
            no_schema: alias.is_some() || is_cte,
            name: name.clone(),
            is_optional,
        });
    }
}

fn in_select(select: &mut SelectStmt, tables: &[Source], ctes: &[String]) {
    exprs_of(&mut select.projection).for_each(|e| in_expr(e, tables, ctes));
    let others = (select.distinct_on.iter_mut())
        .chain(&mut select.where_clause)
        .chain(&mut select.having);
    others.for_each(|e| in_expr(e, tables, ctes));
    select.for_each_group_expr_mut(&mut |e| in_expr(e, tables, ctes));
    in_from(&mut select.from, &mut select.joins, tables, ctes);
}

fn in_from(from: &mut [TableFactor], joins: &mut [Join], tables: &[Source], ctes: &[String]) {
    from.iter_mut()
        .for_each(|table| in_table(table, tables, ctes));
    for join in joins {
        in_table(&mut join.right, tables, ctes);
        join.on.iter_mut().for_each(|e| in_expr(e, tables, ctes));
    }
}

fn in_table(table: &mut TableFactor, tables: &[Source], ctes: &[String]) {
    match table {
        TableFactor::Table { .. } => {}
        // Without `LATERAL` it can only see tables further out, which may have the same names.
        TableFactor::Subquery { query, lateral, .. } => {
            if *lateral {
                in_query(query, tables, ctes);
            }
        }
        TableFactor::GenerateSeries {
            start, stop, step, ..
        } => {
            [start, stop]
                .into_iter()
                .for_each(|e| in_expr(e, tables, ctes));
            step.iter_mut().for_each(|e| in_expr(e, tables, ctes));
        }
        TableFactor::Unnest { exprs, .. } => {
            exprs.iter_mut().for_each(|e| in_expr(e, tables, ctes))
        }
    }
}

fn in_query(query: &mut Query, tables: &[Source], ctes: &[String]) {
    let mut inner_ctes = ctes.to_vec();
    for cte in &mut query.with {
        if query.recursive {
            inner_ctes.push(cte.name.clone());
        }
        if let CteBody::Query(query) = &mut cte.body {
            in_query(query, tables, &inner_ctes);
        }
        if !query.recursive {
            inner_ctes.push(cte.name.clone());
        }
    }
    in_body(&mut query.body, tables, &inner_ctes);
    for item in &mut query.order_by {
        // A name alone is that of a result.
        if !matches!(item.expr, Expr::Identifier(_)) {
            in_expr(&mut item.expr, tables, &inner_ctes);
        }
    }
    let limits = query.limit.iter_mut().chain(&mut query.offset);
    limits.for_each(|e| in_expr(e, tables, &inner_ctes));
}

fn in_body(body: &mut SetExpr, tables: &[Source], ctes: &[String]) {
    match body {
        SetExpr::Select(select) => {
            // Its own optional tables are done. They hide those further out.
            let mut all = tables_of(select, ctes);
            all.iter_mut().for_each(|t| t.is_optional = false);
            all.extend_from_slice(tables);
            in_select(select, &all, ctes);
        }
        SetExpr::Query(query) => in_query(query, tables, ctes),
        SetExpr::Union { left, right, .. }
        | SetExpr::Intersect { left, right, .. }
        | SetExpr::Except { left, right, .. } => {
            in_body(left, tables, ctes);
            in_body(right, tables, ctes);
        }
        SetExpr::Values(rows) => {
            let exprs = rows.iter_mut().flatten();
            exprs.for_each(|e| in_expr(e, tables, ctes));
        }
    }
}

/// The table whose rows `c` or `c.*` stands for. The first may also be a column.
pub(crate) fn row_of(expr: &Expr) -> Option<&String> {
    match expr {
        Expr::Identifier(name) => Some(name),
        Expr::CompoundIdent(parts) => match &parts[..] {
            [.., table, star] if star == "*" => Some(table),
            _ => None,
        },
        _ => None,
    }
}

fn in_expr(expr: &mut Expr, tables: &[Source], ctes: &[String]) {
    if row_of(expr).is_some() {
        if is_optional_row(expr, tables) {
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
            args.for_each(|e| in_expr(e, tables, ctes));
        }
        _ => {
            match expr {
                Expr::Subquery(query)
                | Expr::Exists {
                    subquery: query, ..
                }
                | Expr::InSubquery {
                    subquery: query, ..
                } => in_query(query, tables, ctes),
                _ => {}
            }
            for_each_child_mut(expr, &mut |e| in_expr(e, tables, ctes));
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
