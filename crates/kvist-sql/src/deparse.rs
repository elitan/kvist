//! Turns queries back into SQL, laid out as `pg_get_viewdef` does it. Expressions are up to
//! [`format_expr_sql`].

use std::borrow::Cow;
use std::cell::Cell;

thread_local! {
    static QUALIFY_PUBLIC: Cell<bool> = const { Cell::new(false) };
}

struct QualifyPublicGuard(bool);

impl Drop for QualifyPublicGuard {
    fn drop(&mut self) {
        QUALIFY_PUBLIC.set(self.0);
    }
}

use crate::ast::{
    ColumnDef, Cte, CteBody, Expr, FrameBound, FrameExclusion, GroupingElement, GroupingSetExpr,
    Join, JoinType, LockWaitPolicy, OrderByExpr, Query, RowLockMode, SelectItem, SelectStmt,
    SetExpr, TableFactor, UnaryOp, WindowSpec,
};
use crate::builtins::is_builtin;
use crate::catalog::{format_expr_sql, format_type_sql};
use crate::composite::RowField;
use crate::eval::{RowEnv, eval_expr, pg_quote_ident};
use crate::executor::{
    default_expr_name, for_each_child_mut, is_ordered_set, is_sequence_function,
};
use crate::parser::optional_rows::marked;
use crate::parser::{COMPARE_ROWS, NAMED_ARG, VARIADIC_ARG};
use crate::types::{DataType, ShownType, Value};

fn list<T>(items: &[T], separator: &str, format: impl Fn(&T) -> String) -> String {
    items.iter().map(format).collect::<Vec<_>>().join(separator)
}

pub(crate) fn quoted_list<S: AsRef<str>>(names: &[S]) -> String {
    list(names, ", ", |n| pg_quote_ident(n.as_ref()))
}

/// `schema.name`, without a schema that is on every search path (unless `QUALIFY_PUBLIC` is active).
pub(crate) fn relation_name(schema: Option<&str>, name: &str) -> String {
    match schema {
        None | Some("") => pg_quote_ident(name),
        Some("public") if !QUALIFY_PUBLIC.get() => pg_quote_ident(name),
        Some(schema) => format!("{}.{}", pg_quote_ident(schema), pg_quote_ident(name)),
    }
}

/// The name of a sequence as an argument of `nextval` and the like. It is stored without the cast.
pub(crate) fn regclass_literal(sequence: &str) -> String {
    let short = if QUALIFY_PUBLIC.get() {
        sequence
    } else {
        sequence.strip_prefix("public.").unwrap_or(sequence)
    };
    format!("'{}'::regclass", short.replace('\'', "''"))
}

/// The text of `pg_get_viewdef`.
pub(crate) fn format_view_sql(query: &Query) -> String {
    format!("{};", format_query(&with_short_names(query)))
}

/// Stored SQL for a materialized view, preserving explicit `public.` qualification so
/// `REFRESH MATERIALIZED VIEW` and dependency rewrites are unaffected by `search_path` changes.
pub(crate) fn format_matview_sql(query: &Query) -> String {
    let prev = QUALIFY_PUBLIC.replace(true);
    let _guard = QualifyPublicGuard(prev);
    format_view_sql(query)
}

/// The name in `FROM` that the columns of `table` have before them.
fn qualifier(table: &TableFactor) -> Option<&str> {
    match table {
        TableFactor::Table { name, alias, .. } => alias.as_deref().or(Some(name)),
        TableFactor::Subquery { alias, .. } | TableFactor::GenerateSeries { alias, .. } => {
            alias.as_deref()
        }
        TableFactor::Unnest { exprs, alias, .. } => match (alias, &exprs[..]) {
            (None, [Expr::Function { name, .. }]) => Some(name),
            (alias, _) => alias.as_deref(),
        },
    }
}

/// Leave the table out of the names of columns if there is only one, like PostgreSQL does. It stays
/// in subqueries, and in `ORDER BY` where the rest would be the name of another output column.
fn with_short_names(query: &Query) -> Cow<'_, Query> {
    fn shorten(expr: &mut Expr, table: &str, is_free: &dyn Fn(&str) -> bool) {
        if let Expr::CompoundIdent(parts) = expr
            && let [of, name] = &parts[..]
            && of == table
            && name != "*"
            && is_free(name)
        {
            *expr = Expr::Identifier(name.clone());
        }
        for_each_child_mut(expr, &mut |e| shorten(e, table, is_free));
    }
    let SetExpr::Select(select) = &query.body else {
        return Cow::Borrowed(query);
    };
    let table = match &select.from[..] {
        [table] if select.joins.is_empty() && table.as_joins().is_none() => qualifier(table),
        _ => None,
    };
    let Some(table) = table.map(str::to_string) else {
        return Cow::Borrowed(query);
    };
    let mut query = query.clone();
    let SetExpr::Select(select) = &mut query.body else {
        return Cow::Owned(query);
    };
    let outputs: Vec<(String, bool)> = (select.projection.iter())
        .filter_map(|item| match item {
            SelectItem::Expr { expr, alias } => {
                let name = alias.clone().unwrap_or_else(|| default_expr_name(expr));
                let is_same = matches!(expr, Expr::CompoundIdent(parts)
                    if parts.last() == Some(&name));
                Some((name, is_same))
            }
            _ => None,
        })
        .collect();
    let is_free = |name: &str| !outputs.iter().any(|(o, is_same)| o == name && !is_same);
    let items = select.projection.iter_mut().filter_map(|item| match item {
        SelectItem::Expr { expr, .. } => Some(expr),
        _ => None,
    });
    for expr in items
        .chain(&mut select.where_clause)
        .chain(&mut select.having)
    {
        shorten(expr, &table, &|_| true);
    }
    select.for_each_group_expr_mut(&mut |expr| shorten(expr, &table, &|_| true));
    for expr in
        (select.distinct_on.iter_mut()).chain(query.order_by.iter_mut().map(|o| &mut o.expr))
    {
        shorten(expr, &table, &is_free);
    }
    Cow::Owned(query)
}

fn format_query(query: &Query) -> String {
    let mut sql = String::new();
    if !query.with.is_empty() {
        let recursive = if query.recursive { "RECURSIVE " } else { "" };
        let ctes = list(&query.with, ", ", format_cte);
        sql.push_str(&format!(" WITH {recursive}{ctes}\n"));
    }
    sql.push_str(&format_set(&query.body));
    if !query.order_by.is_empty() {
        sql.push_str("\n  ORDER BY ");
        sql.push_str(&format_order_by(&query.order_by));
    }
    if let Some(offset) = &query.offset {
        sql.push_str(&format!("\n OFFSET {}", format_expr_sql(offset)));
    }
    if let Some(limit) = &query.limit {
        sql.push_str(&format!("\n LIMIT {}", format_expr_sql(limit)));
    }
    if let Some(lock) = &query.locking {
        sql.push_str(match lock.mode {
            RowLockMode::Update => "\n FOR UPDATE",
            RowLockMode::NoKeyUpdate => "\n FOR NO KEY UPDATE",
            RowLockMode::Share => "\n FOR SHARE",
            RowLockMode::KeyShare => "\n FOR KEY SHARE",
        });
        if !lock.of_tables.is_empty() {
            sql.push_str(&format!(" OF {}", quoted_list(&lock.of_tables)));
        }
        sql.push_str(match lock.wait {
            LockWaitPolicy::Wait => "",
            LockWaitPolicy::NoWait => " NOWAIT",
            LockWaitPolicy::SkipLocked => " SKIP LOCKED",
        });
    }
    sql
}

fn subquery(query: &Query) -> String {
    format!("({})", format_query(query))
}

fn format_cte(cte: &Cte) -> String {
    let columns = match cte.columns.as_slice() {
        [] => String::new(),
        columns => format!("({})", quoted_list(columns)),
    };
    let body = match &cte.body {
        CteBody::Query(query) => format_query(query),
        // A view can't have these.
        CteBody::Insert(_) | CteBody::Update(_) | CteBody::Delete(_) => "...".into(),
    };
    format!("{}{columns} AS ({body})", pg_quote_ident(&cte.name))
}

fn format_set(body: &SetExpr) -> String {
    // The brackets keep the order in which the operators apply.
    let operand = |e: &SetExpr| match e {
        SetExpr::Select(_) | SetExpr::Values(_) | SetExpr::Query(_) => format_set(e),
        _ => format!("({})", format_set(e)),
    };
    let (left, name, all, right) = match body {
        SetExpr::Select(select) => return format_select(select),
        SetExpr::Query(query) => return subquery(query),
        SetExpr::Values(rows) => {
            let row = |row: &Vec<Expr>| format!("({})", list(row, ", ", format_expr_sql));
            return format!(" VALUES {}", list(rows, ", ", row));
        }
        SetExpr::Union { left, right, all } => (left, "UNION", all, right),
        SetExpr::Intersect { left, right, all } => (left, "INTERSECT", all, right),
        SetExpr::Except { left, right, all } => (left, "EXCEPT", all, right),
    };
    let all = if *all { " ALL" } else { "" };
    format!("{}\n{name}{all}\n{}", operand(left), operand(right))
}

fn format_select(select: &SelectStmt) -> String {
    let mut sql = String::from(" SELECT ");
    if !select.distinct_on.is_empty() {
        let on = list(&select.distinct_on, ", ", format_expr_sql);
        sql.push_str(&format!("DISTINCT ON ({on}) "));
    } else if select.distinct {
        sql.push_str("DISTINCT ");
    }
    sql.push_str(&list(&select.projection, ",\n    ", |item| match item {
        SelectItem::Wildcard => "*".into(),
        SelectItem::QualifiedWildcard(table) => format!("{}.*", pg_quote_ident(table)),
        SelectItem::Expr { expr, alias } => {
            let sql = match marked(expr).unwrap_or(expr) {
                // `t.*` would be all of its columns.
                Expr::CompoundIdent(parts) if parts.last().is_some_and(|p| p == "*") => {
                    pg_quote_ident(&parts[parts.len().saturating_sub(2)])
                }
                _ => format_expr_sql(expr),
            };
            match alias {
                Some(alias) => format!("{sql} AS {}", pg_quote_ident(alias)),
                // The type would name the column.
                None if matches!(expr, Expr::Literal(_)) && sql.contains("::") => {
                    format!("{sql} AS {}", pg_quote_ident(&default_expr_name(expr)))
                }
                None => sql,
            }
        }
    }));
    if !select.from.is_empty() {
        sql.push_str("\n   FROM ");
        sql.push_str(&format_from(&select.from, &select.joins));
    }
    if let Some(filter) = &select.where_clause {
        sql.push_str(&format!("\n  WHERE {}", format_expr_sql(filter)));
    }
    if !select.group_by.is_empty() {
        let distinct = if select.group_by_distinct {
            "DISTINCT "
        } else {
            ""
        };
        let keys = list(&select.group_by, ", ", format_grouping_element);
        sql.push_str(&format!("\n  GROUP BY {distinct}{keys}"));
    }
    if let Some(filter) = &select.having {
        sql.push_str(&format!("\n HAVING {}", format_expr_sql(filter)));
    }
    sql
}

fn format_grouping_element(elem: &GroupingElement) -> String {
    let format_item = |exprs: &Vec<Expr>| match exprs.as_slice() {
        [single] => format_expr_sql(single),
        _ => format!("({})", list(exprs, ", ", format_expr_sql)),
    };
    match elem {
        GroupingElement::Expr(e) => format_expr_sql(e),
        GroupingElement::Set(GroupingSetExpr::Tuple(exprs)) => {
            format!("({})", list(exprs, ", ", format_expr_sql))
        }
        GroupingElement::Set(GroupingSetExpr::Rollup(items)) => {
            format!("ROLLUP({})", list(items, ", ", format_item))
        }
        GroupingElement::Set(GroupingSetExpr::Cube(items)) => {
            format!("CUBE({})", list(items, ", ", format_item))
        }
        GroupingElement::Set(GroupingSetExpr::GroupingSets(elems)) => {
            format!(
                "GROUPING SETS({})",
                list(elems, ", ", format_grouping_element)
            )
        }
    }
}

fn format_from(from: &[TableFactor], joins: &[Join]) -> String {
    let mut sql = list(from, ",\n    ", format_table);
    for join in joins {
        if join.natural {
            sql.push_str(match join.join_type {
                JoinType::Inner => "\n     NATURAL JOIN ",
                JoinType::Left => "\n     NATURAL LEFT JOIN ",
                JoinType::Right => "\n     NATURAL RIGHT JOIN ",
                JoinType::Full => "\n     NATURAL FULL JOIN ",
                JoinType::Cross => "\n     CROSS JOIN ",
            });
        } else {
            sql.push_str(match join.join_type {
                JoinType::Inner => "\n     JOIN ",
                JoinType::Left => "\n     LEFT JOIN ",
                JoinType::Right => "\n     RIGHT JOIN ",
                JoinType::Full => "\n     FULL JOIN ",
                JoinType::Cross => "\n     CROSS JOIN ",
            });
        }
        sql.push_str(&format_table(&join.right));
        if !join.using.is_empty() {
            sql.push_str(&format!(" USING ({})", quoted_list(&join.using)));
        } else if let Some(on) = &join.on {
            sql.push_str(&format!(" ON {}", format_expr_sql(on)));
        }
    }
    sql
}

fn format_table(table: &TableFactor) -> String {
    if let Some((from, joins)) = table.as_joins() {
        return format!("({})", format_from(from, joins));
    }
    let (sql, lateral, alias, columns) = match table {
        TableFactor::Table {
            schema,
            name,
            as_of,
            alias,
        } => {
            let mut sql = relation_name(schema.as_deref(), name);
            if let Some(as_of) = as_of {
                sql.push_str(&format!(" AS OF '{}'", as_of.replace('\'', "''")));
            }
            (sql, false, alias, Vec::new())
        }
        TableFactor::Subquery {
            query,
            alias,
            col_aliases,
            lateral,
        } => (subquery(query), *lateral, alias, col_aliases.clone()),
        TableFactor::GenerateSeries {
            start,
            stop,
            step,
            alias,
            column,
            lateral,
        } => {
            let args: Vec<&Expr> = [start, stop].into_iter().chain(step).collect();
            let sql = format!(
                "generate_series({})",
                list(&args, ", ", |a| format_expr_sql(a))
            );
            (sql, *lateral, alias, column.iter().cloned().collect())
        }
        TableFactor::Unnest {
            exprs,
            is_call: _,
            without_unnest,
            with_ordinality,
            alias,
            col_aliases,
            col_defs,
            lateral,
        } => {
            let mut sql = match exprs.as_slice() {
                [call] if *without_unnest => format_expr_sql(call),
                exprs => format!("unnest({})", list(exprs, ", ", format_expr_sql)),
            };
            if !col_defs.is_empty() {
                let defs = format_col_defs(col_defs);
                let lateral = if *lateral { "LATERAL " } else { "" };
                return if !col_aliases.is_empty() {
                    let ord = if *with_ordinality {
                        " WITH ORDINALITY"
                    } else {
                        ""
                    };
                    let alias = match alias {
                        None => String::new(),
                        Some(a) => format!(" AS {}", pg_quote_ident(a)),
                    };
                    format!(
                        "{lateral}{sql} AS ({defs}){ord}{alias}({})",
                        quoted_list(col_aliases)
                    )
                } else if *with_ordinality {
                    match alias {
                        Some(a) => format!(
                            "{lateral}{sql} WITH ORDINALITY AS {}({defs})",
                            pg_quote_ident(a)
                        ),
                        None => format!("{lateral}{sql} WITH ORDINALITY AS ({defs})"),
                    }
                } else {
                    match alias {
                        Some(a) => format!("{lateral}{sql} AS {}({defs})", pg_quote_ident(a)),
                        None => format!("{lateral}{sql} AS ({defs})"),
                    }
                };
            }
            if *with_ordinality {
                sql.push_str(" WITH ORDINALITY");
            }
            (sql, *lateral, alias, col_aliases.clone())
        }
    };
    let lateral = if lateral { "LATERAL " } else { "" };
    let alias = match alias {
        None => String::new(),
        Some(alias) => format!(" {}", pg_quote_ident(alias)),
    };
    let columns = match columns.as_slice() {
        [] => String::new(),
        columns => format!("({})", quoted_list(columns)),
    };
    format!("{lateral}{sql}{alias}{columns}")
}

fn format_col_defs(defs: &[RowField]) -> String {
    list(defs, ", ", |f| {
        let precision = f.char_max_length.or(f.numeric_precision.map(u32::from));
        let dt = format_type_sql(
            &f.data_type,
            precision,
            f.numeric_scale,
            f.type_name.as_deref(),
        );
        format!("{} {dt}", pg_quote_ident(&f.name))
    })
}

fn format_order_by(items: &[OrderByExpr]) -> String {
    list(items, ", ", |item| {
        let direction = if item.asc { "" } else { " DESC" };
        let nulls = match item.nulls_first {
            // The defaults
            None => "",
            Some(first) if first != item.asc => "",
            Some(true) => " NULLS FIRST",
            Some(false) => " NULLS LAST",
        };
        format!("{}{direction}{nulls}", format_expr_sql(&item.expr))
    })
}

fn format_window(window: &WindowSpec) -> String {
    let mut parts = Vec::new();
    if !window.partition_by.is_empty() {
        let keys = list(&window.partition_by, ", ", format_expr_sql);
        parts.push(format!("PARTITION BY {keys}"));
    }
    if !window.order_by.is_empty() {
        parts.push(format!("ORDER BY {}", format_order_by(&window.order_by)));
    }
    if let Some(frame) = &window.frame {
        let unit = match (frame.by_rows, frame.by_groups) {
            (true, _) => "ROWS",
            (false, true) => "GROUPS",
            (false, false) => "RANGE",
        };
        let (start, end) = (format_bound(&frame.start), format_bound(&frame.end));
        let exclude = match frame.exclude {
            FrameExclusion::NoOthers => "",
            FrameExclusion::CurrentRow => " EXCLUDE CURRENT ROW",
            FrameExclusion::Group => " EXCLUDE GROUP",
            FrameExclusion::Ties => " EXCLUDE TIES",
        };
        parts.push(format!("{unit} BETWEEN {start} AND {end}{exclude}"));
    }
    parts.join(" ")
}

fn format_bound(bound: &FrameBound) -> String {
    match bound {
        FrameBound::UnboundedPreceding => "UNBOUNDED PRECEDING".into(),
        FrameBound::Preceding(n) => format!("{} PRECEDING", format_expr_sql(n)),
        FrameBound::CurrentRow => "CURRENT ROW".into(),
        FrameBound::Following(n) => format!("{} FOLLOWING", format_expr_sql(n)),
        FrameBound::UnboundedFollowing => "UNBOUNDED FOLLOWING".into(),
    }
}

/// The expressions that contain a query.
pub(crate) fn format_query_expr(expr: &Expr) -> Option<String> {
    let not = |negated: bool| if negated { "NOT " } else { "" };
    Some(match expr {
        Expr::Subquery(query) => subquery(query),
        Expr::Exists {
            subquery: query,
            negated,
        } => format!("({}EXISTS {})", not(*negated), subquery(query)),
        Expr::InSubquery {
            expr,
            subquery: query,
            negated,
        } => format!(
            "({} {}IN {})",
            format_expr_sql(expr),
            not(*negated),
            subquery(query)
        ),
        Expr::AnyAll {
            expr,
            op,
            all,
            right,
        } => {
            let right = match &**right {
                Expr::Subquery(query) => subquery(query),
                array => format!("({})", format_expr_sql(array)),
            };
            let quantifier = if *all { "ALL" } else { "ANY" };
            format!(
                "({} {} {quantifier} {right})",
                format_expr_sql(expr),
                op.symbol()
            )
        }
        Expr::Grouping(args) => format!("GROUPING({})", list(args, ", ", format_expr_sql)),
        _ => return None,
    })
}

/// A call of `name`. The parser turns some of the syntax into calls of functions that do not exist.
pub(crate) fn format_call(
    name: &str,
    args: &[Expr],
    distinct: bool,
    order_by: &[OrderByExpr],
    filter: Option<&Expr>,
    over: Option<&WindowSpec>,
) -> String {
    if let Some(sql) = format_syntax(name, args) {
        return sql;
    }
    let distinct = if distinct { "DISTINCT " } else { "" };
    let name = match name.split_once('.') {
        _ if is_builtin(name) => name.to_string(),
        Some((schema, name)) => relation_name(Some(schema), name),
        None => pg_quote_ident(name),
    };
    let args = match args {
        [_] if name.eq_ignore_ascii_case("mode") => String::new(),
        [_, fraction] if is_ordered_set(&name) => format_expr_sql(fraction),
        [Expr::Literal(Value::Text(sequence)), rest @ ..] if is_sequence_function(&name) => {
            let args = std::iter::once(regclass_literal(sequence));
            let args: Vec<String> = args.chain(rest.iter().map(format_expr_sql)).collect();
            args.join(", ")
        }
        args => list(args, ", ", format_expr_sql),
    };
    let mut sql = format!("{name}({distinct}{args}");
    let order = format_order_by(order_by);
    if is_ordered_set(&name) {
        sql.push_str(&format!(") WITHIN GROUP (ORDER BY {order}"));
    } else if !order_by.is_empty() {
        sql.push_str(&format!(" ORDER BY {order}"));
    }
    sql.push(')');
    if let Some(filter) = filter {
        sql.push_str(&format!(" FILTER (WHERE {})", format_expr_sql(filter)));
    }
    if let Some(window) = over {
        sql.push_str(&format!(" OVER ({})", format_window(window)));
    }
    sql
}

fn format_syntax(name: &str, args: &[Expr]) -> Option<String> {
    let sql = format_expr_sql;
    let compare = |a: &Expr, not: &str, b: &Expr| match b {
        Expr::Literal(Value::Bool(b)) => {
            let not = if not.is_empty() { "NOT " } else { "" };
            format!("({} IS {not}{})", sql(a), if *b { "TRUE" } else { "FALSE" })
        }
        b => format!("({} IS {not}DISTINCT FROM {})", sql(a), sql(b)),
    };
    let cast = |ty: &str| args.first().map(|a| format!("({})::{ty}", sql(a)));
    match (name, args) {
        ("__kvist_to_regclass_text" | "__kvist_to_regclass_oid", [arg]) => {
            Some(format!("to_regclass({})", format_expr_sql(arg)))
        }
        ("__kvist_pg_partition_root_text" | "__kvist_pg_partition_root_oid", [arg]) => {
            Some(format!("pg_partition_root({})", format_expr_sql(arg)))
        }
        ("__kvist_regclass" | "__kvist_regclass_text", [Expr::Literal(Value::Text(name))]) => {
            Some(regclass_literal(name))
        }
        ("__kvist_regclass" | "__kvist_regclass_text", _) => cast("regclass"),
        ("__kvist_regclass_array", _) => cast("regclass[]"),
        ("__kvist_regtype", _) => cast("regtype"),
        ("__kvist_regtype_array", _) => cast("regtype[]"),
        ("__kvist_regnamespace", _) => cast("regnamespace"),
        ("__kvist_regnamespace_array", _) => cast("regnamespace[]"),
        ("__kvist_regproc" | "__kvist_regproc_text" | "__kvist_regproc_oid", _) => cast("regproc"),
        ("__kvist_regproc_array", _) => cast("regproc[]"),
        ("__kvist_regprocedure" | "__kvist_regprocedure_text" | "__kvist_regprocedure_oid", _) => {
            cast("regprocedure")
        }
        ("__kvist_regprocedure_array", _) => cast("regprocedure[]"),
        ("__kvist_regrole", _) => cast("regrole"),
        ("__kvist_regrole_array", _) => cast("regrole[]"),
        ("__kvist_regconfig", _) => cast("regconfig"),
        ("__kvist_regconfig_array", _) => cast("regconfig[]"),
        ("__kvist_regdictionary", _) => cast("regdictionary"),
        ("__kvist_regdictionary_array", _) => cast("regdictionary[]"),
        ("__kvist_regoper", _) => cast("regoper"),
        ("__kvist_regoper_array", _) => cast("regoper[]"),
        ("__kvist_regoperator", _) => cast("regoperator"),
        ("__kvist_regoperator_array", _) => cast("regoperator[]"),
        ("__kvist_regcollation", _) => cast("regcollation"),
        ("__kvist_regcollation_array", _) => cast("regcollation[]"),
        ("__kvist_jsonpath", _) => cast("jsonpath"),
        ("__kvist_jsonpath_array", _) => cast("jsonpath[]"),
        ("__kvist_distinct_from", [a, b]) => Some(compare(a, "", b)),
        ("__kvist_not_distinct_from", [a, b]) => Some(compare(a, "NOT ", b)),
        (COMPARE_ROWS, [Expr::Literal(Value::Text(op)), a, b]) => {
            Some(format!("({} {op} {})", sql(a), sql(b)))
        }
        ("__kvist_like_escape", [pattern, escape]) => {
            Some(format!("{} ESCAPE {}", sql(pattern), sql(escape)))
        }
        ("__kvist_similar_to", [a, b]) => Some(format!("({} SIMILAR TO {})", sql(a), sql(b))),
        ("__kvist_similar_to", [a, b, e]) => Some(format!(
            "({} SIMILAR TO {} ESCAPE {})",
            sql(a),
            sql(b),
            sql(e)
        )),
        ("__kvist_slice", [array, from, to]) => {
            let to = match to {
                Expr::Literal(Value::Int64(i64::MAX)) => String::new(),
                to => sql(to),
            };
            Some(format!("({})[{}:{to}]", sql(array), sql(from)))
        }
        ("__kvist_array_subquery", [Expr::Subquery(query)]) => {
            Some(format!("ARRAY{}", subquery(query)))
        }
        (NAMED_ARG, [Expr::Literal(Value::Text(name)), value]) => {
            Some(format!("{} => {}", pg_quote_ident(name), sql(value)))
        }
        (VARIADIC_ARG, [array]) => Some(format!("VARIADIC {}", sql(array))),
        ("__kvist_row", items) => Some(format!("ROW({})", list(items, ", ", sql))),
        ("extract", [Expr::Literal(Value::Text(field)), from]) => {
            let is_ident = !field.is_empty()
                && field
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_');
            let f = if is_ident {
                field.clone()
            } else {
                format!("'{}'", field.replace('\'', "''"))
            };
            Some(format!("EXTRACT({f} FROM {})", sql(from)))
        }
        ("overlay", [text, new, from, count @ ..]) if count.len() < 2 => {
            let count = count.first().map(|n| format!(" FOR {}", sql(n)));
            Some(format!(
                "OVERLAY({} PLACING {} FROM {}{})",
                sql(text),
                sql(new),
                sql(from),
                count.unwrap_or_default()
            ))
        }
        ("current_date", []) => Some("CURRENT_DATE".into()),
        (name @ ("current_time" | "localtime" | "localtimestamp"), decimals) => {
            let decimals = decimals.first().map(|n| format!("({})", sql(n)));
            Some(name.to_ascii_uppercase() + &decimals.unwrap_or_default())
        }
        ("current_user", []) => Some("CURRENT_USER".into()),
        ("current_role", []) => Some("CURRENT_ROLE".into()),
        ("session_user", []) => Some("SESSION_USER".into()),
        ("position", [text, part]) => Some(format!("POSITION({} IN {})", sql(part), sql(text))),
        ("normalize", [text]) => Some(format!("NORMALIZE({})", sql(text))),
        ("normalize", [text, Expr::Literal(Value::Text(form))]) => {
            Some(format!("NORMALIZE({}, {form})", sql(text)))
        }
        _ => None,
    }
}

/// Whether a column has a default to show. For PostgreSQL, `DEFAULT NULL` is none, unless the
/// column has a length or a precision.
pub(crate) fn has_default(c: &ColumnDef) -> bool {
    let is_null = |e: &Expr| matches!(e, Expr::Literal(Value::Null));
    let no_default = match &c.default_expr {
        _ if c.auto_increment => false,
        None => true,
        Some(Expr::Cast { expr, .. }) => is_null(expr) && !has_length(c),
        Some(expr) => is_null(expr) && !has_length(c),
    };
    !no_default
}

fn has_length(c: &ColumnDef) -> bool {
    c.char_max_length.is_some() || c.numeric_precision.is_some()
}

/// A type without modifiers, and its name if it is not built in.
type NamedType = (DataType, Option<String>);

fn is_text(t: &DataType) -> bool {
    match t {
        DataType::Array(item) => is_text(item),
        t => *t == DataType::Text,
    }
}

/// Give the constants in the default of a column their types, as PostgreSQL shows them:
/// `'x'::text`, `'-1'::integer`. Kvist stores them as they were written.
///
/// Strings in calls and next to operators stay without a type.
pub(crate) fn show_types(expr: &mut Expr, c: &ColumnDef) {
    let is_varchar = is_text(&c.data_type) && c.type_display.is_none() && has_length(c);
    let data_type = match &c.data_type {
        t if is_varchar => ShownType::VARCHAR.of(t),
        DataType::Vector(_) => DataType::Vector(0),
        t => t.without_spatial_modifiers(),
    };
    // Kvist has no `'x'::character varying`: it stores a cast to `text`.
    if let Expr::Cast {
        expr: text,
        data_type: to,
        numeric_precision: None,
        type_name: None,
        ..
    } = &mut *expr
        && *to == c.data_type
        && is_varchar
        && matches!(**text, Expr::Literal(Value::Text(_)))
    {
        *expr = std::mem::replace(&mut **text, Expr::Default);
    }
    let ty = (data_type, c.type_display.clone());
    match expr {
        Expr::Literal(Value::Text(_) | Value::Null) => show_literal(expr, &ty),
        Expr::ArrayLiteral(items) => show_items(items, &ty),
        _ => show_nested(expr),
    }
}

fn show_nested(expr: &mut Expr) {
    if let Some((shown, _)) = number(expr) {
        *expr = shown;
        return;
    }
    match expr {
        // It has numbers that were not written.
        Expr::Function { name, .. } if name == "__kvist_slice" => {}
        Expr::Cast {
            expr: inner,
            data_type,
            numeric_precision: None,
            type_name,
            ..
        } if !matches!(data_type, DataType::Vector(_) | DataType::Spatial(_)) => {
            let ty = (data_type.clone(), type_name.clone());
            let is_plain = |e: &Expr| match number(e) {
                Some((_, natural)) => DataType::Array(Box::new(natural)) == ty.0,
                None => matches!(e, Expr::Literal(Value::Text(_) | Value::Null)),
            };
            let shown = match &mut **inner {
                Expr::Literal(Value::Text(_)) => {
                    show_literal(inner, &ty);
                    true
                }
                Expr::ArrayLiteral(items) if !items.is_empty() && items.iter().all(is_plain) => {
                    show_items(items, &ty);
                    true
                }
                inner => {
                    let is_same = number(inner).is_some_and(|(_, natural)| natural == ty.0);
                    show_nested(inner);
                    is_same
                }
            };
            if shown {
                *expr = std::mem::replace(&mut **inner, Expr::Default);
            }
        }
        _ => for_each_child_mut(expr, &mut show_nested),
    }
}

/// Show the items of an array of this type.
fn show_items(items: &mut [Expr], ty: &NamedType) {
    let item_type = match &ty.0 {
        DataType::Array(item) => match &**item {
            DataType::Shown(_) => DataType::Text,
            item => item.clone(),
        },
        other => other.clone(),
    };
    let item_type = (item_type, ty.1.clone());
    for item in items {
        match item {
            Expr::Literal(Value::Text(_) | Value::Null) => show_literal(item, &item_type),
            Expr::ArrayLiteral(items) => show_items(items, ty),
            _ => show_nested(item),
        }
    }
}

/// Show a string or NULL that stands for a value of this type.
fn show_literal(expr: &mut Expr, ty: &NamedType) {
    let Expr::Literal(literal) = &*expr else {
        return;
    };
    let is_time = |t: &DataType| {
        use DataType::*;
        matches!(t, Date | Time | Timetz | Timestamp | Timestamptz)
    };
    let value = match (&ty.0, literal) {
        // They are kept as written: `now` is another time for every row.
        (t, Value::Text(s)) if is_time(t) && !s.starts_with(|c: char| c.is_ascii_digit()) => None,
        (DataType::Array(item), Value::Text(s))
            if is_time(item) && s.contains(|c: char| c.is_ascii_alphabetic()) =>
        {
            None
        }
        (DataType::Shown(_) | DataType::Composite(_) | DataType::Spatial(_), _) => None,
        (DataType::Array(item), _)
            if matches!(
                **item,
                DataType::Shown(_) | DataType::Composite(_) | DataType::Spatial(_)
            ) =>
        {
            None
        }
        (t, literal) => literal.cast_to(t).ok(),
    };
    let value = value.unwrap_or_else(|| literal.clone());
    let text = match value {
        Value::Null => Value::Null,
        Value::Bool(b) => {
            *expr = Expr::Literal(Value::Bool(b));
            return;
        }
        value => {
            let text = value.to_pg_text();
            if is_unquoted(&text, &ty.0) {
                *expr = Expr::Literal(value);
                return;
            }
            Value::Text(text)
        }
    };
    *expr = typed(text, ty.clone());
}

/// Whether PostgreSQL shows this number without quotes and type.
fn is_unquoted(number: &str, data_type: &DataType) -> bool {
    number.starts_with(|c: char| c.is_ascii_digit())
        && match data_type {
            DataType::Int4 => true,
            DataType::Numeric => number.contains('.'),
            _ => false,
        }
}

/// How PostgreSQL shows a number in an expression, and its type.
fn number(expr: &Expr) -> Option<(Expr, DataType)> {
    let value = match expr {
        Expr::Literal(v) => v.clone(),
        Expr::Unary {
            op: UnaryOp::Neg,
            expr: inner,
        } if matches!(**inner, Expr::Literal(_)) => {
            eval_expr(expr, &RowEnv::empty(&[], "")).ok()?
        }
        _ => return None,
    };
    let data_type = match &value {
        Value::Int64(n) if i32::try_from(*n).is_ok() => DataType::Int4,
        Value::Int64(_) => DataType::Int8,
        Value::Numeric(_) | Value::Float64(_) => DataType::Numeric,
        _ => return None,
    };
    let text = value.to_pg_text();
    let shown = match is_unquoted(&text, &data_type) {
        true => Expr::Literal(value),
        false => typed(Value::Text(text), (data_type.clone(), None)),
    };
    Some((shown, data_type))
}

fn typed(literal: Value, (data_type, type_name): NamedType) -> Expr {
    Expr::Cast {
        expr: Box::new(Expr::Literal(literal)),
        data_type,
        numeric_precision: None,
        numeric_scale: None,
        type_name,
        implicit: false,
        is_domain: false,
    }
}
