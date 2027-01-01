//! Outer joins whose extra rows a later condition leaves out.
//!
//! In `a LEFT JOIN b ON ... WHERE b.x = 1`, the condition is not true for a row of `a` without a `b`,
//! as `b.x` is NULL there. So the result is the same as with `JOIN`, which can start with the rows of
//! `b` that meet the condition and find those of `a` by their key. PostgreSQL does the same in
//! `reduce_outer_joins`.
//!
//! The condition of an inner join holds for every row of the result as well, and that of a left join
//! for every row that its right side adds to it.

use super::derived::Purity;
use super::describe::Describer;
use super::*;
use crate::parser::may_be_named;
use crate::parser::optional_rows::marked;

#[cfg(test)]
thread_local!(
    /// How often the conditions of a query with outer joins were looked at.
    pub(super) static JOIN_SEARCHES: Cell<u64> = const { Cell::new(0) }
);

/// A set of tables, by their place in `FROM`.
type Places = u64;

/// The columns of a table, in a form that is known without a copy.
enum Columns {
    Table(String, Arc<TableSchema>),
    /// Those of a subquery and the like, or of all tables in parentheses.
    Other(Vec<(Option<String>, String)>),
}

/// What to run in place of a subquery in an expression. This is found once, not for each outer row:
/// it only depends on names, which stand for the same tables in all runs of a statement.
#[derive(Clone, Default)]
pub(super) enum Joins {
    #[default]
    Unknown,
    AsWritten,
    /// The subquery with inner joins in place of outer ones.
    Inner(Arc<Query>),
}

/// Finds the tables that a condition needs a row of.
struct Finder<'a> {
    session: &'a Session,
    sel: &'a SelectStmt,
    ctes: &'a CteMap,
    /// Those that a row can be without, as written. No others are of interest.
    optional: Places,
    /// By the place of the table.
    columns: Vec<OnceCell<Columns>>,
}

impl Session {
    /// The result of a `SELECT` with inner joins in place of outer ones where that gives the same rows.
    /// `None` if there are none: then the caller runs it.
    #[allow(clippy::type_complexity)]
    #[inline(never)]
    pub(super) fn exec_inner_joins(
        &self,
        body: &SetExpr,
        sel: &SelectStmt,
        params: &[Value],
        ctes: &CteMap,
        (order_by, limit_hint, offer): (&[OrderByExpr], Option<usize>, Option<&Offer>),
    ) -> Option<SqlResult<(Vec<ColumnInfo>, Vec<Vec<Value>>)>> {
        if self.joins_are_known.replace(false) {
            return None;
        }
        let reduced = self.reduce_outer_joins(sel, ctes);
        if kvist_store::offload_triggered() {
            return Some(Err(SqlError::needs_offload()));
        }
        let reduced = SetExpr::Select(reduced?);
        let run = |body| self.exec_set_expr(body, params, ctes, order_by, limit_hint, offer);
        let _known = CellGuard::set(&self.joins_are_known, true);
        // An inner join may apply a condition to rows that the outer join leaves out before.
        Some(run(&reduced).or_else(|e| {
            self.if_original_may_work(e)?;
            self.run_as_written(|| run(body))
        }))
    }

    /// Run a subquery of an expression, whose `joins` may be known from an earlier run.
    pub(super) fn run_with_joins(
        &self,
        sq: &Query,
        joins: Joins,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<QueryResult> {
        let sel = match &sq.body {
            SetExpr::Select(sel) if sq.with.is_empty() && !self.as_written.get() => sel,
            _ => return self.exec_query_with_ctes(sq, params, ctes),
        };
        let joins = match joins {
            Joins::Unknown => {
                let reduced = self.reduce_outer_joins(sel, ctes);
                if kvist_store::offload_triggered() {
                    return Err(SqlError::needs_offload());
                }
                let joins = match reduced {
                    Some(sel) => Joins::Inner(Arc::new(Query {
                        with: Vec::new(),
                        recursive: false,
                        body: SetExpr::Select(sel),
                        order_by: sq.order_by.clone(),
                        limit: sq.limit.clone(),
                        offset: sq.offset.clone(),
                        locking: sq.locking.clone(),
                        id: sq.id,
                    })),
                    None => Joins::AsWritten,
                };
                self.set_joins(sq, joins.clone());
                joins
            }
            known => known,
        };
        let run = |query| {
            let _known = CellGuard::set(&self.joins_are_known, true);
            self.exec_query_with_ctes(query, params, ctes)
        };
        let Joins::Inner(inner) = joins else {
            return run(sq);
        };
        run(&inner).or_else(|e| {
            self.if_original_may_work(e)?;
            // The next outer row would fail as well.
            self.set_joins(sq, Joins::AsWritten);
            self.run_as_written(|| self.exec_query_with_ctes(sq, params, ctes))
        })
    }

    /// `sel` with inner joins in place of some outer ones, if there are any.
    #[inline(never)]
    pub(super) fn reduce_outer_joins(
        &self,
        sel: &SelectStmt,
        ctes: &CteMap,
    ) -> Option<Box<SelectStmt>> {
        if self.as_written.get()
            || (sel.joins.is_empty() && sel.from.iter().all(|f| f.as_joins().is_none()))
        {
            return None;
        }
        let is_outer = |t| matches!(t, JoinType::Left | JoinType::Right | JoinType::Full);
        // Those in a group after a comma count as well.
        let opened = self.open_groups(sel, ctes);
        let sel = &*opened;
        if !sel.joins.iter().any(|j| is_outer(j.join_type)) {
            return if super::right_joins::has_right_join(&sel.from, &sel.joins) {
                self.normalize_right_joins(sel, ctes)
            } else {
                None
            };
        }
        // Commas are joins as well, so there is only one table in `from`. In a trigger, the names of
        // tables can stand for others, and with `AS OF` they may have had other columns.
        let mut tables = sel.from.iter().chain(sel.joins.iter().map(|j| &j.right));
        let is_of_other_time =
            |f: &TableFactor| matches!(f, TableFactor::Table { as_of: Some(_), .. });
        if sel.from.len() != 1
            || sel.joins.len() >= Places::BITS as usize
            || !self.transitions.borrow().is_empty()
            || tables.any(is_of_other_time)
        {
            return None;
        }
        let optional = |(i, join): (usize, &Join)| {
            let right: Places = 1 << (i + 1);
            match join.join_type {
                JoinType::Left => right,
                JoinType::Right => right - 1,
                JoinType::Full => right | (right - 1),
                JoinType::Inner | JoinType::Cross => 0,
            }
        };
        #[cfg(test)]
        JOIN_SEARCHES.set(JOIN_SEARCHES.get() + 1);
        let finder = Finder {
            session: self,
            sel,
            ctes,
            optional: (sel.joins.iter().enumerate().map(optional)).fold(0, |all, one| all | one),
            columns: std::iter::repeat_with(OnceCell::new)
                .take(1 + sel.joins.len())
                .collect(),
        };
        let mut types: Vec<JoinType> = sel.joins.iter().map(|j| j.join_type).collect();
        // The tables that every row needs a row of, for those that come up to the join at `i`.
        let mut needed = (sel.where_clause.as_ref()).map_or(0, |c| finder.needed_for_true(c));
        for (i, join) in sel.joins.iter().enumerate().rev() {
            if !types[..=i].iter().any(|t| is_outer(*t)) {
                break;
            }
            let right: Places = 1 << (i + 1);
            let left = right - 1;
            types[i] = match join.join_type {
                JoinType::Left if needed & right != 0 => JoinType::Inner,
                // A merged column is that of the right table, or the one that is not NULL. `LATERAL`
                // is an error.
                t if join.has_using() || is_lateral(&join.right) => t,
                JoinType::Right if needed & left != 0 => JoinType::Inner,
                JoinType::Full => match (needed & left != 0, needed & right != 0) {
                    (true, true) => JoinType::Inner,
                    (true, false) => JoinType::Left,
                    (false, true) => JoinType::Right,
                    (false, false) => JoinType::Full,
                },
                t => t,
            };
            let has_outer_before = types[..i].iter().any(|t| is_outer(*t));
            let by_join = || match &join.on {
                Some(on) if has_outer_before => finder.needed_for_true(on),
                _ => 0,
            };
            needed = match types[i] {
                JoinType::Inner | JoinType::Cross => needed | by_join(),
                JoinType::Left => needed,
                // Rows of the left side only come up to here if they meet the condition.
                JoinType::Right => by_join(),
                JoinType::Full => 0,
            };
        }
        let is_same = types.iter().zip(&sel.joins).all(|(t, j)| *t == j.join_type);
        if is_same || !matches!(Purity::new(self).select(sel), Ok(true)) {
            return self.normalize_right_joins(sel, ctes);
        }
        let mut sel = Box::new(sel.clone());
        for (join, t) in sel.joins.iter_mut().zip(types) {
            join.join_type = t;
        }
        if let Some(normalized) = self.normalize_right_joins(&sel, ctes) {
            return Some(normalized);
        }
        Some(sel)
    }

    /// `query` with the joins that it runs with, for `EXPLAIN`.
    pub(super) fn explained_joins<'q>(
        &self,
        query: &'q Query,
        params: &[Value],
    ) -> SqlResult<Cow<'q, Query>> {
        let reduced = match &query.body {
            SetExpr::Select(sel) => {
                // Nothing is known about `WITH` queries, which did not run.
                let none = CteMap::new();
                let reduced = (query.with.is_empty()).then(|| self.reduce_outer_joins(sel, &none));
                if kvist_store::offload_triggered() {
                    return Err(SqlError::needs_offload());
                }
                let after_outer = reduced.flatten();
                let current = after_outer.as_deref().unwrap_or(sel);
                // In execution, `first_rows_of_join` (`ORDER BY ... LIMIT`) runs before
                // `exec_select` / `reorder_inner_joins`, so skip reordering in `EXPLAIN` when an
                // ordered-join plan will drive from the written first table.
                let number = |e: &Expr| match e {
                    Expr::Literal(crate::types::Value::Int64(n)) => usize::try_from(*n).ok(),
                    _ => None,
                };
                let wanted = query.limit.as_ref().and_then(number).and_then(|n| {
                    Some(n.saturating_add(query.offset.as_ref().map_or(Some(0), number)?))
                });
                // Resolve aliases and ordinal `ORDER BY 2` via `select::explain_hints` so
                // `explain_ordered_join` and `rotate_join_for_order_by` see the same `order_by`
                // expressions as execution.
                let (hint_order, hint_limit) =
                    super::select::explain_hints(&query.body, &query.order_by, wanted);
                let uses_ordered_join = match hint_limit {
                    Some(_) => {
                        match self.explain_ordered_join(current, params, &hint_order, hint_limit) {
                            Ok(desc) => desc.is_some(),
                            Err(e) if e.is_needs_offload() => return Err(e),
                            Err(_) => false,
                        }
                    }
                    None => false,
                };
                // If `ORDER BY` sorts by a later table in the leading `INNER JOIN` block with
                // `LIMIT`, mirror `first_rows_of_join`'s rotation when `explain_rotated_ordered_join`
                // accepts the rotated plan.
                let rotated_for_order = if query.with.is_empty()
                    && !uses_ordered_join
                    && hint_limit.is_some_and(|w| w > 0)
                    && !hint_order.is_empty()
                {
                    match self.rotate_join_for_order_by(current, params, &none, &hint_order) {
                        Ok(Some(rot)) => {
                            match self.explain_rotated_ordered_join(
                                &rot.sel,
                                params,
                                &hint_order,
                                hint_limit,
                            ) {
                                Ok(Some(_)) => Some(Box::new(rot.sel)),
                                Ok(None) => None,
                                Err(e) if e.is_needs_offload() => return Err(e),
                                Err(_) => None,
                            }
                        }
                        Ok(None) => None,
                        Err(e) if e.is_needs_offload() => return Err(e),
                        Err(_) => None,
                    }
                } else {
                    None
                };
                let reordered =
                    if query.with.is_empty() && !uses_ordered_join && rotated_for_order.is_none() {
                        match self.reorder_inner_joins(current, params, &none) {
                            Ok(Some(r)) => Some(Box::new(r.sel)),
                            Ok(None) => None,
                            Err(e) if e.is_needs_offload() => return Err(e),
                            Err(_) => None,
                        }
                    } else {
                        None
                    };
                rotated_for_order
                    .or(reordered)
                    .or(after_outer)
                    .map(SetExpr::Select)
            }
            SetExpr::Query(q) => match self.explained_joins(q, params)? {
                Cow::Owned(q) => Some(SetExpr::Query(Box::new(q))),
                Cow::Borrowed(_) => None,
            },
            _ => None,
        };
        Ok(match reduced {
            Some(body) => Cow::Owned(Query {
                body,
                ..query.clone()
            }),
            None => Cow::Borrowed(query),
        })
    }
}

impl Finder<'_> {
    /// Tables whose columns are not all NULL if `condition` is true. If unsure, a table is left out.
    fn needed_for_true(&self, condition: &Expr) -> Places {
        match condition {
            Expr::Binary {
                left,
                op: BinaryOp::And,
                right,
            } => self.needed_for_true(left) | self.needed_for_true(right),
            Expr::Binary {
                left,
                op: BinaryOp::Or,
                right,
            } => match self.needed_for_true(left) {
                0 => 0,
                left => left & self.needed_for_true(right),
            },
            Expr::IsNull {
                expr,
                negated: true,
            } => self.needed_for_value(expr),
            // `x >= low AND x <= high`
            Expr::Between {
                expr,
                low,
                high,
                negated: false,
            } => [expr, low, high]
                .iter()
                .fold(0, |all, e| all | self.needed_for_value(e)),
            // Not true either if there is nothing to compare with.
            Expr::InSubquery {
                expr,
                negated: false,
                ..
            } => self.needed_for_value(expr),
            Expr::AnyAll {
                expr,
                op,
                all: false,
                right,
            } if is_strict(*op) => self.needed_for_value(expr) | self.needed_for_value(right),
            // `IS TRUE` and `IS FALSE`
            Expr::Function { name, args, .. } if name == "__kvist_not_distinct_from" => {
                match &args[..] {
                    [value, Expr::Literal(Value::Bool(_))] => self.needed_for_value(value),
                    _ => 0,
                }
            }
            condition => self.needed_for_value(condition),
        }
    }

    /// Tables without which `expr` is NULL. If unsure, a table is left out.
    fn needed_for_value(&self, expr: &Expr) -> Places {
        match expr {
            Expr::Identifier(name) => self.place_of(None, name),
            Expr::CompoundIdent(parts) => match &parts[..] {
                [table, name] if name != "*" => self.place_of(Some(table), name),
                _ => 0,
            },
            // One side can be enough for these to be true or false.
            Expr::Binary {
                left,
                op: BinaryOp::And | BinaryOp::Or,
                right,
            } => match self.needed_for_value(left) {
                0 => 0,
                left => left & self.needed_for_value(right),
            },
            Expr::Binary { left, op, right } if is_strict(*op) => {
                self.needed_for_value(left) | self.needed_for_value(right)
            }
            Expr::Unary { expr, .. } | Expr::Cast { expr, .. } => self.needed_for_value(expr),
            // A column with the name of its table, which the parser takes for the whole row.
            Expr::Case { .. } => marked(expr).map_or(0, |column| self.needed_for_value(column)),
            Expr::Between { expr, .. } => self.needed_for_value(expr),
            Expr::InList { expr, list, .. } if !list.is_empty() => self.needed_for_value(expr),
            Expr::Function {
                name,
                function_id: None,
                args,
                distinct: false,
                over: None,
                filter: None,
                order_by,
            } if order_by.is_empty() && is_strict_function(name) => {
                (args.iter()).fold(0, |all, e| all | self.needed_for_value(e))
            }
            _ => 0,
        }
    }

    /// The table that a column belongs to, if exactly one has a column with this name.
    fn place_of(&self, table: Option<&str>, name: &str) -> Places {
        let is_merged =
            |j: &Join| j.natural || j.using.iter().any(|c| c.eq_ignore_ascii_case(name));
        if table.is_none() && self.sel.joins.iter().any(is_merged) {
            return 0;
        }
        let may_be_it = |place: &usize| table.is_none_or(|t| may_be_named(self.factor(*place), t));
        let places: Vec<usize> = (0..self.columns.len()).filter(may_be_it).collect();
        // The columns of a view are not known without reading it.
        if !places.iter().any(|place| self.optional & (1 << place) != 0) {
            return 0;
        }
        let mut found = 0;
        for place in places {
            match (self.columns(place).count(table, name), found) {
                (0, _) => {}
                (1, 0) => found = 1 << place,
                _ => return 0,
            }
        }
        found
    }

    fn factor(&self, place: usize) -> &TableFactor {
        match place.checked_sub(1) {
            None => &self.sel.from[0],
            Some(join) => &self.sel.joins[join].right,
        }
    }

    fn columns(&self, place: usize) -> &Columns {
        self.columns[place].get_or_init(|| {
            let factor = self.factor(place);
            if let Ok(Some((name, table))) = self.session.plain_table(factor, self.ctes) {
                return Columns::Table(name.to_string(), table);
            }
            let describer = Describer::new(self.session, Some(self.ctes));
            let left = match is_lateral(factor) {
                true => describer.from(&self.sel.from, &self.sel.joins[..place - 1], None),
                false => Default::default(),
            };
            Columns::Other(describer.factor(factor, &left, None).0)
        })
    }
}

impl Columns {
    /// How many there are with this name.
    fn count(&self, table: Option<&str>, name: &str) -> usize {
        let is = |a: &str, b: &str| a.eq_ignore_ascii_case(b);
        match self {
            Self::Table(own, _) if table.is_some_and(|t| !is(own, t)) => 0,
            Self::Table(_, schema) => (schema.columns.iter())
                .filter(|c| is(&c.name, name))
                .count(),
            Self::Other(columns) => (columns.iter())
                .filter(|(own, column)| {
                    let is_in = |t| own.as_deref().is_some_and(|own| is(own, t));
                    is(column, name) && table.is_none_or(is_in)
                })
                .count(),
        }
    }
}

/// Is the result always NULL if one side is? Not for `||`, as arrays skip a NULL.
fn is_strict(op: BinaryOp) -> bool {
    !matches!(op, BinaryOp::And | BinaryOp::Or | BinaryOp::Concat)
}

/// Functions that are built in, always return NULL if any argument is NULL, and never change
/// anything.
fn is_strict_function(name: &str) -> bool {
    STRICT_FUNCTIONS.contains(&name.to_ascii_lowercase().as_str())
}

pub(super) const STRICT_FUNCTIONS: &[&str] = &[
    "abs",
    "btrim",
    "ceil",
    "ceiling",
    "char_length",
    "character_length",
    "date_part",
    "date_trunc",
    "extract",
    "floor",
    "left",
    "length",
    "lower",
    "ltrim",
    "md5",
    "octet_length",
    "position",
    "power",
    "replace",
    "right",
    "round",
    "rtrim",
    "sha224",
    "sha256",
    "sha384",
    "sha512",
    "split_part",
    "sqrt",
    "starts_with",
    "strpos",
    "substr",
    "substring",
    "trim",
    "trunc",
    "upper",
];
