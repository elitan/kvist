//! `WITH` queries that are used once run where they are used, like a subquery in `FROM`. So the
//! conditions there reach the tables inside, see `derived.rs`.

use super::derived::Purity;
use super::first_table::max_lookup_cost;
use super::*;
use crate::ctid::names_in;

/// Where a `WITH` query is used.
struct Place<'a> {
    select: &'a SelectStmt,
    factor: &'a TableFactor,
    /// The names of the `WITH` queries that are only known around that place.
    around: Vec<&'a str>,
}

fn same(a: &str, b: &str) -> bool {
    a.eq_ignore_ascii_case(b)
}

/// Is this the `WITH` query `name`, if that is known there?
fn is_named(factor: &TableFactor, name: &str) -> bool {
    matches!(factor, TableFactor::Table { schema: None, as_of: None, name: n, .. } if same(n, name))
}

/// Find `name` in a `FROM` that runs once: not in an expression, nor on the right side of `LATERAL`.
fn find<'a>(body: &'a SetExpr, name: &str, around: &mut Vec<&'a str>) -> Option<Place<'a>> {
    match body {
        SetExpr::Select(select) => (select.from.iter())
            .chain(select.joins.iter().map(|j| &j.right))
            .find_map(|factor| match factor {
                TableFactor::Subquery {
                    query,
                    lateral: false,
                    ..
                } => find_in_query(query, name, around),
                _ => is_named(factor, name).then(|| Place {
                    select,
                    factor,
                    around: around.clone(),
                }),
            }),
        SetExpr::Query(q) => find_in_query(q, name, around),
        SetExpr::Union { left, right, .. }
        | SetExpr::Intersect { left, right, .. }
        | SetExpr::Except { left, right, .. } => {
            find(left, name, around).or_else(|| find(right, name, around))
        }
        SetExpr::Values(_) => None,
    }
}

fn find_in_query<'a>(q: &'a Query, name: &str, around: &mut Vec<&'a str>) -> Option<Place<'a>> {
    let before = around.len();
    around.extend(q.with.iter().map(|cte| cte.name.as_str()));
    let place = find(&q.body, name, around);
    around.truncate(before);
    place
}

/// Put `new` where [`find`] finds `name`.
fn replace(body: &mut SetExpr, name: &str, new: &mut Option<TableFactor>) {
    match body {
        SetExpr::Select(select) => {
            let joined = select.joins.iter_mut().map(|j| &mut j.right);
            for factor in select.from.iter_mut().chain(joined) {
                if is_named(factor, name) {
                    if let Some(new) = new.take() {
                        *factor = new;
                    }
                } else if let TableFactor::Subquery {
                    query,
                    lateral: false,
                    ..
                } = factor
                {
                    replace(&mut query.body, name, new);
                }
            }
        }
        SetExpr::Query(q) => replace(&mut q.body, name, new),
        SetExpr::Union { left, right, .. }
        | SetExpr::Intersect { left, right, .. }
        | SetExpr::Except { left, right, .. } => {
            replace(left, name, new);
            replace(right, name, new);
        }
        SetExpr::Values(_) => {}
    }
}

fn column_name(e: &Expr) -> Option<&str> {
    match e {
        Expr::Identifier(name) => Some(name),
        Expr::CompoundIdent(parts) => parts.last().map(String::as_str),
        _ => None,
    }
}

impl Session {
    /// `query` with its `WITH` queries at the places where they are used, those for which that can
    /// help and gives the same result. `None` if there are none.
    #[inline(never)]
    pub(super) fn with_in_place(
        &self,
        query: &Query,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Option<Query>> {
        // The names in a recursive one can mean the query itself.
        if self.as_written.get() || self.needs_ctid.get() || query.recursive {
            return Ok(None);
        }
        // Moving a query does not change how often the names of the others are there.
        let (used, named) = names_in(query);
        let count = |names: &[&str], name: &str| names.iter().filter(|n| same(n, name)).count();
        let is_candidate = |cte: &Cte| {
            !cte.materialized
                && matches!(cte.body, CteBody::Query(_))
                && (count(&used, &cte.name), count(&named, &cte.name)) == (1, 1)
                && !self.reads_one_row(cte)
        };
        if !query.with.iter().any(is_candidate)
            // It can run a second time, see `run_as_written`.
            || !Purity::new(self).query(query)?
        {
            return Ok(None);
        }
        let mut changed: Option<Query> = None;
        // One can use those before it.
        for i in (0..query.with.len()).rev() {
            let now = changed.as_ref().unwrap_or(query);
            let cte = &now.with[i];
            if !is_candidate(cte) || !self.can_be_in_place(now, i, params, ctes)? {
                continue;
            }
            let now = changed.get_or_insert_with(|| query.clone());
            let cte = now.with.remove(i);
            let CteBody::Query(inner) = cte.body else {
                continue;
            };
            let later = now.with[i..].iter_mut().filter_map(|c| match &mut c.body {
                CteBody::Query(q) => Some(&mut q.body),
                _ => None,
            });
            let mut new = Some(TableFactor::Subquery {
                query: inner,
                alias: None,
                col_aliases: cte.columns,
                lateral: false,
            });
            for body in later.chain([&mut now.body]) {
                // The alias of the place stays.
                let place = find(body, &cte.name, &mut Vec::new());
                if let Some(TableFactor::Table { name, alias, .. }) = place.map(|p| p.factor)
                    && let Some(TableFactor::Subquery { alias: of_new, .. }) = &mut new
                {
                    *of_new = Some(alias.as_ref().unwrap_or(name).clone());
                    replace(body, &cte.name, &mut new);
                    break;
                }
            }
        }
        Ok(changed)
    }

    /// Run `changed`, or `query` if that fails.
    pub(super) fn exec_changed(
        &self,
        query: &Query,
        changed: &Query,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<QueryResult> {
        match self.exec_query_with_ctes(changed, params, ctes) {
            Ok(result) => Ok(result),
            Err(e) => {
                self.if_original_may_work(e)?;
                self.run_as_written(|| self.exec_query_with_ctes(query, params, ctes))
            }
        }
    }

    /// Can the `WITH` query `i` of `query` run where it is used? That is one place.
    fn can_be_in_place(
        &self,
        query: &Query,
        i: usize,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<bool> {
        let cte = &query.with[i];
        let CteBody::Query(inner) = &cte.body else {
            return Ok(false);
        };
        let mut place = None;
        for (k, later) in query.with.iter().enumerate().skip(i + 1) {
            if let CteBody::Query(q) = &later.body {
                let found = find_in_query(q, &cte.name, &mut Vec::new());
                place = place.or(found.map(|p| (k, p)));
            }
        }
        let in_body = || find(&query.body, &cte.name, &mut Vec::new());
        let Some((end, place)) = place.or_else(|| Some((query.with.len(), in_body()?))) else {
            return Ok(false);
        };
        // Every table in there has to be the same one at both places.
        for name in names_in(inner).0 {
            let last = |to: usize| query.with[..to].iter().rposition(|c| same(&c.name, name));
            if place.around.iter().any(|n| same(n, name)) || last(i) != last(end) {
                return Ok(false);
            }
            let is_known = last(i).is_some()
                || ctes.contains_key(&name.to_ascii_lowercase())
                || !is_system_name(None, name)
                    && (self.resolve_table_cached(None, name)?.is_some()
                        || self.find_view(None, name)?.is_some());
            if !is_known {
                return Ok(false);
            }
        }
        self.helps_in_place(&place, inner, params, ctes)
    }

    /// Will a condition or a `LIMIT` at this place reach what the query reads? If not, it is better to
    /// have its rows first, to find those of other tables by them.
    fn helps_in_place(
        &self,
        place: &Place<'_>,
        inner: &Query,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<bool> {
        let sel = place.select;
        let [first] = &sel.from[..] else {
            return Ok(false);
        };
        if sel.joins.is_empty() {
            return Ok(true);
        }
        let join = (sel.joins.iter()).find(|j| std::ptr::eq(&j.right, place.factor));
        let Some(join) = join else {
            return Ok(sel.where_clause.is_some());
        };
        if join.join_type == JoinType::Left {
            return Ok(true);
        }
        // Only the keys of a few rows are looked up.
        let Some((qual, table)) = self.plain_table(first, ctes)? else {
            return Ok(false);
        };
        let max = max_lookup_cost(self.rough_rows(&table)?);
        let plan = self.plan_early_scan(&table, qual, sel.where_clause.as_ref(), params, max, &[]);
        if !matches!(plan, Ok((_, true))) {
            return Ok(false);
        }
        // If the query finds few rows by its own conditions, these can find those of the first table.
        let SetExpr::Select(inner) = &inner.body else {
            return Ok(true);
        };
        let table = match inner.from.first() {
            Some(first) => self.plain_table(first, ctes)?,
            None => None,
        };
        let own = match table {
            Some((_, table)) => self.own_lookup_cost(&table, inner, params, max)?,
            None => None,
        };
        Ok(own.is_none())
    }

    /// Does it only look up one row of a table by its key? Then it is as fast at any place.
    fn reads_one_row(&self, cte: &Cte) -> bool {
        let CteBody::Query(q) = &cte.body else {
            return false;
        };
        let SetExpr::Select(sel) = &q.body else {
            return false;
        };
        let ([TableFactor::Table { schema, name, .. }], [], Some(condition)) =
            (&sel.from[..], &sel.joins[..], &sel.where_clause)
        else {
            return false;
        };
        let mut conjuncts = Vec::new();
        split_and_conjuncts(condition, &mut conjuncts);
        let is_constant = |e: &Expr| matches!(e, Expr::Literal(_) | Expr::Param(_));
        let is_given = |column: &str| {
            conjuncts.iter().any(|c| match c {
                Expr::Binary {
                    left,
                    op: BinaryOp::Eq,
                    right,
                } => {
                    let name = match (&**left, &**right) {
                        (e, value) | (value, e) if is_constant(value) => column_name(e),
                        _ => None,
                    };
                    name.is_some_and(|n| same(n, column))
                }
                _ => false,
            })
        };
        match self.resolve_table_cached(schema.as_deref(), name) {
            Ok(Some(table)) => {
                !table.primary_key.is_empty()
                    && (table.primary_key.iter()).all(|&c| is_given(&table.columns[c].name))
            }
            _ => false,
        }
    }
}
