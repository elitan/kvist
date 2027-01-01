//! Whether a statement uses system columns. Hardly any does, and scans are faster
//! without it. Every `match` names all fields, so that new syntax cannot be forgotten here.

use std::collections::BTreeSet;

use crate::ast::*;
use crate::same_names::star_parts;
use crate::types::DataType;

/// Where a statement or a query uses `ctid`.
#[derive(Clone, Default)]
pub(crate) struct CtidUse {
    pub(crate) anywhere: bool,
    pub(crate) xmin: bool,
    /// The tables it could be of, by the lower-case names they have in the query.
    tables: BTreeSet<String>,
    /// Not about `ctid`, but found on the way: a name with a schema, or one name twice in
    /// `FROM`. Both take [`crate::same_names::settle`].
    pub(crate) has_open_names: bool,
    /// Has a function in `FROM` (`TableFactor::Unnest` or `TableFactor::GenerateSeries`) whose
    /// bare table alias may refer to a single scalar output column under a different column name.
    pub(crate) has_from_func: bool,
}

impl CtidUse {
    pub(crate) fn may_be_of(&self, table: &str) -> bool {
        !self.tables.is_empty() && self.tables.contains(&table.to_ascii_lowercase())
    }

    fn only_open_names(self) -> Self {
        Self {
            has_open_names: self.has_open_names,
            has_from_func: self.has_from_func,
            ..Self::default()
        }
    }
}

/// Views are not included: they need their own check.
pub(crate) fn statement_uses_ctid(stmt: &Statement) -> CtidUse {
    let mut f = Finder::default();
    match stmt {
        Statement::Query(q) => f.query(q),
        Statement::CreateTableAs(ctas) => f.query(&ctas.query),
        Statement::CreateMaterializedView(mv) => f.query(&mv.query),
        Statement::Insert(i) => f.insert(i),
        Statement::Update(u) => f.update(u),
        Statement::Delete(d) => f.delete(d),
        Statement::Merge(m) => f.merge(m),
        Statement::Explain { inner, .. } => return statement_uses_ctid(inner),
        // They look for `ctid` themselves.
        Statement::CreateView { query, .. }
        | Statement::CopyToStdout {
            source: CopySource::Query(query),
            ..
        } => {
            f.query(query);
            return f.found.only_open_names();
        }
        Statement::Call(call) => {
            f.exprs(&call.args);
            return f.found.only_open_names();
        }
        _ => {}
    }
    f.found
}

pub(crate) fn query_uses_ctid(query: &Query) -> CtidUse {
    let mut f = Finder::default();
    f.query(query);
    f.found
}

/// For an expression that is not part of a query.
pub(crate) fn expr_uses_ctid(expr: &Expr) -> CtidUse {
    let mut f = Finder::default();
    f.expr(expr);
    f.found
}

/// Schema and name of the tables and views that a query reads as they are now, so not those with
/// `AS OF`. The names of its `WITH` queries are not included.
pub(crate) fn relations_in(query: &Query) -> Vec<(Option<String>, String)> {
    let mut f = Finder {
        relations: Some(Vec::new()),
        ..Finder::default()
    };
    f.query(query);
    f.relations.unwrap_or_default()
}

/// The names without a schema in any `FROM` of a query, and those of all its `WITH` queries, as often
/// as they are there.
pub(crate) fn names_in(query: &Query) -> (Vec<&str>, Vec<&str>) {
    let mut f = Finder::default();
    f.query(query);
    f.names
}

fn is_ctid(name: &str) -> bool {
    name.eq_ignore_ascii_case("ctid")
}

pub(crate) const SYSTEM_COLUMNS: [(&str, DataType); 6] = [
    ("ctid", DataType::Text),
    ("xmin", DataType::Xid),
    ("xmax", DataType::Xid),
    ("cmin", DataType::Int4),
    ("cmax", DataType::Int4),
    ("tableoid", DataType::Oid),
];

pub(crate) fn is_system_column(name: &str) -> bool {
    SYSTEM_COLUMNS
        .iter()
        .any(|(n, _)| n.eq_ignore_ascii_case(name))
}

pub(crate) fn reject_system_column_name(name: &str) -> crate::error::SqlResult<()> {
    if is_system_column(name) {
        return Err(crate::error::SqlError::Pg {
            code: "42701",
            message: format!("column name \"{name}\" conflicts with a system column name"),
        });
    }
    Ok(())
}

/// Only base tables have the contiguous block of hidden columns. A subquery
/// or RETURNING CTE can project a regular output column named xmin.
pub(crate) fn hidden(columns: &[(Option<String>, String)], i: usize) -> bool {
    let (table, name) = &columns[i];
    let Some(offset) = SYSTEM_COLUMNS.iter().position(|(n, _)| n == name) else {
        return false;
    };
    let Some(first) = i.checked_sub(offset) else {
        return false;
    };
    columns
        .get(first..first + SYSTEM_COLUMNS.len())
        .is_some_and(|group| {
            group
                .iter()
                .zip(SYSTEM_COLUMNS)
                .all(|((q, c), (n, _))| q == table && c == n)
        })
}

/// What a table goes by in a query.
struct Named<'a> {
    name: &'a str,
    is_table: bool,
}

#[derive(Default)]
struct Finder<'a> {
    found: CtidUse,
    /// The tables of the `SELECT` and of those around it.
    tables: Vec<Named<'a>>,
    /// The `WITH` queries in scope, and whether they have a column of their own called `ctid`.
    /// The last one with a name hides the others.
    named: Vec<(&'a str, bool)>,
    /// A plain `ctid` is such a column of a subquery in `FROM`, not the system column.
    shadowed: bool,
    /// What `relations_in` looks for.
    relations: Option<Vec<(Option<String>, String)>>,
    /// What `names_in` looks for.
    names: (Vec<&'a str>, Vec<&'a str>),
}

impl<'a> Finder<'a> {
    fn query(&mut self, q: &'a Query) {
        let Query {
            with,
            recursive,
            body,
            order_by,
            limit,
            offset,
            locking: _,
            id: _,
        } = q;
        let in_scope = self.named.len();
        self.with(with, *recursive);
        self.set_expr(body);
        // `ORDER BY` sees the tables of the `SELECT`. After a `UNION` it only sees its columns.
        let shadowed = match body {
            SetExpr::Select(s) => self.is_shadowed(&s.from, &s.joins),
            _ => true,
        };
        let outer = std::mem::replace(&mut self.shadowed, shadowed);
        let outer_tables = self.tables.len();
        if let SetExpr::Select(s) = body {
            self.add_tables(&s.from, &s.joins, outer_tables);
        }
        self.order_by(order_by);
        self.exprs(limit);
        self.exprs(offset);
        self.tables.truncate(outer_tables);
        self.shadowed = outer;
        self.named.truncate(in_scope);
    }

    fn with(&mut self, with: &'a [Cte], recursive: bool) {
        for Cte {
            name,
            columns,
            body,
            materialized: _,
        } in with
        {
            self.names.1.push(name);
            let has_ctid = match body {
                CteBody::Query(q) => has_ctid_column(&q.body, columns),
                CteBody::Insert(i) => names_ctid(&i.returning, columns),
                CteBody::Update(u) => names_ctid(&u.returning, columns),
                CteBody::Delete(d) => names_ctid(&d.returning, columns),
            };
            // Only a recursive query can read itself.
            if recursive {
                self.named.push((name, has_ctid));
            }
            match body {
                CteBody::Query(q) => self.query(q),
                CteBody::Insert(i) => self.insert(i),
                CteBody::Update(u) => self.update(u),
                CteBody::Delete(d) => self.delete(d),
            }
            if !recursive {
                self.named.push((name, has_ctid));
            }
        }
    }

    fn set_expr(&mut self, body: &'a SetExpr) {
        match body {
            SetExpr::Select(s) => self.select(s),
            SetExpr::Query(q) => self.query(q),
            SetExpr::Union {
                left,
                right,
                all: _,
            }
            | SetExpr::Intersect {
                left,
                right,
                all: _,
            }
            | SetExpr::Except {
                left,
                right,
                all: _,
            } => {
                self.set_expr(left);
                self.set_expr(right);
            }
            SetExpr::Values(rows) => rows.iter().for_each(|r| self.exprs(r)),
        }
    }

    fn select(&mut self, s: &'a SelectStmt) {
        let SelectStmt {
            distinct: _,
            distinct_on,
            projection,
            from,
            joins,
            where_clause,
            group_by,
            group_by_distinct: _,
            having,
        } = s;
        let shadowed = self.is_shadowed(from, joins);
        let outer = std::mem::replace(&mut self.shadowed, shadowed);
        let outer_tables = self.tables.len();
        self.add_tables(from, joins, outer_tables);
        self.exprs(distinct_on);
        self.items(projection);
        self.tables(from, joins);
        self.exprs(where_clause);
        for g in group_by {
            g.for_each_expr(&mut |e| self.expr(e));
        }
        self.exprs(having);
        self.tables.truncate(outer_tables);
        self.shadowed = outer;
    }

    fn insert(&mut self, i: &'a InsertStmt) {
        let InsertStmt {
            with,
            recursive,
            schema: _,
            table: _,
            alias: _,
            columns: _,
            overriding: _,
            source,
            on_conflict,
            returning,
        } = i;
        let in_scope = self.named.len();
        self.with(with, *recursive);
        match source {
            InsertSource::Values(rows) => rows.iter().for_each(|r| self.exprs(r)),
            InsertSource::Query(q) => self.query(q),
            InsertSource::DefaultValues => {}
        }
        if let Some(OnConflict {
            constraint_name: _,
            target_columns: _,
            target_where,
            action,
        }) = on_conflict
        {
            self.exprs(target_where);
            match action {
                OnConflictAction::DoNothing => {}
                OnConflictAction::DoUpdate {
                    assignments,
                    where_clause,
                } => {
                    self.exprs(assignments.iter().map(|(_, e)| e));
                    self.exprs(where_clause);
                }
            }
        }
        self.items(returning);
        self.named.truncate(in_scope);
    }

    fn update(&mut self, u: &'a UpdateStmt) {
        let UpdateStmt {
            with,
            recursive,
            schema: _,
            table,
            alias,
            assignments,
            from,
            from_joins,
            where_clause,
            returning,
        } = u;
        let in_scope = self.named.len();
        self.with(with, *recursive);
        let outer_tables = self.tables.len();
        self.add_table(table, alias, outer_tables);
        self.add_tables(from, from_joins, outer_tables);
        self.exprs(assignments.iter().map(|(_, e)| e));
        self.tables(from, from_joins);
        self.exprs(where_clause);
        self.items(returning);
        self.tables.truncate(outer_tables);
        self.named.truncate(in_scope);
    }

    fn delete(&mut self, d: &'a DeleteStmt) {
        let DeleteStmt {
            with,
            recursive,
            schema: _,
            table,
            alias,
            using,
            using_joins,
            where_clause,
            returning,
        } = d;
        let in_scope = self.named.len();
        self.with(with, *recursive);
        let outer_tables = self.tables.len();
        self.add_table(table, alias, outer_tables);
        self.add_tables(using, using_joins, outer_tables);
        self.tables(using, using_joins);
        self.exprs(where_clause);
        self.items(returning);
        self.tables.truncate(outer_tables);
        self.named.truncate(in_scope);
    }

    fn merge(&mut self, m: &'a MergeStmt) {
        let MergeStmt {
            with,
            recursive,
            schema: _,
            table,
            alias,
            source,
            on,
            clauses,
            returning,
        } = m;
        let in_scope = self.named.len();
        self.with(with, *recursive);
        let outer_tables = self.tables.len();
        self.add_table(table, alias, outer_tables);
        let sources = std::slice::from_ref(source);
        self.add_tables(sources, &[], outer_tables);
        self.tables(sources, &[]);
        self.expr(on);
        for MergeWhenClause {
            match_kind: _,
            condition,
            action,
        } in clauses
        {
            self.exprs(condition);
            match action {
                MergeAction::Update { assignments } => {
                    self.exprs(assignments.iter().map(|(_, e)| e));
                }
                MergeAction::Insert {
                    columns: _,
                    overriding: _,
                    values,
                } => {
                    if let Some(vals) = values {
                        self.exprs(vals);
                    }
                }
                MergeAction::Delete | MergeAction::DoNothing => {}
            }
        }
        self.items(returning);
        self.tables.truncate(outer_tables);
        self.named.truncate(in_scope);
    }

    /// The tables of the same query start at `query`.
    fn add(&mut self, name: &'a str, is_table: bool, query: usize) {
        let mut others = self.tables[query..].iter();
        self.found.has_open_names |= others.any(|t| t.name.eq_ignore_ascii_case(name));
        self.tables.push(Named { name, is_table });
    }

    fn add_table(&mut self, name: &'a str, alias: &'a Option<String>, query: usize) {
        self.add(alias.as_deref().unwrap_or(name), true, query);
    }

    fn add_tables(&mut self, from: &'a [TableFactor], joins: &'a [Join], query: usize) {
        for t in from.iter().chain(joins.iter().map(|j| &j.right)) {
            match t {
                TableFactor::Table { name, alias, .. } => self.add_table(name, alias, query),
                TableFactor::Subquery { alias, .. }
                | TableFactor::GenerateSeries { alias, .. }
                | TableFactor::Unnest { alias, .. } => {
                    if let Some((from, joins)) = t.as_joins() {
                        // `(a JOIN b ON ..)`
                        self.add_tables(from, joins, query);
                    } else if let Some(alias) = alias {
                        self.add(alias, false, query);
                    }
                }
            }
        }
    }

    /// A system column without the name of a table. Only `ctid` depends on full-scan position.
    fn found_plain(&mut self, positional: bool) {
        self.found.anywhere = true;
        if positional {
            let tables = self.tables.iter().filter(|t| t.is_table);
            (self.found.tables).extend(tables.map(|t| t.name.to_ascii_lowercase()));
        }
    }

    fn tables(&mut self, from: &'a [TableFactor], joins: &'a [Join]) {
        from.iter().for_each(|t| self.table(t));
        for Join {
            join_type: _,
            right,
            on,
            using,
            natural: _,
        } in joins
        {
            self.table(right);
            self.exprs(on);
            self.found.xmin |= using.iter().any(|c| c.eq_ignore_ascii_case("xmin"));
            if using.iter().any(|c| is_system_column(c)) {
                self.found_plain(using.iter().any(|c| is_ctid(c)));
            }
        }
    }

    fn table(&mut self, t: &'a TableFactor) {
        match t {
            TableFactor::Table {
                schema,
                name,
                as_of,
                alias: _,
            } => {
                if schema.is_none() {
                    self.names.0.push(name);
                }
                if let Some(relations) = &mut self.relations
                    && as_of.is_none()
                    && !(schema.is_none()
                        && self.named.iter().any(|(n, _)| n.eq_ignore_ascii_case(name)))
                {
                    relations.push((schema.clone(), name.clone()));
                }
            }
            TableFactor::Subquery {
                query,
                alias: _,
                col_aliases: _,
                lateral: _,
            } => self.query(query),
            TableFactor::GenerateSeries {
                start,
                stop,
                step,
                alias: _,
                column: _,
                lateral: _,
            } => {
                self.found.has_from_func = true;
                self.expr(start);
                self.expr(stop);
                self.exprs(step);
            }
            TableFactor::Unnest {
                exprs,
                is_call: _,
                without_unnest: _,
                with_ordinality: _,
                alias: _,
                col_aliases: _,
                col_defs: _,
                lateral: _,
            } => {
                self.found.has_from_func = true;
                self.exprs(exprs);
            }
        }
    }

    /// Whether something in `FROM` has its own column called `ctid`.
    fn is_shadowed(&self, from: &[TableFactor], joins: &[Join]) -> bool {
        (from.iter().chain(joins.iter().map(|j| &j.right))).any(|t| match t {
            TableFactor::Table {
                schema: None, name, ..
            } => {
                let mut innermost_first = self.named.iter().rev();
                innermost_first
                    .find(|(n, _)| n.eq_ignore_ascii_case(name))
                    .is_some_and(|(_, has_ctid)| *has_ctid)
            }
            TableFactor::Subquery {
                query, col_aliases, ..
            } => has_ctid_column(&query.body, col_aliases),
            TableFactor::Unnest {
                col_aliases,
                col_defs,
                ..
            } => {
                col_aliases.iter().any(|c| is_ctid(c)) || col_defs.iter().any(|f| is_ctid(&f.name))
            }
            TableFactor::GenerateSeries { column, .. } => column.as_deref().is_some_and(is_ctid),
            TableFactor::Table { .. } => false,
        })
    }

    fn items(&mut self, items: &'a [SelectItem]) {
        for item in items {
            match item {
                SelectItem::Wildcard => {}
                SelectItem::QualifiedWildcard(table) => {
                    self.found.has_open_names |= star_parts(table).len() > 1;
                }
                SelectItem::Expr { expr, alias: _ } => self.expr(expr),
            }
        }
    }

    fn order_by(&mut self, order_by: &'a [OrderByExpr]) {
        for OrderByExpr {
            expr,
            asc: _,
            nulls_first: _,
        } in order_by
        {
            self.expr(expr);
        }
    }

    fn exprs(&mut self, exprs: impl IntoIterator<Item = &'a Expr>) {
        exprs.into_iter().for_each(|e| self.expr(e));
    }

    fn expr(&mut self, e: &'a Expr) {
        match e {
            Expr::Identifier(name) => {
                self.found.xmin |= name.eq_ignore_ascii_case("xmin");
                if (!self.shadowed || !is_ctid(name)) && is_system_column(name) {
                    self.found_plain(is_ctid(name));
                }
            }
            Expr::CompoundIdent(parts) => {
                self.found.has_open_names |= parts.len() > 2;
                if let [.., table, name] = &parts[..]
                    && is_system_column(name)
                {
                    self.found.xmin |= name.eq_ignore_ascii_case("xmin");
                    self.found.anywhere = true;
                    if is_ctid(name) {
                        self.found.tables.insert(table.to_ascii_lowercase());
                    }
                }
            }
            Expr::Literal(_) | Expr::Param(_) | Expr::Wildcard | Expr::Default => {}
            Expr::Binary { left, op: _, right } => {
                self.expr(left);
                self.expr(right);
            }
            Expr::Unary { op: _, expr }
            | Expr::Field { expr, name: _ }
            | Expr::IsNull { expr, negated: _ }
            | Expr::Cast {
                expr,
                data_type: _,
                numeric_precision: _,
                numeric_scale: _,
                type_name: _,
                implicit: _,
                is_domain: _,
            } => self.expr(expr),
            Expr::Between {
                expr,
                low,
                high,
                negated: _,
            } => {
                self.expr(expr);
                self.expr(low);
                self.expr(high);
            }
            Expr::InList {
                expr,
                list,
                negated: _,
            } => {
                self.expr(expr);
                self.exprs(list);
            }
            Expr::InSubquery {
                expr,
                subquery,
                negated: _,
            } => {
                self.expr(expr);
                self.query(subquery);
            }
            Expr::AnyAll {
                expr,
                op: _,
                all: _,
                right,
            } => {
                self.expr(expr);
                self.expr(right);
            }
            Expr::Subscript { expr, index } => {
                self.expr(expr);
                self.expr(index);
            }
            Expr::Exists {
                subquery,
                negated: _,
            } => self.query(subquery),
            Expr::Subquery(q) => self.query(q),
            Expr::Case {
                operand,
                when_then,
                else_expr,
            } => {
                self.exprs(operand.as_deref());
                for (when, then) in when_then {
                    self.expr(when);
                    self.expr(then);
                }
                self.exprs(else_expr.as_deref());
            }
            Expr::Function {
                name: _,
                function_id: _,
                args,
                distinct: _,
                over,
                filter,
                order_by,
            } => {
                self.exprs(args);
                if let Some(WindowSpec {
                    name: _,
                    partition_by,
                    order_by,
                    frame,
                }) = over
                {
                    self.exprs(partition_by);
                    self.order_by(order_by);
                    for bound in frame.iter().flat_map(|f| [&f.start, &f.end]) {
                        match bound {
                            FrameBound::Preceding(e) | FrameBound::Following(e) => self.expr(e),
                            FrameBound::UnboundedPreceding
                            | FrameBound::CurrentRow
                            | FrameBound::UnboundedFollowing => {}
                        }
                    }
                }
                self.exprs(filter.as_deref());
                self.order_by(order_by);
            }
            Expr::ArrayLiteral(items) | Expr::Grouping(items) => self.exprs(items),
        }
    }
}

/// Whether the result has a column called `ctid`. The first `SELECT` of a `UNION` names them,
/// and `renamed` gives the first columns another name.
fn has_ctid_column(body: &SetExpr, renamed: &[String]) -> bool {
    match body {
        SetExpr::Select(s) => names_ctid(&s.projection, renamed),
        SetExpr::Query(q) => has_ctid_column(&q.body, renamed),
        SetExpr::Union { left, .. }
        | SetExpr::Intersect { left, .. }
        | SetExpr::Except { left, .. } => has_ctid_column(left, renamed),
        SetExpr::Values(_) => names_ctid(&[], renamed),
    }
}

fn names_ctid(items: &[SelectItem], renamed: &[String]) -> bool {
    let mut others = items.iter().skip(renamed.len());
    renamed.iter().any(|c| is_ctid(c))
        || others.any(|item| match item {
            SelectItem::Expr {
                alias: Some(alias), ..
            } => is_ctid(alias),
            SelectItem::Expr { expr, alias: None } => is_named_ctid(expr),
            SelectItem::Wildcard | SelectItem::QualifiedWildcard(_) => false,
        })
}

fn is_named_ctid(expr: &Expr) -> bool {
    match expr {
        Expr::Identifier(name) => is_ctid(name),
        Expr::CompoundIdent(parts) => parts.last().is_some_and(|c| is_ctid(c)),
        Expr::Cast { expr, .. } => is_named_ctid(expr),
        _ => false,
    }
}

#[cfg(test)]
thread_local! {
    /// How many values of `ctid` were made.
    pub(crate) static VALUES_MADE: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use kvist_store::{KvistStore, SimIo, StoreConfig, SystemClock};

    use super::VALUES_MADE;
    use crate::Session;

    /// A `ctid` is a text for each row, also for each one that a join, a sort or `GROUP BY` keeps.
    #[test]
    fn only_queries_that_use_ctid_make_it() {
        let io = || Arc::new(SimIo::new());
        let store =
            KvistStore::open_with_io(io(), io(), Arc::new(SystemClock), StoreConfig::default());
        let mut s = Session::new(store.unwrap(), "main");
        s.execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, a INT); CREATE TABLE u (id INT, a INT);
             INSERT INTO t SELECT i, i % 7 FROM generate_series(1, 50) i;
             INSERT INTO u SELECT i, i % 7 FROM generate_series(1, 50) i;
             CREATE VIEW v AS SELECT * FROM u; CREATE VIEW c AS SELECT ctid AS c, a FROM u",
        )
        .unwrap();
        let mut made = |sql: &str| {
            VALUES_MADE.set(0);
            (s.execute_sql(sql)).unwrap_or_else(|e| panic!("{sql}: {e}"));
            VALUES_MADE.get()
        };
        for sql in [
            "SELECT * FROM t",
            "SELECT * FROM u",
            "SELECT u FROM u",
            "SELECT * FROM t ORDER BY a, id",
            "SELECT a, count(DISTINCT id) FROM u GROUP BY a",
            "SELECT * FROM t JOIN u ON u.id = t.a",
            "SELECT * FROM t LEFT JOIN u ON u.id > t.a, v",
            "SELECT * FROM t WHERE EXISTS (SELECT FROM u WHERE u.id = t.a AND u.a <> t.id)",
            "SELECT * FROM t FOR UPDATE",
            "UPDATE t SET a = u.a FROM u WHERE u.id = t.id",
            "DELETE FROM t USING u WHERE u.id = t.id AND u.id = 1",
        ] {
            assert_eq!(made(sql), 0, "{sql}");
        }
        for sql in [
            "SELECT ctid FROM u",
            "SELECT * FROM u ORDER BY ctid",
            "SELECT t.a, (SELECT max(ctid) FROM u) FROM t",
            "SELECT * FROM c",
            // Without a primary key, rows are locked by it.
            "SELECT * FROM u FOR UPDATE",
        ] {
            assert!(made(sql) >= 50, "{sql}");
        }
    }
}
