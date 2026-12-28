//! What `schema.table.column` refers to, and tables of the same name in one statement.
//!
//! Everything that runs a statement knows the tables in it by one name, and so it could not tell
//! `sales.orders` from `archive.orders`. Before a statement with such names runs, [`settle`] checks
//! the schemas in them and leaves them out. Only if other things in the statement have the same name
//! as a table, it gives the table an alias of its own. A name that it can't assign is an error.
//! Nothing after it accepts a name with a schema.

use std::collections::{HashMap, HashSet};

use crate::ast::*;
use crate::error::{SqlError, SqlResult};
use crate::executor::{default_expr_name, for_each_child, for_each_child_mut};

/// In an alias that nobody wrote, before and after the schema that follows the name of the table. SQL
/// can't have it.
const MARK: &str = "\0/";

/// How an error or a plan shows the name of a table.
pub(crate) fn shown(name: &str) -> &str {
    match name.split_once(MARK) {
        Some((table, _)) if !table.is_empty() => table,
        _ => name,
    }
}

pub(crate) fn is_hidden(alias: &str) -> bool {
    shown(alias).len() < alias.len()
}

/// A text for the user, in which a table goes by the name that it was written with.
pub(crate) fn without_marks(text: &str) -> String {
    text.split(MARK).step_by(2).collect()
}

/// `schema.table.*` in a select list, whose schema has to be kept until [`settle`].
pub(crate) fn star_with_schema(table: &[String]) -> String {
    table.iter().flat_map(|part| [MARK, part]).collect()
}

/// The parts of the name in [`SelectItem::QualifiedWildcard`].
pub(crate) fn star_parts(name: &str) -> Vec<&str> {
    match name.strip_prefix(MARK) {
        Some(parts) => parts.split(MARK).collect(),
        None => vec![name],
    }
}

/// What the names in a statement can only be settled with.
pub(crate) trait Tables {
    fn database(&self) -> SqlResult<&str>;
    /// The schema of a table that is written without one. `None` if it is no table of a schema.
    fn schema_of(&self, table: &str) -> SqlResult<Option<String>>;
    /// The names of the columns of something in `FROM`, or `None` if they are not known. It can read
    /// the queries in `ctes`, whose flag tells if that one may read itself.
    fn columns(&self, of: &TableFactor, ctes: &[(Cte, bool)]) -> SqlResult<Option<Vec<String>>>;
    /// May a name with a schema mean the only table that has the name, if its schema is not known?
    fn trusts_schemas(&self) -> bool {
        false
    }
}

/// For the parser, which only settles what is certain without the tables.
pub(crate) struct Unknown;

fn unknown() -> SqlError {
    SqlError::feature_not_supported("a table of the same name as another one without an alias")
}

impl Tables for Unknown {
    fn database(&self) -> SqlResult<&str> {
        Err(unknown())
    }
    fn schema_of(&self, _: &str) -> SqlResult<Option<String>> {
        Err(unknown())
    }
    fn columns(&self, _: &TableFactor, _: &[(Cte, bool)]) -> SqlResult<Option<Vec<String>>> {
        Err(unknown())
    }
}

/// For the query of a view as an older version stored it. That version did not look at schemas.
pub(crate) struct Stored;

impl Tables for Stored {
    fn database(&self) -> SqlResult<&str> {
        Unknown.database()
    }
    fn schema_of(&self, table: &str) -> SqlResult<Option<String>> {
        Unknown.schema_of(table)
    }
    fn columns(&self, of: &TableFactor, ctes: &[(Cte, bool)]) -> SqlResult<Option<Vec<String>>> {
        Unknown.columns(of, ctes)
    }
    fn trusts_schemas(&self) -> bool {
        true
    }
}

#[derive(Clone, PartialEq, Eq, Hash)]
enum Of {
    /// A table without an alias, by its lower-case schema.
    Schema(String),
    /// A table without an alias, which only a session can find.
    Unknown,
    /// Something that has no schema or goes by an alias.
    Other,
}

/// An item of `FROM`, or the target of a write.
struct Item {
    name: String,
    of: Of,
    /// What has its columns, and how many `WITH` queries that can read. Only if somebody could ask.
    source: Option<(TableFactor, usize)>,
    /// How the names in the settled statement call it.
    new: String,
}

impl Item {
    fn is(&self, name: &str) -> bool {
        self.name.eq_ignore_ascii_case(name)
    }
}

struct Settler<'a> {
    tables: &'a dyn Tables,
    /// The `WITH` queries in scope, and whether they may read themselves.
    ctes: Vec<(Cte, bool)>,
    /// The items of the query and of those around it.
    scopes: Vec<Vec<Item>>,
    /// All that go by a name in the statement, in lower case.
    seen: HashMap<String, HashSet<Of>>,
    /// Whether `seen` is complete, so that names can be settled.
    is_ready: bool,
}

/// Settle a single-table statement with an explicit schema in place, without cloning or allocating.
/// Returns `false` if the statement needs the general settler.
pub(crate) fn settle_single_table(stmt: &mut Statement) -> bool {
    let (schema, table) = match stmt {
        Statement::Query(Query {
            with,
            body: SetExpr::Select(sel),
            ..
        }) if with.is_empty() && sel.joins.is_empty() => match &sel.from[..] {
            [
                TableFactor::Table {
                    schema: Some(s),
                    name: t,
                    alias: None,
                    ..
                },
            ] => (s.clone(), t.clone()),
            _ => return false,
        },
        Statement::Update(UpdateStmt {
            with,
            schema: Some(s),
            table: t,
            alias: None,
            from,
            from_joins,
            ..
        }) if with.is_empty() && from.is_empty() && from_joins.is_empty() => (s.clone(), t.clone()),
        Statement::Delete(DeleteStmt {
            with,
            schema: Some(s),
            table: t,
            alias: None,
            using,
            using_joins,
            ..
        }) if with.is_empty() && using.is_empty() && using_joins.is_empty() => {
            (s.clone(), t.clone())
        }
        _ => return false,
    };
    let mut check = SingleTableVisit::Check {
        schema: &schema,
        table: &table,
        ok: true,
    };
    check.statement(stmt);
    if !matches!(check, SingleTableVisit::Check { ok: true, .. }) {
        return false;
    }
    SingleTableVisit::Strip { table: &table }.statement(stmt);
    true
}

enum SingleTableVisit<'a> {
    Check {
        schema: &'a str,
        table: &'a str,
        ok: bool,
    },
    Strip {
        table: &'a str,
    },
}

impl SingleTableVisit<'_> {
    fn items(&mut self, list: &mut [SelectItem]) {
        for item in list {
            match item {
                SelectItem::Wildcard => {}
                SelectItem::QualifiedWildcard(name) => match self {
                    Self::Check { schema, table, ok } => {
                        *ok = *ok && can_strip_star(name, schema, table);
                    }
                    Self::Strip { table } => {
                        if star_parts(name).len() > 1 {
                            *name = (*table).to_string();
                        }
                    }
                },
                SelectItem::Expr { expr, .. } => self.expr(expr),
            }
        }
    }

    fn expr(&mut self, expr: &mut Expr) {
        match self {
            Self::Check { schema, table, ok } => {
                *ok = *ok && can_strip_expr(expr, schema, table);
            }
            Self::Strip { .. } => strip_expr(expr),
        }
    }

    fn statement(&mut self, stmt: &mut Statement) {
        match stmt {
            Statement::Query(Query {
                with: _,
                recursive: _,
                body: SetExpr::Select(sel),
                order_by,
                limit,
                offset,
                locking: _,
                id: _,
            }) => {
                let SelectStmt {
                    distinct: _,
                    distinct_on,
                    projection,
                    from: _,
                    joins: _,
                    where_clause,
                    group_by: _,
                    group_by_distinct: _,
                    having,
                } = &mut **sel;
                self.items(projection);
                distinct_on.iter_mut().for_each(|e| self.expr(e));
                where_clause.iter_mut().for_each(|e| self.expr(e));
                having.iter_mut().for_each(|e| self.expr(e));
                sel.for_each_group_expr_mut(&mut |e| self.expr(e));
                order_by.iter_mut().for_each(|o| self.expr(&mut o.expr));
                limit.iter_mut().for_each(|e| self.expr(e));
                offset.iter_mut().for_each(|e| self.expr(e));
            }
            Statement::Update(UpdateStmt {
                with: _,
                recursive: _,
                schema: _,
                table: _,
                alias: _,
                assignments,
                from: _,
                from_joins: _,
                where_clause,
                returning,
            }) => {
                assignments.iter_mut().for_each(|(_, e)| self.expr(e));
                where_clause.iter_mut().for_each(|e| self.expr(e));
                self.items(returning);
            }
            Statement::Delete(DeleteStmt {
                with: _,
                recursive: _,
                schema: _,
                table: _,
                alias: _,
                using: _,
                using_joins: _,
                where_clause,
                returning,
            }) => {
                where_clause.iter_mut().for_each(|e| self.expr(e));
                self.items(returning);
            }
            _ => {}
        }
    }
}

fn can_strip_star(name: &str, schema: &str, table: &str) -> bool {
    match star_parts(name).as_slice() {
        [_] => true,
        [s, t] => s.eq_ignore_ascii_case(schema) && t.eq_ignore_ascii_case(table),
        _ => false,
    }
}

fn can_strip_expr(expr: &Expr, schema: &str, table: &str) -> bool {
    match expr {
        Expr::Subquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. } => false,
        Expr::CompoundIdent(parts) if parts.len() > 2 => matches!(
            parts.as_slice(),
            [s, t, _] if s.eq_ignore_ascii_case(schema) && t.eq_ignore_ascii_case(table)
        ),
        _ => {
            let mut ok = true;
            for_each_child(expr, &mut |e| ok = ok && can_strip_expr(e, schema, table));
            ok
        }
    }
}

fn strip_expr(expr: &mut Expr) {
    if let Expr::CompoundIdent(parts) = expr
        && parts.len() == 3
    {
        parts.remove(0);
        return;
    }
    for_each_child_mut(expr, &mut strip_expr);
}

/// Settle the names in `stmt`. After an error it is not complete.
pub(crate) fn settle(stmt: &mut Statement, tables: &dyn Tables) -> SqlResult<()> {
    settle_with(tables, &mut |s| s.statement(stmt))
}

pub(crate) fn settle_query(query: &mut Query, tables: &dyn Tables) -> SqlResult<()> {
    settle_with(tables, &mut |s| s.query(query))
}

/// The same for an expression that is not part of a statement.
pub(crate) fn settle_expr(expr: &mut Expr, tables: &dyn Tables) -> SqlResult<()> {
    settle_with(tables, &mut |s| s.expr(expr))
}

fn settle_with(
    tables: &dyn Tables,
    visit: &mut dyn FnMut(&mut Settler<'_>) -> SqlResult<()>,
) -> SqlResult<()> {
    let mut s = Settler {
        tables,
        ctes: Vec::new(),
        scopes: Vec::new(),
        seen: HashMap::new(),
        is_ready: false,
    };
    visit(&mut s)?;
    if (s.seen.values()).any(|of| of.len() > 1 && of.contains(&Of::Unknown)) {
        return Err(unknown());
    }
    s.is_ready = true;
    visit(&mut s)
}

/// Settle the names in what belongs to `table` itself, like a `CHECK`. Without a `schema`, any is
/// fine: that is for what an older version stored.
pub(crate) fn settle_own(
    expr: &mut Expr,
    database: Option<&str>,
    schema: Option<&str>,
    table: &str,
) -> SqlResult<()> {
    if let Expr::CompoundIdent(parts) = expr
        && let [db @ .., of, name, _] = &parts[..]
    {
        if let Some(current) = database {
            check_database(db, parts, current)?;
        }
        let is_other = schema.is_some_and(|s| !of.eq_ignore_ascii_case(s));
        if is_other || !name.eq_ignore_ascii_case(table) {
            return Err(SqlError::missing_from_clause(name));
        }
        parts.drain(..parts.len() - 2);
    }
    let mut res = Ok(());
    for_each_child_mut(expr, &mut |e| {
        if res.is_ok() {
            res = settle_own(e, database, schema, table);
        }
    });
    res
}

fn check_database(database: &[String], parts: &[String], current: &str) -> SqlResult<()> {
    match database {
        [] => Ok(()),
        [name] if name.eq_ignore_ascii_case(current) => Ok(()),
        [_] => Err(SqlError::feature_not_supported(format!(
            "cross-database references are not implemented: {}",
            parts.join(".")
        ))),
        _ => Err(SqlError::syntax(format!(
            "improper qualified name (too many dotted names): {}",
            parts.join(".")
        ))),
    }
}

/// The table that `stmt` makes or changes, and the expressions in it that are about its rows.
#[allow(clippy::type_complexity)]
pub(crate) fn own_exprs(stmt: &mut Statement) -> Option<(Option<String>, String, Vec<&mut Expr>)> {
    fn of_column(col: &mut ColumnDef) -> impl Iterator<Item = &mut Expr> {
        (col.check_expr.iter_mut()).chain(&mut col.generated_expr)
    }
    fn of_constraint(constraint: &mut TableConstraint) -> Option<&mut Expr> {
        match constraint {
            TableConstraint::Check { expr, .. } => Some(expr),
            _ => None,
        }
    }
    Some(match stmt {
        Statement::CreateTable(ct) => {
            let of_columns = ct.columns.iter_mut().flat_map(of_column);
            let constraints = ct.table_constraints.iter_mut().filter_map(of_constraint);
            let exprs = of_columns.chain(constraints).collect();
            (ct.schema.clone(), ct.name.clone(), exprs)
        }
        Statement::CreateIndex(ci) => {
            let exprs = ci.expressions.iter_mut().chain(&mut ci.where_clause);
            (ci.schema.clone(), ci.table.clone(), exprs.collect())
        }
        Statement::AlterTable {
            schema,
            name,
            actions,
            ..
        } => {
            let mut exprs = Vec::new();
            for action in actions {
                match action {
                    AlterTableAction::AddColumn {
                        col, constraints, ..
                    } => {
                        exprs.extend(of_column(col));
                        exprs.extend(constraints.iter_mut().filter_map(of_constraint));
                    }
                    AlterTableAction::AlterColumnSetExpression { expr, .. } => exprs.push(expr),
                    AlterTableAction::AlterColumnType { using, .. } => exprs.extend(using),
                    AlterTableAction::AddConstraint(c) => exprs.extend(of_constraint(c)),
                    _ => {}
                }
            }
            (schema.clone(), name.clone(), exprs)
        }
        _ => return None,
    })
}

impl Settler<'_> {
    fn statement(&mut self, stmt: &mut Statement) -> SqlResult<()> {
        match stmt {
            Statement::Query(q) => self.query(q),
            Statement::CreateTableAs(ctas) => self.query(&mut ctas.query),
            Statement::CreateMaterializedView(mv) => self.query(&mut mv.query),
            Statement::CreateView { query, .. } => self.query(query),
            Statement::CopyToStdout {
                source: CopySource::Query(q),
                ..
            } => self.query(q),
            Statement::Insert(s) => self.insert(s),
            Statement::Update(s) => self.update(s),
            Statement::Delete(s) => self.delete(s),
            Statement::Merge(s) => self.merge(s),
            Statement::Explain { inner, .. } => self.statement(inner),
            Statement::Call(call) => self.exprs(&mut call.args),
            _ => Ok(()),
        }
    }

    fn query(&mut self, q: &mut Query) -> SqlResult<()> {
        let outer = self.ctes.len();
        self.with(&mut q.with, q.recursive)?;
        self.scopes.push(Vec::new());
        let mut outputs = Vec::new();
        if let SetExpr::Select(sel) = &mut q.body {
            outputs = self.select(sel)?;
            if let (Some(locking), Some(scope)) = (&mut q.locking, self.scopes.last()) {
                // A name locks all tables that have it.
                let written = std::mem::take(&mut locking.of_tables);
                locking.of_tables = (written.into_iter())
                    .flat_map(|table| {
                        let named = scope.iter().filter(|i| i.is(&table));
                        let new: Vec<_> = named.map(|i| i.new.clone()).collect();
                        if new.is_empty() { vec![table] } else { new }
                    })
                    .collect();
            }
        } else {
            self.body(&mut q.body)?;
        }
        for o in &mut q.order_by {
            self.key(&mut o.expr, &outputs)?;
        }
        self.scopes.pop();
        self.exprs(q.limit.iter_mut().chain(&mut q.offset))?;
        self.ctes.truncate(outer);
        Ok(())
    }

    fn with(&mut self, with: &mut [Cte], recursive: bool) -> SqlResult<()> {
        for cte in with {
            if recursive {
                self.ctes.push((cte.clone(), true));
            }
            match &mut cte.body {
                CteBody::Query(q) => self.query(q)?,
                CteBody::Insert(s) => self.insert(s)?,
                CteBody::Update(s) => self.update(s)?,
                CteBody::Delete(s) => self.delete(s)?,
            }
            if !recursive {
                self.ctes.push((cte.clone(), false));
            }
        }
        Ok(())
    }

    fn body(&mut self, body: &mut SetExpr) -> SqlResult<()> {
        match body {
            SetExpr::Select(sel) => {
                self.scopes.push(Vec::new());
                self.select(sel)?;
                self.scopes.pop();
                Ok(())
            }
            SetExpr::Query(q) => self.query(q),
            SetExpr::Union { left, right, .. }
            | SetExpr::Intersect { left, right, .. }
            | SetExpr::Except { left, right, .. } => {
                self.body(left)?;
                self.body(right)
            }
            SetExpr::Values(rows) => self.exprs(rows.iter_mut().flatten()),
        }
    }

    /// Adds what is in `FROM` to the innermost scope. Returns the aliases of the results.
    fn select(&mut self, sel: &mut SelectStmt) -> SqlResult<Vec<String>> {
        self.from(&mut sel.from, &mut sel.joins, 0)?;
        let outputs = (sel.projection.iter())
            .filter_map(|item| match item {
                SelectItem::Expr { alias, .. } => alias.clone(),
                _ => None,
            })
            .collect::<Vec<_>>();
        self.items(&mut sel.projection)?;
        self.exprs(sel.where_clause.iter_mut().chain(&mut sel.having))?;
        if self.is_ready
            && let Some(wc) = &sel.where_clause
            && !crate::parser::only_outer_aggregates(wc, &sel.from, &sel.joins)
        {
            crate::parser::reject_calls(wc, "WHERE")?;
        }
        let mut res = Ok(());
        sel.for_each_group_expr_mut(&mut |e| {
            if res.is_ok() {
                res = self.key(e, &outputs);
            }
        });
        res?;
        for e in &mut sel.distinct_on {
            self.key(e, &outputs)?;
        }
        Ok(outputs)
    }

    fn insert(&mut self, s: &mut InsertStmt) -> SqlResult<()> {
        let outer = self.ctes.len();
        self.with(&mut s.with, s.recursive)?;
        match &mut s.source {
            InsertSource::Values(rows) => self.exprs(rows.iter_mut().flatten())?,
            InsertSource::Query(q) => self.query(q)?,
            InsertSource::DefaultValues => {}
        }
        self.scopes.push(Vec::new());
        self.target(s.schema.as_deref(), &s.table, &mut s.alias)?;
        self.items(&mut s.returning)?;
        if let Some(conflict) = &mut s.on_conflict {
            self.exprs(&mut conflict.target_where)?;
            let target = table_named(s.schema.as_deref(), &s.table);
            self.other("excluded", &target);
            if let OnConflictAction::DoUpdate {
                assignments,
                where_clause,
            } = &mut conflict.action
            {
                self.exprs(assignments.iter_mut().map(|(_, e)| e))?;
                self.exprs(where_clause)?;
            }
        }
        self.scopes.pop();
        self.ctes.truncate(outer);
        Ok(())
    }

    fn update(&mut self, s: &mut UpdateStmt) -> SqlResult<()> {
        let outer = self.ctes.len();
        self.with(&mut s.with, s.recursive)?;
        self.scopes.push(Vec::new());
        self.target(s.schema.as_deref(), &s.table, &mut s.alias)?;
        self.from(&mut s.from, &mut s.from_joins, 0)?;
        self.exprs(s.assignments.iter_mut().map(|(_, e)| e))?;
        self.exprs(&mut s.where_clause)?;
        self.items(&mut s.returning)?;
        self.scopes.pop();
        self.ctes.truncate(outer);
        Ok(())
    }

    fn delete(&mut self, s: &mut DeleteStmt) -> SqlResult<()> {
        let outer = self.ctes.len();
        self.with(&mut s.with, s.recursive)?;
        self.scopes.push(Vec::new());
        self.target(s.schema.as_deref(), &s.table, &mut s.alias)?;
        self.from(&mut s.using, &mut s.using_joins, 0)?;
        self.exprs(&mut s.where_clause)?;
        self.items(&mut s.returning)?;
        self.scopes.pop();
        self.ctes.truncate(outer);
        Ok(())
    }

    fn merge(&mut self, s: &mut MergeStmt) -> SqlResult<()> {
        let outer = self.ctes.len();
        self.with(&mut s.with, s.recursive)?;
        self.scopes.push(Vec::new());
        self.target(s.schema.as_deref(), &s.table, &mut s.alias)?;
        self.factor(&mut s.source)?;
        if let Some([target, source, ..]) = self.scopes.last().map(Vec::as_slice)
            && source.is(&target.name)
        {
            // Here, not even two schemas are enough.
            return Err(SqlError::Pg {
                code: "42712",
                message: format!("name \"{}\" specified more than once", target.name),
            });
        }
        self.expr(&mut s.on)?;
        for clause in &mut s.clauses {
            self.exprs(&mut clause.condition)?;
            match &mut clause.action {
                MergeAction::Update { assignments } => {
                    self.exprs(assignments.iter_mut().map(|(_, e)| e))?;
                }
                MergeAction::Insert { values, .. } => self.exprs(values.iter_mut().flatten())?,
                MergeAction::Delete | MergeAction::DoNothing => {}
            }
        }
        self.items(&mut s.returning)?;
        self.scopes.pop();
        self.ctes.truncate(outer);
        Ok(())
    }

    fn from(
        &mut self,
        from: &mut [TableFactor],
        joins: &mut [Join],
        start: usize,
    ) -> SqlResult<()> {
        for table in from {
            self.factor(table)?;
        }
        for join in joins {
            self.factor(&mut join.right)?;
            if let Some(on) = &mut join.on {
                // `ON` inside a join group sees only this group's items (`start..`) and enclosing
                // queries, while LATERAL subqueries and functions in the group still see preceding
                // tables in the same `FROM`.
                let hidden = (start > 0)
                    .then(|| {
                        self.scopes
                            .last_mut()
                            .map(|s| s.drain(..start).collect::<Vec<_>>())
                    })
                    .flatten();
                let res = self.expr(on);
                if let Some(mut hidden) = hidden
                    && let Some(scope) = self.scopes.last_mut()
                {
                    hidden.append(scope);
                    *scope = hidden;
                }
                res?;
            }
        }
        Ok(())
    }

    fn factor(&mut self, factor: &mut TableFactor) -> SqlResult<()> {
        let is_joins = factor.as_joins().is_some();
        let name = match factor {
            TableFactor::Table {
                schema,
                name,
                alias,
                ..
            } => return self.table(schema.as_deref(), name, alias),
            TableFactor::Subquery {
                query,
                alias,
                lateral,
                ..
            } => {
                if is_joins && let SetExpr::Select(sel) = &mut query.body {
                    let start = self.scopes.last().map_or(0, Vec::len);
                    return self.from(&mut sel.from, &mut sel.joins, start);
                }
                // It does not see the tables next to it.
                let own = match lateral {
                    true => None,
                    false => self.scopes.pop(),
                };
                self.query(query)?;
                self.scopes.extend(own);
                alias.clone().unwrap_or_default()
            }
            TableFactor::GenerateSeries {
                start,
                stop,
                step,
                alias,
                ..
            } => {
                self.exprs([start, stop].into_iter().chain(step))?;
                alias.clone().unwrap_or_else(|| "generate_series".into())
            }
            TableFactor::Unnest { exprs, alias, .. } => {
                let function = match &exprs[..] {
                    [function] => default_expr_name(function),
                    _ => String::new(),
                };
                self.exprs(exprs)?;
                alias.clone().unwrap_or(function)
            }
        };
        // Functions without an alias are fine, although PostgreSQL would refuse two of them.
        let has_alias = match factor {
            TableFactor::Table { alias, .. }
            | TableFactor::Subquery { alias, .. }
            | TableFactor::GenerateSeries { alias, .. }
            | TableFactor::Unnest { alias, .. } => alias.is_some(),
        };
        if let Some(scope) = self.scopes.last() {
            check_unique(scope, &name, &Of::Other, has_alias)?;
        }
        self.other(&name, factor);
        Ok(())
    }

    /// Add something that is no table of a schema.
    fn other(&mut self, name: &str, factor: &TableFactor) {
        self.add(name, Of::Other, name.to_string(), factor);
    }

    fn target(
        &mut self,
        schema: Option<&str>,
        name: &str,
        alias: &mut Option<String>,
    ) -> SqlResult<()> {
        // It is never a `WITH` query.
        let ctes = std::mem::take(&mut self.ctes);
        let res = self.table(schema, name, alias);
        self.ctes = ctes;
        res
    }

    fn table(
        &mut self,
        schema: Option<&str>,
        name: &str,
        alias: &mut Option<String>,
    ) -> SqlResult<()> {
        let is_cte = schema.is_none()
            && (self.ctes.iter()).any(|(cte, _)| cte.name.eq_ignore_ascii_case(name));
        let of = match (&alias, schema) {
            (Some(_), _) => Of::Other,
            _ if is_cte => Of::Other,
            (None, Some(schema)) => Of::Schema(schema.to_ascii_lowercase()),
            (None, None) => match self.tables.schema_of(name) {
                Ok(Some(schema)) => Of::Schema(schema.to_ascii_lowercase()),
                Ok(None) => Of::Other,
                Err(e) if e.is_needs_offload() => return Err(e),
                Err(_) => Of::Unknown,
            },
        };
        let visible = alias.clone().unwrap_or_else(|| name.to_string());
        if let Some(scope) = self.scopes.last() {
            check_unique(scope, &visible, &of, true)?;
        }
        let mut new = visible.clone();
        if let Of::Schema(schema) = &of
            && self.is_shared(name)
        {
            new = format!("{name}{MARK}{schema}{MARK}");
            *alias = Some(new.clone());
        }
        self.add(&visible, of, new, &table_named(schema, name));
        Ok(())
    }

    fn add(&mut self, name: &str, of: Of, new: String, source: &TableFactor) {
        if !self.is_ready {
            let seen = self.seen.entry(shown(name).to_ascii_lowercase());
            seen.or_default().insert(of.clone());
        }
        let source = self.has_shared().then(|| (source.clone(), self.ctes.len()));
        let item = Item {
            name: name.to_string(),
            of,
            source,
            new,
        };
        if let Some(scope) = self.scopes.last_mut() {
            scope.push(item);
        }
    }

    /// Whether other things in the statement go by the name of this table.
    fn is_shared(&self, table: &str) -> bool {
        self.is_ready && (self.seen.get(&table.to_ascii_lowercase())).is_some_and(|of| of.len() > 1)
    }

    fn has_shared(&self) -> bool {
        self.is_ready && self.seen.values().any(|of| of.len() > 1)
    }

    fn items(&mut self, items: &mut [SelectItem]) -> SqlResult<()> {
        for item in items {
            match item {
                SelectItem::Wildcard => {}
                SelectItem::QualifiedWildcard(table) => {
                    let parts = star_parts(table).into_iter().chain(["*"]);
                    let mut parts = parts.map(String::from).collect();
                    self.name(&mut parts)?;
                    if let [name, _] = &mut parts[..] {
                        *table = std::mem::take(name);
                    }
                }
                SelectItem::Expr { expr, alias } => {
                    let name = default_expr_name(expr);
                    self.expr(expr)?;
                    if alias.is_none() && default_expr_name(expr) != name {
                        *alias = Some(name);
                    }
                }
            }
        }
        Ok(())
    }

    /// An expression to sort or group by, which can also be the alias of a result.
    fn key(&mut self, expr: &mut Expr, outputs: &[String]) -> SqlResult<()> {
        match expr {
            Expr::Identifier(name) if outputs.iter().any(|o| o.eq_ignore_ascii_case(name)) => {
                Ok(())
            }
            _ => self.expr(expr),
        }
    }

    fn exprs<'e>(&mut self, exprs: impl IntoIterator<Item = &'e mut Expr>) -> SqlResult<()> {
        exprs.into_iter().try_for_each(|e| self.expr(e))
    }

    fn expr(&mut self, expr: &mut Expr) -> SqlResult<()> {
        match expr {
            Expr::CompoundIdent(parts) => return self.name(parts),
            Expr::Identifier(name) => {
                if let Some(table) = self.whole_row(name)? {
                    *name = table;
                }
                return Ok(());
            }
            Expr::Subquery(q)
            | Expr::Exists { subquery: q, .. }
            | Expr::InSubquery { subquery: q, .. } => self.query(q)?,
            _ => {}
        }
        let mut res = Ok(());
        for_each_child_mut(expr, &mut |e| {
            if res.is_ok() {
                res = self.expr(e);
            }
        });
        res
    }

    /// Settle `table.column`, also with a schema or a database.
    fn name(&self, parts: &mut Vec<String>) -> SqlResult<()> {
        if !self.is_ready {
            return Ok(());
        }
        let new = match &parts[..] {
            [table, _] if self.is_shared(table) => match self.item(table)? {
                Some(item) => item.new.clone(),
                None => return Ok(()),
            },
            [_, _] => return Ok(()),
            [database @ .., schema, table, _] => {
                if !database.is_empty() {
                    check_database(database, parts, self.tables.database()?)?;
                }
                self.table_of(schema, table)?
            }
            _ => return Ok(()),
        };
        let column = parts.pop().unwrap_or_default();
        *parts = vec![new, column];
        Ok(())
    }

    /// The innermost item with this name.
    fn item(&self, name: &str) -> SqlResult<Option<&Item>> {
        for scope in self.scopes.iter().rev() {
            let mut found = scope.iter().filter(|i| i.is(name));
            let Some(item) = found.next() else { continue };
            if found.next().is_some() {
                return Err(SqlError::Pg {
                    code: "42P09",
                    message: format!("table reference \"{name}\" is ambiguous"),
                });
            }
            return Ok(Some(item));
        }
        Ok(None)
    }

    /// What the columns of this table go by, if the statement has it without an alias. Whether it does
    /// so where the name is shows later.
    fn table_of(&self, schema: &str, table: &str) -> SqlResult<String> {
        let Some(seen) = self.seen.get(&table.to_ascii_lowercase()) else {
            return Err(SqlError::missing_from_clause(table));
        };
        let schema = schema.to_ascii_lowercase();
        if seen.contains(&Of::Unknown) {
            return match self.tables.trusts_schemas() {
                true => Ok(table.to_string()),
                false => Err(unknown()),
            };
        }
        if !seen.contains(&Of::Schema(schema.clone())) {
            return Err(SqlError::Pg {
                code: "42P01",
                message: format!("invalid reference to FROM-clause entry for table \"{table}\""),
            });
        }
        if seen.len() == 1 {
            return Ok(table.to_string());
        }
        let mut items = self.scopes.iter().rev().flatten();
        let is_it = |i: &&Item| i.is(table) && i.of == Of::Schema(schema.clone());
        items
            .find(is_it)
            .map(|i| i.new.clone())
            .ok_or_else(|| SqlError::missing_from_clause(table))
    }

    /// The table with an alias of its own whose whole row `name` is, and not a column. A name that is
    /// not certain stays as it is: no table goes by it any more.
    fn whole_row(&self, name: &str) -> SqlResult<Option<String>> {
        if !self.is_shared(name) || SYSTEM_COLUMNS.contains(&&*name.to_ascii_lowercase()) {
            return Ok(None);
        }
        for item in self.scopes.iter().flatten() {
            let Some((source, ctes)) = &item.source else {
                return Ok(None);
            };
            let columns = self
                .tables
                .columns(source, &self.ctes[..(*ctes).min(self.ctes.len())])?;
            if columns.is_none_or(|c| c.iter().any(|c| c.eq_ignore_ascii_case(name))) {
                return Ok(None);
            }
        }
        let item = self.item(name)?;
        Ok(item.map(|i| i.new.clone()).filter(|new| is_hidden(new)))
    }
}

/// Every table has them.
const SYSTEM_COLUMNS: [&str; 6] = ["ctid", "tableoid", "xmin", "xmax", "cmin", "cmax"];

fn check_unique(scope: &[Item], name: &str, of: &Of, must_be_unique: bool) -> SqlResult<()> {
    if !must_be_unique || name.is_empty() {
        return Ok(());
    }
    for other in scope {
        if !other.is(name) {
            continue;
        }
        match (&other.of, of) {
            (Of::Unknown, _) | (_, Of::Unknown) => return Err(unknown()),
            (Of::Schema(a), Of::Schema(b)) if a != b => {}
            _ => return Err(double(name)),
        }
    }
    Ok(())
}

fn double(name: &str) -> SqlError {
    SqlError::Pg {
        code: "42712",
        message: format!("table name \"{}\" specified more than once", shown(name)),
    }
}

fn table_named(schema: Option<&str>, name: &str) -> TableFactor {
    TableFactor::Table {
        schema: schema.map(Into::into),
        name: name.to_string(),
        as_of: None,
        alias: None,
    }
}
