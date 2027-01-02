//! Binds the names in the query of a view, so that later changes of the tables can't give them
//! another meaning.
//!
//! PostgreSQL stores a parsed query, whose columns are numbers. Here, the query stays one that could
//! have been written: `*` is spelled out, tables get their schema and columns their table. That is
//! also how a column or a table gets a new name in it. An output column keeps the name it had.

use std::collections::BTreeMap;
use std::rc::Rc;

use super::ddl::visit_identifiers;
use super::describe::{Columns, Describer, Relation};
use super::select::item_name;
use super::sequences::{parse_object_name, sequence_name};
use super::*;
use crate::eval::pg_quote_ident;
use crate::parser::ROW;
use crate::parser::optional_rows::{marked, row_of};
use crate::same_names::is_hidden;
use crate::typing::TypeEnv;

/// A change that the views have to follow. Relations go by their schema and name.
#[derive(Clone, Copy)]
pub(super) enum Rename<'a> {
    Column {
        of: (&'a str, &'a str),
        old: &'a str,
        new: &'a str,
    },
    Relation {
        old: (&'a str, &'a str),
        new: (&'a str, &'a str),
    },
}

pub(super) struct BoundQuery {
    pub(super) query: Query,
    pub(super) reads: Vec<ViewSource>,
    /// The catalog keys of the types that it casts to.
    pub(super) types: Vec<Vec<u8>>,
    /// The first name that could not be bound.
    pub(super) problem: Option<SqlError>,
}

/// Schema and name of a table, view or sequence.
type Source = Rc<(String, String)>;

/// The query around the current one.
type Outer<'a> = Option<(&'a TypeEnv<'a>, &'a Scope<'a>)>;

/// A `FROM` item that has a name.
struct Item {
    name: String,
    /// Its name in the bound query.
    new: String,
    /// For a single-column scalar-returning function in `FROM`, the name of that output column so
    /// bare references to the table alias resolve to `new.col` instead of a whole-row composite.
    scalar_col: Option<String>,
}

struct Column {
    /// The `FROM` item, by its name in the bound query.
    item: Option<String>,
    name: String,
    /// What names it in the bound query.
    to: Expr,
    /// The columns of tables and views that it shows.
    of: Vec<(Source, String)>,
    /// Only its table still has it, as `JOIN ... USING` has merged it with another one.
    is_merged: bool,
    /// It is what became of those in a `JOIN ... USING` of the bound query, and goes by `name`.
    is_using: bool,
}

/// What names can refer to.
#[derive(Default)]
struct Scope<'a> {
    items: Vec<Item>,
    columns: Vec<Column>,
    /// Some table may have more columns than those in here.
    is_unsure: bool,
    /// The items, by their new names, whose columns are not known at all. A name that is not in here
    /// could be one of them.
    open: Vec<String>,
    outer: Option<&'a Scope<'a>>,
}

impl<'a> Scope<'a> {
    fn new(outer: Outer<'a>) -> Self {
        Self {
            outer: outer.map(|(_, scope)| scope),
            ..Self::default()
        }
    }

    fn chain(&self) -> impl Iterator<Item = &Scope<'a>> {
        std::iter::successors(Some(self), |s| s.outer)
    }

    fn item(&self, name: &str) -> Option<&Item> {
        (self.items.iter()).find(|i| i.name.eq_ignore_ascii_case(name))
    }

    /// A column that `JOIN ... USING` names, if only an open item of `items` can have it.
    fn open_column(&self, items: std::ops::Range<usize>, name: &str) -> Option<Column> {
        let mut open = (self.items[items].iter()).filter(|i| self.open.contains(&i.new));
        let (Some(item), None) = (open.next(), open.next()) else {
            return None;
        };
        Some(Column {
            item: Some(item.new.clone()),
            name: name.to_string(),
            to: Expr::CompoundIdent(vec![item.new.clone(), name.to_string()]),
            of: Vec::new(),
            is_merged: false,
            is_using: false,
        })
    }

    fn columns_of(&self, item: &Item) -> impl Iterator<Item = &Column> {
        (self.columns.iter()).filter(|c| c.item.as_ref() == Some(&item.new))
    }

    /// The columns that go by `name` alone.
    fn named<'n>(&'n self, name: &'n str) -> impl Iterator<Item = &'n Column> {
        (self.columns.iter()).filter(move |c| !c.is_merged && c.name.eq_ignore_ascii_case(name))
    }

    /// A name for a `FROM` item that no other one has, here or further out.
    fn free_name(&self, name: &str) -> String {
        let is_taken = |name: &str| {
            (self.chain().flat_map(|s| &s.items)).any(|i| i.new.eq_ignore_ascii_case(name))
        };
        let numbered = (1..).map(|n| format!("{name}_{n}"));
        (std::iter::once(name.to_string()).chain(numbered))
            .find(|n| !is_taken(n))
            .unwrap_or_default()
    }
}

struct Binder<'a> {
    session: &'a Session,
    rename: Option<Rename<'a>>,
    reads: RefCell<BTreeMap<(String, String), BTreeSet<String>>>,
    types: RefCell<Vec<Vec<u8>>>,
    problem: RefCell<Option<SqlError>>,
    /// All names without a table, in lower case. One of them may stand for a whole row.
    bare_names: HashSet<String>,
}

fn is_same(relation: (&str, &str), source: &Source) -> bool {
    relation.0.eq_ignore_ascii_case(&source.0) && relation.1.eq_ignore_ascii_case(&source.1)
}

/// `table.*` as a value. The name alone would be a column if the table got one that is called so.
fn whole_row(item: &Item) -> Expr {
    Expr::CompoundIdent(vec![item.new.clone(), "*".into()])
}

/// For a single-column scalar-returning function in `FROM`, bare alias references resolve to the
/// single scalar output column (`item.col`), matching PostgreSQL; otherwise to the whole row.
fn whole_row_or_scalar(item: &Item) -> Expr {
    match &item.scalar_col {
        Some(col) => Expr::CompoundIdent(vec![item.new.clone(), col.clone()]),
        None => whole_row(item),
    }
}

/// Whether this is `table.*`.
fn is_whole_row(expr: &Expr) -> bool {
    matches!(expr, Expr::CompoundIdent(_)) && row_of(expr).is_some()
}

fn column_name(to: &Expr) -> &str {
    match to {
        Expr::Identifier(name) => name,
        Expr::CompoundIdent(parts) => parts.last().map_or("", String::as_str),
        _ => "",
    }
}

fn has_column(expr: &Expr) -> bool {
    let mut found = matches!(expr, Expr::Identifier(_) | Expr::CompoundIdent(_));
    for_each_child(expr, &mut |e| found = found || has_column(e));
    found
}

fn is_plain_column(c: &&Column) -> bool {
    !crate::ctid::is_system_column(&c.name)
}

/// Select `expr` under the name that it had.
fn named_item(expr: Expr, name: &str) -> SelectItem {
    let alias = (default_expr_name(&expr) != name).then(|| name.to_string());
    SelectItem::Expr { expr, alias }
}

/// The table and the new names of its columns in `table AS alias (a, b)`, which the parser turns
/// into a subquery.
fn aliased_table(tf: &TableFactor) -> Option<(TableFactor, Vec<String>)> {
    let TableFactor::Subquery {
        query,
        alias: alias @ Some(_),
        col_aliases,
        ..
    } = tf
    else {
        return None;
    };
    let SetExpr::Select(sel) = &query.body else {
        return None;
    };
    let is_plain = query.with.is_empty()
        && query.order_by.is_empty()
        && query.limit.is_none()
        && query.offset.is_none()
        && query.locking.is_none()
        && sel.joins.is_empty()
        && !sel.distinct
        && sel.distinct_on.is_empty()
        && sel.where_clause.is_none()
        && sel.group_by.is_empty()
        && sel.having.is_none()
        && matches!(sel.projection[..], [SelectItem::Wildcard]);
    match &sel.from[..] {
        [table @ TableFactor::Table { .. }] if is_plain => {
            let mut table = table.clone();
            if let TableFactor::Table { alias: a, .. } = &mut table {
                a.clone_from(alias);
            }
            Some((table, col_aliases.clone()))
        }
        _ => None,
    }
}

impl Binder<'_> {
    /// A name that does not exist in `scope`.
    fn report_missing(&self, scope: &Scope<'_>, problem: SqlError) {
        if !scope.chain().any(|s| s.is_unsure) {
            self.report(problem);
        }
    }

    fn report(&self, problem: SqlError) {
        self.problem.borrow_mut().get_or_insert(problem);
    }

    fn read(&self, columns: &[(Source, String)]) {
        let mut reads = self.reads.borrow_mut();
        for (source, column) in columns {
            let columns = reads.entry(self.new_relation(source)).or_default();
            columns.insert(self.new_column(source, column).to_string());
        }
    }

    fn new_column<'n>(&'n self, source: &Source, name: &'n str) -> &'n str {
        match self.rename {
            Some(Rename::Column { of, old, new })
                if is_same(of, source) && old.eq_ignore_ascii_case(name) =>
            {
                new
            }
            _ => name,
        }
    }

    /// The schema and the name that `source` is going to have.
    fn new_relation(&self, source: &Source) -> (String, String) {
        match self.rename {
            Some(Rename::Relation { old, new }) if is_same(old, source) => {
                (new.0.to_string(), new.1.to_string())
            }
            _ => (**source).clone(),
        }
    }

    /// The table, view or sequence that a `FROM` item names. `None` for a `WITH` query or a catalog
    /// table.
    fn source(
        &self,
        d: &Describer<'_>,
        schema: Option<&str>,
        name: &str,
    ) -> SqlResult<Option<Source>> {
        let session = self.session;
        if (schema.is_none() && d.has_cte(name)) || session.catalog_columns(schema, name)?.is_some()
        {
            return Ok(None);
        }
        self.relation(schema, name)
    }

    fn relation(&self, schema: Option<&str>, name: &str) -> SqlResult<Option<Source>> {
        let session = self.session;
        let path = session.search_path();
        let found = session.with_view(|v| {
            if let Some(view) = find_view_in(v, schema, name, &path)? {
                return Ok(Some((view.schema, view.name)));
            }
            let table = resolve_table_in_search_path(v, schema, name, &path)?;
            Ok(table.map(|t| (t.schema, t.name)))
        })?;
        let found = match found {
            None => (session.lookup_sequence(schema, name)?).map(|s| (s.schema, s.name)),
            found => found,
        };
        Ok(found.map(Rc::new))
    }

    fn query(&self, d: &Describer<'_>, q: &mut Query, outer: Outer<'_>) -> SqlResult<()> {
        self.session.interrupt.check()?;
        let env = outer.map(|(env, _)| env);
        let mut d = d.nested();
        for cte in &mut q.with {
            if q.recursive {
                // It may read itself.
                d.add_cte(cte, true, env);
            }
            let written = cte.clone();
            if let CteBody::Query(q) = &mut cte.body {
                self.query(&d, q, outer)?;
            }
            d.add_cte(&written, q.recursive, env);
        }
        match &mut q.body {
            SetExpr::Select(sel) => {
                let locked = q.locking.iter_mut().flat_map(|l| &mut l.of_tables);
                self.select(&d, sel, &mut q.order_by, locked, outer)?;
            }
            body => {
                let outputs = d.body(body, env);
                self.body(&d, body, outer)?;
                let order_by = q.order_by.iter_mut().map(|o| &mut o.expr);
                self.without_tables(&d, order_by, outputs, outer)?;
            }
        }
        let limits = q.limit.iter_mut().chain(&mut q.offset);
        self.without_tables(&d, limits, Columns::new(), outer)
    }

    fn body(&self, d: &Describer<'_>, body: &mut SetExpr, outer: Outer<'_>) -> SqlResult<()> {
        match body {
            SetExpr::Select(sel) => self.select(d, sel, &mut [], std::iter::empty(), outer),
            SetExpr::Query(q) => self.query(d, q, outer),
            SetExpr::Union { left, right, .. }
            | SetExpr::Intersect { left, right, .. }
            | SetExpr::Except { left, right, .. } => {
                self.body(d, left, outer)?;
                self.body(d, right, outer)
            }
            SetExpr::Values(rows) => {
                self.without_tables(d, rows.iter_mut().flatten(), Columns::new(), outer)
            }
        }
    }

    /// Bind expressions where no `FROM` is, but maybe the columns of a result.
    fn without_tables<'e>(
        &self,
        d: &Describer<'_>,
        exprs: impl Iterator<Item = &'e mut Expr>,
        outputs: Columns,
        outer: Outer<'_>,
    ) -> SqlResult<()> {
        let subquery = |q: &Query, env: &TypeEnv<'_>| d.query_types_in(q, env);
        let relation = Relation::default();
        let env = d.env(&relation, outer.map(|(env, _)| env), &subquery);
        let mut scope = Scope::new(outer);
        scope.columns = (outputs.into_iter())
            .map(|(name, _)| Column {
                item: None,
                to: Expr::Identifier(name.clone()),
                name,
                of: Vec::new(),
                is_merged: false,
                is_using: false,
            })
            .collect();
        for e in exprs {
            self.expr(d, e, (&env, &scope), &Columns::new())?;
        }
        Ok(())
    }

    fn select<'l>(
        &self,
        d: &Describer<'_>,
        sel: &mut SelectStmt,
        order_by: &mut [OrderByExpr],
        locked: impl Iterator<Item = &'l mut String>,
        outer: Outer<'_>,
    ) -> SqlResult<()> {
        let mut scope = Scope::new(outer);
        let relation = self.from(d, &mut sel.from, &mut sel.joins, &mut scope, outer)?;
        let subquery = |q: &Query, env: &TypeEnv<'_>| d.query_types_in(q, env);
        let env = d.env(&relation, outer.map(|(env, _)| env), &subquery);
        let here = (&env, &scope);
        for table in locked {
            if let Some(item) = scope.item(table) {
                table.clone_from(&item.new);
            }
        }

        let mut outputs = Columns::new();
        for item in std::mem::take(&mut sel.projection) {
            match item {
                SelectItem::Expr { mut expr, alias } => {
                    let name = alias.unwrap_or_else(|| default_expr_name(&expr));
                    if let Expr::Field { expr: row, name } = &expr
                        && name == "*"
                        && let Expr::Identifier(table) = &**row
                        && let Some(columns) = self.columns_of_row(&scope, table)
                    {
                        sel.projection.extend(columns);
                        continue;
                    }
                    self.expr(d, &mut expr, here, &Columns::new())?;
                    sel.projection.push(match &expr {
                        Expr::Field { name, .. } if name == "*" => {
                            SelectItem::Expr { expr, alias: None }
                        }
                        _ => named_item(expr, &name),
                    });
                }
                star => sel.projection.extend(self.star(star, &scope)),
            }
        }
        for item in &sel.projection {
            match item {
                SelectItem::Expr { expr, alias } => {
                    let name = alias.clone().unwrap_or_else(|| default_expr_name(expr));
                    outputs.push((name, None));
                }
                _ => outputs.extend(scope.columns.iter().map(|c| (c.name.clone(), None))),
            }
        }

        for e in sel.where_clause.iter_mut().chain(&mut sel.having) {
            self.expr(d, e, here, &Columns::new())?;
        }
        let projection = &sel.projection;
        for g in &mut sel.group_by {
            g.try_for_each_expr_mut(&mut |e| {
                // Unlike in ORDER BY, columns of the tables come first.
                let output = match e {
                    Expr::Identifier(name) if scope.named(name).next().is_none() => {
                        let is_it = |i: &SelectItem| {
                            item_name(i).is_some_and(|n| n.eq_ignore_ascii_case(name))
                        };
                        projection.iter().position(is_it)
                    }
                    _ => None,
                };
                match output.map(|i| (i, &projection[i])) {
                    Some((_, SelectItem::Expr { expr, .. }))
                        if has_column(expr) && !contains_subquery(expr) =>
                    {
                        *e = expr.clone();
                    }
                    // A constant would be a position, and a copy of a subquery is another one.
                    Some((i, _)) if !projection.iter().any(SelectItem::is_star) => {
                        *e = Expr::Literal(Value::Int64(i as i64 + 1));
                    }
                    Some(_) => {}
                    None => self.expr(d, e, here, &Columns::new())?,
                }
                Ok::<(), SqlError>(())
            })?;
        }
        for e in (sel.distinct_on.iter_mut()).chain(order_by.iter_mut().map(|o| &mut o.expr)) {
            let is_output = matches!(e, Expr::Identifier(name)
                if outputs.iter().any(|(o, _)| o.eq_ignore_ascii_case(name)));
            if !is_output {
                self.expr(d, e, here, &outputs)?;
            }
        }
        Ok(())
    }

    /// The columns that a `*` stands for.
    fn star(&self, star: SelectItem, scope: &Scope<'_>) -> Vec<SelectItem> {
        let (item, star) = match &star {
            SelectItem::QualifiedWildcard(name) => match scope.item(name) {
                Some(item) => (Some(item), SelectItem::QualifiedWildcard(item.new.clone())),
                None => return vec![star],
            },
            _ => (None, star),
        };
        let columns: Vec<&Column> = match item {
            Some(item) => scope.columns_of(item).filter(is_plain_column).collect(),
            None => (scope.columns.iter())
                .filter(|c| !c.is_merged)
                .filter(is_plain_column)
                .collect(),
        };
        for c in &columns {
            self.read(&c.of);
        }
        if item.is_none() && !scope.open.is_empty() {
            return vec![star];
        }
        // Several columns of a subquery can have the same name. It only takes the names of `item`
        // to select them.
        let is_double = |c: &Column| {
            let same = |o: &&Column| o.item == c.item && o.name.eq_ignore_ascii_case(&c.name);
            columns.iter().copied().filter(same).count() > 1
        };
        let mut out: Vec<SelectItem> = Vec::with_capacity(columns.len());
        let mut whole: Option<&String> = None;
        for c in &columns {
            if c.item.is_some() && c.item.as_ref() == whole {
                continue;
            }
            let of_item = |o: &&&Column| o.item == c.item;
            if !columns.iter().filter(of_item).any(|c| is_double(c)) {
                out.push(named_item(c.to.clone(), &c.name));
                continue;
            }
            let Some(item) = &c.item else {
                return vec![star];
            };
            whole = Some(item);
            out.push(SelectItem::QualifiedWildcard(item.clone()));
        }
        match out.is_empty() {
            true => vec![star],
            false => out,
        }
    }

    /// The columns of `(table).*`.
    fn columns_of_row(&self, scope: &Scope<'_>, name: &str) -> Option<Vec<SelectItem>> {
        if scope.chain().any(|s| s.named(name).next().is_some()) {
            return None;
        }
        if scope.item(name).is_some() {
            return Some(self.star(SelectItem::QualifiedWildcard(name.to_string()), scope));
        }
        let (scope, item) = scope.chain().find_map(|s| Some((s, s.item(name)?)))?;
        let columns = scope.columns_of(item).filter(is_plain_column);
        Some(
            columns
                .map(|c| {
                    self.read(&c.of);
                    named_item(c.to.clone(), &c.name)
                })
                .collect(),
        )
    }

    /// Bind `FROM`, and add what it has to `scope`. Returns the columns as they were written.
    fn from(
        &self,
        d: &Describer<'_>,
        from: &mut [TableFactor],
        joins: &mut [Join],
        scope: &mut Scope<'_>,
        outer: Outer<'_>,
    ) -> SqlResult<Relation> {
        let subquery = |q: &Query, env: &TypeEnv<'_>| d.query_types_in(q, env);
        let outer_env = outer.map(|(env, _)| env);
        let mut relation = Relation::default();
        let first_item = scope.items.len();
        for tf in from {
            let (names, types) = self.factor(d, tf, &relation, scope, outer)?;
            relation.0.extend(names);
            relation.1.extend(types);
        }
        for join in joins {
            let (width, columns) = (relation.0.len(), scope.columns.len());
            let left_items = first_item..scope.items.len();
            let (names, types) = self.factor(d, &mut join.right, &relation, scope, outer)?;
            relation.0.extend(names);
            relation.1.extend(types);
            if join.natural {
                let common = natural_common_columns(&relation.0[..width], &relation.0[width..])?;
                join.natural = false;
                if common.is_empty() {
                    if join.join_type == JoinType::Inner {
                        join.join_type = JoinType::Cross;
                    } else {
                        join.on = Some(Expr::Literal(Value::Bool(true)));
                    }
                } else {
                    join.using = common;
                }
            }
            if !join.using.is_empty() {
                let (names, types, _) =
                    merge_using_columns((relation.0, relation.1, Vec::new()), join, width);
                relation = (names, types);
                self.merge(join, scope, columns, left_items);
            } else if let Some(on) = &mut join.on {
                let env = d.env(&relation, outer_env, &subquery);
                self.expr(d, on, (&env, scope), &Columns::new())?;
            }
        }
        Ok(relation)
    }

    /// Merge the columns of `JOIN ... USING`. The first `width` ones are from `left_items`.
    fn merge(
        &self,
        join: &mut Join,
        scope: &mut Scope<'_>,
        mut width: usize,
        left_items: std::ops::Range<usize>,
    ) {
        let right_items = left_items.end..scope.items.len();
        for name in &join.using {
            let is_in = |columns: &[Column]| {
                (columns.iter()).any(|c| !c.is_merged && c.name.eq_ignore_ascii_case(name))
            };
            if !is_in(&scope.columns[..width])
                && let Some(column) = scope.open_column(left_items.clone(), name)
            {
                scope.columns.insert(width, column);
                width += 1;
            }
            if !is_in(&scope.columns[width..]) {
                let column = scope.open_column(right_items.clone(), name);
                scope.columns.extend(column);
            }
        }
        let mut pairs = Vec::with_capacity(join.using.len());
        for name in &join.using {
            let is_named = |c: &Column| !c.is_merged && c.name.eq_ignore_ascii_case(name);
            let (left, right) = scope.columns.split_at(width);
            match (
                left.iter().position(is_named),
                right.iter().position(is_named),
            ) {
                (Some(l), Some(r)) => pairs.push((l, width + r)),
                _ => return self.report_missing(scope, SqlError::undefined_column(name)),
            }
        }
        // `USING` only works as long as both columns have the same name, and no other table on the
        // same side can get such a column.
        let is_found = |i: usize, items: &std::ops::Range<usize>, name: &str| {
            let c = &scope.columns[i];
            c.is_using || items.len() == 1 && column_name(&c.to).eq_ignore_ascii_case(name)
        };
        let mut both = pairs.iter().zip(&join.using);
        if !both.all(|(&(l, r), name)| {
            is_found(l, &left_items, name) && is_found(r, &right_items, name)
        }) {
            join.using.clear();
            for &(l, r) in &pairs {
                let equal = Expr::Binary {
                    left: Box::new(scope.columns[l].to.clone()),
                    op: BinaryOp::Eq,
                    right: Box::new(scope.columns[r].to.clone()),
                };
                join.on = Some(match join.on.take() {
                    None => equal,
                    Some(on) => Expr::Binary {
                        left: Box::new(on),
                        op: BinaryOp::And,
                        right: Box::new(equal),
                    },
                });
            }
        }
        let mut merged = Vec::with_capacity(pairs.len());
        for &(l, r) in &pairs {
            let (left, right) = (&scope.columns[l], &scope.columns[r]);
            let to = match join.join_type {
                JoinType::Right => right.to.clone(),
                JoinType::Full => Expr::Function {
                    name: "coalesce".into(),
                    function_id: None,
                    args: vec![left.to.clone(), right.to.clone()],
                    distinct: false,
                    over: None,
                    filter: None,
                    order_by: Vec::new(),
                },
                _ => left.to.clone(),
            };
            let of: Vec<_> = left.of.iter().chain(&right.of).cloned().collect();
            self.read(&of);
            merged.push(Column {
                item: None,
                name: left.name.clone(),
                to,
                of,
                is_merged: false,
                is_using: !join.using.is_empty(),
            });
        }
        for (l, r) in pairs {
            scope.columns[l].is_merged = true;
            scope.columns[r].is_merged = true;
        }
        scope.columns.splice(0..0, merged);
    }

    /// Bind a `FROM` item, where `left` and `scope` have those before it.
    fn factor(
        &self,
        d: &Describer<'_>,
        tf: &mut TableFactor,
        left: &Relation,
        scope: &mut Scope<'_>,
        outer: Outer<'_>,
    ) -> SqlResult<Relation> {
        if tf.as_joins().is_some()
            && let TableFactor::Subquery { query, .. } = tf
            && let SetExpr::Select(sel) = &mut query.body
        {
            // `ON` in the parentheses does not see the tables before them, but their names are taken.
            let mut inner = Scope::new(outer);
            let before = scope.items.len();
            inner.items.append(&mut scope.items);
            let hidden: Vec<String> = (inner.items.iter_mut())
                .map(|i| std::mem::take(&mut i.name))
                .collect();
            let relation = self.from(d, &mut sel.from, &mut sel.joins, &mut inner, outer)?;
            for (item, name) in inner.items[..before].iter_mut().zip(hidden) {
                item.name = name;
            }
            scope.items = inner.items;
            scope.is_unsure |= inner.is_unsure;
            scope.open.append(&mut inner.open);
            scope.columns.append(&mut inner.columns);
            return Ok(relation);
        }
        let outer_env = outer.map(|(env, _)| env);
        let relation = d.factor(tf, left, outer_env);
        let subquery = |q: &Query, env: &TypeEnv<'_>| d.query_types_in(q, env);
        let env = d.env(left, outer_env, &subquery);
        let scalar_col = self.session.scalar_srf_column(tf, &relation, &env);
        let mut real_names = None;
        if let Some((table, _)) = aliased_table(tf)
            && let TableFactor::Table { alias: Some(a), .. } = &table
            && !self.bare_names.contains(&a.to_ascii_lowercase())
        {
            real_names = Some(d.factor(&table, left, outer_env).0);
            *tf = table;
        }
        let mut source = None;
        let mut is_open = false;
        let mut name = relation.0.first().and_then(|(table, _)| table.clone());
        match tf {
            TableFactor::Table {
                schema,
                name: table,
                alias,
                as_of,
            } => {
                name = Some(alias.as_ref().unwrap_or(table).clone());
                // The view gets a name that can be written.
                alias.take_if(|a| is_hidden(a));
                // An old version has the names and the columns of that time.
                if as_of.is_none() {
                    source = self.source(d, schema.as_deref(), table)?;
                }
                if let Some(source) = &source {
                    let new = self.new_relation(source);
                    (*schema, *table) = (Some(new.0.clone()), new.1.clone());
                    self.reads.borrow_mut().entry(new).or_default();
                }
                is_open = as_of.is_some() || relation.0.is_empty();
                // Not all catalog columns are known.
                scope.is_unsure |= is_open || is_system_name(schema.as_deref(), table);
                let new = scope.free_name(alias.as_ref().unwrap_or(table));
                if new != *alias.as_ref().unwrap_or(table) {
                    *alias = Some(new);
                }
            }
            TableFactor::Subquery {
                query,
                alias,
                lateral,
                ..
            } => {
                let around = match lateral {
                    true => Some((&env, &*scope)),
                    false => outer,
                };
                self.query(d, query, around)?;
                name.clone_from(alias);
                let wanted = alias.as_deref().unwrap_or("unnamed_subquery");
                *alias = Some(scope.free_name(wanted));
            }
            TableFactor::GenerateSeries {
                start,
                stop,
                step,
                alias,
                column,
                ..
            } => {
                for e in [start, stop].into_iter().chain(step) {
                    self.expr(d, e, (&env, scope), &Columns::new())?;
                }
                let wanted = alias.as_deref().unwrap_or("generate_series");
                let new = scope.free_name(wanted);
                if new != wanted {
                    column.get_or_insert_with(|| wanted.to_string());
                }
                *alias = Some(new);
            }
            TableFactor::Unnest {
                exprs,
                alias,
                col_aliases,
                col_defs,
                ..
            } => {
                for e in &mut *exprs {
                    self.expr(d, e, (&env, scope), &Columns::new())?;
                }
                for field in &mut *col_defs {
                    self.session
                        .resolve_named_type(&mut field.type_name, &mut field.data_type)?;
                    if let Some(ty) = self
                        .session
                        .enum_type(field.type_name.as_ref(), &field.data_type)?
                    {
                        ty.add_keys(&mut self.types.borrow_mut());
                    }
                }
                let wanted = name.as_deref().unwrap_or("unnest");
                let new = scope.free_name(wanted);
                if new != wanted && col_defs.is_empty() {
                    // A column can have the name of the alias.
                    *col_aliases = relation.0.iter().map(|(_, c)| c.clone()).collect();
                }
                if new != wanted || name.is_none() {
                    *alias = Some(new);
                }
            }
        }
        let new = match tf {
            TableFactor::Table { name, alias, .. } => Some(alias.as_ref().unwrap_or(name).clone()),
            TableFactor::Subquery { alias, .. } | TableFactor::GenerateSeries { alias, .. } => {
                alias.clone()
            }
            TableFactor::Unnest { alias, .. } => alias.clone().or_else(|| name.clone()),
        };
        let known = if is_open { &[][..] } else { &relation.0[..] };
        let columns = known.iter().enumerate().map(|(i, (_, column))| {
            let real = (real_names.as_ref())
                .and_then(|names| names.get(i))
                .map_or(column, |(_, real)| real);
            let mut to = real.clone();
            let mut of = Vec::new();
            if let Some(source) = source
                .as_ref()
                .filter(|_| !crate::ctid::is_system_column(real))
            {
                to = self.new_column(source, real).to_string();
                of.push((Rc::clone(source), real.clone()));
            }
            Column {
                item: new.clone(),
                name: column.clone(),
                to: match &new {
                    Some(item) => Expr::CompoundIdent(vec![item.clone(), to]),
                    None => Expr::Identifier(to),
                },
                of,
                is_merged: false,
                is_using: false,
            }
        });
        scope.columns.extend(columns);
        if let Some(new) = new {
            if is_open {
                scope.open.push(new.clone());
            }
            scope.items.push(Item {
                // The query can't name one that has got its name just now.
                name: name.unwrap_or_default(),
                new,
                scalar_col,
            });
        }
        Ok(relation)
    }

    /// `outputs` are columns of the result, which can also be meant.
    fn expr(
        &self,
        d: &Describer<'_>,
        expr: &mut Expr,
        here: (&TypeEnv<'_>, &Scope<'_>),
        outputs: &Columns,
    ) -> SqlResult<()> {
        let (_, scope) = here;
        // `(table).column`
        if let Expr::Field { expr: row, name } = expr
            && let Expr::Identifier(table) = &**row
            && !(scope.chain()).any(|s| s.named(table).next().is_some())
        {
            let mut column = Expr::CompoundIdent(vec![table.clone(), name.clone()]);
            if self.find_column(&mut column, scope) {
                *expr = column;
                return Ok(());
            }
        }
        if let Some(ty) = self.session.qualify_type(expr)? {
            ty.add_keys(&mut self.types.borrow_mut());
        } else if let Expr::Cast {
            type_name: Some(name),
            ..
        } = expr
        {
            // Rows of a table or view.
            let (schema, base) = match name.split_once('.') {
                Some((schema, base)) => (Some(schema), base),
                None => (None, name.as_str()),
            };
            if let Some(source) = self.relation(schema, base)? {
                let (schema, base) = self.new_relation(&source);
                *name = type_name_in(&schema, &base);
                self.reads.borrow_mut().entry((schema, base)).or_default();
            }
        }
        match expr {
            Expr::Identifier(name) => {
                let is_output = |(o, _): &(String, _)| o.eq_ignore_ascii_case(name);
                let is_output = outputs.iter().any(is_output);
                if !crate::ctid::is_system_column(name)
                    && !self.find_name(expr, scope)
                    && !is_output
                    && let Expr::Identifier(name) = expr
                {
                    self.report_missing(scope, SqlError::undefined_column(name));
                }
                return Ok(());
            }
            Expr::CompoundIdent(_) => {
                if !self.find_column(expr, scope)
                    && let Expr::CompoundIdent(parts) = expr
                    && let [.., table, _] = &parts[..]
                {
                    self.report_missing(scope, SqlError::missing_from_clause(table));
                }
                return Ok(());
            }
            _ => {}
        }
        if marked(expr).is_some()
            && let Expr::Case {
                else_expr: Some(row),
                ..
            } = expr
        {
            // It was marked by its name, which can also be that of a column.
            let mut column = (**row).clone();
            self.expr(d, &mut column, here, outputs)?;
            if !is_whole_row(&column) {
                *expr = column;
                return Ok(());
            }
        }
        if let Expr::Function { name, args, .. } = expr
            && name == ROW
        {
            return self.row(d, args, here, outputs);
        }
        if let Expr::Function { name, args, .. } = expr
            && name.starts_with("__kvist_regclass")
            && let [Expr::Literal(Value::Text(name))] = &mut args[..]
        {
            if let Ok((schema, table)) = parse_object_name(name)
                && let Some(source) = self.relation(schema.as_deref(), &table)?
            {
                let (schema, table) = self.new_relation(&source);
                *name = format!("{}.{}", pg_quote_ident(&schema), pg_quote_ident(&table));
                self.reads.borrow_mut().entry((schema, table)).or_default();
            }
            return Ok(());
        }
        if let Some(name) = sequence_name(expr) {
            match self.session.find_sequence(name) {
                Ok(mut seq) => {
                    let source = Rc::new((seq.schema.clone(), seq.name.clone()));
                    (seq.schema, seq.name) = self.new_relation(&source);
                    *name = seq.qualified_name();
                    let key = (seq.schema, seq.name);
                    self.reads.borrow_mut().entry(key).or_default();
                }
                Err(e) => self.report(e),
            }
        }
        let mut res = Ok(());
        for_each_child_mut(expr, &mut |e| {
            if res.is_ok() {
                res = self.expr(d, e, here, outputs);
            }
        });
        res?;
        match expr {
            Expr::Subquery(q)
            | Expr::Exists { subquery: q, .. }
            | Expr::InSubquery { subquery: q, .. } => self.query(d, q, Some(here)),
            _ => Ok(()),
        }
    }

    /// Bind the arguments of `ROW(...)`. There, `t.*` is all columns of `t`, and `t` a single row.
    fn row(
        &self,
        d: &Describer<'_>,
        args: &mut Vec<Expr>,
        here: (&TypeEnv<'_>, &Scope<'_>),
        outputs: &Columns,
    ) -> SqlResult<()> {
        for mut arg in std::mem::take(args) {
            let (_, scope) = here;
            if is_whole_row(&arg)
                && let Some(table) = row_of(&arg)
                && let Some((scope, item)) = (scope.chain()).find_map(|s| Some((s, s.item(table)?)))
                && !scope.open.contains(&item.new)
            {
                for c in scope.columns_of(item).filter(is_plain_column) {
                    self.read(&c.of);
                    args.push(c.to.clone());
                }
                continue;
            }
            let is_name = matches!(arg, Expr::Identifier(_));
            self.expr(d, &mut arg, here, outputs)?;
            if is_name
                && is_whole_row(&arg)
                && let Some(table) = row_of(&arg)
            {
                arg = Expr::Identifier(table.clone());
            }
            args.push(arg);
        }
        Ok(())
    }

    /// Bind the name of a column, or that of a table, which stands for a whole row.
    fn find_name(&self, expr: &mut Expr, scope: &Scope<'_>) -> bool {
        let Expr::Identifier(name) = expr else {
            return false;
        };
        for scope in scope.chain() {
            let (column, is_ambiguous) = {
                let mut found = scope.named(name);
                (found.next(), found.next().is_some())
            };
            let Some(column) = column else {
                if scope.open.is_empty() {
                    continue;
                }
                if let Some(item) = scope.item(name) {
                    *expr = whole_row_or_scalar(item);
                }
                return true;
            };
            if is_ambiguous {
                self.report(SqlError::Pg {
                    code: "42702",
                    message: format!("column reference \"{name}\" is ambiguous"),
                });
            }
            self.read(&column.of);
            *expr = column.to.clone();
            return true;
        }
        let Some(item) = scope.chain().find_map(|s| s.item(name)) else {
            return false;
        };
        *expr = whole_row_or_scalar(item);
        true
    }

    /// Bind `table.column`.
    fn find_column(&self, expr: &mut Expr, scope: &Scope<'_>) -> bool {
        let Expr::CompoundIdent(parts) = expr else {
            return false;
        };
        let [table, name] = &parts[..] else {
            return false;
        };
        for scope in scope.chain() {
            let Some(item) = scope.item(table) else {
                continue;
            };
            if name == "*" {
                *expr = whole_row_or_scalar(item);
                return true;
            }
            let mut columns = scope.columns_of(item);
            if let Some(column) = columns.find(|c| c.name.eq_ignore_ascii_case(name)) {
                self.read(&column.of);
                *expr = column.to.clone();
                return true;
            }
            if scope.open.contains(&item.new) {
                *parts = vec![item.new.clone(), name.clone()];
                return true;
            }
        }
        false
    }
}

impl Session {
    /// Bind the names in the query of a view, and apply a change to them that is about to happen.
    pub(super) fn bind_view(
        &self,
        query: &Query,
        rename: Option<Rename<'_>>,
    ) -> SqlResult<BoundQuery> {
        let mut bare_names = HashSet::new();
        let mut json =
            serde_json::to_value(query).map_err(|e| SqlError::internal(e.to_string()))?;
        visit_identifiers(&mut json, &mut |parts| {
            let name = match parts {
                [name] => name.as_str(),
                [.., table, name] if name == "*" => table.as_str(),
                _ => None,
            };
            bare_names.extend(name.map(str::to_ascii_lowercase));
        });
        let binder = Binder {
            session: self,
            rename,
            reads: RefCell::default(),
            types: RefCell::default(),
            problem: RefCell::default(),
            bare_names,
        };
        let params = RefCell::default();
        let mut query = query.clone();
        binder.query(&Describer::of_view(self, &params), &mut query, None)?;
        let reads = binder.reads.take().into_iter();
        Ok(BoundQuery {
            query,
            reads: reads
                .map(|((schema, name), columns)| ViewSource {
                    schema,
                    name,
                    columns: columns.into_iter().collect(),
                })
                .collect(),
            types: binder.types.take(),
            problem: binder.problem.take(),
        })
    }
}
