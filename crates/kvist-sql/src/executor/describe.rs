//! Columns and types of queries: before they run, and to settle those of a result.

use std::borrow::Cow;
use std::rc::Rc;

use super::columns::{is_always_generated, update_of_generated};
use super::functions::stack_position;
use super::select::Bindings;
use super::shown_types::ShownTypes;
use super::*;
use crate::builtins::is_builtin;
use crate::parser::reject_calls;
use crate::stored_times::{is_pinning, pin_times, uses_session_zone};
use crate::suggest::{Kind, Scopes};
use crate::types::ShownType;
use crate::typing::{
    TypeEnv, all_fields, expect_type, infer_params, needs_check, needs_resolve, resolve,
    resolve_assigned, resolve_condition, row_element_types, row_items, series_type, static_type,
    unify_or_fail,
};

/// Output columns; the type is `None` where only the values can tell.
pub(super) type Columns = Vec<(String, Option<DataType>)>;

/// Names and types of the columns of a `FROM` item.
pub(super) type Relation = (Vec<(Option<String>, String)>, Vec<DataType>);

/// Lower-case schema and name of a view, and how many views it was found inside of.
type ViewKey = (Option<String>, String, usize);
type ColumnsOfViews = HashMap<ViewKey, Vec<ColumnInfo>>;

fn column_names(names: &Bindings) -> Vec<String> {
    names.iter().map(|(_, name)| name.clone()).collect()
}

/// Where a table keeps an expression.
#[derive(Clone, Copy)]
pub(super) enum TableExpr<'a> {
    Check,
    Default(&'a ColumnDef),
    Generated(&'a ColumnDef),
    Index(IndexMethod),
    IndexPredicate,
}

/// Flags collected while [`Describer`] walks a statement.
#[derive(Default, Clone, Copy)]
struct VisitFlags {
    /// True if any visited expression, RLS policy, or view query uses one of the four stable
    /// session functions.
    has_stable_session: bool,
    /// True if any visited table (directly, via a view, or as a DML target) has RLS enabled.
    has_rls: bool,
    /// True if any table factor in the statement (or an expanded view) uses `AS OF`.
    has_as_of: bool,
    /// True if the statement invokes a non-builtin function or procedure.
    has_user_function: bool,
}

const CACHE_COLD: u8 = 0;
const CACHE_ARMED: u8 = 1;
const CACHE_READY: u8 = 2;

/// Cached outcome of a successful [`Session::check_statement`] for one prepared statement.
///
/// Stored per prepared statement (never in a `thread_local!`). Populated only when
/// `check_statement` succeeds (`Ok(())`) so errors always preserve their exact SQLSTATE, message,
/// and check order. Unnamed one-shot statements start in `CACHE_COLD` so single-execution
/// `Parse+Bind+Execute` pays no mutex lock or allocation; a second execution arms and caches.
pub struct StatementCheckCache {
    state: std::sync::atomic::AtomicU8,
    entry: std::sync::Mutex<Option<CheckedStmt>>,
    #[cfg(test)]
    hits: std::sync::atomic::AtomicUsize,
}

impl Default for StatementCheckCache {
    fn default() -> Self {
        Self::new()
    }
}

impl StatementCheckCache {
    /// Cache for a named prepared statement (populates on first successful execution).
    pub const fn new() -> Self {
        Self {
            state: std::sync::atomic::AtomicU8::new(CACHE_ARMED),
            entry: std::sync::Mutex::new(None),
            #[cfg(test)]
            hits: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    /// Cache for an unnamed statement (skips caching on the first execution so one-shot
    /// `Parse+Bind+Execute` avoids mutex/cache overhead; populates if executed a second time).
    pub const fn cold() -> Self {
        Self {
            state: std::sync::atomic::AtomicU8::new(CACHE_COLD),
            entry: std::sync::Mutex::new(None),
            #[cfg(test)]
            hits: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    /// Drop any cached check entry so the next execution re-validates (`DISCARD PLANS`).
    pub fn clear(&self) {
        if let Ok(mut guard) = self.entry.lock() {
            *guard = None;
        }
        self.state
            .store(CACHE_ARMED, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(test)]
    pub fn hits(&self) -> usize {
        self.hits.load(std::sync::atomic::Ordering::Relaxed)
    }
}

struct CheckedStmt {
    /// Catalog version when `check_statement` succeeded (never `NO_CATALOG_VERSION`).
    catalog_ver: u64,
    /// Branch name and unique branch id (never reused across branch delete/recreate).
    branch: Arc<str>,
    branch_id: Option<u64>,
    /// Database name bound to the session.
    database: Arc<str>,
    /// Raw `search_path` setting when checked (`None` for the default path).
    search_path: Option<String>,
    /// Bound parameter types passed into `check_statement`.
    param_types: Box<[Option<DataType>]>,
    /// True if `function_may_write` was evaluated for autocommit (`tx.is_none()` at check time)
    /// or the statement calls no non-builtin function.
    checked_may_write: bool,
    /// Replayed `Session::names_exist` value.
    names_exist: bool,
    /// Replayed `Session::settings_may_change` value.
    settings_may_change: bool,
    /// Replayed `Session::function_may_write` value (used when `tx.is_none()`).
    function_may_write: bool,
    /// Active role and `row_security` setting when `has_rls` was true (`None` for non-RLS).
    rls_guard: Option<(String, rls::RowSecurityGuc)>,
}

/// Finds the columns of queries without running them.
pub(super) struct Describer<'a> {
    session: &'a Session,
    /// `WITH` queries by lower-case name.
    ctes: HashMap<String, Vec<ColumnInfo>>,
    /// Those that ran already.
    done: Option<&'a CteMap>,
    /// How many views this is inside of. The parser limits how deep queries are nested.
    depth: usize,
    /// Rows of the surrounding queries.
    outer: Arc<Vec<OuterRow>>,
    params: &'a RefCell<Vec<Option<DataType>>>,
    problems: Rc<RefCell<Problems>>,
    /// Those in `done` that were named.
    read_ctes: Rc<RefCell<HashSet<String>>>,
    /// Columns of the views seen so far, by name and `depth`. Without this, views that name each
    /// other several times would take exponential time.
    views: Rc<RefCell<ColumnsOfViews>>,
    /// The same for `view_sources`.
    sources_of_views: Rc<RefCell<HashMap<ViewKey, Sources>>>,
    /// Flags accumulated across the walk (including nested scopes and expanded views).
    flags: Rc<Cell<VisitFlags>>,
    /// Look for operators that do not fit their operands, too. Needs the types of all parameters.
    pub(super) check_types: bool,
    /// Report a catalog column that does not exist, too.
    pub(super) check_catalog: bool,
    /// Only while an error is explained, see `Session::explain_column`.
    scopes: Option<Rc<Scopes>>,
    /// Tell enums and `varchar` from `text`.
    shown: Option<Rc<ShownTypes<'a>>>,
    /// Only true while visiting the `RETURNING` list of a `MERGE` statement.
    in_merge_returning: bool,
}

/// What a subquery reads besides its own tables.
pub(super) struct Needs {
    /// Columns of a query around it, so every row can have another result.
    pub(super) outer_row: bool,
    /// `WITH` queries defined around it, in lower case.
    pub(super) ctes: HashSet<String>,
}

/// What is wrong with the names in a statement.
#[derive(Default)]
struct Problems {
    first: Option<SqlError>,
    /// The columns that were not found.
    names: Vec<(Option<String>, String)>,
    /// Bare identifiers that resolved only as a local table alias (whole row), not a local column.
    /// An outer query's column with the same name takes precedence in PostgreSQL.
    has_bare_table_ref: bool,
    /// The columns of some table are not known, so a missing name says nothing.
    unsure: bool,
}

fn known(columns: Columns) -> Vec<ColumnInfo> {
    let known = |(name, data_type): (String, Option<DataType>)| ColumnInfo {
        name,
        data_type: data_type.unwrap_or(DataType::Text),
        own_oid: None,
    };
    columns.into_iter().map(known).collect()
}

/// A column that can be `NULL` and has nothing else to it.
fn plain_column(data_type: DataType) -> ColumnDef {
    ColumnDef {
        comment: None,
        name: String::new(),
        data_type,
        nullable: true,
        primary_key: false,
        unique: false,
        auto_increment: false,
        default_expr: None,
        check_expr: None,
        references: None,
        numeric_precision: None,
        numeric_scale: None,
        type_display: None,
        is_domain: false,
        char_max_length: None,
        generated_expr: None,
        identity: None,
        sequence_options: None,
        missing: None,
        missing_value: None,
    }
}

/// Extract type modifiers (`VARCHAR(n)`, `NUMERIC(p, s)`, named enum/composite) from an explicit
/// cast expression. Returns `(col_def, needs_resolve)`.
fn cast_source_column(expr: &Expr) -> Option<(ColumnDef, bool)> {
    let Expr::Cast {
        data_type,
        numeric_precision,
        numeric_scale,
        type_name,
        ..
    } = expr
    else {
        return None;
    };
    let is_varchar = *data_type == DataType::Text && numeric_precision.is_some();
    if is_varchar {
        return Some((
            ColumnDef {
                char_max_length: numeric_precision.map(u32::from),
                ..plain_column(DataType::Text)
            },
            false,
        ));
    }
    if *data_type == DataType::Numeric && (numeric_precision.is_some() || numeric_scale.is_some()) {
        return Some((
            ColumnDef {
                numeric_precision: *numeric_precision,
                numeric_scale: *numeric_scale,
                ..plain_column(DataType::Numeric)
            },
            false,
        ));
    }
    if let Some(name) = type_name {
        return Some((
            ColumnDef {
                comment: None,
                type_display: Some(name.clone()),
                ..plain_column(data_type.clone())
            },
            true,
        ));
    }
    None
}

/// Columns of a query that may be columns of a table (or explicit casts), with the name they have
/// in the query and whether `type_display` still needs `search_path` resolution.
type Sources = Vec<(String, Option<(ColumnDef, bool)>)>;

fn calls_function(expr: &Expr) -> bool {
    let mut found = matches!(expr, Expr::Function { .. });
    for_each_child(expr, &mut |e| found = found || calls_function(e));
    found
}

/// Replace `(row).*` by the fields of the row.
fn expand_rows(items: &[SelectItem], env: &TypeEnv<'_>) -> SqlResult<Vec<SelectItem>> {
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let SelectItem::Expr {
            expr: Expr::Field { expr, .. },
            ..
        } = item
        else {
            out.push(item.clone());
            continue;
        };
        if !item.is_star() {
            out.push(item.clone());
            continue;
        }
        out.extend(
            all_fields(expr, env)?
                .into_iter()
                .map(|name| SelectItem::Expr {
                    alias: Some(name.clone()),
                    expr: Expr::Field {
                        expr: expr.clone(),
                        name,
                    },
                }),
        );
    }
    Ok(out)
}

/// The output columns of a select list.
fn select_columns(items: &[SelectItem], env: &TypeEnv<'_>) -> Columns {
    if items.iter().any(SelectItem::is_row_star)
        && let Ok(items) = expand_rows(items, env)
    {
        return select_columns(&items, env);
    }
    let column = |i: usize| (env.names[i].1.clone(), Some(env.types[i].clone()));
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        match item {
            SelectItem::Wildcard => out.extend(star_columns(env.names).into_iter().map(column)),
            SelectItem::QualifiedWildcard(q) => {
                out.extend(columns_of(env.names, q).into_iter().map(column));
            }
            SelectItem::Expr { expr, alias } => {
                let name = alias.clone().unwrap_or_else(|| default_expr_name(expr));
                out.push((name, static_type(expr, env)));
            }
        }
    }
    out
}

#[inline(never)]
pub(super) fn view_too_deep(name: &str) -> SqlError {
    SqlError::Pg {
        code: "42P17",
        message: format!("view \"{name}\" is recursive or nested too deeply"),
    }
}

/// Lasts as long as the columns of a view are being looked up.
pub(super) struct ViewVisit<'a> {
    session: &'a Session,
    key: Vec<u8>,
}

impl Drop for ViewVisit<'_> {
    fn drop(&mut self) {
        (self.session.visited_views.borrow_mut()).remove(&self.key);
    }
}

impl Session {
    /// Must be called before looking for the columns of a view in its query. `None` if that is
    /// going on already, so the view reads itself, or if too many views are inside each other or
    /// the stack is almost full.
    /// `CREATE VIEW` rejects most of those, but older databases can have them.
    #[inline(never)]
    pub(super) fn visit_view(&self, view: &ViewSchema) -> Option<ViewVisit<'_>> {
        let key = view_catalog_key_in_schema(&view.schema, &view.name);
        let mut visited = self.visited_views.borrow_mut();
        if self.check_stack().is_err() {
            return None;
        }
        if self.view_depth.get() + visited.len() >= MAX_VIEW_DEPTH || !visited.insert(key.clone()) {
            return None;
        }
        Some(ViewVisit { session: self, key })
    }
}

impl<'a> Describer<'a> {
    pub(super) fn new(session: &'a Session, done: Option<&'a CteMap>) -> Self {
        Self {
            session,
            ctes: HashMap::new(),
            done,
            // Those that are running count as well, for the sake of the stack.
            depth: session.view_depth.get(),
            outer: done.map(|_| session.outer()).unwrap_or_default(),
            params: &session.param_types,
            problems: Rc::default(),
            read_ctes: Rc::default(),
            views: Rc::default(),
            sources_of_views: Rc::default(),
            flags: Rc::default(),
            check_types: false,
            check_catalog: false,
            scopes: None,
            shown: None,
            in_merge_returning: false,
        }
    }

    /// For the query of a view, which has no parameters.
    pub(super) fn of_view(
        session: &'a Session,
        params: &'a RefCell<Vec<Option<DataType>>>,
    ) -> Self {
        Self {
            params,
            ..Self::new(session, None)
        }
    }

    /// Let the statement read the transition tables of the running trigger.
    pub(super) fn add_transitions(&mut self) {
        for (name, table) in self.session.transitions.borrow().iter() {
            self.ctes.insert(name.clone(), table.columns.clone());
        }
    }

    pub(super) fn nested(&self) -> Self {
        Self {
            session: self.session,
            ctes: self.ctes.clone(),
            done: self.done,
            depth: self.depth,
            outer: Arc::clone(&self.outer),
            params: self.params,
            problems: Rc::clone(&self.problems),
            read_ctes: Rc::clone(&self.read_ctes),
            views: Rc::clone(&self.views),
            sources_of_views: Rc::clone(&self.sources_of_views),
            flags: Rc::clone(&self.flags),
            check_types: self.check_types,
            check_catalog: self.check_catalog,
            scopes: self.scopes.clone(),
            shown: self.shown.clone(),
            in_merge_returning: self.in_merge_returning,
        }
    }

    /// Are the columns of some table not known?
    pub(super) fn is_unsure(&self) -> bool {
        self.problems.borrow().unsure
    }

    /// Did describing this query record an error?
    pub(super) fn has_problem(&self) -> bool {
        self.problems.borrow().first.is_some()
    }

    /// The columns of a select list, for the tables in `from`.
    pub(super) fn outputs(&self, items: &[SelectItem], from: &Relation) -> Columns {
        let subquery = |q: &Query, env: &TypeEnv<'_>| self.query_types_in(q, env);
        self.select(items, &self.env(from, None, &subquery))
    }

    /// The columns of a select list in an already-constructed `TypeEnv` (preserving `parent`).
    pub(super) fn outputs_in(&self, items: &[SelectItem], env: &TypeEnv<'_>) -> Columns {
        self.select(items, env)
    }

    fn report(&self, problem: SqlError) {
        let mut problems = self.problems.borrow_mut();
        if !problems.unsure {
            problems.first.get_or_insert(problem);
        }
    }

    /// The columns of a table that are unknown.
    fn unsure(&self) -> Vec<ColumnInfo> {
        self.problems.borrow_mut().unsure = true;
        Vec::new()
    }

    /// `select_columns` for a query that others read from.
    fn select(&self, items: &[SelectItem], env: &TypeEnv<'_>) -> Columns {
        let is_unknown = |item: &SelectItem| match item {
            SelectItem::Expr { expr, .. } => {
                calls_function(expr) && static_type(expr, env).is_none()
            }
            _ => false,
        };
        if self.check_types && items.iter().any(is_unknown) {
            // Unlike a string literal, the result does not have to be a text.
            self.unsure();
        }
        select_columns(items, env)
    }

    pub(super) fn add_ctes(&mut self, ctes: &[Cte], recursive: bool, parent: Option<&TypeEnv<'_>>) {
        for cte in ctes {
            self.add_cte(cte, recursive, parent);
        }
    }

    pub(super) fn add_cte(&mut self, cte: &Cte, recursive: bool, parent: Option<&TypeEnv<'_>>) {
        let mut columns = match &cte.body {
            CteBody::Query(q) => match &q.body {
                // The other branch reads the query itself.
                SetExpr::Union { left, .. } if recursive => self.body(left, parent),
                _ => self.query(q, parent),
            },
            CteBody::Insert(s) => self.returning(
                &s.schema,
                &s.table,
                s.alias.as_ref(),
                &[],
                &[],
                &s.returning,
            ),
            CteBody::Update(s) => {
                let alias = s.alias.as_ref();
                self.returning(
                    &s.schema,
                    &s.table,
                    alias,
                    &s.from,
                    &s.from_joins,
                    &s.returning,
                )
            }
            CteBody::Delete(s) => {
                let alias = s.alias.as_ref();
                self.returning(
                    &s.schema,
                    &s.table,
                    alias,
                    &s.using,
                    &s.using_joins,
                    &s.returning,
                )
            }
        };
        for (column, name) in columns.iter_mut().zip(&cte.columns) {
            column.0.clone_from(name);
        }
        self.ctes
            .insert(cte.name.to_ascii_lowercase(), known(columns));
    }

    pub(super) fn has_cte(&self, name: &str) -> bool {
        self.ctes.contains_key(&name.to_ascii_lowercase())
    }

    pub(super) fn query(&self, q: &Query, parent: Option<&TypeEnv<'_>>) -> Columns {
        // The caller notices an interrupt itself.
        if self.depth > MAX_VIEW_DEPTH || self.session.interrupt.check().is_err() {
            self.unsure();
            return Vec::new();
        }
        let mut inner = self.nested();
        inner.add_ctes(&q.with, q.recursive, parent);
        inner.body(&q.body, parent)
    }

    pub(super) fn query_types_in(&self, q: &Query, env: &TypeEnv<'_>) -> Vec<Option<DataType>> {
        self.query(q, Some(env))
            .into_iter()
            .map(|(_, t)| t)
            .collect()
    }

    pub(super) fn env<'e>(
        &'e self,
        relation: &'e Relation,
        parent: Option<&'e TypeEnv<'e>>,
        subquery: &'e dyn Fn(&Query, &TypeEnv<'_>) -> Vec<Option<DataType>>,
    ) -> TypeEnv<'e> {
        TypeEnv {
            names: &relation.0,
            types: &relation.1,
            outer: &self.outer,
            parent,
            params: self.params,
            subquery,
            functions: self.session,
            shown: self.shown.as_deref().map(|s| s as _),
        }
    }

    pub(super) fn body(&self, body: &SetExpr, parent: Option<&TypeEnv<'_>>) -> Columns {
        let subquery = |q: &Query, env: &TypeEnv<'_>| self.query_types_in(q, env);
        match body {
            SetExpr::Select(sel) => {
                let from = self.from(&sel.from, &sel.joins, parent);
                self.select(&sel.projection, &self.env(&from, parent, &subquery))
            }
            SetExpr::Union { left, right, .. }
            | SetExpr::Intersect { left, right, .. }
            | SetExpr::Except { left, right, .. } => {
                let mut columns = self.body(left, parent);
                for (l, r) in columns.iter_mut().zip(self.body(right, parent)) {
                    if let Ok(t) = unify_or_fail("", [&l.1, &r.1].into_iter()) {
                        l.1 = t;
                    }
                }
                columns
            }
            SetExpr::Query(q) => self.query(q, parent),
            SetExpr::Values(rows) => {
                let none = Default::default();
                let env = self.env(&none, parent, &subquery);
                // Rows that seem not to fit could do so once the types of all parameters are known.
                let unknown = |_| vec![None; rows.first().map_or(0, Vec::len)];
                values_types(rows, &env)
                    .unwrap_or_else(unknown)
                    .into_iter()
                    .enumerate()
                    .map(|(i, t)| (format!("column{}", i + 1), t))
                    .collect()
            }
        }
    }

    pub(super) fn from(
        &self,
        from: &[TableFactor],
        joins: &[Join],
        parent: Option<&TypeEnv<'_>>,
    ) -> Relation {
        let mut relation: Relation = Default::default();
        for tf in from {
            let (names, types) = self.factor(tf, &relation, parent);
            relation.0.extend(names);
            relation.1.extend(types);
        }
        for join in joins {
            let left = relation.0.len();
            let (names, types) = self.factor(&join.right, &relation, parent);
            relation.0.extend(names);
            relation.1.extend(types);
            let natural_cols;
            let using_cols: &[String] = if join.natural {
                natural_cols = natural_common_columns(&relation.0[..left], &relation.0[left..])
                    .unwrap_or_default();
                &natural_cols
            } else {
                &join.using
            };
            if !using_cols.is_empty() {
                let (names, types, _) = merge_using_columns_for(
                    (relation.0, relation.1, Vec::new()),
                    join.join_type,
                    using_cols,
                    left,
                );
                relation = (names, types);
            }
        }
        relation
    }

    pub(super) fn factor(
        &self,
        tf: &TableFactor,
        left: &Relation,
        parent: Option<&TypeEnv<'_>>,
    ) -> Relation {
        let subquery = |q: &Query, env: &TypeEnv<'_>| self.query_types_in(q, env);
        let env = self.env(left, parent, &subquery);
        if let Some((from, joins)) = tf.as_joins() {
            // `ON` in the parentheses does not see the tables before them.
            return self.from(from, joins, parent);
        }
        match tf {
            TableFactor::Table {
                schema,
                name,
                alias,
                as_of,
            } => {
                let columns = if as_of.is_some() {
                    // It could have been renamed, dropped, or had other columns.
                    self.mark_as_of();
                    self.unsure();
                    let had_err = self.problems.borrow().first.is_some();
                    let cols = self.table(schema.as_deref(), name);
                    if !had_err {
                        let mut p = self.problems.borrow_mut();
                        if p.first.as_ref().is_some_and(|e| !e.is_needs_offload()) {
                            p.first = None;
                        }
                    }
                    cols
                } else {
                    self.table(schema.as_deref(), name)
                };
                let qualifier = Some(alias.clone().unwrap_or_else(|| name.clone()));
                (columns.into_iter())
                    .map(|c| ((qualifier.clone(), c.name), c.data_type))
                    .unzip()
            }
            TableFactor::Subquery {
                query,
                alias,
                col_aliases,
                lateral,
            } => {
                let columns = known(self.query(query, if *lateral { Some(&env) } else { parent }));
                (columns.into_iter().enumerate())
                    .map(|(i, c)| {
                        let name = col_aliases.get(i).cloned().unwrap_or(c.name);
                        ((alias.clone(), name), c.data_type)
                    })
                    .unzip()
            }
            TableFactor::GenerateSeries {
                start,
                stop,
                step,
                alias,
                column,
                ..
            } => {
                let args = [Some(start), Some(stop), step.as_ref()];
                let types = args.map(|e| e.and_then(|e| static_type(e, &env)));
                (vec![series_name(alias, column)], vec![series_type(&types)])
            }
            TableFactor::Unnest {
                exprs,
                is_call: true,
                with_ordinality,
                alias,
                col_aliases,
                col_defs,
                ..
            } => {
                let Some(call @ Expr::Function { name, args, .. }) = exprs.first() else {
                    return Relation::default();
                };
                let types = args.iter().map(|e| static_type(e, &env)).collect();
                let names = (alias, &col_aliases[..]);
                let mut columns = (self.session)
                    .function_columns(name, args, types, names, col_defs, *with_ordinality)
                    .unwrap_or_else(|e| {
                        self.report(e);
                        self.unsure();
                        Relation::default()
                    });
                if self.shown.is_some()
                    && let Some(first) = columns.1.first_mut()
                    && let Some(shown) = static_type(call, &env)
                    && crate::typing::plain(&shown) == *first
                {
                    *first = shown;
                }
                columns
            }
            TableFactor::Unnest {
                exprs,
                is_call: false,
                without_unnest: true,
                with_ordinality,
                alias,
                col_aliases,
                col_defs,
                ..
            } if matches!(
                exprs.as_slice(),
                [Expr::Function { name, .. }] if srf::is_builtin_srf(name)
            ) =>
            {
                let Some(Expr::Function { name, args, .. }) = exprs.first() else {
                    return Relation::default();
                };
                (self.session)
                    .resolve_builtin_srf_columns(
                        name,
                        args,
                        alias,
                        col_aliases,
                        col_defs,
                        *with_ordinality,
                        Some(&env),
                    )
                    .unwrap_or_else(|e| {
                        self.report(e);
                        self.unsure();
                        Relation::default()
                    })
            }
            TableFactor::Unnest {
                exprs,
                without_unnest,
                with_ordinality,
                alias,
                col_aliases,
                col_defs,
                ..
            } => {
                if !col_defs.is_empty() {
                    self.report(SqlError::syntax(
                        "a column definition list is only allowed for functions returning \"record\"",
                    ));
                    self.unsure();
                }
                let arg_types: Vec<Option<DataType>> =
                    exprs.iter().map(|e| static_type(e, &env)).collect();
                match srf::unnest_columns(
                    exprs,
                    &arg_types,
                    *without_unnest,
                    *with_ordinality,
                    alias,
                    col_aliases,
                ) {
                    Ok(rel) => rel,
                    Err(e) => {
                        self.report(e);
                        self.unsure();
                        Relation::default()
                    }
                }
            }
        }
    }

    pub(super) fn table(&self, schema: Option<&str>, name: &str) -> Vec<ColumnInfo> {
        if schema.is_none() {
            let key = name.to_ascii_lowercase();
            if let Some(columns) = self.ctes.get(&key) {
                return columns.clone();
            }
            if let Some(cte) = self.done.and_then(|d| d.get(&key)) {
                self.read_ctes.borrow_mut().insert(key);
                return cte.columns.clone();
            }
        }
        let info = |c: &ColumnDef| ColumnInfo {
            name: c.name.clone(),
            data_type: match &self.shown {
                Some(shown) => shown.of_column(c),
                None => c.data_type.clone(),
            },
            own_oid: None,
        };
        let system = || {
            super::system_columns::COLUMNS
                .into_iter()
                .map(|(name, data_type)| ColumnInfo {
                    name: name.into(),
                    data_type,
                    own_oid: None,
                })
        };
        match self.session.resolve_table_cached(schema, name) {
            Ok(Some(table)) => {
                if table.row_security_enabled {
                    self.mark_rls();
                }
                return table.columns.iter().map(info).chain(system()).collect();
            }
            Ok(None) => {}
            Err(e) if e.is_needs_offload() => {
                self.report(e);
                return Vec::new();
            }
            Err(_) => {}
        }
        match self.session.catalog_columns(schema, name) {
            Ok(Some(mut columns)) => {
                if self.shown.is_some() {
                    for c in &mut columns {
                        if let Some(vector) = ShownType::of_vector_column(&c.name) {
                            c.data_type = DataType::Shown(vector);
                        }
                    }
                }
                // Clients also ask for catalog columns that only PostgreSQL has.
                if !self.check_catalog {
                    self.unsure();
                }
                return columns;
            }
            Ok(None) => {}
            Err(e) if e.is_needs_offload() => {
                self.report(e);
                return Vec::new();
            }
            Err(_) => {}
        }
        if self.depth >= MAX_VIEW_DEPTH {
            // Running the query fails here too.
            return self.unsure();
        }
        let view_key = self.view_key(schema, name);
        if let Some(columns) = self.views.borrow().get(&view_key) {
            return columns.clone();
        }
        let found = self.session.with_root_view(|root| {
            let view = DbScopedView {
                inner: root,
                prefix: &self.session.db_prefix,
            };
            let search_path = match schema {
                Some(s) => vec![s.to_string()],
                None => self.session.search_path(),
            };
            for s in &search_path {
                if let Some(v) = load_view_in_schema(&view, s, name)? {
                    return Ok((Vec::new(), Some(v)));
                }
            }
            let table = resolve_table_in_search_path(&view, schema, name, &search_path)?;
            let Some(table) = table else {
                if self.session.lookup_sequence(schema, name)?.is_some() {
                    return Ok((sequence_columns(), None));
                }
                self.report(SqlError::undefined_table(name));
                self.unsure();
                return Ok((Vec::new(), None));
            };
            if table.row_security_enabled {
                self.mark_rls();
            }
            let columns = table.columns.iter().map(info).chain(system()).collect();
            Ok((columns, None))
        });
        match found {
            Ok((_, Some(view))) => {
                let Some(_visit) = self.session.visit_view(&view) else {
                    return self.unsure();
                };
                let mut inner = Self::new(self.session, None);
                inner.shown.clone_from(&self.shown);
                inner.depth = self.depth + 1;
                inner.views = Rc::clone(&self.views);
                inner.flags = Rc::clone(&self.flags);
                if !self.flags.get().has_stable_session && query_uses_stable_session(&view.query) {
                    self.mark_stable_session();
                }
                let columns = known(inner.query(&view.query, None));
                self.views.borrow_mut().insert(view_key, columns.clone());
                columns
            }
            Ok((columns, None)) => columns,
            Err(e) if e.is_needs_offload() => {
                self.report(e);
                Vec::new()
            }
            Err(_) => self.unsure(),
        }
    }

    fn view_key(&self, schema: Option<&str>, name: &str) -> ViewKey {
        (
            schema.map(str::to_ascii_lowercase),
            name.to_ascii_lowercase(),
            self.depth,
        )
    }

    /// For each output column of a query, the column of a table that it shows unchanged. Enums and the
    /// limits of types are only known from there.
    fn source_columns(&self, query: &Query) -> Vec<Option<ColumnDef>> {
        self.sources(query, false)
            .into_iter()
            .map(|(_, c)| c.map(|(col, _)| col))
            .collect()
    }

    /// Like `source_columns`, also carrying explicit cast modifiers and whether `type_display`
    /// came from an unresolved AST cast (rather than an already-resolved catalog column).
    fn source_columns_with_casts(&self, query: &Query) -> Vec<Option<(ColumnDef, bool)>> {
        self.sources(query, true)
            .into_iter()
            .map(|(_, c)| c)
            .collect()
    }

    fn sources(&self, query: &Query, include_casts: bool) -> Sources {
        let select = match &query.body {
            // A `WITH` query can have the name of a table.
            _ if !query.with.is_empty() || self.depth > MAX_VIEW_DEPTH => return Vec::new(),
            SetExpr::Select(select) => select,
            SetExpr::Query(query) => return self.nested().sources(query, include_casts),
            _ => return Vec::new(),
        };
        let mut tables: Vec<(Option<&str>, Sources)> = Vec::new();
        for factor in select
            .from
            .iter()
            .chain(select.joins.iter().map(|j| &j.right))
        {
            tables.push(self.factor_sources(factor, include_casts));
        }
        let find = |table: Option<&str>, name: &str| {
            let is_named = |t: &&(Option<&str>, Sources)| match (table, t.0) {
                (None, _) => true,
                (Some(table), Some(alias)) => alias.eq_ignore_ascii_case(table),
                (Some(_), None) => false,
            };
            (tables.iter().filter(is_named))
                .flat_map(|(_, columns)| columns)
                .find(|(n, _)| n.eq_ignore_ascii_case(name))
                .and_then(|(_, column)| column.clone())
        };
        let merges = select.joins.iter().any(Join::has_using);
        let mut out = Sources::new();
        for item in &select.projection {
            match item {
                // Its columns are in another order.
                SelectItem::Wildcard if merges => return Vec::new(),
                item if item.is_row_star() => return Vec::new(),
                SelectItem::Wildcard => {
                    out.extend(
                        tables
                            .iter()
                            .flat_map(|(_, columns)| columns.iter().cloned()),
                    );
                }
                SelectItem::QualifiedWildcard(table) => {
                    let named = tables.iter().filter(|(alias, _)| {
                        alias.is_some_and(|alias| alias.eq_ignore_ascii_case(table))
                    });
                    out.extend(named.flat_map(|(_, columns)| columns.iter().cloned()));
                }
                SelectItem::Expr { expr, alias } => {
                    let column = match expr {
                        Expr::Identifier(name) => find(None, name),
                        Expr::CompoundIdent(parts) => match &parts[..] {
                            [table, name] => find(Some(table), name),
                            _ => None,
                        },
                        _ if include_casts => cast_source_column(expr),
                        _ => None,
                    };
                    let name = alias.clone().unwrap_or_else(|| default_expr_name(expr));
                    out.push((name, column));
                }
            }
        }
        out
    }

    /// The name of a table in `FROM`, and its columns.
    fn factor_sources<'t>(
        &self,
        factor: &'t TableFactor,
        include_casts: bool,
    ) -> (Option<&'t str>, Sources) {
        match factor {
            TableFactor::Table {
                schema,
                name,
                alias,
                as_of: None,
            } => {
                let schema = schema.as_deref();
                let columns = match self.session.resolve_table_cached(schema, name) {
                    Ok(Some(table)) => (table.columns.iter())
                        .map(|c| {
                            let column = ColumnDef {
                                comment: None,
                                type_display: c.type_display.clone(),
                                is_domain: c.is_domain,
                                numeric_precision: c.numeric_precision,
                                numeric_scale: c.numeric_scale,
                                char_max_length: c.char_max_length,
                                ..plain_column(c.data_type.clone())
                            };
                            (c.name.clone(), Some((column, false)))
                        })
                        .collect(),
                    _ => {
                        let columns = self.view_sources(schema, name);
                        match columns.is_empty() {
                            true => self.unknown_sources(factor),
                            false => columns,
                        }
                    }
                };
                (Some(alias.as_deref().unwrap_or(name)), columns)
            }
            TableFactor::Subquery {
                query,
                alias: Some(alias),
                col_aliases,
                ..
            } if col_aliases.is_empty() => {
                let columns = self.nested().sources(query, include_casts);
                match columns.is_empty() {
                    true => (Some(alias), self.unknown_sources(factor)),
                    false => (Some(alias), columns),
                }
            }
            _ => (None, self.unknown_sources(factor)),
        }
    }

    /// `sources` for a view, or nothing if there is no such view or it is not followed.
    fn view_sources(&self, schema: Option<&str>, name: &str) -> Sources {
        if self.depth >= MAX_VIEW_DEPTH {
            return Vec::new();
        }
        let key = self.view_key(schema, name);
        if let Some(sources) = self.sources_of_views.borrow().get(&key) {
            return sources.clone();
        }
        let Ok(Some(view)) = self.session.find_view(schema, name) else {
            return Vec::new();
        };
        let Some(_visit) = self.session.visit_view(&view) else {
            return Vec::new();
        };
        let mut inner = self.nested();
        inner.depth += 1;
        let sources = inner.sources(&view.query, false);
        (self.sources_of_views.borrow_mut()).insert(key, sources.clone());
        sources
    }

    /// The names of columns that are not followed to a table.
    fn unknown_sources(&self, factor: &TableFactor) -> Sources {
        let (names, _) = self.factor(factor, &Relation::default(), None);
        names.into_iter().map(|(_, name)| (name, None)).collect()
    }

    /// The columns of `RETURNING`, which can also name those of the joined tables.
    fn returning(
        &self,
        schema: &Option<String>,
        table: &str,
        alias: Option<&String>,
        from: &[TableFactor],
        joins: &[Join],
        items: &[SelectItem],
    ) -> Columns {
        if items.is_empty() {
            return Vec::new();
        }
        let relation = self.target(schema, table, alias, from, joins);
        let subquery = |q: &Query, env: &TypeEnv<'_>| self.query_types_in(q, env);
        self.select(items, &self.env(&relation, None, &subquery))
    }

    /// The columns of a table that is written to, and of the tables joined with it.
    fn target(
        &self,
        schema: &Option<String>,
        table: &str,
        alias: Option<&String>,
        from: &[TableFactor],
        joins: &[Join],
    ) -> Relation {
        let mut target = Self::new(self.session, None);
        target.shown.clone_from(&self.shown);
        target.depth = self.depth;
        target.problems = Rc::clone(&self.problems);
        target.views = Rc::clone(&self.views);
        target.flags = Rc::clone(&self.flags);
        let columns = target.table(schema.as_deref(), table);
        let qualifier = Some(alias.cloned().unwrap_or_else(|| table.to_string()));
        let mut relation: (Vec<_>, Vec<_>) = (columns.into_iter())
            .map(|c| ((qualifier.clone(), c.name), c.data_type))
            .unzip();
        let (names, types) = self.from(from, joins, None);
        relation.0.extend(names);
        relation.1.extend(types);
        relation
    }

    fn statement(&mut self, stmt: &Statement) -> Vec<ColumnInfo> {
        let text = |name: &str| {
            vec![ColumnInfo {
                name: name.into(),
                data_type: DataType::Text,
                own_oid: None,
            }]
        };
        match stmt {
            Statement::Query(q) => known(self.query(q, None)),
            Statement::Insert(s) => {
                self.add_ctes(&s.with, s.recursive, None);
                known(self.returning(
                    &s.schema,
                    &s.table,
                    s.alias.as_ref(),
                    &[],
                    &[],
                    &s.returning,
                ))
            }
            Statement::Update(s) => {
                self.add_ctes(&s.with, s.recursive, None);
                let (from, joins) = (&s.from, &s.from_joins);
                known(self.returning(
                    &s.schema,
                    &s.table,
                    s.alias.as_ref(),
                    from,
                    joins,
                    &s.returning,
                ))
            }
            Statement::Delete(s) => {
                self.add_ctes(&s.with, s.recursive, None);
                let (from, joins) = (&s.using, &s.using_joins);
                known(self.returning(
                    &s.schema,
                    &s.table,
                    s.alias.as_ref(),
                    from,
                    joins,
                    &s.returning,
                ))
            }
            Statement::Merge(s) => {
                self.add_ctes(&s.with, s.recursive, None);
                let from = std::slice::from_ref(&s.source);
                known(self.returning(
                    &s.schema,
                    &s.table,
                    s.alias.as_ref(),
                    from,
                    &[],
                    &s.returning,
                ))
            }
            Statement::Show { name } => text(name),
            Statement::Explain { .. } => text("QUERY PLAN"),
            Statement::Execute { name, .. } => self.session.describe_execute(name),
            Statement::Call(call) => {
                let types = self.call_types(call);
                self.session.describe_call(call, &types)
            }
            _ => Vec::new(),
        }
    }
}

// Finding the types of parameters means to visit every expression where it stands.
impl Describer<'_> {
    /// The types of the arguments of a `CALL`. Its parameters get those of the procedure.
    fn call_types(&self, call: &CallStmt) -> Vec<Option<DataType>> {
        let subquery = |q: &Query, env: &TypeEnv<'_>| self.query_types_in(q, env);
        let relation = Relation::default();
        let env = self.env(&relation, None, &subquery);
        for arg in &call.args {
            self.visit(arg, &env);
        }
        let expr = Expr::Function {
            name: call.name.clone(),
            function_id: None,
            args: call.args.clone(),
            distinct: false,
            over: None,
            filter: None,
            order_by: Vec::new(),
        };
        infer_params(&expr, &env);
        call.args.iter().map(|a| static_type(a, &env)).collect()
    }

    fn visit_statement(&self, mut stmt: &Statement) {
        while let Statement::Explain { inner, .. } = stmt {
            stmt = inner;
        }
        match stmt {
            Statement::Query(q) => self.visit_query(q, None, &[]),
            Statement::CreateTableAs(ctas) => self.visit_query(&ctas.query, None, &[]),
            Statement::CreateMaterializedView(mv) => self.visit_query(&mv.query, None, &[]),
            Statement::Insert(s) => self.visit_insert(s),
            Statement::Update(s) => self.visit_update(s),
            Statement::Delete(s) => self.visit_delete(s),
            Statement::Merge(s) => self.visit_merge(s),
            Statement::Call(call) => {
                self.mark_user_function();
                drop(self.call_types(call));
            }
            _ => {}
        }
    }

    #[inline(never)]
    fn check_expr_name(&self, expr: &Expr, env: &TypeEnv<'_>) {
        if let Err(problem) = env.check_name(expr) {
            if let Some(scopes) = &self.scopes {
                scopes.explain(&problem, expr);
            }
            for_each_column(expr, &mut |table, name| {
                let name = (table.map(str::to_string), name.to_string());
                self.problems.borrow_mut().names.push(name);
            });
            self.report(problem);
        } else if let Expr::Identifier(name) = expr
            && env.is_table(name)
        {
            self.problems.borrow_mut().has_bare_table_ref = true;
        }
    }

    fn visit(&self, expr: &Expr, env: &TypeEnv<'_>) {
        if let Expr::Function { name, args, .. } = expr
            && name == crate::parser::COMPARE_ROWS
            && let [op, left, right] = &args[..]
        {
            self.visit(op, env);
            self.visit_compare_rows(left, right, env);
            infer_params(expr, env);
            return;
        }
        for_each_child(expr, &mut |e| self.visit(e, env));
        self.check_expr_name(expr, env);
        if let Expr::Subquery(q)
        | Expr::Exists { subquery: q, .. }
        | Expr::InSubquery { subquery: q, .. } = expr
        {
            self.visit_query(q, Some(env), &[]);
            let wanted = match expr {
                Expr::Exists { .. } => None,
                Expr::InSubquery { expr, .. } => Some(row_items(expr).len()),
                _ => Some(1),
            };
            let found = self.query(q, Some(env)).len();
            if wanted.is_some_and(|n| n != found) {
                self.report(SqlError::syntax(match expr {
                    Expr::InSubquery { .. } if wanted > Some(found) => {
                        "subquery has too few columns"
                    }
                    Expr::InSubquery { .. } => "subquery has too many columns",
                    _ => "subquery must return only one column",
                }));
            }
        }
        infer_params(expr, env);
        if matches!(expr, Expr::Function { .. }) {
            self.visit_function_checks(expr, env);
        }
    }

    #[inline(never)]
    fn visit_function_checks(&self, expr: &Expr, env: &TypeEnv<'_>) {
        let Expr::Function {
            name,
            args,
            distinct,
            over,
            filter,
            order_by,
            ..
        } = expr
        else {
            return;
        };
        if name.eq_ignore_ascii_case("merge_action") {
            if !self.in_merge_returning {
                self.problems.borrow_mut().first.get_or_insert_with(|| {
                    SqlError::Pg {
                        code: "42601",
                        message: "MERGE_ACTION() can only be used in the RETURNING list of a MERGE command".into(),
                    }
                });
            } else if !args.is_empty()
                || *distinct
                || over.is_some()
                || filter.is_some()
                || !order_by.is_empty()
            {
                self.problems
                    .borrow_mut()
                    .first
                    .get_or_insert_with(|| SqlError::syntax("MERGE_ACTION() takes no arguments"));
            }
        }
        if !self.flags.get().has_stable_session && is_stable_session_function(name) {
            self.mark_stable_session();
        }
        if self.check_types && !is_builtin(name) {
            self.mark_user_function();
            let types = args.iter().map(|e| static_type(e, env)).collect();
            (self.session.check_function(name, args, types)).unwrap_or_else(|e| self.report(e));
        }
    }

    #[inline(never)]
    fn visit_compare_rows(&self, left: &Expr, right: &Expr, env: &TypeEnv<'_>) {
        fn unwrap_subquery(e: &Expr) -> Option<&Query> {
            match e {
                Expr::Subquery(q) => Some(q),
                Expr::Function { name, args, .. } if name == "__kvist_enum_rank" => {
                    match args.first() {
                        Some(Expr::Subquery(q)) => Some(q),
                        _ => None,
                    }
                }
                _ => None,
            }
        }
        match (unwrap_subquery(left), unwrap_subquery(right)) {
            (None, Some(rq)) => {
                self.visit(left, env);
                let left_types = row_element_types(left, env);
                let wanted = left_types.as_deref().unwrap_or(&[]);
                self.visit_query(rq, Some(env), wanted);
                let right_len = self.query(rq, Some(env)).len();
                if let Some(lt) = &left_types {
                    match right_len.cmp(&lt.len()) {
                        Ordering::Equal => {}
                        Ordering::Greater => {
                            self.report(SqlError::syntax("subquery has too many columns"));
                        }
                        Ordering::Less => {
                            self.report(SqlError::syntax("subquery has too few columns"));
                        }
                    }
                }
            }
            (Some(lq), None) => {
                self.visit(right, env);
                let right_types = row_element_types(right, env);
                let wanted = right_types.as_deref().unwrap_or(&[]);
                self.visit_query(lq, Some(env), wanted);
                let left_len = self.query(lq, Some(env)).len();
                if let Some(rt) = &right_types {
                    match left_len.cmp(&rt.len()) {
                        Ordering::Equal => {}
                        Ordering::Greater => {
                            self.report(SqlError::syntax("subquery has too many columns"));
                        }
                        Ordering::Less => {
                            self.report(SqlError::syntax("subquery has too few columns"));
                        }
                    }
                }
            }
            _ => {
                self.visit(left, env);
                self.visit(right, env);
                if let (Some(lt), Some(rt)) =
                    (row_element_types(left, env), row_element_types(right, env))
                    && lt.len() != rt.len()
                {
                    self.report(SqlError::syntax(
                        "unequal number of entries in row expressions",
                    ));
                }
            }
        }
    }

    fn mark_stable_session(&self) {
        let mut f = self.flags.get();
        f.has_stable_session = true;
        self.flags.set(f);
    }

    fn mark_rls(&self) {
        let mut f = self.flags.get();
        f.has_rls = true;
        f.has_stable_session = true;
        self.flags.set(f);
    }

    fn mark_as_of(&self) {
        let mut f = self.flags.get();
        f.has_as_of = true;
        self.flags.set(f);
    }

    fn mark_user_function(&self) {
        let mut f = self.flags.get();
        f.has_user_function = true;
        self.flags.set(f);
    }

    /// Visit an expression that has to be of type `t`.
    fn visit_as(&self, expr: &Expr, t: Option<DataType>, env: &TypeEnv<'_>) {
        self.visit(expr, env);
        expect_type(expr, t, env);
        if self.check_types && self.problems.borrow().first.is_none() && needs_resolve(expr) {
            resolve(&mut expr.clone(), env).map_or_else(|e| self.report(e), drop);
        }
    }

    fn visit_condition(&self, expr: &Expr, what: &str, env: &TypeEnv<'_>) {
        self.visit(expr, env);
        expect_type(expr, Some(DataType::Bool), env);
        if self.check_types && self.problems.borrow().first.is_none() && needs_check(expr) {
            resolve_condition(&mut expr.clone(), env, what).unwrap_or_else(|e| self.report(e));
        }
    }

    fn visit_items(&self, items: &[SelectItem], env: &TypeEnv<'_>) {
        for item in items {
            match item {
                SelectItem::Expr {
                    expr: Expr::Field { expr, .. },
                    ..
                } if item.is_row_star() => {
                    self.visit_as(expr, None, env);
                    all_fields(expr, env).map_or_else(|e| self.report(e), drop);
                }
                SelectItem::Expr { expr, .. } => self.visit_as(expr, None, env),
                _ => {}
            }
        }
    }

    /// Visit a sort key or the like, which can also be the name of a result column.
    fn visit_key(&self, expr: &Expr, results: &Columns, env: &TypeEnv<'_>) {
        match expr {
            Expr::Identifier(name) if results.iter().any(|(n, _)| n.eq_ignore_ascii_case(name)) => {
            }
            _ => self.visit_as(expr, None, env),
        }
    }

    /// `wanted` has the types of the columns that the result goes into.
    fn visit_query(&self, q: &Query, parent: Option<&TypeEnv<'_>>, wanted: &[Option<DataType>]) {
        self.open_scope();
        let mut inner = self.nested();
        inner.visit_ctes(&q.with, q.recursive, parent);
        inner.visit_body(&q.body, parent, wanted, &q.order_by);
        let none = Relation::default();
        let subquery = |q: &Query, env: &TypeEnv<'_>| inner.query_types_in(q, env);
        let env = inner.env(&none, parent, &subquery);
        for e in q.limit.iter().chain(&q.offset) {
            inner.visit_as(e, Some(DataType::Int8), &env);
        }
        self.close_scope();
    }

    fn visit_ctes(&mut self, ctes: &[Cte], recursive: bool, parent: Option<&TypeEnv<'_>>) {
        for cte in ctes {
            if recursive {
                // It may read itself.
                self.add_cte(cte, recursive, parent);
            }
            match &cte.body {
                CteBody::Query(q) => self.visit_query(q, parent, &[]),
                CteBody::Insert(s) => self.visit_insert(s),
                CteBody::Update(s) => self.visit_update(s),
                CteBody::Delete(s) => self.visit_delete(s),
            }
            self.add_cte(cte, recursive, parent);
        }
    }

    fn visit_body(
        &self,
        body: &SetExpr,
        parent: Option<&TypeEnv<'_>>,
        wanted: &[Option<DataType>],
        order_by: &[OrderByExpr],
    ) {
        let subquery = |q: &Query, env: &TypeEnv<'_>| self.query_types_in(q, env);
        match body {
            SetExpr::Select(sel) => {
                self.visit_from(&sel.from, &sel.joins, parent);
                let from = self.from(&sel.from, &sel.joins, parent);
                let env = self.env(&from, parent, &subquery);
                if let Some(e) = &sel.where_clause {
                    self.visit_condition(e, "WHERE", &env);
                }
                if let Some(e) = &sel.having {
                    self.visit_condition(e, "HAVING", &env);
                }
                for (item, t) in sel.projection.iter().zip(wanted) {
                    if let SelectItem::Expr { expr, .. } = item {
                        expect_type(expr, t.clone(), &env);
                    }
                }
                self.visit_items(&sel.projection, &env);
                let results = select_columns(&sel.projection, &env);
                let sorted = order_by.iter().map(|ob| &ob.expr);
                sel.for_each_group_expr(&mut |e| self.visit_key(e, &results, &env));
                for e in sel.distinct_on.iter().chain(sorted) {
                    self.visit_key(e, &results, &env);
                }
            }
            SetExpr::Union { left, right, .. }
            | SetExpr::Intersect { left, right, .. }
            | SetExpr::Except { left, right, .. } => {
                let shared = self.shared_types(body, parent, wanted);
                let wanted = shared.as_deref().unwrap_or(wanted);
                self.visit_branch(left, parent, wanted);
                self.visit_branch(right, parent, wanted);
                self.visit_result_keys(body, parent, order_by);
            }
            SetExpr::Query(q) => self.visit_query(q, parent, wanted),
            SetExpr::Values(rows) => {
                let none = Relation::default();
                let env = self.env(&none, parent, &subquery);
                let shared = self.shared_types(body, parent, wanted);
                let wanted = shared.as_deref().unwrap_or(wanted);
                rows.iter().for_each(|r| self.visit_row(r, wanted, &env));
                self.note_result("*VALUES*", || self.body(body, parent));
                self.visit_result_keys(body, parent, order_by);
            }
        }
    }

    /// The types that the strings in `body` get from other rows, for [`pin_times`].
    fn shared_types(
        &self,
        body: &SetExpr,
        parent: Option<&TypeEnv<'_>>,
        wanted: &[Option<DataType>],
    ) -> Option<Vec<Option<DataType>>> {
        let is_open = wanted.is_empty() && is_pinning();
        is_open.then(|| {
            let types = self.body(body, parent).into_iter();
            types
                .map(|(_, t)| Some(t.unwrap_or(DataType::Text)))
                .collect()
        })
    }

    /// Visit one side of a set operation.
    fn visit_branch(
        &self,
        branch: &SetExpr,
        parent: Option<&TypeEnv<'_>>,
        wanted: &[Option<DataType>],
    ) {
        let Some(scopes) = &self.scopes else {
            return self.visit_body(branch, parent, wanted, &[]);
        };
        // PostgreSQL drops parentheses that change nothing.
        let mut inner = branch;
        while let SetExpr::Query(q) = inner
            && q.with.is_empty()
            && q.order_by.is_empty()
            && q.limit.is_none()
            && q.offset.is_none()
            && q.locking.is_none()
        {
            inner = &q.body;
        }
        if matches!(
            inner,
            SetExpr::Union { .. } | SetExpr::Intersect { .. } | SetExpr::Except { .. }
        ) {
            return self.visit_body(inner, parent, wanted, &[]);
        }
        scopes.open();
        self.visit_body(inner, parent, wanted, &[]);
        scopes.close();
        let name = format!("*SELECT* {}", scopes.table_count() + 1);
        self.note_result(&name, || self.body(inner, parent));
    }

    /// Visit an `ORDER BY` that only knows the result.
    fn visit_result_keys(
        &self,
        body: &SetExpr,
        parent: Option<&TypeEnv<'_>>,
        order_by: &[OrderByExpr],
    ) {
        if order_by.is_empty() {
            return;
        }
        let columns = known(self.body(body, parent)).into_iter();
        let results = columns.map(|c| ((None, c.name), c.data_type)).unzip();
        let subquery = |q: &Query, env: &TypeEnv<'_>| self.query_types_in(q, env);
        let env = self.env(&results, parent, &subquery);
        order_by
            .iter()
            .for_each(|ob| self.visit_as(&ob.expr, None, &env));
    }

    #[inline(never)]
    fn visit_builtin_srf(&self, name: &str, args: &[Expr], env: &TypeEnv<'_>) {
        if self.check_types
            && let Some((min, max)) = srf::builtin_srf_arity(name)
        {
            let type_mismatch = name.eq_ignore_ascii_case("jsonb_path_query")
                && args.iter().enumerate().any(|(i, a)| {
                    static_type(a, env).is_some_and(|actual| {
                        srf::builtin_srf_param_type(name, i).is_none_or(|want| actual != want)
                    })
                });
            if args.len() < min || args.len() > max || type_mismatch {
                let types: Vec<String> = args
                    .iter()
                    .map(|a| {
                        static_type(a, env)
                            .map(|t| t.pg_display_name())
                            .unwrap_or_else(|| "unknown".into())
                    })
                    .collect();
                self.report(SqlError::Pg {
                    code: "42883",
                    message: format!("function {}({}) does not exist", name, types.join(", ")),
                });
            }
        }
        for (i, e) in args.iter().enumerate() {
            if let Some(ty) = srf::builtin_srf_param_type(name, i) {
                expect_type(e, Some(ty), env);
            }
        }
        if srf::is_populate_record_srf(name) {
            if let Some(base) = args.first() {
                if self.check_types
                    && let Err(e) =
                        (self.session).resolve_populate_record_fields(name, base, Some(env))
                {
                    self.report(e);
                }
                let inner_base = crate::parser::argument_value(base);
                if let Expr::Cast {
                    expr: inner,
                    type_name: Some(_),
                    ..
                } = inner_base
                {
                    self.visit_as(inner, None, env);
                } else {
                    self.visit_as(base, None, env);
                }
            }
            for e in args.iter().skip(1) {
                self.visit_as(e, None, env);
            }
        } else {
            args.iter().for_each(|e| self.visit_as(e, None, env));
        }
    }

    #[inline(never)]
    fn visit_unnest_args(&self, exprs: &[Expr], env: &TypeEnv<'_>) {
        if self.check_types && exprs.is_empty() {
            self.report(
                SqlError::Pg {
                    code: "42883",
                    message: "function unnest() does not exist".into(),
                }
                .with_hint(
                    "No function matches the given name and argument types. You might need to add \
                     explicit type casts.",
                ),
            );
        }
        for e in exprs {
            self.visit_as(e, None, env);
            if self.check_types {
                match static_type(e, env) {
                    Some(t)
                        if !matches!(
                            crate::typing::plain(&t),
                            DataType::Array(_) | DataType::TsVector
                        ) =>
                    {
                        self.report(
                            SqlError::Pg {
                                code: "42883",
                                message: format!(
                                    "function unnest({}) does not exist",
                                    t.pg_display_name()
                                ),
                            }
                            .with_hint(
                                "No function matches the given name and argument types. You might \
                                 need to add explicit type casts.",
                            ),
                        );
                    }
                    None if crate::typing::defaults_unknown_to_text(e) => {
                        self.report(
                            SqlError::Pg {
                                code: "42883",
                                message: "function unnest(text) does not exist".into(),
                            }
                            .with_hint(
                                "No function matches the given name and argument types. You might \
                                 need to add explicit type casts.",
                            ),
                        );
                    }
                    None if matches!(
                        e,
                        Expr::Literal(Value::Text(_) | Value::Null) | Expr::Param(_)
                    ) =>
                    {
                        self.report(srf::unnest_ambiguous_unknown());
                    }
                    _ => {}
                }
            }
        }
    }

    fn visit_row(&self, row: &[Expr], wanted: &[Option<DataType>], env: &TypeEnv<'_>) {
        for (i, e) in row.iter().enumerate() {
            self.visit_as(e, wanted.get(i).cloned().flatten(), env);
        }
    }

    fn open_scope(&self) {
        if let Some(scopes) = &self.scopes {
            scopes.open();
        }
    }

    fn close_scope(&self) {
        if let Some(scopes) = &self.scopes {
            scopes.close();
        }
    }

    /// The result of a query that is part of the innermost one, under the name that PostgreSQL gives
    /// it.
    fn note_result(&self, name: &str, columns: impl FnOnce() -> Columns) {
        if let Some(scopes) = &self.scopes {
            let names = columns().into_iter().map(|(name, _)| name).collect();
            scopes.add(name, names, Kind::Result);
        }
    }

    /// The table that a statement writes to.
    fn note_target(&self, name: &str, table: &Relation) {
        if let Some(scopes) = &self.scopes {
            scopes.add(name, column_names(&table.0), Kind::Table);
        }
    }

    /// The row that an `INSERT` could not add to `table`.
    fn note_excluded(&self, table: &Relation) {
        if let Some(scopes) = &self.scopes {
            let mut columns = column_names(&table.0);
            columns.retain(|c| !crate::ctid::is_system_column(c));
            scopes.add("excluded", columns, Kind::Result);
        }
    }

    /// An item of `FROM`, after what it consists of was visited.
    #[cold]
    #[inline(never)]
    fn note_factor(
        &self,
        scopes: &Scopes,
        tf: &TableFactor,
        left: &Relation,
        parent: Option<&TypeEnv<'_>>,
    ) {
        let (alias, name) = match tf {
            // It could have had other columns.
            TableFactor::Table { as_of: Some(_), .. } => return,
            TableFactor::Table { name, alias, .. } => (alias, name.as_str()),
            TableFactor::Subquery { alias, .. } => (alias, "unnamed_subquery"),
            TableFactor::GenerateSeries { alias, .. } => (alias, "generate_series"),
            TableFactor::Unnest {
                exprs,
                without_unnest: true,
                alias,
                ..
            } => match &exprs[..] {
                [Expr::Function { name, .. }] => (alias, name.as_str()),
                _ => return,
            },
            TableFactor::Unnest { alias, .. } => (alias, "unnest"),
        };
        let (names, _) = self.factor(tf, left, parent);
        let is_with = |schema: &Option<String>, name: &str| {
            schema.is_none() && self.ctes.contains_key(&name.to_ascii_lowercase())
        };
        let kind = match tf {
            TableFactor::Table { schema, name, .. } if !is_with(schema, name) => Kind::Table,
            _ => Kind::Result,
        };
        let name = alias.as_deref().unwrap_or(name);
        scopes.add_from(name, column_names(&names), kind);
    }

    fn visit_from(&self, from: &[TableFactor], joins: &[Join], parent: Option<&TypeEnv<'_>>) {
        let start = self.scopes.as_ref().map_or(0, |s| s.table_count());
        for i in 0..from.len() + joins.len() {
            let join = i.checked_sub(from.len()).map(|j| (j, &joins[j]));
            let visit = || self.visit_factor(from, joins, i, parent);
            match (&self.scopes, join) {
                (Some(scopes), Some((_, join)))
                    if matches!(join.join_type, JoinType::Right | JoinType::Full) =>
                {
                    scopes.without_lateral(start, visit);
                }
                _ => visit(),
            }
            // Before the next table, like PostgreSQL: only the first problem is reported.
            if let Some((j, join)) = join
                && let Some(on) = &join.on
            {
                let visit = || self.visit_on(on, from, &joins[..=j], parent);
                match &self.scopes {
                    Some(scopes) => scopes.without_lateral(0, visit),
                    None => visit(),
                }
            }
        }
    }

    fn visit_on(
        &self,
        on: &Expr,
        from: &[TableFactor],
        joins: &[Join],
        parent: Option<&TypeEnv<'_>>,
    ) {
        let subquery = |q: &Query, env: &TypeEnv<'_>| self.query_types_in(q, env);
        let all = self.from(from, joins, parent);
        self.visit_condition(on, "JOIN/ON", &self.env(&all, parent, &subquery));
    }

    /// Visit an item of `FROM` or the right side of a join, whichever is number `i` of them.
    fn visit_factor(
        &self,
        from: &[TableFactor],
        joins: &[Join],
        i: usize,
        parent: Option<&TypeEnv<'_>>,
    ) {
        let subquery = |q: &Query, env: &TypeEnv<'_>| self.query_types_in(q, env);
        let (tables, joined) = match i.checked_sub(from.len()) {
            None => (&from[..i], &joins[..0]),
            Some(j) => (from, &joins[..j]),
        };
        let left = self.from(tables, joined, parent);
        let env = self.env(&left, parent, &subquery);
        let tf = from.get(i).unwrap_or_else(|| &joins[i - from.len()].right);
        if let Some((from, joins)) = tf.as_joins() {
            return self.visit_from(from, joins, parent);
        }
        if let Some(scopes) = &self.scopes {
            scopes.set_in_call(!matches!(tf, TableFactor::Subquery { .. }));
        }
        match tf {
            TableFactor::Subquery { query, lateral, .. } => {
                self.visit_query(query, if *lateral { Some(&env) } else { parent }, &[]);
            }
            TableFactor::Unnest {
                exprs,
                is_call: false,
                without_unnest: true,
                ..
            } if matches!(
                exprs.as_slice(),
                [Expr::Function { name, .. }] if srf::is_builtin_srf(name)
            ) =>
            {
                if let [Expr::Function { name, args, .. }] = exprs.as_slice() {
                    self.visit_builtin_srf(name, args, &env);
                }
            }
            TableFactor::Unnest {
                exprs,
                is_call,
                without_unnest,
                ..
            } => {
                if !*is_call && !*without_unnest {
                    self.visit_unnest_args(exprs, &env);
                } else {
                    exprs.iter().for_each(|e| self.visit_as(e, None, &env));
                }
            }
            TableFactor::GenerateSeries {
                start, stop, step, ..
            } => {
                let args = || {
                    [Some(start), Some(stop), step.as_ref()]
                        .into_iter()
                        .flatten()
                };
                args().for_each(|e| self.visit(e, &env));
                let types: Vec<_> = args().map(|e| static_type(e, &env)).collect();
                let t = series_type(&types);
                for (i, e) in args().enumerate() {
                    let is_step =
                        i == 2 && !matches!(t, DataType::Int4 | DataType::Int8 | DataType::Numeric);
                    let t = if is_step {
                        DataType::Interval
                    } else {
                        t.clone()
                    };
                    expect_type(e, Some(t), &env);
                }
            }
            TableFactor::Table { .. } => {}
        }
        if let Some(scopes) = &self.scopes {
            scopes.set_in_call(false);
            self.note_factor(scopes, tf, &left, parent);
        }
    }

    fn note_triggers(
        &self,
        schema: &Option<String>,
        table: &str,
        event: TriggerEvent,
        set: &[(String, Expr)],
    ) {
        if self.scopes.is_some() {
            return;
        }
        // The statement finds out itself if this fails.
        let _ = (self.session).note_triggers(schema.as_deref(), table, event, set);
    }

    fn visit_insert(&self, s: &InsertStmt) {
        self.open_scope();
        let mut inner = self.nested();
        inner.note_triggers(&s.schema, &s.table, TriggerEvent::Insert, &[]);
        inner.visit_ctes(&s.with, s.recursive, None);
        let table = inner.target(&s.schema, &s.table, s.alias.as_ref(), &[], &[]);
        inner.note_target(s.alias.as_ref().unwrap_or(&s.table), &table);
        let type_of = |name: &str| {
            let i = table
                .0
                .iter()
                .position(|(_, n)| n.eq_ignore_ascii_case(name));
            i.map(|i| table.1[i].clone())
        };
        let wanted: Vec<Option<DataType>> = match &s.columns {
            Some(names) => (names.iter())
                .map(|n| Some(type_of(n).unwrap_or(DataType::Text)))
                .collect(),
            None => table.1.iter().cloned().map(Some).collect(),
        };
        let subquery = |q: &Query, env: &TypeEnv<'_>| inner.query_types_in(q, env);
        let env = inner.env(&table, None, &subquery);
        match &s.source {
            InsertSource::Values(rows) => {
                // The columns of the table have no values yet.
                let none = Relation::default();
                let env = inner.env(&none, None, &subquery);
                rows.iter().for_each(|r| inner.visit_row(r, &wanted, &env));
                if let [first, _, ..] = &rows[..] {
                    let column = |i| (format!("column{}", i + 1), None);
                    inner.note_result("*VALUES*", || (0..first.len()).map(column).collect());
                }
            }
            InsertSource::Query(q) => {
                inner.visit_query(q, None, &wanted);
                inner.note_result("*SELECT*", || inner.query(q, None));
            }
            InsertSource::DefaultValues => {}
        }
        if let Some(oc) = &s.on_conflict {
            if matches!(oc.action, OnConflictAction::DoUpdate { .. }) {
                inner.note_excluded(&table);
            }
            for name in &oc.target_columns {
                if type_of(name).is_none() {
                    inner.visit(&Expr::Identifier(name.clone()), &env);
                }
            }
            if let Some(e) = &oc.target_where {
                inner.visit(e, &env);
            }
            if let OnConflictAction::DoUpdate {
                assignments,
                where_clause,
            } = &oc.action
            {
                let mut both = table.clone();
                for (i, ((_, n), ty)) in table.0.iter().zip(&table.1).enumerate() {
                    if !crate::ctid::hidden(&table.0, i) {
                        both.0.push((Some("excluded".into()), n.clone()));
                        both.1.push(ty.clone());
                    }
                }
                let env = inner.env(&both, None, &subquery);
                for (name, e) in assignments {
                    inner.visit_as(e, type_of(name), &env);
                }
                if let Some(e) = where_clause {
                    inner.visit_condition(e, "WHERE", &env);
                }
            }
        }
        inner.visit_items(&s.returning, &env);
        self.close_scope();
    }

    fn visit_update(&self, s: &UpdateStmt) {
        self.open_scope();
        let mut inner = self.nested();
        inner.note_triggers(&s.schema, &s.table, TriggerEvent::Update, &s.assignments);
        inner.visit_ctes(&s.with, s.recursive, None);
        if inner.scopes.is_some() {
            let table = inner.target(&s.schema, &s.table, None, &[], &[]);
            inner.note_target(s.alias.as_ref().unwrap_or(&s.table), &table);
        }
        inner.visit_from(&s.from, &s.from_joins, None);
        let table = inner.target(
            &s.schema,
            &s.table,
            s.alias.as_ref(),
            &s.from,
            &s.from_joins,
        );
        let subquery = |q: &Query, env: &TypeEnv<'_>| inner.query_types_in(q, env);
        let env = inner.env(&table, None, &subquery);
        for (name, e) in &s.assignments {
            let i = table
                .0
                .iter()
                .position(|(_, n)| n.eq_ignore_ascii_case(name));
            inner.visit_as(e, i.map(|i| table.1[i].clone()), &env);
        }
        if let Some(e) = &s.where_clause {
            inner.visit_condition(e, "WHERE", &env);
        }
        inner.visit_items(&s.returning, &env);
        self.close_scope();
    }

    fn visit_delete(&self, s: &DeleteStmt) {
        self.open_scope();
        let mut inner = self.nested();
        inner.note_triggers(&s.schema, &s.table, TriggerEvent::Delete, &[]);
        inner.visit_ctes(&s.with, s.recursive, None);
        if inner.scopes.is_some() {
            let table = inner.target(&s.schema, &s.table, None, &[], &[]);
            inner.note_target(s.alias.as_ref().unwrap_or(&s.table), &table);
        }
        inner.visit_from(&s.using, &s.using_joins, None);
        let table = inner.target(
            &s.schema,
            &s.table,
            s.alias.as_ref(),
            &s.using,
            &s.using_joins,
        );
        let subquery = |q: &Query, env: &TypeEnv<'_>| inner.query_types_in(q, env);
        let env = inner.env(&table, None, &subquery);
        if let Some(e) = &s.where_clause {
            inner.visit_condition(e, "WHERE", &env);
        }
        inner.visit_items(&s.returning, &env);
        self.close_scope();
    }

    fn visit_merge(&self, s: &MergeStmt) {
        self.open_scope();
        let mut inner = self.nested();
        for clause in &s.clauses {
            match &clause.action {
                MergeAction::Insert { .. } => {
                    inner.note_triggers(&s.schema, &s.table, TriggerEvent::Insert, &[]);
                }
                MergeAction::Update { assignments } => {
                    inner.note_triggers(&s.schema, &s.table, TriggerEvent::Update, assignments);
                }
                MergeAction::Delete => {
                    inner.note_triggers(&s.schema, &s.table, TriggerEvent::Delete, &[]);
                }
                MergeAction::DoNothing => {}
            }
        }
        inner.visit_ctes(&s.with, s.recursive, None);
        let target = inner.target(&s.schema, &s.table, s.alias.as_ref(), &[], &[]);
        if inner.scopes.is_some() {
            inner.note_target(s.alias.as_ref().unwrap_or(&s.table), &target);
        }
        let from = std::slice::from_ref(&s.source);
        inner.visit_from(from, &[], None);
        let source = inner.from(from, &[], None);
        let mut both = target.clone();
        both.0.extend(source.0.iter().cloned());
        both.1.extend(source.1.iter().cloned());
        let subquery = |q: &Query, env: &TypeEnv<'_>| inner.query_types_in(q, env);
        let target_env = inner.env(&target, None, &subquery);
        let source_env = inner.env(&source, None, &subquery);
        let both_env = inner.env(&both, None, &subquery);
        inner.visit_condition(&s.on, "ON", &both_env);
        let type_of = |name: &str| {
            let i = target
                .0
                .iter()
                .position(|(_, n)| n.eq_ignore_ascii_case(name));
            i.map(|i| target.1[i].clone())
        };
        for clause in &s.clauses {
            let env = match clause.match_kind {
                MergeMatchKind::Matched => &both_env,
                MergeMatchKind::NotMatchedByTarget => &source_env,
                MergeMatchKind::NotMatchedBySource => &target_env,
            };
            if let Some(cond) = &clause.condition {
                inner.visit_condition(cond, "WHEN", env);
            }
            match &clause.action {
                MergeAction::Update { assignments } => {
                    for (name, e) in assignments {
                        inner.visit_as(e, type_of(name), env);
                    }
                }
                MergeAction::Insert {
                    columns,
                    values: Some(vals),
                    ..
                } => {
                    let wanted: Vec<Option<DataType>> = match columns {
                        Some(names) => names
                            .iter()
                            .map(|n| Some(type_of(n).unwrap_or(DataType::Text)))
                            .collect(),
                        None => target.1.iter().cloned().map(Some).collect(),
                    };
                    inner.visit_row(vals, &wanted, &source_env);
                }
                MergeAction::Insert { values: None, .. }
                | MergeAction::Delete
                | MergeAction::DoNothing => {}
            }
        }
        let mut ret_describer = inner.nested();
        ret_describer.in_merge_returning = true;
        ret_describer.visit_items(&s.returning, &both_env);
        self.close_scope();
    }
}

/// The type of each column of `VALUES`. Fails if the rows differ too much.
pub(super) fn values_types(
    rows: &[Vec<Expr>],
    env: &TypeEnv<'_>,
) -> SqlResult<Vec<Option<DataType>>> {
    let width = rows.first().map_or(0, Vec::len);
    if rows.iter().any(|r| r.len() != width) {
        return Err(SqlError::Pg {
            code: "42601",
            message: "VALUES lists must all be the same length".into(),
        });
    }
    let types: Vec<Vec<Option<DataType>>> = (rows.iter())
        .map(|r| r.iter().map(|e| static_type(e, env)).collect())
        .collect();
    (0..width)
        .map(|i| unify_or_fail("VALUES", types.iter().map(|r| &r[i])))
        .collect()
}

/// Qualifier and name of the column of `generate_series`.
pub(super) fn series_name(
    alias: &Option<String>,
    column: &Option<String>,
) -> (Option<String>, String) {
    let name = column.as_ref().or(alias.as_ref()).cloned();
    (
        alias.clone(),
        name.unwrap_or_else(|| "generate_series".into()),
    )
}

pub(super) fn unnest_names(
    arrays: usize,
    with_ordinality: bool,
    alias: &Option<String>,
    col_aliases: &[String],
    out_name: Option<&str>,
) -> Vec<(Option<String>, String)> {
    let name = |i: usize| match col_aliases.get(i) {
        Some(name) => name.clone(),
        None if i == arrays => "ordinality".into(),
        None if arrays == 1 => match out_name {
            Some(out) => out.to_string(),
            None => alias.clone().unwrap_or_else(|| "unnest".into()),
        },
        None => "unnest".into(),
    };
    (0..arrays + usize::from(with_ordinality))
        .map(|i| (alias.clone(), name(i)))
        .collect()
}

/// Positions of the columns that `q.*` stands for.
pub(super) fn columns_of(bindings: &Bindings, q: &str) -> Vec<usize> {
    (0..bindings.len())
        .filter(|&i| {
            let (table, _) = &bindings[i];
            !crate::ctid::hidden(bindings, i)
                && table.as_deref().is_some_and(|t| t.eq_ignore_ascii_case(q))
        })
        .collect()
}

/// Can a column of type `t` hold `v`?
fn fits(v: &Value, t: &DataType) -> bool {
    match (v, t) {
        (Value::Null, _) => true,
        (Value::Int64(_), DataType::Int8) => true,
        (Value::Int64(n), DataType::Int4) => i32::try_from(*n).is_ok(),
        (Value::Int64(n), DataType::Oid | DataType::Xid) => u32::try_from(*n).is_ok(),
        (Value::Int64(n), DataType::Int2) => i16::try_from(*n).is_ok(),
        (Value::Float64(_), DataType::Float4 | DataType::Float8) => true,
        (Value::Timestamp(_), DataType::Timestamp) => true,
        (Value::Array(items), DataType::Array(inner)) => {
            (items.iter()).all(|v| fits(v, inner) || (matches!(v, Value::Array(_)) && fits(v, t)))
        }
        (Value::Vector(_), DataType::Vector(_)) => true,
        (Value::Spatial(s), DataType::Spatial(t)) => s.kind() == t.kind,
        (Value::Array(_) | Value::Int64(_) | Value::Float64(_), _) => false,
        (v, t) => v.data_type() == *t,
    }
}

/// Give all values of each column the same type, and find out which one that is.
pub(super) fn settle_types(columns: Columns, rows: &mut [Vec<Value>]) -> Vec<ColumnInfo> {
    let settle = |(i, (name, wanted)): (usize, (String, Option<DataType>))| {
        let sample = |rows: &[Vec<Value>]| {
            (rows.iter().map(|r| &r[i]))
                .find(|v| !v.is_null())
                .map(Value::data_type)
        };
        let mut data_type = match wanted {
            Some(t) => t,
            None => sample(rows).unwrap_or(DataType::Text),
        };
        for row in &mut *rows {
            let v = &row[i];
            if fits(v, &data_type) {
                continue;
            }
            // Only conversions that keep the value; others mean that the type was a wrong guess.
            let converted = match (v, &data_type) {
                (Value::Int64(_), DataType::Numeric | DataType::Float4 | DataType::Float8)
                | (Value::Numeric(_), DataType::Float4 | DataType::Float8)
                | (Value::Date(_), DataType::Timestamp | DataType::Timestamptz)
                | (Value::LocalTimestamp(_), DataType::Timestamptz)
                | (Value::Time(_), DataType::Timetz)
                | (Value::Inet(_), DataType::Inet)
                | (Value::Timestamp(_), DataType::Timestamp)
                | (Value::Numeric(_), DataType::Int8)
                | (Value::Array(_), DataType::Array(_)) => v.cast_to(&data_type).ok(),
                _ => None,
            };
            match converted {
                Some(v) => row[i] = v,
                None if matches!(v, Value::Int64(_))
                    && matches!(
                        data_type,
                        DataType::Int2 | DataType::Int4 | DataType::Oid | DataType::Xid
                    ) =>
                {
                    data_type = DataType::Int8;
                }
                None => {
                    data_type = v.data_type();
                    break;
                }
            }
        }
        ColumnInfo {
            name,
            data_type,
            own_oid: None,
        }
    };
    columns.into_iter().enumerate().map(settle).collect()
}

impl Session {
    /// Let `check_stack` count from here, unless a statement is running or this is about a view
    /// inside of another one. The last statement may have run on another thread.
    fn start_stack(&self) {
        if !self.in_statement && self.visited_views.borrow().is_empty() {
            self.stack_start.set(stack_position());
        }
    }

    /// Names and types of the columns that a statement returns. `params` has the types of its
    /// parameters.
    pub(super) fn columns_of(
        &self,
        stmt: &Statement,
        params: &[Option<DataType>],
    ) -> Vec<ColumnInfo> {
        self.describe_with(stmt, params, None)
    }

    /// The same, with [`DataType::Shown`] for enums and `varchar`.
    pub(super) fn shown_columns(
        &self,
        stmt: &Statement,
        params: &[Option<DataType>],
    ) -> Vec<ColumnInfo> {
        self.describe_with(stmt, params, Some(Rc::new(ShownTypes::new(self))))
    }

    fn describe_with<'a>(
        &'a self,
        stmt: &Statement,
        params: &[Option<DataType>],
        shown: Option<Rc<ShownTypes<'a>>>,
    ) -> Vec<ColumnInfo> {
        self.start_stack();
        // It fails later if it can't be settled.
        let settled = match self.settled(stmt) {
            Ok(s) => s,
            Err(e) if e.is_needs_offload() => return Vec::new(),
            Err(_) => Cow::Borrowed(stmt),
        };
        let params = RefCell::new(params.to_vec());
        let mut describer = Describer::new(self, None);
        describer.params = &params;
        describer.shown = shown;
        describer.add_transitions();
        describer.statement(&settled)
    }

    /// The types of all parameters of a statement: those in `known`, and what follows from where
    /// the others are used. `None` if nothing tells. Fails if a name does not exist.
    pub fn parameter_types(
        &self,
        stmt: &Statement,
        known: &[Option<DataType>],
    ) -> SqlResult<Vec<Option<DataType>>> {
        self.start_stack();
        let _zone_guard = self.use_time_zone();
        let params = RefCell::new(known.to_vec());
        let visit =
            |stmt: Cow<'_, Statement>| self.visit_statement(&stmt, &params, false).map(|_| ());
        self.on_own_branch(as_written(self.settled(stmt).and_then(visit)))?;
        Ok(params.into_inner())
    }

    /// Whether the session is in a clean top-level state where a [`StatementCheckCache`] entry may
    /// be consulted or recorded.
    fn can_use_check_cache(&self) -> bool {
        self.has_catalog_version()
            && !self.is_tracking_reads()
            && self.transitions.borrow().is_empty()
            && self.view_depth.get() == 0
            && self.visited_views.borrow().is_empty()
            && self.outer_scope.borrow().is_empty()
            && self.fork.borrow().is_none()
            && self.pending_settings.borrow().is_empty()
            && self.is_branch_current()
    }

    /// Fails if a statement has names that do not exist or operators that do not fit their
    /// operands, even where no row would need them.
    pub(super) fn check_statement(&self, stmt: &Statement) -> SqlResult<()> {
        self.visit_statement(stmt, &self.param_types.clone(), true)
            .map(|_| ())
    }

    /// Fails if a statement has names that do not exist or operators that do not fit their
    /// operands, even where no row would need them. When every input that `check_statement`
    /// depends on matches a previous successful check in `cache`, replays its session flags
    /// without re-walking the AST.
    pub(super) fn check_statement_cached(
        &self,
        stmt: &Statement,
        cache: &StatementCheckCache,
    ) -> SqlResult<()> {
        use std::sync::atomic::Ordering::Relaxed;

        let state = cache.state.load(Relaxed);
        if state == CACHE_COLD {
            cache.state.store(CACHE_ARMED, Relaxed);
            return self.check_statement(stmt);
        }
        if self.can_use_check_cache() {
            let ver = self.statement_catalog_version();
            if ver != NO_CATALOG_VERSION {
                if state == CACHE_READY {
                    let hit = cache.entry.lock().ok().and_then(|guard| {
                        let cached = guard.as_ref()?;
                        let matches = cached.catalog_ver == ver
                            && cached.branch_id == self.branch_id
                            && &*cached.branch == self.branch.as_str()
                            && &*cached.database == self.database.as_str()
                            && cached.search_path.as_deref() == self.setting("search_path")
                            && cached.param_types.as_ref() == self.param_types.borrow().as_slice()
                            && (cached.checked_may_write || self.tx.is_some())
                            && cached.rls_guard.as_ref().is_none_or(|(role, rs)| {
                                *rs == self.row_security_setting() && role == &self.current_role()
                            });
                        matches.then_some((
                            cached.names_exist,
                            cached.settings_may_change,
                            cached.function_may_write,
                        ))
                    });
                    if let Some((names_exist, settings_may_change, function_may_write)) = hit {
                        self.interrupt.check()?;
                        // Pin `statement.cat_ver` before `statement_snapshot()` opens so a
                        // concurrent DDL commit forces a retry instead of executing with a stale
                        // check.
                        if self.tx.is_none() {
                            let mut st = self.statement.borrow_mut();
                            if st.snapshot.is_none() && st.cat_ver.is_none() {
                                st.cat_ver = Some(ver);
                            }
                        }
                        self.names_exist.set(names_exist);
                        self.settings_may_change.set(settings_may_change);
                        if self.tx.is_none() && function_may_write {
                            self.function_may_write.set(true);
                        }
                        #[cfg(test)]
                        cache.hits.fetch_add(1, Relaxed);
                        return Ok(());
                    }
                }

                // Cache miss: pin `ver` before checking so concurrent DDL invalidates the
                // recorded entry instead of caching mixed versions.
                let pinned_ver = if self.tx.is_none() {
                    let mut st = self.statement.borrow_mut();
                    if st.snapshot.is_none() && st.cat_ver.is_none() {
                        st.cat_ver = Some(ver);
                        true
                    } else {
                        false
                    }
                } else {
                    false
                };
                let flags = match self.visit_statement(stmt, &self.param_types.clone(), true) {
                    Ok(flags) => flags,
                    Err(e) => {
                        if pinned_ver && !self.in_statement {
                            self.statement.borrow_mut().cat_ver = None;
                        }
                        return Err(e);
                    }
                };
                // Never persist any cache entry if an inline attempt triggered offload.
                if kvist_store::offload_triggered() {
                    if pinned_ver && !self.in_statement {
                        self.statement.borrow_mut().cat_ver = None;
                    }
                    return Err(SqlError::needs_offload());
                }
                // Only remember successful checks (`Ok`), never errors, and never `AS OF` queries.
                if !flags.has_as_of
                    && self.can_use_check_cache()
                    && self.statement_catalog_version() == ver
                    && (self.tx.is_some() || self.catalog_version() == ver)
                    && let Ok(mut guard) = cache.entry.lock()
                {
                    *guard = Some(CheckedStmt {
                        catalog_ver: ver,
                        branch: Arc::clone(&self.branch_arc),
                        branch_id: self.branch_id,
                        database: Arc::clone(&self.database_arc),
                        search_path: self.setting("search_path").map(str::to_string),
                        param_types: self.param_types.borrow().as_slice().into(),
                        checked_may_write: self.tx.is_none() || !flags.has_user_function,
                        names_exist: self.names_exist.get(),
                        settings_may_change: self.settings_may_change.get(),
                        function_may_write: self.function_may_write.get(),
                        rls_guard: flags
                            .has_rls
                            .then(|| (self.current_role(), self.row_security_setting())),
                    });
                    cache.state.store(CACHE_READY, Relaxed);
                }
                return Ok(());
            }
        }
        self.check_statement(stmt)
    }

    fn visit_statement(
        &self,
        stmt: &Statement,
        params: &RefCell<Vec<Option<DataType>>>,
        check_types: bool,
    ) -> SqlResult<VisitFlags> {
        if check_types {
            self.settings_may_change.set(true);
        }
        let mut describer = Describer::new(self, None);
        describer.check_types = check_types;
        describer.params = params;
        describer.add_transitions();
        describer.visit_statement(stmt);
        self.interrupt.check()?;
        let problems = describer.problems.take();
        let mut flags = describer.flags.get();
        if check_types {
            self.names_exist.set(!problems.unsure);
            // Only pay for the settings-change walk when the statement can evaluate one of the
            // four stable session functions; otherwise leave `settings_may_change` at true.
            if problems.first.is_none() && !problems.unsure && flags.has_stable_session {
                let (may_change, saw_rls) = self.statement_may_change_settings(stmt);
                self.settings_may_change.set(may_change);
                flags.has_rls |= saw_rls;
            }
        }
        let first = problems.first;
        if kvist_store::offload_triggered() {
            return Err(SqlError::needs_offload());
        }
        first.map_or(Ok(flags), |e| Err(self.explain_column(stmt, e)))
    }

    /// True unless every expression, view, CTE and DML target of `stmt` is known not to change
    /// session settings (`set_config`, `set_limit`, user functions, triggers, FK cascades, or table
    /// rules with user functions). Also reports whether any visited table had RLS enabled, so the
    /// statement check cache guards `settings_may_change` by role and `row_security`.
    fn statement_may_change_settings(&self, mut stmt: &Statement) -> (bool, bool) {
        while let Statement::Explain { inner, .. } = stmt {
            stmt = inner;
        }
        let mut check = SettingsCheck {
            session: self,
            active_views: HashSet::new(),
            clean_views: HashSet::new(),
            active_rls_tables: Vec::new(),
            saw_rls: false,
            depth: self.view_depth.get(),
        };
        let may_change = match stmt {
            Statement::Query(q) => check.query(q),
            Statement::CreateTableAs(ctas) => check.query(&ctas.query),
            Statement::CreateMaterializedView(mv) => check.query(&mv.query),
            Statement::Insert(s) => check.insert(s),
            Statement::Update(s) => check.update(s),
            Statement::Delete(s) => check.delete(s),
            Statement::Merge(s) => check.merge(s),
            _ => true,
        };
        (may_change, check.saw_rls)
    }

    /// Add to the error of a statement what PostgreSQL says about a column that does not exist.
    pub(super) fn explain_column(&self, stmt: &Statement, error: SqlError) -> SqlError {
        self.explain_with(error, |d| d.visit_statement(stmt))
    }

    /// `explain_column` for an expression that belongs to a table.
    pub(super) fn explain_expr(
        &self,
        expr: &Expr,
        relation: &Relation,
        error: SqlError,
    ) -> SqlError {
        self.explain_with(error, |d| {
            d.open_scope();
            for table in relation.0.chunk_by(|a, b| a.0 == b.0) {
                if let (Some(scopes), Some(name)) = (&d.scopes, &table[0].0) {
                    scopes.add(name.as_str(), column_names(table), Kind::Table);
                }
            }
            let subquery = |q: &Query, env: &TypeEnv<'_>| d.query_types_in(q, env);
            d.visit(expr, &d.env(relation, None, &subquery));
        })
    }

    /// Only for an error that is certain, because `visit` looks at all names again.
    #[inline(never)]
    fn explain_with(&self, error: SqlError, visit: impl FnOnce(&Describer<'_>)) -> SqlError {
        if error.sqlstate() != "42703" || error.fields().is_some() {
            return error;
        }
        let scopes = Rc::new(Scopes::new(error.to_string()));
        let params = self.param_types.clone();
        let mut describer = Describer::new(self, None);
        describer.params = &params;
        describer.add_transitions();
        describer.scopes = Some(Rc::clone(&scopes));
        visit(&describer);
        if kvist_store::offload_triggered() {
            return SqlError::needs_offload();
        }
        scopes.add_to(error)
    }

    /// The columns of these tables, with the names of the tables, if all of them are known.
    pub(super) fn columns_of_tables(
        &self,
        from: &[TableFactor],
        joins: &[Join],
        ctes: &CteMap,
    ) -> Option<Vec<(Option<String>, String)>> {
        let mut describer = Describer::new(self, Some(ctes));
        describer.check_catalog = true;
        let (names, _) = describer.from(from, joins, None);
        (!describer.is_unsure()).then_some(names)
    }

    /// The columns that a query needs from around it, with their tables if it names them. `None` if
    /// the columns of some table are not known.
    pub(super) fn outer_names(
        &self,
        q: &Query,
        ctes: &CteMap,
    ) -> Option<Vec<(Option<String>, String)>> {
        let params = self.param_types.clone();
        let mut describer = Describer::new(self, Some(ctes));
        describer.outer = Arc::default();
        describer.params = &params;
        describer.check_catalog = true;
        describer.visit_query(q, None, &[]);
        let problems = describer.problems.take();
        (!problems.unsure).then_some(problems.names)
    }

    /// What a query needs from around it, found by looking up its names without anything there.
    /// `None` if the columns of some table are not known.
    pub(super) fn query_needs(&self, q: &Query, ctes: &CteMap) -> SqlResult<Option<Needs>> {
        let params = self.param_types.clone();
        let mut describer = Describer::new(self, Some(ctes));
        describer.outer = Arc::default();
        describer.params = &params;
        describer.visit_query(q, None, &[]);
        self.interrupt.check()?;
        let problems = describer.problems.take();
        Ok((!problems.unsure).then(|| Needs {
            outer_row: problems.first.is_some() || problems.has_bare_table_ref,
            ctes: describer.read_ctes.take(),
        }))
    }

    /// `check_statement` for the query of a view.
    pub(super) fn check_query(&self, q: &Query) -> SqlResult<()> {
        let params = RefCell::default();
        let mut describer = Describer::of_view(self, &params);
        describer.check_types = true;
        describer.visit_query(q, None, &[]);
        self.interrupt.check()?;
        let first = describer.problems.take().first;
        let explain = |e| self.explain_with(e, |d| d.visit_query(q, None, &[]));
        first.map_or(Ok(()), |e| Err(explain(e)))
    }

    /// Can there be a column or a function in `condition`, or in a query in it, that does not
    /// exist?
    pub(super) fn has_unknown_name(
        &self,
        condition: &Expr,
        names: &Bindings,
        types: &[DataType],
        ctes: &CteMap,
    ) -> bool {
        if self.check_functions(condition).is_err() {
            return true;
        }
        let params = RefCell::default();
        let mut describer = Describer::new(self, Some(ctes));
        describer.params = &params;
        describer.check_catalog = true;
        self.with_types(names, types, ctes, |env| {
            let env = TypeEnv {
                params: &params,
                ..*env
            };
            describer.visit(condition, &env);
        });
        let problems = describer.problems.take();
        problems.unsure || problems.first.is_some()
    }

    /// The names and types of the columns of the query of a view.
    pub(super) fn output_of_view(&self, q: &Query) -> Columns {
        let params = RefCell::default();
        Describer::of_view(self, &params).query(q, None)
    }

    /// The columns of a view, as `pg_attribute` shows them.
    pub(super) fn view_columns(&self, query: &Query) -> Vec<ColumnDef> {
        let params = RefCell::default();
        let describer = Describer::of_view(self, &params);
        let columns = known(describer.query(query, None));
        let sources = describer.source_columns(query);
        // They can differ for queries that `source_columns` does not follow.
        let mut sources = (sources.len() == columns.len()).then_some(sources);
        (columns.into_iter().enumerate())
            .map(|(i, column)| {
                let source = sources.as_mut().and_then(|s| s[i].take());
                let source = source.filter(|s| s.data_type == column.data_type);
                ColumnDef {
                    comment: None,
                    name: column.name,
                    ..source.unwrap_or_else(|| plain_column(column.data_type))
                }
            })
            .collect()
    }

    /// Column definitions inferred for `CREATE TABLE ... AS <query>` (and `SELECT ... INTO`).
    /// Uses `executed` when the query ran (`WITH DATA`), or static description for `WITH NO DATA`,
    /// preserving type modifiers (enums, composites, numeric precision/scale, varchar length) while
    /// leaving all columns nullable and unconstrained. Each pair's boolean indicates whether
    /// `type_display` came from an unresolved AST cast and must be resolved via `search_path`.
    pub(super) fn query_column_defs(
        &self,
        query: &Query,
        executed: Option<&[ColumnInfo]>,
    ) -> Vec<(ColumnDef, bool)> {
        let describer = Describer::new(self, None);
        let columns: Vec<ColumnInfo> = match executed {
            Some(cols) => cols.to_vec(),
            None => known(describer.query(query, None)),
        };
        let sources = describer.source_columns_with_casts(query);
        let mut sources = (sources.len() == columns.len()).then_some(sources);
        (columns.into_iter().enumerate())
            .map(|(i, column)| {
                let source = sources
                    .as_mut()
                    .and_then(|s| s[i].take())
                    .filter(|(s, from_cast)| {
                        s.data_type == column.data_type || (*from_cast && s.type_display.is_some())
                    });
                match source {
                    Some((mut src, needs_resolve)) => {
                        src.name = column.name;
                        src.data_type = column.data_type;
                        (src, needs_resolve)
                    }
                    None => (
                        ColumnDef {
                            comment: None,
                            name: column.name,
                            ..plain_column(column.data_type)
                        },
                        false,
                    ),
                }
            })
            .collect()
    }

    pub(super) fn find_view(
        &self,
        schema: Option<&str>,
        name: &str,
    ) -> SqlResult<Option<ViewSchema>> {
        self.with_view(|v| {
            for s in self.schemas_of(schema) {
                if let Some(view) = load_view_in_schema(v, &s, name)? {
                    return Ok(Some(view));
                }
            }
            Ok(None)
        })
    }

    /// Check an expression that becomes part of a table, before rows need it. Returns the type of
    /// an index expression.
    pub(super) fn check_table_expr(
        &self,
        expr: &Expr,
        place: TableExpr<'_>,
        schema: &TableSchema,
    ) -> SqlResult<Option<DataType>> {
        let what = match place {
            TableExpr::Check => "check constraints",
            TableExpr::Default(_) => "DEFAULT expressions",
            TableExpr::Generated(_) => "column generation expressions",
            TableExpr::Index(_) => "index expressions",
            TableExpr::IndexPredicate => "index predicates",
        };
        if has_real_subquery(expr) {
            // PostgreSQL names just one of them here.
            let what = what.trim_end_matches('s');
            return Err(SqlError::feature_not_supported(format!(
                "cannot use subquery in {what}"
            )));
        }
        if uses_session(expr)
            && matches!(
                place,
                TableExpr::Check | TableExpr::Index(_) | TableExpr::IndexPredicate
            )
        {
            return Err(SqlError::feature_not_supported(format!(
                "cannot use functions that depend on the session in {what}"
            )));
        }
        reject_calls(expr, what)?;
        if matches!(place, TableExpr::Default(_)) {
            self.check_functions(expr)?;
        }
        let types: Vec<DataType> = schema.columns.iter().map(|c| c.data_type.clone()).collect();
        let relation = match place {
            TableExpr::Default(_) => Relation::default(),
            _ => (column_bindings(schema, &schema.name), types),
        };
        let describer = Describer::new(self, None);
        let subquery = |q: &Query, env: &TypeEnv<'_>| describer.query_types_in(q, env);
        let env = describer.env(&relation, None, &subquery);
        describer.visit(expr, &env);
        if let Some(problem) = describer.problems.take().first {
            return Err(match place {
                TableExpr::Default(_) => SqlError::feature_not_supported(
                    "cannot use column reference in DEFAULT expression",
                ),
                _ => self.explain_expr(expr, &relation, problem),
            });
        }
        let mut expr = expr.clone();
        let mut ty = None;
        match place {
            TableExpr::Check => resolve_condition(&mut expr, &env, "CHECK"),
            TableExpr::IndexPredicate => resolve_condition(&mut expr, &env, "WHERE"),
            TableExpr::Index(_) => resolve(&mut expr, &env).map(|t| ty = t),
            TableExpr::Default(col) | TableExpr::Generated(col) => {
                resolve_assigned(&mut expr, &env, &col.data_type, &col.name).map_err(|e| {
                    if e.sqlstate() != "42804" {
                        return e;
                    }
                    let message = e.to_string();
                    let what = "but default expression is of type";
                    SqlError::Pg {
                        code: "42804",
                        message: message.replacen("but expression is of type", what, 1),
                    }
                    .with_hint("You will need to rewrite or cast the expression.")
                })
            }
        }?;
        // Only now `%` between texts differs from the one between numbers.
        let mut is_immutable = !crate::trgm::uses_limits(&expr)
            && !time_zone::uses_today(&expr, &env)
            && !uses_session_zone(&expr, &env);
        if !matches!(place, TableExpr::Default(_)) {
            let mut returns_set = contains_srf(&expr);
            let found = self.for_each_call(&mut expr, &env, &mut |_, _, function| {
                returns_set |= function.returns_set();
                is_immutable &= function.options.volatility == Volatility::Immutable;
            });
            // A GIN index on a function that is not there is accepted, but no query uses it.
            if !matches!(place, TableExpr::Index(IndexMethod::Gin)) {
                found?;
            }
            if returns_set {
                return Err(SqlError::feature_not_supported(format!(
                    "set-returning functions are not allowed in {what}"
                )));
            }
        }
        let message = match place {
            TableExpr::Generated(_) => "generation expression is not immutable",
            TableExpr::Index(_) => "functions in index expression must be marked IMMUTABLE",
            TableExpr::IndexPredicate => "functions in index predicate must be marked IMMUTABLE",
            TableExpr::Check | TableExpr::Default(_) => return Ok(ty),
        };
        if is_immutable {
            return Ok(ty);
        }
        Err(SqlError::Pg {
            code: "42P17",
            message: message.into(),
        })
    }

    /// Check the `WHEN` of a trigger, which has the columns of `old` and `new`.
    pub(super) fn check_trigger_condition(
        &self,
        condition: &Expr,
        relation: &Relation,
    ) -> SqlResult<()> {
        if has_real_subquery(condition) {
            return Err(SqlError::feature_not_supported(
                "cannot use subquery in trigger WHEN condition",
            ));
        }
        reject_calls(condition, "trigger WHEN conditions")?;
        self.check_functions(condition)?;
        self.check_names(condition, relation)?;
        let describer = Describer::new(self, None);
        let subquery = |q: &Query, env: &TypeEnv<'_>| describer.query_types_in(q, env);
        let env = describer.env(relation, None, &subquery);
        resolve_condition(&mut condition.clone(), &env, "WHEN")
    }

    /// Check a `USING` or `WITH CHECK` expression of a row-level security policy.
    pub(super) fn check_policy_expr(
        &self,
        condition: &Expr,
        clause_name: &str,
        relation: &Relation,
    ) -> SqlResult<()> {
        reject_calls(condition, "policy expressions")?;
        self.check_functions(condition)?;
        self.check_names(condition, relation)?;
        let describer = Describer::new(self, None);
        let subquery = |q: &Query, env: &TypeEnv<'_>| describer.query_types_in(q, env);
        let env = describer.env(relation, None, &subquery);
        resolve_condition(&mut condition.clone(), &env, clause_name)
    }

    /// Add the offset to the times in an expression that is stored, for the rows of `relation` or as
    /// the value of something with a type and a name.
    pub(super) fn pin_times(
        &self,
        expr: &mut Expr,
        relation: &Relation,
        assigned: Option<(&DataType, &str)>,
    ) -> SqlResult<()> {
        let describer = Describer::new(self, None);
        let subquery = |q: &Query, env: &TypeEnv<'_>| describer.query_types_in(q, env);
        let env = describer.env(relation, None, &subquery);
        // Whether it can be resolved is checked elsewhere.
        pin_times(expr, |marked| {
            // This knows the arguments of functions.
            describer.visit(marked, &env);
            match assigned {
                Some((ty, name)) => drop(resolve_assigned(marked, &env, ty, name)),
                None => drop(resolve(marked, &env)),
            }
        })
    }

    /// `view`, with offsets for the times of an older version.
    #[inline(never)]
    pub(super) fn with_offsets(&self, mut view: ViewSchema) -> SqlResult<ViewSchema> {
        if !view.has_offsets {
            time_zone::in_utc(|| self.pin_times_in_query(&mut view.query))?;
            view.has_offsets = true;
        }
        Ok(view)
    }

    /// The same for the query of a view.
    pub(super) fn pin_times_in_query(&self, query: &mut Query) -> SqlResult<()> {
        let check = |q: &mut Query| {
            let types = self.param_types.clone();
            drop(self.visit_statement(&Statement::Query(q.clone()), &types, true));
        };
        pin_times(query, check)
    }

    /// Fails if `expr` has a name that is neither in `relation` nor in a query of its own.
    pub(super) fn check_names(&self, expr: &Expr, relation: &Relation) -> SqlResult<()> {
        let describer = Describer::new(self, None);
        let subquery = |q: &Query, env: &TypeEnv<'_>| describer.query_types_in(q, env);
        describer.visit(expr, &describer.env(relation, None, &subquery));
        let first = describer.problems.take().first;
        first.map_or(Ok(()), |e| Err(self.explain_expr(expr, relation, e)))
    }

    /// Call `f` with the types of the columns `names`.
    pub(super) fn with_types<R>(
        &self,
        names: &Bindings,
        types: &[DataType],
        ctes: &CteMap,
        f: impl FnOnce(&TypeEnv<'_>) -> R,
    ) -> R {
        let describer = Describer::new(self, Some(ctes));
        let outer = self.outer();
        let subquery = |q: &Query, env: &TypeEnv<'_>| describer.query_types_in(q, env);
        f(&TypeEnv {
            names,
            types,
            outer: &outer,
            parent: None,
            params: &self.param_types,
            subquery: &subquery,
            functions: self,
            shown: None,
        })
    }

    /// The columns to the right of a `LATERAL` join, whose left side is `left`.
    pub(super) fn lateral_columns(
        &self,
        right: &TableFactor,
        names: &Bindings,
        types: &[DataType],
        ctes: &CteMap,
    ) -> SqlResult<Relation> {
        let left = (names.to_vec(), types.to_vec());
        let describer = Describer::new(self, Some(ctes));
        let rel = describer.factor(right, &left, None);
        if let Some(err) = describer.problems.borrow_mut().first.take() {
            return Err(err);
        }
        Ok(rel)
    }

    /// The static column types of a query.
    pub(super) fn query_types(&self, q: &Query, ctes: &CteMap) -> Vec<Option<DataType>> {
        let columns = Describer::new(self, Some(ctes)).query(q, None);
        columns.into_iter().map(|(_, t)| t).collect()
    }

    /// The static column types of one side of a set operation.
    pub(super) fn set_expr_types(&self, body: &SetExpr, ctes: &CteMap) -> Vec<Option<DataType>> {
        let columns = Describer::new(self, Some(ctes)).body(body, None);
        columns.into_iter().map(|(_, t)| t).collect()
    }

    /// `set_expr_types`, and whether the number of columns is right for sure.
    pub(super) fn known_types(
        &self,
        body: &SetExpr,
        ctes: &CteMap,
    ) -> (Vec<Option<DataType>>, bool) {
        let describer = Describer::new(self, Some(ctes));
        let columns = describer.body(body, None);
        let is_known = !describer.problems.take().unsure;
        (columns.into_iter().map(|(_, t)| t).collect(), is_known)
    }

    pub(super) fn select_columns(
        &self,
        items: &[SelectItem],
        names: &Bindings,
        types: &[DataType],
        ctes: &CteMap,
    ) -> Columns {
        self.with_types(names, types, ctes, |env| select_columns(items, env))
    }

    /// `expr` with the conversions spelled out that depend on static types.
    pub(super) fn resolve_expr<'e>(
        &self,
        expr: &'e Expr,
        names: &Bindings,
        types: &[DataType],
        ctes: &CteMap,
    ) -> SqlResult<Cow<'e, Expr>> {
        if !needs_resolve(expr) {
            return Ok(Cow::Borrowed(expr));
        }
        let mut expr = expr.clone();
        self.with_types(names, types, ctes, |env| resolve(&mut expr, env))?;
        Ok(Cow::Owned(expr))
    }

    /// The same for a condition, which also has to be a boolean.
    pub(super) fn resolve_condition<'e>(
        &self,
        expr: &'e Expr,
        what: &str,
        names: &Bindings,
        types: &[DataType],
        ctes: &CteMap,
    ) -> SqlResult<Cow<'e, Expr>> {
        if !needs_check(expr) {
            return Ok(Cow::Borrowed(expr));
        }
        let mut expr = expr.clone();
        self.with_types(names, types, ctes, |env| {
            resolve_condition(&mut expr, env, what)
        })?;
        Ok(Cow::Owned(expr))
    }

    /// The same for the assignments of `SET`.
    pub(super) fn resolve_assignments(
        &self,
        assignments: &[(String, Expr)],
        schema: &TableSchema,
        names: &Bindings,
        types: &[DataType],
        ctes: &CteMap,
    ) -> SqlResult<Vec<(String, Expr)>> {
        let mut assignments = assignments.to_vec();
        self.with_types(names, types, ctes, |env| {
            for (name, expr) in &mut assignments {
                let cidx = (schema.col_index(name))
                    .ok_or_else(|| SqlError::undefined_column_of(&schema.name, name))?;
                let col = &schema.columns[cidx];
                if is_always_generated(col) && !matches!(expr, Expr::Default) {
                    return Err(update_of_generated(col));
                }
                resolve_assigned(expr, env, &col.data_type, name)?;
            }
            Ok(assignments)
        })
    }

    /// The same for a select list.
    pub(super) fn resolve_items<'i>(
        &self,
        items: &'i [SelectItem],
        names: &Bindings,
        types: &[DataType],
        ctes: &CteMap,
    ) -> SqlResult<Cow<'i, [SelectItem]>> {
        let changes =
            |i: &SelectItem| matches!(i, SelectItem::Expr { expr, .. } if needs_resolve(expr));
        if !items.iter().any(changes) {
            return Ok(Cow::Borrowed(items));
        }
        let mut items = items.to_vec();
        self.with_types(names, types, ctes, |env| -> SqlResult<()> {
            if items.iter().any(SelectItem::is_row_star) {
                items = expand_rows(&items, env)?;
            }
            for item in &mut items {
                if let SelectItem::Expr { expr, alias } = item {
                    // Conversions must not change the name.
                    alias.get_or_insert_with(|| default_expr_name(expr));
                    resolve(expr, env)?;
                }
            }
            Ok(())
        })?;
        Ok(Cow::Owned(items))
    }

    /// The same for all of a `SELECT` but its `WHERE` and `FROM`.
    pub(super) fn resolve_select<'s>(
        &self,
        sel: &'s SelectStmt,
        names: &Bindings,
        types: &[DataType],
        ctes: &CteMap,
    ) -> SqlResult<Cow<'s, SelectStmt>> {
        let items = self.resolve_items(&sel.projection, names, types, ctes)?;
        let mut group_needs_resolve = false;
        sel.for_each_group_expr(&mut |e| {
            group_needs_resolve = group_needs_resolve || needs_resolve(e);
        });
        if matches!(items, Cow::Borrowed(_))
            && !group_needs_resolve
            && !sel.distinct_on.iter().any(needs_resolve)
            && !sel.having.as_ref().is_some_and(needs_check)
        {
            return Ok(Cow::Borrowed(sel));
        }
        let mut sel = sel.clone();
        sel.projection = items.into_owned();
        self.with_types(names, types, ctes, |env| -> SqlResult<()> {
            sel.try_for_each_group_expr_mut(&mut |e| {
                resolve(e, env)?;
                Ok::<(), SqlError>(())
            })?;
            for e in &mut sel.distinct_on {
                resolve(e, env)?;
            }
            if let Some(having) = &mut sel.having {
                resolve_condition(having, env, "HAVING")?;
            }
            Ok(())
        })?;
        Ok(Cow::Owned(sel))
    }
}

/// Fast in-memory check for whether a view query contains one of the four stable session
/// functions (including inside subqueries).
fn query_uses_stable_session(q: &Query) -> bool {
    fn expr_has(e: &Expr) -> bool {
        match e {
            Expr::Function { name, .. } if is_stable_session_function(name) => return true,
            Expr::Subquery(q)
            | Expr::Exists { subquery: q, .. }
            | Expr::InSubquery { subquery: q, .. }
                if query_uses_stable_session(q) =>
            {
                return true;
            }
            _ => {}
        }
        let mut found = false;
        for_each_child(e, &mut |c| {
            if !found {
                found = expr_has(c);
            }
        });
        found
    }
    fn factor_has(tf: &TableFactor) -> bool {
        match tf {
            TableFactor::Table { .. } => false,
            TableFactor::Subquery { query, .. } => query_uses_stable_session(query),
            TableFactor::GenerateSeries {
                start, stop, step, ..
            } => expr_has(start) || expr_has(stop) || step.as_ref().is_some_and(expr_has),
            TableFactor::Unnest { exprs, .. } => exprs.iter().any(expr_has),
        }
    }
    fn set_has(body: &SetExpr) -> bool {
        match body {
            SetExpr::Select(sel) => {
                let mut group_has = false;
                sel.for_each_group_expr(&mut |e| {
                    if !group_has {
                        group_has = expr_has(e);
                    }
                });
                group_has
                    || sel.distinct_on.iter().any(expr_has)
                    || sel
                        .projection
                        .iter()
                        .any(|i| matches!(i, SelectItem::Expr { expr, .. } if expr_has(expr)))
                    || sel.from.iter().any(factor_has)
                    || sel
                        .joins
                        .iter()
                        .any(|j| factor_has(&j.right) || j.on.as_ref().is_some_and(expr_has))
                    || sel.where_clause.as_ref().is_some_and(expr_has)
                    || sel.having.as_ref().is_some_and(expr_has)
            }
            SetExpr::Query(q) => query_uses_stable_session(q),
            SetExpr::Union { left, right, .. }
            | SetExpr::Intersect { left, right, .. }
            | SetExpr::Except { left, right, .. } => set_has(left) || set_has(right),
            SetExpr::Values(rows) => rows.iter().flatten().any(expr_has),
        }
    }
    q.with.iter().any(|c| match &c.body {
        CteBody::Query(q) => query_uses_stable_session(q),
        _ => false,
    }) || set_has(&q.body)
        || q.order_by.iter().any(|o| expr_has(&o.expr))
        || q.limit.as_ref().is_some_and(expr_has)
        || q.offset.as_ref().is_some_and(expr_has)
}

/// Walks a statement, its views, CTEs and DML table rules to check whether anything can change
/// session settings while it runs. Returns `true` whenever unsure.
struct SettingsCheck<'a> {
    session: &'a Session,
    active_views: HashSet<(String, String)>,
    clean_views: HashSet<(String, String)>,
    active_rls_tables: Vec<u32>,
    saw_rls: bool,
    depth: usize,
}

impl SettingsCheck<'_> {
    fn expr(&mut self, e: &Expr) -> bool {
        match e {
            Expr::Function { name, .. }
                if !is_builtin(name)
                    || name.eq_ignore_ascii_case("set_config")
                    || name.eq_ignore_ascii_case("set_limit") =>
            {
                return true;
            }
            Expr::Subquery(q)
            | Expr::Exists { subquery: q, .. }
            | Expr::InSubquery { subquery: q, .. }
                if self.query(q) =>
            {
                return true;
            }
            _ => {}
        }
        let mut changes = false;
        for_each_child(e, &mut |child| {
            if !changes {
                changes = self.expr(child);
            }
        });
        changes
    }

    fn select_item(&mut self, item: &SelectItem) -> bool {
        match item {
            SelectItem::Expr { expr, .. } => self.expr(expr),
            SelectItem::Wildcard | SelectItem::QualifiedWildcard(_) => false,
        }
    }

    fn ctes(&mut self, with: &[Cte]) -> bool {
        for cte in with {
            let changes = match &cte.body {
                CteBody::Query(q) => self.query(q),
                CteBody::Insert(s) => self.insert(s),
                CteBody::Update(s) => self.update(s),
                CteBody::Delete(s) => self.delete(s),
            };
            if changes {
                return true;
            }
        }
        false
    }

    fn query(&mut self, q: &Query) -> bool {
        self.ctes(&q.with)
            || self.set_expr(&q.body)
            || q.order_by.iter().any(|o| self.expr(&o.expr))
            || q.limit.as_ref().is_some_and(|e| self.expr(e))
            || q.offset.as_ref().is_some_and(|e| self.expr(e))
    }

    fn set_expr(&mut self, body: &SetExpr) -> bool {
        match body {
            SetExpr::Select(sel) => self.select(sel),
            SetExpr::Query(q) => self.query(q),
            SetExpr::Union { left, right, .. }
            | SetExpr::Intersect { left, right, .. }
            | SetExpr::Except { left, right, .. } => self.set_expr(left) || self.set_expr(right),
            SetExpr::Values(rows) => rows.iter().flatten().any(|e| self.expr(e)),
        }
    }

    fn select(&mut self, sel: &SelectStmt) -> bool {
        let mut group_changes = false;
        sel.for_each_group_expr(&mut |e| {
            if !group_changes {
                group_changes = self.expr(e);
            }
        });
        group_changes
            || sel.distinct_on.iter().any(|e| self.expr(e))
            || sel.projection.iter().any(|i| self.select_item(i))
            || sel.from.iter().any(|f| self.factor(f))
            || sel.joins.iter().any(|j| self.join(j))
            || sel.where_clause.as_ref().is_some_and(|e| self.expr(e))
            || sel.having.as_ref().is_some_and(|e| self.expr(e))
    }

    fn join(&mut self, j: &Join) -> bool {
        self.factor(&j.right) || j.on.as_ref().is_some_and(|e| self.expr(e))
    }

    fn factor(&mut self, tf: &TableFactor) -> bool {
        match tf {
            TableFactor::Table {
                schema,
                name,
                as_of,
                ..
            } => {
                if as_of.is_some() {
                    return true;
                }
                // Always check views even if a CTE has the same name: a non-recursive CTE body
                // can read a view shadowed by its own name or by a later CTE.
                match self.session.find_view(schema.as_deref(), name) {
                    Ok(Some(view)) => {
                        let key = (
                            view.schema.to_ascii_lowercase(),
                            view.name.to_ascii_lowercase(),
                        );
                        if self.clean_views.contains(&key) {
                            return false;
                        }
                        if self.depth >= MAX_VIEW_DEPTH || !self.active_views.insert(key.clone()) {
                            return true;
                        }
                        self.depth += 1;
                        let changes = self.query(&view.query);
                        self.depth -= 1;
                        self.active_views.remove(&key);
                        if !changes {
                            self.clean_views.insert(key);
                        }
                        changes
                    }
                    Ok(None) => match self.session.resolve_table_cached(schema.as_deref(), name) {
                        Ok(Some(tbl)) if tbl.row_security_enabled => self.rls_policies(&tbl),
                        Ok(_) => false,
                        Err(_) => true,
                    },
                    Err(_) => true,
                }
            }
            TableFactor::Subquery { query, .. } => self.query(query),
            TableFactor::GenerateSeries {
                start, stop, step, ..
            } => self.expr(start) || self.expr(stop) || step.as_ref().is_some_and(|e| self.expr(e)),
            TableFactor::Unnest { exprs, is_call, .. } => {
                *is_call || exprs.iter().any(|e| self.expr(e))
            }
        }
    }

    fn rls_policies(&mut self, tbl: &TableSchema) -> bool {
        self.saw_rls = true;
        if self.session.rls_mode(tbl) == rls::RlsMode::Bypass {
            return false;
        }
        if self.active_rls_tables.contains(&tbl.id) {
            return true;
        }
        let role = self.session.current_role();
        let has_subquery = tbl.policies.iter().any(|p| {
            rls::policy_applies_to_role(p, &role)
                && (p.using_expr.as_ref().is_some_and(contains_subquery)
                    || p.with_check_expr.as_ref().is_some_and(contains_subquery))
        });
        if has_subquery {
            self.active_rls_tables.push(tbl.id);
        }
        let changes = tbl.policies.iter().any(|p| {
            rls::policy_applies_to_role(p, &role)
                && (p.using_expr.as_ref().is_some_and(|e| self.expr(e))
                    || p.with_check_expr.as_ref().is_some_and(|e| self.expr(e)))
        });
        if has_subquery {
            self.active_rls_tables.pop();
        }
        changes
    }

    fn dml_target(&mut self, schema: &Option<String>, table: &str) -> bool {
        let Ok(Some(tbl)) = self.session.resolve_table_cached(schema.as_deref(), table) else {
            return true;
        };
        if tbl.triggers.iter().any(|t| t.enabled) {
            return true;
        }
        // Referencing tables may cascade to triggers, defaults, checks or expression indexes.
        if self
            .session
            .references()
            .map_or(true, |r| !r.children(&tbl).is_empty())
        {
            return true;
        }
        for col in &tbl.columns {
            if col.default_expr.as_ref().is_some_and(|e| self.expr(e))
                || col.generated_expr.as_ref().is_some_and(|e| self.expr(e))
                || col.check_expr.as_ref().is_some_and(|e| self.expr(e))
            {
                return true;
            }
        }
        if tbl.check_constraints.iter().any(|e| self.expr(e)) {
            return true;
        }
        if tbl.row_security_enabled && self.rls_policies(&tbl) {
            return true;
        }
        for idx in &tbl.indexes {
            if idx.expressions.iter().any(|e| self.expr(e))
                || idx.where_clause.as_ref().is_some_and(|e| self.expr(e))
            {
                return true;
            }
        }
        false
    }

    fn insert(&mut self, s: &InsertStmt) -> bool {
        if self.dml_target(&s.schema, &s.table) || self.ctes(&s.with) {
            return true;
        }
        let source = match &s.source {
            InsertSource::Values(rows) => rows.iter().flatten().any(|e| self.expr(e)),
            InsertSource::Query(q) => self.query(q),
            InsertSource::DefaultValues => false,
        };
        let conflict = s.on_conflict.as_ref().is_some_and(|oc| {
            oc.target_where.as_ref().is_some_and(|e| self.expr(e))
                || match &oc.action {
                    OnConflictAction::DoNothing => false,
                    OnConflictAction::DoUpdate {
                        assignments,
                        where_clause,
                    } => {
                        assignments.iter().any(|(_, e)| self.expr(e))
                            || where_clause.as_ref().is_some_and(|e| self.expr(e))
                    }
                }
        });
        source || conflict || s.returning.iter().any(|i| self.select_item(i))
    }

    fn update(&mut self, s: &UpdateStmt) -> bool {
        self.dml_target(&s.schema, &s.table)
            || self.ctes(&s.with)
            || s.assignments.iter().any(|(_, e)| self.expr(e))
            || s.from.iter().any(|f| self.factor(f))
            || s.from_joins.iter().any(|j| self.join(j))
            || s.where_clause.as_ref().is_some_and(|e| self.expr(e))
            || s.returning.iter().any(|i| self.select_item(i))
    }

    fn delete(&mut self, s: &DeleteStmt) -> bool {
        self.dml_target(&s.schema, &s.table)
            || self.ctes(&s.with)
            || s.using.iter().any(|f| self.factor(f))
            || s.using_joins.iter().any(|j| self.join(j))
            || s.where_clause.as_ref().is_some_and(|e| self.expr(e))
            || s.returning.iter().any(|i| self.select_item(i))
    }

    fn merge(&mut self, s: &MergeStmt) -> bool {
        if self.dml_target(&s.schema, &s.table)
            || self.ctes(&s.with)
            || self.factor(&s.source)
            || self.expr(&s.on)
            || s.returning.iter().any(|i| self.select_item(i))
        {
            return true;
        }
        for clause in &s.clauses {
            if clause.condition.as_ref().is_some_and(|e| self.expr(e)) {
                return true;
            }
            let action = match &clause.action {
                MergeAction::Update { assignments } => {
                    assignments.iter().any(|(_, e)| self.expr(e))
                }
                MergeAction::Insert { values, .. } => values
                    .as_ref()
                    .is_some_and(|vs| vs.iter().any(|e| self.expr(e))),
                MergeAction::Delete | MergeAction::DoNothing => false,
            };
            if action {
                return true;
            }
        }
        false
    }
}

#[cfg(test)]
mod check_cache_tests {
    use std::sync::Arc;

    use kvist_store::{KvistStore, SimClock, SimIo, StoreConfig};

    use super::*;
    use crate::parse_one;

    fn open_store() -> KvistStore {
        let io = || Arc::new(SimIo::new());
        KvistStore::open_with_io(
            io(),
            io(),
            Arc::new(SimClock::new(1_700_000_000_000)),
            StoreConfig::default(),
        )
        .unwrap()
    }

    #[test]
    fn check_cache_hits_and_invalidates_across_schema_and_session_changes() {
        let store = open_store();
        let mut a = Session::new(store.clone(), "main");
        let mut b = Session::new(store.clone(), "main");

        a.execute_sql(
            "CREATE SCHEMA s1;
             CREATE SCHEMA s2;
             CREATE TABLE s1.items (id INT PRIMARY KEY, val INT, tag TEXT);
             INSERT INTO s1.items VALUES (1, 10, 'alpha');
             CREATE TABLE s2.items (id INT PRIMARY KEY, val TEXT, other INT);
             INSERT INTO s2.items VALUES (1, 'beta', 99);
             SET search_path = s1;",
        )
        .unwrap();

        let stmt = parse_one("SELECT id, val + $1 FROM items WHERE tag = 'alpha'").unwrap();
        let int_types = [Some(DataType::Int4)];
        let cache = StatementCheckCache::new();

        // First run populates cache (miss), second run hits.
        let r1 = a
            .execute_typed_cached(&stmt, &[Value::Int64(5)], &int_types, &cache)
            .unwrap();
        assert_eq!(cache.hits(), 0);
        assert_eq!(r1.rows, vec![vec![Value::Int64(1), Value::Int64(15)]]);

        let r2 = a
            .execute_typed_cached(&stmt, &[Value::Int64(7)], &int_types, &cache)
            .unwrap();
        assert_eq!(cache.hits(), 1);
        assert_eq!(r2.rows, vec![vec![Value::Int64(1), Value::Int64(17)]]);

        // Cold cache (unnamed statements): skips caching on 1st run, populates on 2nd, hits on 3rd.
        let cold = StatementCheckCache::cold();
        a.execute_typed_cached(&stmt, &[Value::Int64(1)], &int_types, &cold)
            .unwrap();
        assert_eq!(cold.hits(), 0);
        a.execute_typed_cached(&stmt, &[Value::Int64(2)], &int_types, &cold)
            .unwrap();
        assert_eq!(cold.hits(), 0);
        a.execute_typed_cached(&stmt, &[Value::Int64(3)], &int_types, &cold)
            .unwrap();
        assert_eq!(cold.hits(), 1);

        // Different bound param_types must miss and fail with exact same error as uncached.
        let text_types = [Some(DataType::Text)];
        let cached_err = a
            .execute_typed_cached(&stmt, &[Value::Text("x".into())], &text_types, &cache)
            .unwrap_err();
        let fresh_err = a
            .execute_typed(
                &stmt,
                &[Value::Text("x".into())],
                vec![Some(DataType::Text)],
            )
            .unwrap_err();
        assert_eq!(cached_err.sqlstate(), fresh_err.sqlstate());
        assert_eq!(cached_err.to_string(), fresh_err.to_string());
        assert_eq!(cache.hits(), 1);

        // Changing search_path to s2 (where `tag` does not exist) must miss and fail.
        a.execute_sql("SET search_path = s2").unwrap();
        let err_s2 = a
            .execute_typed_cached(&stmt, &[Value::Int64(1)], &int_types, &cache)
            .unwrap_err();
        let fresh_s2 = a
            .execute_typed(&stmt, &[Value::Int64(1)], vec![Some(DataType::Int4)])
            .unwrap_err();
        assert_eq!(err_s2.sqlstate(), "42703");
        assert_eq!(err_s2.sqlstate(), fresh_s2.sqlstate());
        assert_eq!(err_s2.to_string(), fresh_s2.to_string());
        assert_eq!(cache.hits(), 1);

        // Switching back to s1 hits again because error never overwrote the cached entry.
        a.execute_sql("SET search_path = s1").unwrap();
        let r3 = a
            .execute_typed_cached(&stmt, &[Value::Int64(2)], &int_types, &cache)
            .unwrap();
        assert_eq!(cache.hits(), 2);
        assert_eq!(r3.rows, vec![vec![Value::Int64(1), Value::Int64(12)]]);

        // Cross-connection DDL: drop WHERE-only column `tag` in session `b`.
        b.execute_sql("ALTER TABLE s1.items DROP COLUMN tag")
            .unwrap();
        let err_drop = a
            .execute_typed_cached(&stmt, &[Value::Int64(2)], &int_types, &cache)
            .unwrap_err();
        let fresh_drop = a
            .execute_typed(&stmt, &[Value::Int64(2)], vec![Some(DataType::Int4)])
            .unwrap_err();
        assert_eq!(err_drop.sqlstate(), "42703");
        assert_eq!(err_drop.to_string(), fresh_drop.to_string());
        assert_eq!(cache.hits(), 2);

        // Re-adding `tag` succeeds and re-populates cache at the new catalog version.
        b.execute_sql("ALTER TABLE s1.items ADD COLUMN tag TEXT DEFAULT 'alpha'")
            .unwrap();
        let r4 = a
            .execute_typed_cached(&stmt, &[Value::Int64(3)], &int_types, &cache)
            .unwrap();
        assert_eq!(r4.rows, vec![vec![Value::Int64(1), Value::Int64(13)]]);
        assert_eq!(cache.hits(), 2);
        a.execute_typed_cached(&stmt, &[Value::Int64(4)], &int_types, &cache)
            .unwrap();
        assert_eq!(cache.hits(), 3);
    }

    #[test]
    fn check_cache_handles_staged_ddl_savepoints_track_reads_as_of_and_writing_functions() {
        let store = open_store();
        let mut s = Session::new(store.clone(), "main");
        s.execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, n INT);
             INSERT INTO t VALUES (1, 10);
             CREATE FUNCTION bump_val(x INT) RETURNS INT LANGUAGE SQL AS $$
                 UPDATE t SET n = n + x WHERE id = 1 RETURNING n;
             $$;",
        )
        .unwrap();

        let sel = parse_one("SELECT id, n FROM t WHERE n > $1").unwrap();
        let int_types = [Some(DataType::Int4)];
        let cache = StatementCheckCache::new();

        // Populate cache.
        s.execute_typed_cached(&sel, &[Value::Int64(0)], &int_types, &cache)
            .unwrap();
        s.execute_typed_cached(&sel, &[Value::Int64(0)], &int_types, &cache)
            .unwrap();
        assert_eq!(cache.hits(), 1);

        // Staged DDL inside transaction + ROLLBACK TO SAVEPOINT.
        s.execute_sql("BEGIN; SAVEPOINT sp1; ALTER TABLE t DROP COLUMN n;")
            .unwrap();
        let staged_err = s
            .execute_typed_cached(&sel, &[Value::Int64(0)], &int_types, &cache)
            .unwrap_err();
        assert_eq!(staged_err.sqlstate(), "42703");
        assert_eq!(cache.hits(), 1);

        s.execute_sql("ROLLBACK TO SAVEPOINT sp1").unwrap();
        let after_sp = s
            .execute_typed_cached(&sel, &[Value::Int64(0)], &int_types, &cache)
            .unwrap();
        assert_eq!(after_sp.rows, vec![vec![Value::Int64(1), Value::Int64(10)]]);
        s.execute_sql("ROLLBACK").unwrap();

        // Reactive read tracking must never skip check_statement (needs catalog read keys).
        let hits_before = cache.hits();
        s.execute_sql("SET kvist.track_reads = on").unwrap();
        let tracked = s
            .execute_typed_cached(&sel, &[Value::Int64(0)], &int_types, &cache)
            .unwrap();
        assert_eq!(tracked.rows.len(), 1);
        assert_eq!(cache.hits(), hits_before);
        assert!(
            !s.last_read_set
                .borrow()
                .as_ref()
                .expect("tracked read set")
                .keys
                .is_empty()
        );
        s.execute_sql("SET kvist.track_reads = off").unwrap();

        // Pinned AS OF must never hit or overwrite the cache.
        let cid = store.branch_head("main").unwrap().0;
        let hits_before = cache.hits();
        s.execute_sql(&format!("SET kvist.as_of_commit = {cid}"))
            .unwrap();
        s.execute_typed_cached(&sel, &[Value::Int64(0)], &int_types, &cache)
            .unwrap();
        assert_eq!(cache.hits(), hits_before);
        s.execute_sql("RESET kvist.as_of_commit").unwrap();

        // Writing user function checked inside a tx (where `check_function` skips `may_write`)
        // must re-check `may_write` when later run in autocommit so its write still commits!
        let call_fn = parse_one("SELECT bump_val($1)").unwrap();
        let fn_cache = StatementCheckCache::new();
        s.execute_sql("BEGIN").unwrap();
        let in_tx = s
            .execute_typed_cached(&call_fn, &[Value::Int64(5)], &int_types, &fn_cache)
            .unwrap();
        assert_eq!(in_tx.rows, vec![vec![Value::Int64(15)]]);
        s.execute_sql("COMMIT").unwrap();

        // Now run in autocommit: must miss (checked_may_write was false), detect may_write=true,
        // wrap in own tx, and persist the write!
        let hits_fn = fn_cache.hits();
        let auto1 = s
            .execute_typed_cached(&call_fn, &[Value::Int64(3)], &int_types, &fn_cache)
            .unwrap();
        assert_eq!(auto1.rows, vec![vec![Value::Int64(18)]]);
        assert_eq!(fn_cache.hits(), hits_fn);

        // Second autocommit run hits cache AND replays `function_may_write = true`!
        let auto2 = s
            .execute_typed_cached(&call_fn, &[Value::Int64(2)], &int_types, &fn_cache)
            .unwrap();
        assert_eq!(auto2.rows, vec![vec![Value::Int64(20)]]);
        assert_eq!(fn_cache.hits(), hits_fn + 1);

        let persisted = s.execute_sql("SELECT n FROM t WHERE id = 1").unwrap();
        assert_eq!(persisted[0].rows, vec![vec![Value::Int64(20)]]);
    }

    #[test]
    fn check_cache_respects_role_and_row_security_for_rls_policies() {
        let store = open_store();
        let mut s = Session::new(store, "main");
        s.execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, tenant_id INT NOT NULL);
             INSERT INTO t SELECT g, g FROM generate_series(1, 10) AS g;
             CREATE FUNCTION bump_tenant(v INT) RETURNS BOOL LANGUAGE plpgsql VOLATILE AS $$
             BEGIN
                 PERFORM set_config('app.t', (v + 1)::text, false);
                 RETURN true;
             END $$;
             ALTER TABLE t ENABLE ROW LEVEL SECURITY;
             CREATE POLICY p_app ON t FOR SELECT TO app_u
                 USING (tenant_id = current_setting('app.t')::int AND bump_tenant(tenant_id));",
        )
        .unwrap();

        let sel = parse_one("SELECT id FROM t WHERE id >= $1 ORDER BY id").unwrap();
        let int_types = [Some(DataType::Int4)];
        let cache = StatementCheckCache::new();
        let cached_may_change = || {
            cache
                .entry
                .lock()
                .unwrap()
                .as_ref()
                .expect("cache populated")
                .settings_may_change
        };

        // 1. Owner (`postgres`, bypasses RLS) populates cache with `settings_may_change = false`.
        //    Note: `execute_offering` restores `s.settings_may_change` to its outer default (`true`)
        //    on return, so inspect both the cached entry and a direct `check_statement_cached` replay.
        let r_owner1 = s
            .execute_typed_cached(&sel, &[Value::Int64(1)], &int_types, &cache)
            .unwrap();
        assert_eq!(r_owner1.rows.len(), 10);
        assert!(!cached_may_change());
        let r_owner2 = s
            .execute_typed_cached(&sel, &[Value::Int64(1)], &int_types, &cache)
            .unwrap();
        assert_eq!(r_owner2.rows.len(), 10);
        assert_eq!(cache.hits(), 1);
        assert!(!cached_may_change());
        *s.param_types.borrow_mut() = int_types.to_vec();
        s.settings_may_change.set(true);
        s.check_statement_cached(&sel, &cache).unwrap();
        assert_eq!(cache.hits(), 2);
        assert!(
            !s.settings_may_change.get(),
            "cache replay for bypassing owner must set settings_may_change = false"
        );
        s.settings_may_change.set(true);

        // 2. Switch to `app_u`: cache MUST miss, recompute `settings_may_change = true`, and see
        //    every per-row `set_config('app.t', v + 1)` update (matching all 10 rows instead of
        //    freezing `app.t = 1` on row 5!).
        s.execute_sql("SET ROLE app_u; SET app.t = '1';").unwrap();
        let hits_before = cache.hits();
        let r_app1 = s
            .execute_typed_cached(&sel, &[Value::Int64(1)], &int_types, &cache)
            .unwrap();
        assert_eq!(cache.hits(), hits_before, "SET ROLE must miss check cache");
        assert!(cached_may_change());
        assert_eq!(
            r_app1.rows.len(),
            10,
            "per-row set_config in policy must advance app.t across all 10 rows"
        );
        // Second run as same role `app_u` hits cache AND replays `settings_may_change = true`.
        s.execute_sql("SET app.t = '1';").unwrap();
        let r_app2 = s
            .execute_typed_cached(&sel, &[Value::Int64(1)], &int_types, &cache)
            .unwrap();
        assert_eq!(cache.hits(), hits_before + 1);
        assert!(cached_may_change());
        assert_eq!(r_app2.rows.len(), 10);
        *s.param_types.borrow_mut() = int_types.to_vec();
        s.settings_may_change.set(false);
        s.check_statement_cached(&sel, &cache).unwrap();
        assert_eq!(cache.hits(), hits_before + 2);
        assert!(
            s.settings_may_change.get(),
            "cache replay for app_u must set settings_may_change = true"
        );
        s.settings_may_change.set(true);

        // 3. Reverse direction (`app_u` -> owner): must miss and recompute `settings_may_change = false`.
        let hits_before = cache.hits();
        s.execute_sql("RESET ROLE;").unwrap();
        let r_owner3 = s
            .execute_typed_cached(&sel, &[Value::Int64(1)], &int_types, &cache)
            .unwrap();
        assert_eq!(
            cache.hits(),
            hits_before,
            "RESET ROLE must miss check cache"
        );
        assert!(!cached_may_change());
        assert_eq!(r_owner3.rows.len(), 10);

        // 4. `SET row_security = force` as owner must also miss the cached bypass entry.
        let hits_before = cache.hits();
        s.execute_sql("SET row_security = force;").unwrap();
        let r_force = s
            .execute_typed_cached(&sel, &[Value::Int64(1)], &int_types, &cache)
            .unwrap();
        assert_eq!(
            cache.hits(),
            hits_before,
            "SET row_security = force must miss check cache"
        );
        assert!(!cached_may_change());
        assert_eq!(r_force.rows.len(), 0);
    }

    #[test]
    fn cold_inline_bail_never_poisons_check_cache_entry() {
        let raw_data = Arc::new(kvist_store::SimIo::new());
        let raw_wal = Arc::new(kvist_store::SimIo::new());
        {
            let seed = KvistStore::open_with_io(
                raw_data.clone(),
                raw_wal.clone(),
                Arc::new(kvist_store::SystemClock),
                kvist_store::StoreConfig::default(),
            )
            .unwrap();
            let mut s = Session::new(seed.clone(), "main");
            s.execute_sql(
                "CREATE TABLE rls_t (id INT PRIMARY KEY, owner TEXT);
                 ALTER TABLE rls_t ENABLE ROW LEVEL SECURITY;
                 CREATE POLICY p_own ON rls_t USING (owner = current_user);
                 CREATE VIEW rls_v AS SELECT id, owner FROM rls_t;",
            )
            .unwrap();
            seed.checkpoint().unwrap();
        }
        // Reopen with cold cache (unknown pread EWMA == 0 -> every cold page read bails inline).
        let store = KvistStore::open_with_io(
            raw_data,
            raw_wal,
            Arc::new(kvist_store::SystemClock),
            kvist_store::StoreConfig {
                cache_pages: Some(2),
                ..kvist_store::StoreConfig::default()
            },
        )
        .unwrap();
        let s = Session::new(store, "main");
        let sel = parse_sql("SELECT id FROM rls_v WHERE id = 1")
            .unwrap()
            .pop()
            .unwrap();
        let cache = StatementCheckCache::new();
        // Force a cold-page/catalog bail on the very first read during check_statement_cached
        // using the thread-local fault guard so parallel unit tests are never affected.
        let res = {
            let _fault = kvist_store::enter_thread_inline_fault_inject(1);
            let _guard = kvist_store::enter_inline_guard();
            s.check_statement_cached(&sel, &cache)
        };
        assert!(
            res.as_ref().is_err_and(SqlError::is_needs_offload),
            "cold view/RLS check under BailOnBlock must return Err(NeedsOffload), got {res:?}"
        );
        assert!(
            cache.entry.lock().unwrap().is_none(),
            "bailed inline check_statement_cached poisoned check_cache with wrong CheckedStmt!"
        );
    }
}
