//! Puts the variables of a function into its SQL.
//!
//! An expression or command is parsed like any other SQL, and then every name in it that is a
//! variable becomes a parameter (`$1`, `$2`, ...). Names that can't be a variable, like those of
//! tables, columns to insert into, and types, are not touched because the syntax tree tells them
//! apart.
//!
//! A name can be both a variable and a column. PostgreSQL refuses to guess, and so do we: silently
//! taking the variable would turn `DELETE FROM t WHERE id = id` into one that deletes everything.
//! Which columns a table has is only known when the function runs, so what needs to be checked by
//! then is noted as a [`Conflict`].

#![deny(clippy::unreachable)]

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use super::interpreter::returns_rows;
use super::lexer::{Tok, Token, no_parameter};
use super::simple::SimpleCell;
use crate::ast::{
    BinaryOp, Cte, CteBody, DeleteStmt, Expr, FrameBound, InsertSource, InsertStmt, Join,
    MergeAction, MergeMatchKind, MergeStmt, OnConflictAction, OrderByExpr, Query, SelectItem,
    SelectStmt, SetExpr, Statement, TableFactor, UpdateStmt, WindowSpec,
};
use crate::catalog::ColumnInfo;
use crate::error::{ErrorFields, SqlError, SqlResult};
use crate::parser::{base_name, parse_unsettled, settle_certain};
use crate::same_names::star_parts;
use crate::types::Value;

/// How the parser writes `ROW(...)` and `(a, b)`.
const ROW: &str = "__kvist_row";
/// How it writes `a[1:2]`.
const SLICE: &str = "__kvist_slice";

/// An expression, query or command of a function.
#[derive(Debug, Clone)]
pub struct Sql {
    /// Unique in its function.
    pub(super) id: usize,
    pub(super) bound: Box<Bound>,
    /// To check when it runs for the first time.
    pub(super) conflicts: Vec<Conflict>,
    /// Set if it has to be bound again when it runs, because more is known by then.
    pub(super) late: Option<Box<LateBinding>>,
}

/// SQL with parameters for its variables.
#[derive(Debug, Clone)]
pub(super) struct Bound {
    pub plan: Plan,
    /// What to pass for `$1`, `$2`, ...
    pub params: Vec<Reference>,
    /// Lazily-initialized simple-expression cache for `Plan::Expr` (zero bind-time allocation).
    pub simple: SimpleCell,
}

#[derive(Debug, Clone)]
pub(super) enum Plan {
    Constant(Value),
    /// Nothing but a variable.
    Variable(Reference),
    /// `ROW(a, b)`
    Row(Vec<Expr>),
    /// An expression that needs no table, though a subquery in it may.
    Expr(Expr),
    Statement(Box<Statement>),
    /// A parse-time `0A000` (`feature_not_supported`) error deferred to execution so
    /// `BEGIN ... EXCEPTION WHEN OTHERS` blocks can catch it and roll back cleanly.
    DeferredError {
        code: &'static str,
        message: String,
        fields: Option<Box<ErrorFields>>,
    },
}

#[derive(Debug, Clone)]
pub(super) struct LateBinding {
    source: String,
    kind: SqlKind,
    /// What every name in it means, in the order of the walk.
    references: Vec<Option<Reference>>,
    /// The variables in `rec.*` whose columns are needed.
    pub records: Vec<usize>,
    argv: Option<usize>,
    /// A name that is also a column is not a variable.
    pub prefers_columns: bool,
    /// Declared `tsvector` variable names/paths (`[name]` or `[label, name]`) so `Mode::Again`
    /// classifies `unnest(v)` identically to `Mode::First`.
    tsvector_vars: HashSet<Vec<String>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SqlKind {
    /// `SELECT expression`, where only the value matters.
    Expression,
    /// Anything that can give rows. That includes `SELECT unnest(x)`.
    Command,
}

/// The use of a variable, by its position.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Reference {
    Whole(usize),
    Field(usize, String),
    /// `x IS NULL`, or `IS NOT NULL` if true. For a row, that is about all of its columns.
    IsNull(usize, bool),
}

/// Candidate `(schema, table, column)` whose runtime type may be `tsvector`.
pub(super) type TableColRef = (Option<String>, String, String);

/// Runtime check for whether a multi-arg `unnest(...)` item in `FROM` produces an unaliased
/// column of a given name after applying `col_aliases` and optional `WITH ORDINALITY`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct UnnestCheck {
    /// One entry per `unnest(...)` argument:
    /// - `Ok(true)` = statically known `tsvector` (3 columns: `lexeme`, `positions`, `weights`)
    /// - `Ok(false)` = statically known non-`tsvector` (1 column: `default_col`)
    /// - `Err(cands)` = table column(s) whose runtime type determines 3 vs 1 columns
    pub args: Vec<Result<bool, Vec<TableColRef>>>,
    pub default_col: String,
    pub with_ordinality: bool,
    pub col_aliases_len: usize,
}

impl UnnestCheck {
    /// Conservative bind-time check: whether `col` could possibly be emitted as an unaliased
    /// column of this `unnest(...)` item at runtime.
    fn may_produce(&self, col: &str) -> bool {
        let mut max_pos = 0usize;
        for arg in &self.args {
            match arg {
                Ok(true) => {
                    for (off, name) in ["lexeme", "positions", "weights"].into_iter().enumerate() {
                        if max_pos + off >= self.col_aliases_len && name == col {
                            return true;
                        }
                    }
                    max_pos += 3;
                }
                Ok(false) => {
                    if max_pos >= self.col_aliases_len && self.default_col == col {
                        return true;
                    }
                    max_pos += 1;
                }
                Err(_) => {
                    if max_pos >= self.col_aliases_len && self.default_col == col {
                        return true;
                    }
                    for (off, name) in ["lexeme", "positions", "weights"].into_iter().enumerate() {
                        if max_pos + off >= self.col_aliases_len && name == col {
                            return true;
                        }
                    }
                    max_pos += 3;
                }
            }
        }
        self.with_ordinality && max_pos >= self.col_aliases_len && col == "ordinality"
    }
}

/// A variable that could also be a column.
#[derive(Debug, Clone)]
pub(super) struct Conflict {
    /// Position in [`LateBinding::references`].
    pub reference: usize,
    /// As it is written.
    pub name: String,
    pub column: String,
    /// It is for sure, no matter what the tables look like.
    pub certain: bool,
    pub tables: Vec<(Option<String>, String)>,
    /// Speculative `unnest(...)` items in `FROM` that may produce [`Self::column`] at runtime.
    pub unnest_checks: Vec<UnnestCheck>,
    /// Tables whose columns are all in the result. In `ORDER BY`, such a column hides the variable.
    pub outputs: Vec<(Option<String>, String)>,
    /// Speculative `unnest(...)` items in the result list (`ORDER BY`).
    pub unnest_output_checks: Vec<UnnestCheck>,
}

/// `#variable_conflict`
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(super) enum OnConflict {
    #[default]
    Error,
    UseVariable,
    UseColumn,
}

/// The variables that can be used at some place in a function.
#[derive(Debug, Default)]
pub(super) struct Scopes {
    /// Innermost last.
    pub levels: Vec<Scope>,
    pub on_conflict: OnConflict,
    /// The position of `TG_ARGV`.
    pub argv: Option<usize>,
}

#[derive(Debug, Default)]
pub(super) struct Scope {
    pub label: Option<String>,
    pub names: HashMap<String, Named>,
}

#[derive(Debug, Clone, Copy)]
pub(super) struct Named {
    pub variable: usize,
    /// Whether it can have fields.
    pub maybe_record: bool,
    /// Whether it is statically declared as `tsvector`.
    pub is_tsvector: bool,
}

impl Scopes {
    /// Whether `parts` resolves to a variable statically declared as `tsvector`.
    pub fn is_tsvector(&self, parts: &[String]) -> bool {
        let get = |scope: &Scope, name: &String| scope.names.get(name).copied();
        let of_scope = |scope: &Scope| match (parts, scope.label.as_ref()) {
            ([name], _) => get(scope, name).map(|n| n.is_tsvector),
            ([l, name], Some(label)) if l == label => get(scope, name).map(|n| n.is_tsvector),
            _ => None,
        };
        self.levels.iter().rev().find_map(of_scope).unwrap_or(false)
    }

    /// Collect all variable paths (`[name]` and `[label, name]`) that resolve to a `tsvector`
    /// variable in this scope stack (honoring inner-scope shadowing).
    fn tsvector_vars(&self) -> HashSet<Vec<String>> {
        let mut out = HashSet::new();
        let mut seen_unqualified = HashSet::new();
        let mut seen_labeled = HashSet::new();
        for scope in self.levels.iter().rev() {
            for (name, named) in &scope.names {
                if seen_unqualified.insert(name.as_str()) && named.is_tsvector {
                    out.insert(vec![name.clone()]);
                }
                if let Some(label) = &scope.label
                    && seen_labeled.insert((label.as_str(), name.as_str()))
                    && named.is_tsvector
                {
                    out.insert(vec![label.clone(), name.clone()]);
                }
            }
        }
        out
    }

    /// `x`, `rec.field`, `label.x` or `label.rec.field`.
    pub fn resolve(&self, parts: &[String]) -> Option<Reference> {
        let get = |scope: &Scope, name: &String| scope.names.get(name).copied();
        let of_scope = |scope: &Scope| match (parts, scope.label.as_ref()) {
            ([name], _) => get(scope, name).map(|n| Reference::Whole(n.variable)),
            ([rec, field], label) => {
                let record = get(scope, rec).filter(|n| n.maybe_record);
                match record {
                    Some(n) => Some(Reference::Field(n.variable, field.clone())),
                    None if label == Some(rec) => {
                        get(scope, field).map(|n| Reference::Whole(n.variable))
                    }
                    None => None,
                }
            }
            ([l, rec, field], Some(label)) if l == label => get(scope, rec)
                .filter(|n| n.maybe_record)
                .map(|n| Reference::Field(n.variable, field.clone())),
            _ => None,
        };
        self.levels.iter().rev().find_map(of_scope)
    }
}

impl Sql {
    pub(super) fn new(
        id: usize,
        source: String,
        kind: SqlKind,
        scopes: &Scopes,
        defer_unsupported: bool,
    ) -> SqlResult<Self> {
        let mut binder = Binder::new(Mode::First(scopes), scopes.argv);
        let bound = binder.bind(&source, kind, defer_unsupported)?;
        let on_conflict = scopes.on_conflict;
        // With `use_column` or in `ORDER BY`, a conflict changes what a name means.
        let changes = |c: &Conflict| {
            on_conflict == OnConflict::UseColumn
                || !c.outputs.is_empty()
                || !c.unnest_output_checks.is_empty()
        };
        let is_late = !binder.records.is_empty() || binder.conflicts.iter().any(changes);
        let late = is_late.then(|| {
            Box::new(LateBinding {
                source,
                kind,
                references: binder.references,
                records: binder.records,
                argv: scopes.argv,
                prefers_columns: on_conflict == OnConflict::UseColumn,
                tsvector_vars: scopes.tsvector_vars(),
            })
        });
        Ok(Self {
            id,
            bound: Box::new(bound),
            conflicts: binder.conflicts,
            late,
        })
    }
}

impl Sql {
    /// Whether it is a query, or a command with `RETURNING`.
    pub(super) fn gives_rows(&self) -> bool {
        match &self.bound.plan {
            Plan::Statement(stmt) => returns_rows(stmt),
            Plan::DeferredError { .. } => false,
            _ => true,
        }
    }
}

impl LateBinding {
    /// `columns` are those of the variables in `records`. The references in `not_variables` are
    /// left as they are.
    pub fn bind(
        &self,
        columns: &HashMap<usize, Arc<[ColumnInfo]>>,
        not_variables: &BTreeSet<usize>,
    ) -> SqlResult<Bound> {
        let mode = Mode::Again {
            references: &self.references,
            columns,
            not_variables,
            tsvector_vars: &self.tsvector_vars,
        };
        Binder::new(mode, self.argv).bind(&self.source, self.kind, false)
    }
}

/// Source text of `tokens`, which are next to each other, for the SQL parser. That parser knows
/// neither `(rec).field` nor `$1.field`, so these are written as `rec.field` and `"$1".field`.
/// `is_variable` says if a name is that of a variable.
pub(super) fn sql_text(src: &str, tokens: &[Token], is_variable: impl Fn(&str) -> bool) -> String {
    let mut out = String::new();
    let mut copied = tokens.first().map_or(0, |t| t.span.start);
    let mut i = 0;
    while let Some(token) = tokens.get(i) {
        let next = |n: usize| tokens.get(i + n).map(|t| &t.tok);
        let name = |tok: Option<&Tok>| match tok {
            Some(Tok::Word(name)) if is_variable(name) => Some(name.clone()),
            Some(Tok::Quoted(name)) if is_variable(name) => {
                Some(format!("\"{}\"", name.replace('"', "\"\"")))
            }
            Some(Tok::Param(n)) if is_variable(&format!("${n}")) => Some(format!("\"${n}\"")),
            _ => None,
        };
        let in_parens = token.tok == Tok::Punct('(')
            && next(2) == Some(&Tok::Punct(')'))
            && next(3) == Some(&Tok::Punct('.'));
        // In `(rec).a.b`, the field `a` is a row as well.
        let field = match next(4) {
            Some(Tok::Word(_) | Tok::Quoted(_)) if next(5) == Some(&Tok::Punct('.')) => {
                Some(&src[tokens[i + 4].span.start..tokens[i + 4].span.end])
            }
            _ => None,
        };
        let (replacement, len) = match &token.tok {
            Tok::Punct('(') if in_parens => match (name(next(1)), field) {
                (Some(rec), Some(field)) => (Some(format!("({rec}.{field})")), 5),
                (rec, _) => (rec, 3),
            },
            Tok::Param(_) => (name(Some(&token.tok)), 1),
            _ => (None, 1),
        };
        let Some(text) = replacement else {
            i += 1;
            continue;
        };
        out.push_str(&src[copied..token.span.start]);
        // `NOT(rec).field`
        out.push(' ');
        out.push_str(&text);
        i += len;
        copied = tokens[i - 1].span.end;
    }
    let end = tokens.last().map_or(copied, |t| t.span.end);
    out.push_str(&src[copied..end]);
    out
}

#[derive(Clone, Copy)]
enum Mode<'a> {
    First(&'a Scopes),
    /// See [`LateBinding::bind`].
    Again {
        references: &'a [Option<Reference>],
        columns: &'a HashMap<usize, Arc<[ColumnInfo]>>,
        not_variables: &'a BTreeSet<usize>,
        tsvector_vars: &'a HashSet<Vec<String>>,
    },
}

impl Mode<'_> {
    fn is_tsvector(&self, parts: &[String]) -> bool {
        match self {
            Self::First(scopes) => scopes.is_tsvector(parts),
            Self::Again { tsvector_vars, .. } => tsvector_vars.contains(parts),
        }
    }
}

/// A table in `FROM`, or the one that a command changes.
#[derive(Clone)]
struct Source {
    alias: Option<String>,
    columns: Vec<Column>,
}

/// A column that a query can use, or all those of a table.
#[derive(Clone, PartialEq, Eq, Hash)]
enum Column {
    Named(String),
    /// Named column statically known to yield `tsvector` (e.g. `to_tsvector(...)`).
    TsVector(String),
    /// Named column projected from one of the candidate table columns `(schema, table, col)`.
    NamedFrom(String, Vec<TableColRef>),
    AllOf(Option<String>, String),
    /// Speculative `unnest(...)` item whose unaliased columns depend on runtime table column types.
    DynamicUnnest(UnnestCheck),
    /// Some more that are called like others in the list.
    Repeated,
}

impl Column {
    fn known_name(&self) -> Option<&str> {
        match self {
            Self::Named(n) | Self::TsVector(n) | Self::NamedFrom(n, _) => Some(n),
            Self::AllOf(..) | Self::DynamicUnnest(..) | Self::Repeated => None,
        }
    }

    fn with_name(self, new: String) -> Self {
        match self {
            Self::Named(_) => Self::Named(new),
            Self::TsVector(_) => Self::TsVector(new),
            Self::NamedFrom(_, cols) => Self::NamedFrom(new, cols),
            other => other,
        }
    }
}

struct Binder<'a> {
    mode: Mode<'a>,
    argv: Option<usize>,
    /// The number of names so far. Both modes walk the same way, so this identifies a name.
    seen: usize,
    references: Vec<Option<Reference>>,
    params: Vec<Reference>,
    conflicts: Vec<Conflict>,
    records: Vec<usize>,
    /// The tables of this query and those around it, innermost last.
    sources: Vec<Vec<Source>>,
    ctes: Vec<(String, Vec<Column>)>,
}

impl<'a> Binder<'a> {
    fn new(mode: Mode<'a>, argv: Option<usize>) -> Self {
        Self {
            mode,
            argv,
            seen: 0,
            references: Vec::new(),
            params: Vec::new(),
            conflicts: Vec::new(),
            records: Vec::new(),
            sources: Vec::new(),
            ctes: Vec::new(),
        }
    }

    fn bind(&mut self, source: &str, kind: SqlKind, defer_unsupported: bool) -> SqlResult<Bound> {
        let mut stmt = match parse_unsettled(source) {
            Ok(stmt) => stmt,
            Err(e) if defer_unsupported && e.sqlstate() == "0A000" => {
                let fields = e.fields().cloned().map(Box::new);
                return Ok(Bound {
                    plan: Plan::DeferredError {
                        code: e.sqlstate(),
                        message: e.to_string(),
                        fields,
                    },
                    params: Vec::new(),
                    simple: SimpleCell::default(),
                });
            }
            Err(e) => return Err(e),
        };
        self.statement(&mut stmt)?;
        settle_certain(&mut stmt);
        let params = std::mem::take(&mut self.params);
        if kind == SqlKind::Command {
            let plan = Plan::Statement(Box::new(stmt));
            return Ok(Bound {
                plan,
                params,
                simple: SimpleCell::default(),
            });
        }
        let plan = match only_expression(stmt) {
            Ok(Expr::Literal(v)) => Plan::Constant(v),
            Ok(Expr::Param(n)) if n <= params.len() => Plan::Variable(params[n - 1].clone()),
            Ok(Expr::Function { name, args, .. }) if name == ROW => Plan::Row(args),
            Ok(expr) => Plan::Expr(expr),
            Err(stmt) => Plan::Statement(stmt),
        };
        Ok(Bound {
            plan,
            params,
            simple: SimpleCell::default(),
        })
    }

    /// The parameter for a variable.
    fn param(&mut self, reference: Reference) -> Expr {
        let known = self.params.iter().position(|r| *r == reference);
        Expr::Param(
            1 + known.unwrap_or_else(|| {
                self.params.push(reference);
                self.params.len() - 1
            }),
        )
    }

    /// Which variable a name stands for, if any.
    fn lookup(&mut self, parts: &[String]) -> Option<Reference> {
        self.lookup_unless_output(parts, Vec::new(), Vec::new())
    }

    /// The same, but a column of the tables in `outputs` comes first.
    fn lookup_unless_output(
        &mut self,
        parts: &[String],
        outputs: Vec<(Option<String>, String)>,
        unnest_output_checks: Vec<UnnestCheck>,
    ) -> Option<Reference> {
        let at = self.seen;
        self.seen += 1;
        let scopes = match &self.mode {
            Mode::First(scopes) => *scopes,
            Mode::Again {
                references,
                not_variables,
                ..
            } => {
                let known = references.get(at).cloned().flatten();
                return known.filter(|_| !not_variables.contains(&at));
            }
        };
        let mut found = scopes.resolve(parts);
        if found.is_some() {
            let mut conflict = self.conflict(at, parts);
            if scopes.on_conflict == OnConflict::UseVariable {
                conflict.certain = false;
                conflict.tables.clear();
                conflict.unnest_checks.clear();
            }
            conflict.outputs = outputs;
            conflict.unnest_output_checks = unnest_output_checks;
            if conflict.certain && scopes.on_conflict == OnConflict::UseColumn {
                found = None;
            } else if conflict.certain
                || !conflict.tables.is_empty()
                || !conflict.unnest_checks.is_empty()
                || !conflict.outputs.is_empty()
                || !conflict.unnest_output_checks.is_empty()
            {
                self.conflicts.push(conflict);
            }
        }
        self.references.push(found.clone());
        found
    }

    /// Where else a name could come from.
    fn conflict(&self, reference: usize, parts: &[String]) -> Conflict {
        let column = parts.last().cloned().unwrap_or_default();
        let mut certain = false;
        let mut tables = Vec::new();
        let mut unnest_checks = Vec::new();
        for source in self.sources.iter().flatten() {
            match parts {
                // The name of a table stands for its whole row.
                [name] if source.alias.as_ref() == Some(name) => certain = true,
                [_] => {}
                [table, _] if source.alias.as_ref() == Some(table) => {}
                _ => continue,
            }
            for c in &source.columns {
                match c {
                    Column::Named(name) | Column::TsVector(name) | Column::NamedFrom(name, _) => {
                        certain |= *name == column
                    }
                    Column::AllOf(schema, table) => tables.push((schema.clone(), table.clone())),
                    Column::DynamicUnnest(check) if check.may_produce(&column) => {
                        unnest_checks.push(check.clone());
                    }
                    Column::DynamicUnnest(..) | Column::Repeated => {}
                }
            }
        }
        Conflict {
            reference,
            name: parts.join("."),
            column,
            certain,
            tables,
            unnest_checks,
            outputs: Vec::new(),
            unnest_output_checks: Vec::new(),
        }
    }

    /// The variable in `rec.*`.
    fn lookup_star(&mut self, name: &[String]) -> Option<usize> {
        let is_table = |s: &Source| name.len() == 1 && s.alias.as_ref() == name.first();
        let is_table = self.sources.iter().flatten().any(is_table);
        let at = self.seen;
        self.seen += 1;
        let found = match &self.mode {
            Mode::First(scopes) => {
                let found = scopes.resolve(name).filter(|_| !is_table);
                self.references.push(found.clone());
                found
            }
            Mode::Again { references, .. } => references.get(at).cloned().flatten(),
        };
        match found {
            Some(Reference::Whole(variable)) => Some(variable),
            _ => None,
        }
    }

    /// Parameters for all columns of the record in `rec.*`, with their names.
    fn expand(&mut self, variable: usize) -> Vec<(Expr, Option<String>)> {
        let columns = match &self.mode {
            Mode::First(_) => None,
            Mode::Again { columns, .. } => columns.get(&variable).cloned(),
        };
        let Some(columns) = columns else {
            if !self.records.contains(&variable) {
                self.records.push(variable);
            }
            return vec![(self.param(Reference::Whole(variable)), None)];
        };
        let mut items = Vec::new();
        for c in columns.iter() {
            let field = Reference::Field(variable, c.name.clone());
            items.push((self.param(field), Some(c.name.clone())));
        }
        items
    }

    fn statement(&mut self, stmt: &mut Statement) -> SqlResult<()> {
        match stmt {
            Statement::Query(q) => self.query(q),
            Statement::Insert(s) => self.insert(s),
            Statement::Update(s) => self.update(s),
            Statement::Delete(s) => self.delete(s),
            Statement::Merge(s) => self.merge(s),
            Statement::Explain { inner, .. } => self.statement(inner),
            Statement::Call(call) => call.args.iter_mut().try_for_each(|arg| self.expr(arg)),
            // Like in PostgreSQL, other commands don't see variables.
            _ => Ok(()),
        }
    }

    // ---- Expressions

    fn expr(&mut self, e: &mut Expr) -> SqlResult<()> {
        match e {
            Expr::Literal(_) | Expr::Wildcard | Expr::Default => {}
            // Those of the function have become names.
            Expr::Param(n) => return Err(no_parameter(n)),
            Expr::Identifier(_) | Expr::CompoundIdent(_) => {
                if let Some(reference) = self.name(e) {
                    *e = self.param(reference);
                }
            }
            Expr::IsNull {
                expr: inner,
                negated,
            } => match self.name(inner) {
                Some(Reference::Whole(variable)) => {
                    *e = self.param(Reference::IsNull(variable, *negated));
                }
                Some(reference) => **inner = self.param(reference),
                None if is_name(inner) => {}
                None => self.expr(inner)?,
            },
            Expr::Binary { left, right, .. }
            | Expr::AnyAll {
                expr: left, right, ..
            } => {
                self.expr(left)?;
                self.expr(right)?;
            }
            Expr::Unary { expr, .. } | Expr::Cast { expr, .. } | Expr::Field { expr, .. } => {
                self.expr(expr)?;
            }
            Expr::Between {
                expr, low, high, ..
            } => {
                self.expr(expr)?;
                self.expr(low)?;
                self.expr(high)?;
            }
            Expr::InList { expr, list, .. } => {
                self.expr(expr)?;
                self.exprs(list)?;
            }
            Expr::InSubquery { expr, subquery, .. } => {
                self.expr(expr)?;
                self.query(subquery)?;
            }
            Expr::Subscript { expr, index } => {
                self.expr(index)?;
                match self.name(expr) {
                    Some(reference) => {
                        // Unlike other arrays, `TG_ARGV` starts at 0.
                        if self.argv.map(Reference::Whole).as_ref() == Some(&reference) {
                            let zero_based = std::mem::replace(&mut **index, Expr::Default);
                            **index = Expr::Binary {
                                left: Box::new(zero_based),
                                op: BinaryOp::Add,
                                right: Box::new(Expr::Literal(Value::Int64(1))),
                            };
                        }
                        **expr = self.param(reference);
                    }
                    None if is_name(expr) => {}
                    None => self.expr(expr)?,
                }
            }
            Expr::Exists { subquery, .. } | Expr::Subquery(subquery) => self.query(subquery)?,
            Expr::Case {
                operand,
                when_then,
                else_expr,
            } => {
                self.opt_expr(operand.as_deref_mut())?;
                for (when, then) in when_then {
                    self.expr(when)?;
                    self.expr(then)?;
                }
                self.opt_expr(else_expr.as_deref_mut())?;
            }
            Expr::Function {
                name,
                args,
                over,
                filter,
                order_by,
                ..
            } => {
                // For all others, `f(rec.*)` is the same as `f(rec)`.
                if name == ROW {
                    self.expr_list(args)?;
                } else {
                    self.exprs(args)?;
                }
                if name == SLICE
                    && let (Some(argv), Some(Expr::Param(n))) = (self.argv, args.first())
                    && self.params.get(n - 1) == Some(&Reference::Whole(argv))
                {
                    return Err(SqlError::feature_not_supported("slices of TG_ARGV"));
                }
                if let Some(window) = over {
                    self.window(window)?;
                }
                self.opt_expr(filter.as_deref_mut())?;
                self.order_by(order_by)?;
            }
            Expr::ArrayLiteral(items) | Expr::Grouping(items) => self.exprs(items)?,
        }
        Ok(())
    }

    /// The variable, if `e` is only a name. `rec.*` as a single value is the whole record.
    fn name(&mut self, e: &Expr) -> Option<Reference> {
        match e {
            Expr::Identifier(name) => self.lookup(std::slice::from_ref(name)),
            Expr::CompoundIdent(parts) => match parts.split_last() {
                Some((last, name)) if last == "*" => self.lookup_star(name).map(Reference::Whole),
                _ => self.lookup(parts),
            },
            _ => None,
        }
    }

    fn opt_expr(&mut self, e: Option<&mut Expr>) -> SqlResult<()> {
        e.map_or(Ok(()), |e| self.expr(e))
    }

    fn exprs(&mut self, list: &mut [Expr]) -> SqlResult<()> {
        list.iter_mut().try_for_each(|e| self.expr(e))
    }

    /// Expressions where `rec.*` stands for all columns of the record.
    fn expr_list(&mut self, list: &mut Vec<Expr>) -> SqlResult<()> {
        let mut out = Vec::with_capacity(list.len());
        for mut e in list.drain(..) {
            if let Expr::CompoundIdent(parts) = &e
                && let Some((last, name)) = parts.split_last()
                && last == "*"
            {
                match self.lookup_star(name) {
                    Some(variable) => out.extend(self.expand(variable).into_iter().map(|(e, _)| e)),
                    None => out.push(e),
                }
                continue;
            }
            self.expr(&mut e)?;
            out.push(e);
        }
        *list = out;
        Ok(())
    }

    fn order_by(&mut self, items: &mut [OrderByExpr]) -> SqlResult<()> {
        items.iter_mut().try_for_each(|o| self.expr(&mut o.expr))
    }

    fn window(&mut self, w: &mut WindowSpec) -> SqlResult<()> {
        self.exprs(&mut w.partition_by)?;
        self.order_by(&mut w.order_by)?;
        let Some(frame) = &mut w.frame else {
            return Ok(());
        };
        for bound in [&mut frame.start, &mut frame.end] {
            if let FrameBound::Preceding(e) | FrameBound::Following(e) = bound {
                self.expr(e)?;
            }
        }
        Ok(())
    }

    fn select_items(&mut self, items: &mut Vec<SelectItem>) -> SqlResult<()> {
        let mut out = Vec::with_capacity(items.len());
        for mut item in items.drain(..) {
            match &mut item {
                SelectItem::Wildcard => {}
                SelectItem::QualifiedWildcard(name) => {
                    let name: Vec<String> = star_parts(name).into_iter().map(Into::into).collect();
                    if let Some(variable) = self.lookup_star(&name) {
                        let columns = self.expand(variable).into_iter();
                        out.extend(columns.map(|(expr, alias)| SelectItem::Expr { expr, alias }));
                        continue;
                    }
                }
                SelectItem::Expr { expr, alias } => {
                    // The column is still called like the variable.
                    let name = match expr {
                        Expr::Identifier(name) => Some(name.clone()),
                        Expr::CompoundIdent(parts) => parts.last().cloned(),
                        _ => None,
                    };
                    self.expr(expr)?;
                    if alias.is_none() && matches!(expr, Expr::Param(_)) {
                        *alias = name.filter(|n| !n.starts_with('$') && n != "*");
                    }
                }
            }
            out.push(item);
        }
        *items = out;
        Ok(())
    }

    // ---- Queries

    fn query(&mut self, q: &mut Query) -> SqlResult<()> {
        let outer_ctes = self.ctes.len();
        self.with(&mut q.with, q.recursive)?;
        let outputs = self.outputs(&q.body);
        if let SetExpr::Select(select) = &mut q.body {
            self.push_sources(&mut select.from, &mut select.joins)?;
            self.select(select, &outputs)?;
        } else {
            self.sources.push(Vec::new());
            self.set_expr(&mut q.body)?;
        }
        for o in &mut q.order_by {
            self.output_or_expr(&mut o.expr, &outputs)?;
        }
        self.sources.pop();
        self.opt_expr(q.limit.as_mut())?;
        self.opt_expr(q.offset.as_mut())?;
        self.ctes.truncate(outer_ctes);
        Ok(())
    }

    fn with(&mut self, ctes: &mut [Cte], recursive: bool) -> SqlResult<()> {
        for cte in ctes {
            let columns = match &cte.body {
                CteBody::Query(q) => self.query_outputs(q),
                CteBody::Insert(s) => {
                    let target = self.target(&s.schema, &s.table, &s.alias);
                    self.item_outputs(&s.returning, &[target])
                }
                CteBody::Update(s) => {
                    let mut sources = vec![self.target(&s.schema, &s.table, &s.alias)];
                    self.collect(&s.from, &s.from_joins, &mut sources);
                    self.item_outputs(&s.returning, &sources)
                }
                CteBody::Delete(s) => {
                    let mut sources = vec![self.target(&s.schema, &s.table, &s.alias)];
                    self.collect(&s.using, &s.using_joins, &mut sources);
                    self.item_outputs(&s.returning, &sources)
                }
            };
            let columns = renamed(columns, &cte.columns);
            if recursive {
                self.ctes.push((cte.name.clone(), columns.clone()));
            }
            match &mut cte.body {
                CteBody::Query(q) => self.query(q)?,
                CteBody::Insert(s) => self.insert(s)?,
                CteBody::Update(s) => self.update(s)?,
                CteBody::Delete(s) => self.delete(s)?,
            }
            if !recursive {
                self.ctes.push((cte.name.clone(), columns));
            }
        }
        Ok(())
    }

    fn set_expr(&mut self, body: &mut SetExpr) -> SqlResult<()> {
        match body {
            SetExpr::Select(select) => {
                let outputs = self.select_outputs(select);
                self.push_sources(&mut select.from, &mut select.joins)?;
                self.select(select, &outputs)?;
                self.sources.pop();
            }
            SetExpr::Query(q) => self.query(q)?,
            SetExpr::Union { left, right, .. }
            | SetExpr::Intersect { left, right, .. }
            | SetExpr::Except { left, right, .. } => {
                self.set_expr(left)?;
                self.set_expr(right)?;
            }
            SetExpr::Values(rows) => {
                for row in rows {
                    self.expr_list(row)?;
                }
            }
        }
        Ok(())
    }

    /// The clauses of a query whose tables are in `sources` already.
    fn select(&mut self, select: &mut SelectStmt, outputs: &[Column]) -> SqlResult<()> {
        self.select_items(&mut select.projection)?;
        self.opt_expr(select.where_clause.as_mut())?;
        // Here, columns of the tables come before those of the result.
        select.try_for_each_group_expr_mut(&mut |e| {
            if !is_output(e, outputs) {
                self.expr(e)?;
            }
            Ok::<(), SqlError>(())
        })?;
        for e in &mut select.distinct_on {
            self.output_or_expr(e, outputs)?;
        }
        self.opt_expr(select.having.as_mut())
    }

    /// An item of `ORDER BY` or `DISTINCT ON`, where a name is first of all that of a result column.
    fn output_or_expr(&mut self, e: &mut Expr, outputs: &[Column]) -> SqlResult<()> {
        if is_output(e, outputs) {
            return Ok(());
        }
        let Expr::Identifier(name) = e else {
            return self.expr(e);
        };
        let all_of = |c: &Column| match c {
            Column::AllOf(schema, table) => Some((schema.clone(), table.clone())),
            _ => None,
        };
        let tsv_out: Vec<_> = outputs
            .iter()
            .filter_map(|c| match c {
                Column::DynamicUnnest(check) if check.may_produce(name) => Some(check.clone()),
                _ => None,
            })
            .collect();
        let outputs = outputs.iter().filter_map(all_of).collect();
        if let Some(reference) =
            self.lookup_unless_output(std::slice::from_ref(name), outputs, tsv_out)
        {
            *e = self.param(reference);
        }
        Ok(())
    }

    /// Start a level with the tables of `FROM`, after binding what is in there.
    fn push_sources(&mut self, from: &mut [TableFactor], joins: &mut [Join]) -> SqlResult<()> {
        self.sources.push(Vec::new());
        self.factors(from, joins)
    }

    /// Add tables to the current level. What is in there only sees those before it.
    fn factors(&mut self, from: &mut [TableFactor], joins: &mut [Join]) -> SqlResult<()> {
        for factor in from {
            self.factor(factor)?;
        }
        for join in joins {
            self.factor(&mut join.right)?;
            self.opt_expr(join.on.as_mut())?;
        }
        Ok(())
    }

    fn factor(&mut self, factor: &mut TableFactor) -> SqlResult<()> {
        // Before binding, which replaces names.
        let mut sources = Vec::new();
        self.collect(std::slice::from_ref(factor), &[], &mut sources);
        self.factor_args(factor)?;
        if let Some(level) = self.sources.last_mut() {
            level.append(&mut sources);
        }
        Ok(())
    }

    fn factor_args(&mut self, factor: &mut TableFactor) -> SqlResult<()> {
        match factor {
            TableFactor::Table { .. } => Ok(()),
            TableFactor::Subquery { query, lateral, .. } => {
                // Without `LATERAL`, it does not see the tables next to it.
                let level = self.sources.len() - 1;
                let siblings = (!*lateral).then(|| std::mem::take(&mut self.sources[level]));
                let result = self.query(query);
                if let Some(siblings) = siblings {
                    self.sources[level] = siblings;
                }
                result
            }
            TableFactor::GenerateSeries {
                start, stop, step, ..
            } => {
                self.expr(start)?;
                self.expr(stop)?;
                self.opt_expr(step.as_mut())
            }
            TableFactor::Unnest { exprs, .. } => self.exprs(exprs),
        }
    }

    // ---- Commands

    fn insert(&mut self, s: &mut InsertStmt) -> SqlResult<()> {
        let outer_ctes = self.ctes.len();
        self.with(&mut s.with, s.recursive)?;
        // The table can't be used in the values, so its columns are no conflict there.
        match &mut s.source {
            InsertSource::Values(rows) => {
                for row in rows {
                    self.expr_list(row)?;
                }
            }
            InsertSource::Query(q) => self.query(q)?,
            InsertSource::DefaultValues => {}
        }
        let target = self.target(&s.schema, &s.table, &s.alias);
        if let Some(conflict) = &mut s.on_conflict {
            let excluded = Source {
                alias: Some("excluded".into()),
                columns: target.columns.clone(),
            };
            self.sources.push(vec![target.clone(), excluded]);
            self.opt_expr(conflict.target_where.as_mut())?;
            if let OnConflictAction::DoUpdate {
                assignments,
                where_clause,
            } = &mut conflict.action
            {
                self.assignments(assignments)?;
                self.opt_expr(where_clause.as_mut())?;
            }
            self.sources.pop();
        }
        self.sources.push(vec![target]);
        self.select_items(&mut s.returning)?;
        self.sources.pop();
        self.ctes.truncate(outer_ctes);
        Ok(())
    }

    fn update(&mut self, s: &mut UpdateStmt) -> SqlResult<()> {
        let outer_ctes = self.ctes.len();
        self.with(&mut s.with, s.recursive)?;
        let target = self.target(&s.schema, &s.table, &s.alias);
        self.sources.push(vec![target]);
        self.factors(&mut s.from, &mut s.from_joins)?;
        self.assignments(&mut s.assignments)?;
        self.opt_expr(s.where_clause.as_mut())?;
        self.select_items(&mut s.returning)?;
        self.sources.pop();
        self.ctes.truncate(outer_ctes);
        Ok(())
    }

    fn delete(&mut self, s: &mut DeleteStmt) -> SqlResult<()> {
        let outer_ctes = self.ctes.len();
        self.with(&mut s.with, s.recursive)?;
        let target = self.target(&s.schema, &s.table, &s.alias);
        self.sources.push(vec![target]);
        self.factors(&mut s.using, &mut s.using_joins)?;
        self.opt_expr(s.where_clause.as_mut())?;
        self.select_items(&mut s.returning)?;
        self.sources.pop();
        self.ctes.truncate(outer_ctes);
        Ok(())
    }

    fn merge(&mut self, s: &mut MergeStmt) -> SqlResult<()> {
        let outer_ctes = self.ctes.len();
        self.with(&mut s.with, s.recursive)?;
        // Bind the source without the target in scope (e.g. `USING generate_series(1, n)`).
        self.sources.push(Vec::new());
        self.factor(&mut s.source)?;
        let source_entries = self.sources.pop().unwrap_or_default();
        let target = self.target(&s.schema, &s.table, &s.alias);
        let mut both = Vec::with_capacity(1 + source_entries.len());
        both.push(target.clone());
        both.extend(source_entries.iter().cloned());

        self.sources.push(both.clone());
        self.expr(&mut s.on)?;
        self.sources.pop();

        for clause in &mut s.clauses {
            let scope = match clause.match_kind {
                MergeMatchKind::Matched => both.clone(),
                MergeMatchKind::NotMatchedByTarget => source_entries.clone(),
                MergeMatchKind::NotMatchedBySource => vec![target.clone()],
            };
            self.sources.push(scope);
            self.opt_expr(clause.condition.as_mut())?;
            match &mut clause.action {
                MergeAction::Update { assignments } => self.assignments(assignments)?,
                MergeAction::Insert {
                    values: Some(vals), ..
                } => self.expr_list(vals)?,
                MergeAction::Insert { values: None, .. }
                | MergeAction::Delete
                | MergeAction::DoNothing => {}
            }
            self.sources.pop();
        }

        self.sources.push(both);
        self.select_items(&mut s.returning)?;
        self.sources.pop();
        self.ctes.truncate(outer_ctes);
        Ok(())
    }

    fn assignments(&mut self, assignments: &mut [(String, Expr)]) -> SqlResult<()> {
        assignments.iter_mut().try_for_each(|(_, e)| self.expr(e))
    }

    // ---- Which columns there are

    /// The table that a command changes.
    fn target(&self, schema: &Option<String>, table: &str, alias: &Option<String>) -> Source {
        Source {
            alias: Some(alias.clone().unwrap_or_else(|| table.to_string())),
            columns: vec![Column::AllOf(schema.clone(), table.to_string())],
        }
    }

    fn collect(&self, from: &[TableFactor], joins: &[Join], out: &mut Vec<Source>) {
        for factor in from.iter().chain(joins.iter().map(|j| &j.right)) {
            if let Some((from, joins)) = factor.as_joins() {
                self.collect(from, joins, out);
                continue;
            }
            out.push(self.source(factor, out));
        }
    }

    /// Classify whether an expression is statically known to be `tsvector`, or collects candidate
    /// table columns `(schema, table, column)` whose runtime type could be `tsvector`.
    fn classify_tsvector_expr(
        &self,
        expr: &Expr,
        preceding: &[Source],
    ) -> (bool, Vec<TableColRef>) {
        if crate::executor::expr_is_tsvector(expr) {
            return (true, Vec::new());
        }
        match expr {
            Expr::Identifier(name) => {
                let (definite, is_tsv, candidates) =
                    self.source_col_tsvector(None, name, preceding);
                if is_tsv {
                    return (true, Vec::new());
                }
                if definite {
                    return (false, candidates);
                }
                if self.mode.is_tsvector(std::slice::from_ref(name)) {
                    return (true, Vec::new());
                }
                (false, candidates)
            }
            Expr::CompoundIdent(parts) => {
                let (definite, is_tsv, candidates) = match parts.as_slice() {
                    [qual, col] => self.source_col_tsvector(Some(qual), col, preceding),
                    _ => (false, false, Vec::new()),
                };
                if is_tsv {
                    return (true, Vec::new());
                }
                if definite {
                    return (false, candidates);
                }
                if self.mode.is_tsvector(parts) {
                    return (true, Vec::new());
                }
                (false, candidates)
            }
            Expr::Function { name, args, .. }
                if base_name(name).eq_ignore_ascii_case("coalesce")
                    || base_name(name).eq_ignore_ascii_case("nullif") =>
            {
                let mut candidates = Vec::new();
                for arg in args {
                    let (known, cands) = self.classify_tsvector_expr(arg, preceding);
                    if known {
                        return (true, Vec::new());
                    }
                    candidates.extend(cands);
                }
                (false, candidates)
            }
            Expr::Binary {
                op: BinaryOp::Concat,
                left,
                right,
            } => {
                let (lk, mut lc) = self.classify_tsvector_expr(left, preceding);
                if lk {
                    return (true, Vec::new());
                }
                let (rk, rc) = self.classify_tsvector_expr(right, preceding);
                if rk {
                    return (true, Vec::new());
                }
                lc.extend(rc);
                (false, lc)
            }
            Expr::Case {
                when_then,
                else_expr,
                ..
            } => {
                let mut candidates = Vec::new();
                for (_, then_e) in when_then {
                    let (known, cands) = self.classify_tsvector_expr(then_e, preceding);
                    if known {
                        return (true, Vec::new());
                    }
                    candidates.extend(cands);
                }
                if let Some(el) = else_expr {
                    let (known, cands) = self.classify_tsvector_expr(el, preceding);
                    if known {
                        return (true, Vec::new());
                    }
                    candidates.extend(cands);
                }
                (false, candidates)
            }
            _ => (false, Vec::new()),
        }
    }

    /// Inspect preceding `FROM` sources for `qual.col` (or unqualified `col`).
    /// Returns `(definite_named_match, definitely_tsvector, speculative_table_col_candidates)`.
    /// Speculative `Column::AllOf` candidates do NOT set `definite_named_match` so a preceding
    /// table cannot shadow a declared `tsvector` PL/pgSQL variable in `unnest(v)`.
    fn source_col_tsvector(
        &self,
        qual: Option<&str>,
        col: &str,
        preceding: &[Source],
    ) -> (bool, bool, Vec<TableColRef>) {
        let mut definite = false;
        let mut candidates = Vec::new();
        for source in preceding.iter().chain(self.sources.iter().flatten()) {
            if let Some(q) = qual
                && source.alias.as_deref() != Some(q)
            {
                continue;
            }
            for c in &source.columns {
                match c {
                    Column::TsVector(n) if n == col => return (true, true, Vec::new()),
                    Column::NamedFrom(n, cols) if n == col => {
                        definite = true;
                        candidates.extend(cols.iter().cloned());
                    }
                    Column::Named(n) if n == col => {
                        definite = true;
                    }
                    Column::AllOf(schema, table) => {
                        candidates.push((schema.clone(), table.clone(), col.to_string()));
                    }
                    _ => {}
                }
            }
        }
        (definite, false, candidates)
    }

    fn source(&self, factor: &TableFactor, preceding: &[Source]) -> Source {
        match factor {
            TableFactor::Table {
                schema,
                name,
                alias,
                ..
            } => {
                let cte = self.ctes.iter().rev().find(|(cte, _)| cte == name);
                let columns = match cte {
                    Some((_, columns)) if schema.is_none() => columns.clone(),
                    _ => vec![Column::AllOf(schema.clone(), name.clone())],
                };
                Source {
                    alias: Some(alias.as_ref().unwrap_or(name).clone()),
                    columns,
                }
            }
            TableFactor::Subquery {
                query,
                alias,
                col_aliases,
                ..
            } => Source {
                alias: alias.clone(),
                columns: renamed(self.query_outputs(query), col_aliases),
            },
            TableFactor::GenerateSeries { alias, column, .. } => {
                let alias = alias.clone().unwrap_or_else(|| "generate_series".into());
                let column = column.clone().unwrap_or_else(|| alias.clone());
                Source {
                    alias: Some(alias),
                    columns: vec![Column::Named(column)],
                }
            }
            TableFactor::Unnest {
                exprs,
                is_call: true,
                alias,
                col_aliases,
                col_defs,
                with_ordinality,
                ..
            } => {
                if !col_defs.is_empty() {
                    let mut columns: Vec<Column> = col_defs
                        .iter()
                        .enumerate()
                        .map(|(i, f)| {
                            Column::Named(
                                col_aliases
                                    .get(i)
                                    .cloned()
                                    .unwrap_or_else(|| f.name.clone()),
                            )
                        })
                        .collect();
                    if *with_ordinality {
                        let ord = col_aliases
                            .get(col_defs.len())
                            .cloned()
                            .unwrap_or_else(|| "ordinality".into());
                        columns.push(Column::Named(ord));
                    }
                    Source {
                        alias: alias.clone(),
                        columns,
                    }
                } else {
                    // The host knows its columns by this name.
                    let columns = match exprs.first() {
                        Some(Expr::Function { name, .. }) => {
                            vec![Column::AllOf(None, format!("{name}()"))]
                        }
                        _ => Vec::new(),
                    };
                    let columns = (alias.iter().cloned().map(Column::Named)).chain(columns);
                    Source {
                        alias: alias.clone(),
                        columns: renamed(columns.collect(), col_aliases),
                    }
                }
            }
            TableFactor::Unnest {
                exprs,
                without_unnest,
                alias,
                col_aliases,
                col_defs,
                with_ordinality,
                ..
            } => {
                if *without_unnest
                    && let [Expr::Function { name, args, .. }] = exprs.as_slice()
                    && crate::executor::is_builtin_srf(name)
                {
                    if !col_defs.is_empty() {
                        let qual = alias.clone().or_else(|| Some(name.to_ascii_lowercase()));
                        let mut columns: Vec<Column> = col_defs
                            .iter()
                            .enumerate()
                            .map(|(i, f)| {
                                Column::Named(
                                    col_aliases
                                        .get(i)
                                        .cloned()
                                        .unwrap_or_else(|| f.name.clone()),
                                )
                            })
                            .collect();
                        if *with_ordinality {
                            let ord = col_aliases
                                .get(col_defs.len())
                                .cloned()
                                .unwrap_or_else(|| "ordinality".into());
                            columns.push(Column::Named(ord));
                        }
                        Source {
                            alias: qual,
                            columns,
                        }
                    } else if crate::executor::is_populate_record_srf(name) {
                        let qual = alias.clone().or_else(|| Some(name.to_ascii_lowercase()));
                        let mut columns = Vec::new();
                        if let Some(Expr::Cast {
                            type_name: Some(tn),
                            ..
                        }) = args.first()
                        {
                            let (schema, rel) = match tn.split_once('.') {
                                Some((s, r)) => (Some(s.to_string()), r.to_string()),
                                None => (None, tn.clone()),
                            };
                            columns.push(Column::AllOf(schema, rel));
                        }
                        if *with_ordinality {
                            columns.push(Column::Named("ordinality".into()));
                        }
                        Source {
                            alias: qual,
                            columns: renamed(columns, col_aliases),
                        }
                    } else {
                        let (names, _) = crate::executor::builtin_srf_columns(
                            name,
                            alias,
                            col_aliases,
                            *with_ordinality,
                        );
                        let qual = names.first().and_then(|(q, _)| q.clone());
                        let columns = names.into_iter().map(|(_, n)| Column::Named(n)).collect();
                        Source {
                            alias: qual,
                            columns,
                        }
                    }
                } else {
                    let alias = alias.clone().unwrap_or_else(|| "unnest".into());
                    let default_col =
                        crate::executor::builtin_unnest_out_name(exprs, *without_unnest)
                            .map(str::to_string)
                            .unwrap_or_else(|| {
                                if exprs.len() == 1 {
                                    alias.clone()
                                } else {
                                    "unnest".into()
                                }
                            });
                    if *without_unnest {
                        let mut columns = vec![Column::Named(default_col)];
                        if *with_ordinality {
                            columns.push(Column::Named("ordinality".into()));
                        }
                        return Source {
                            alias: Some(alias),
                            columns: renamed(columns, col_aliases),
                        };
                    }
                    let mut arg_specs: Vec<Result<bool, Vec<TableColRef>>> =
                        Vec::with_capacity(exprs.len());
                    let mut has_dynamic = false;
                    for e in exprs {
                        let (is_tsv, cands) = self.classify_tsvector_expr(e, preceding);
                        if is_tsv {
                            arg_specs.push(Ok(true));
                        } else if !cands.is_empty() {
                            has_dynamic = true;
                            arg_specs.push(Err(cands));
                        } else {
                            arg_specs.push(Ok(false));
                        }
                    }
                    let columns = if !has_dynamic {
                        let mut cols = Vec::new();
                        for spec in &arg_specs {
                            if matches!(spec, Ok(true)) {
                                cols.push(Column::Named("lexeme".into()));
                                cols.push(Column::Named("positions".into()));
                                cols.push(Column::Named("weights".into()));
                            } else {
                                cols.push(Column::Named(default_col.clone()));
                            }
                        }
                        if *with_ordinality {
                            cols.push(Column::Named("ordinality".into()));
                        }
                        renamed(cols, col_aliases)
                    } else {
                        let mut cols: Vec<Column> = col_aliases
                            .iter()
                            .map(|n| Column::Named(n.clone()))
                            .collect();
                        cols.push(Column::DynamicUnnest(UnnestCheck {
                            args: arg_specs,
                            default_col,
                            with_ordinality: *with_ordinality,
                            col_aliases_len: col_aliases.len(),
                        }));
                        cols
                    };
                    Source {
                        alias: Some(alias),
                        columns,
                    }
                }
            }
        }
    }

    fn query_outputs(&self, q: &Query) -> Vec<Column> {
        // Its own CTEs are not known here, so what they return is looked up right now.
        let mut inner = Binder::new(self.mode, None);
        inner.ctes = self.ctes.clone();
        for cte in &q.with {
            let columns = match &cte.body {
                CteBody::Query(q) => inner.query_outputs(q),
                _ => Vec::new(),
            };
            let columns = renamed(columns, &cte.columns);
            inner.ctes.push((cte.name.clone(), columns));
        }
        inner.outputs(&q.body)
    }

    fn outputs(&self, body: &SetExpr) -> Vec<Column> {
        match body {
            SetExpr::Select(select) => self.select_outputs(select),
            SetExpr::Query(q) => self.query_outputs(q),
            SetExpr::Union { left, .. }
            | SetExpr::Intersect { left, .. }
            | SetExpr::Except { left, .. } => self.outputs(left),
            SetExpr::Values(rows) => (1..=rows.first().map_or(0, Vec::len))
                .map(|i| Column::Named(format!("column{i}")))
                .collect(),
        }
    }

    fn select_outputs(&self, select: &SelectStmt) -> Vec<Column> {
        let mut sources = Vec::new();
        self.collect(&select.from, &select.joins, &mut sources);
        self.item_outputs(&select.projection, &sources)
    }

    fn item_outputs(&self, items: &[SelectItem], sources: &[Source]) -> Vec<Column> {
        let mut out = Vec::new();
        for item in items {
            match item {
                SelectItem::Wildcard => {
                    out.extend(sources.iter().flat_map(|s| s.columns.iter().cloned()));
                }
                SelectItem::QualifiedWildcard(name) => {
                    let name = star_parts(name).pop();
                    let named = sources.iter().filter(|s| s.alias.as_deref() == name);
                    out.extend(named.flat_map(|s| s.columns.iter().cloned()));
                }
                SelectItem::Expr { expr, alias } => {
                    if let Some(n) = alias.as_deref().or_else(|| column_name(expr)) {
                        let (is_tsv, cands) = self.classify_tsvector_expr(expr, sources);
                        let col = if is_tsv {
                            Column::TsVector(n.to_string())
                        } else if !cands.is_empty() {
                            Column::NamedFrom(n.to_string(), cands)
                        } else {
                            Column::Named(n.to_string())
                        };
                        out.push(col);
                    }
                }
            }
        }
        // Otherwise, a chain of `SELECT * FROM a x, a y` doubles the list every time.
        let len = out.len();
        let mut seen = HashSet::new();
        out.retain(|c| seen.insert(c.clone()));
        if out.len() < len && !out.contains(&Column::Repeated) {
            out.push(Column::Repeated);
        }
        out
    }
}

fn is_name(e: &Expr) -> bool {
    matches!(e, Expr::Identifier(_) | Expr::CompoundIdent(_))
}

/// What a column is called if there is no `AS`.
fn column_name(e: &Expr) -> Option<&str> {
    match e {
        Expr::Identifier(name) => Some(name),
        Expr::CompoundIdent(parts) => parts.last().map(String::as_str),
        Expr::Function { name, .. } => Some(base_name(name)),
        Expr::Cast { expr, .. } => column_name(expr),
        _ => None,
    }
}

/// Whether a name in `ORDER BY` or `GROUP BY` is that of a result column.
fn is_output(e: &Expr, outputs: &[Column]) -> bool {
    let Expr::Identifier(name) = e else {
        return false;
    };
    (outputs.iter()).any(|c| c.known_name() == Some(name.as_str()))
}

/// `names` replace those of the first columns.
fn renamed(columns: Vec<Column>, names: &[String]) -> Vec<Column> {
    if names.is_empty() {
        return columns;
    }
    let only_named = columns.iter().all(|c| c.known_name().is_some());
    if only_named {
        let mut out = Vec::with_capacity(columns.len().max(names.len()));
        let mut cols = columns.into_iter();
        for name in names {
            match cols.next() {
                Some(c) => out.push(c.with_name(name.clone())),
                None => out.push(Column::Named(name.clone())),
            }
        }
        out.extend(cols);
        return out;
    }
    // Which columns of a table are left is not known.
    let names = names.iter().map(|n| Column::Named(n.clone()));
    names.chain(columns).collect()
}

/// The expression, if the statement is only `SELECT expression`.
fn only_expression(stmt: Statement) -> Result<Expr, Box<Statement>> {
    let is_plain = |q: &Query| {
        q.with.is_empty()
            && q.order_by.is_empty()
            && q.limit.is_none()
            && q.offset.is_none()
            && q.locking.is_none()
            && matches!(&q.body, SetExpr::Select(s)
                if !s.distinct
                    && s.distinct_on.is_empty()
                    && s.from.is_empty()
                    && s.joins.is_empty()
                    && s.where_clause.is_none()
                    && s.group_by.is_empty()
                    && s.having.is_none()
                    && matches!(s.projection[..], [SelectItem::Expr { .. }]))
    };
    let Statement::Query(q) = stmt else {
        return Err(Box::new(stmt));
    };
    if !is_plain(&q) {
        return Err(Box::new(Statement::Query(q)));
    }
    let SetExpr::Select(mut s) = q.body else {
        return Err(Box::new(Statement::Query(q)));
    };
    match s.projection.pop() {
        Some(SelectItem::Expr { expr, .. }) => Ok(expr),
        other => {
            if let Some(item) = other {
                s.projection.push(item);
            }
            Err(Box::new(Statement::Query(Query {
                body: SetExpr::Select(s),
                ..q
            })))
        }
    }
}
