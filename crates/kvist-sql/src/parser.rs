use crate::ast::*;
use crate::builtins::is_builtin;
use crate::catalog::is_trigram_class;
use crate::composite::RowField;
use crate::ctid::statement_uses_ctid;
use crate::error::{SqlError, SqlResult};
use crate::executor::{
    contains_aggregate, contains_grouping, contains_window, for_each_child, for_each_child_mut,
    for_each_name, is_agg_name, is_aggregate_call, is_builtin_srf, is_ordered_set,
};
use crate::geo::{GeometryTypeConstraint, SpatialKind};
use crate::lexer::{Token, tokenize};
use crate::multimodal::VectorMetric;
use crate::plpgsql::{TriggerLevel, TriggerTime};
use crate::same_names;
use crate::types::{DataType, Value};

pub(crate) mod optional_rows;
mod procedural;

type ParsedDataType = (
    DataType,
    bool,
    Option<u16>,
    Option<u16>,
    Option<String>,
    Option<u32>,
);

/// The statements of a script, which can't have parameters (except inside `PREPARE`).
pub fn parse_sql(sql: &str) -> SqlResult<Vec<Statement>> {
    let tokens = tokenize(sql)?;
    parse_tokens(sql, tokens, true, true)
}

fn parse_tokens(
    sql: &str,
    tokens: Vec<Token>,
    settle: bool,
    reject_params: bool,
) -> SqlResult<Vec<Statement>> {
    let mut p = Parser {
        tokens,
        pos: 0,
        depth: 0,
        height: 0,
        size: 0,
        copied: 0,
        named_windows: false,
        order_by: None,
        select_into: None,
        has_open_names: false,
    };
    let mut stmts = Vec::new();
    let mut disallowed_param: Option<usize> = None;
    while !p.at_eof() {
        while p.eat(&Token::Semi) {}
        if p.at_eof() {
            break;
        }
        let start_pos = p.pos;
        p.has_open_names = false;
        let mut stmt = p.parse_statement()?;
        let end_pos = p.pos;
        if let Statement::Prepare(prep) = &mut stmt {
            prep.sql = crate::lexer::slice_token_range(sql, start_pos, end_pos).to_string();
        } else if reject_params && disallowed_param.is_none() {
            disallowed_param = p.tokens[start_pos..end_pos].iter().find_map(|t| match t {
                Token::Param(n) => Some(*n),
                _ => None,
            });
        }
        if settle && p.has_open_names {
            settle_certain(&mut stmt);
        }
        stmts.push(stmt);
        if !p.at_eof() {
            p.expect(&Token::Semi)?;
        }
    }
    match disallowed_param {
        None => Ok(stmts),
        Some(n) => Err(SqlError::Pg {
            code: "42P02",
            message: format!("there is no parameter ${n}"),
        }),
    }
}

/// Settle the names in `stmt` once and not each time that it runs, if that does not take the tables.
/// An error comes when it runs: it must not keep the statements before it from running.
pub(crate) fn settle_certain(stmt: &mut Statement) {
    if same_names::settle_single_table(stmt) {
        return;
    }
    if statement_uses_ctid(stmt).has_open_names {
        let mut settled = stmt.clone();
        if same_names::settle(&mut settled, &same_names::Unknown).is_ok() {
            *stmt = settled;
        }
    }
}

/// A single statement, which may have parameters.
pub fn parse_one(sql: &str) -> SqlResult<Statement> {
    parse_single(sql, true)
}

/// `parse_one` for a function: a name in it can also be that of a variable.
pub(crate) fn parse_unsettled(sql: &str) -> SqlResult<Statement> {
    parse_single(sql, false)
}

fn parse_single(sql: &str, settle: bool) -> SqlResult<Statement> {
    let mut stmts = parse_tokens(sql, tokenize(sql)?, settle, false)?;
    match stmts.len() {
        0 => Ok(Statement::Empty),
        1 => Ok(stmts.remove(0)),
        _ => Err(SqlError::Pg {
            code: "42601",
            message: "cannot insert multiple commands into a prepared statement".into(),
        }),
    }
}

/// How deeply expressions and subqueries may be nested, e.g. `((((1))))`.
/// Unoptimized builds use several times more stack per level.
const MAX_NESTING: usize = if cfg!(debug_assertions) { 32 } else { 64 };
/// Maximum height of the syntax tree. Long operator chains (`a OR b OR ...`) are parsed in a loop
/// but still build a tree that is evaluated and dropped recursively.
const MAX_TREE_HEIGHT: usize = if cfg!(debug_assertions) { 250 } else { 1_000 };
/// How many nodes a statement may get because the parser writes an operand out more than once.
/// Nested, `x BETWEEN SYMMETRIC a AND b` would otherwise grow by four times per level.
const MAX_COPIED_NODES: usize = 200_000;

/// The options of `COPY` as they are written.
#[derive(Default)]
struct CopyOptions {
    csv: Option<bool>,
    header: Option<CopyHeader>,
    delimiter: Option<String>,
    null: Option<String>,
    default: Option<String>,
    quote: Option<String>,
    escape: Option<String>,
    force_quote: Option<ColumnChoice>,
    force_not_null: Option<ColumnChoice>,
    force_null: Option<ColumnChoice>,
    on_error: Option<String>,
    freeze: bool,
}

fn set_once<T>(slot: &mut Option<T>, value: T) -> SqlResult<()> {
    match slot.replace(value) {
        None => Ok(()),
        Some(_) => Err(SqlError::syntax("conflicting or redundant options")),
    }
}

impl CopyOptions {
    fn set_format(&mut self, name: &str) -> SqlResult<()> {
        let csv = match name {
            "text" => false,
            "csv" => true,
            "binary" => {
                return Err(SqlError::feature_not_supported(
                    "COPY supports only the text and csv formats",
                ));
            }
            _ => {
                return Err(SqlError::Pg {
                    code: "22023",
                    message: format!("COPY format \"{name}\" not recognized"),
                });
            }
        };
        set_once(&mut self.csv, csv)
    }

    /// Check the options like PostgreSQL does, and fill in the defaults.
    fn finish(self, to_client: bool) -> SqlResult<CopyFormat> {
        let invalid = |message: &str| SqlError::Pg {
            code: "22023",
            message: message.into(),
        };
        let unsupported = SqlError::feature_not_supported;
        let csv = self.csv.unwrap_or(false);
        let single = |value: Option<String>, default: u8, what: &str| match value.as_deref() {
            None => Ok(default),
            Some(s) => match s.as_bytes() {
                [b] => Ok(*b),
                _ => Err(SqlError::feature_not_supported(format!(
                    "COPY {what} must be a single one-byte character"
                ))),
            },
        };
        let delimiter = single(self.delimiter, if csv { b',' } else { b'\t' }, "delimiter")?;
        let default_null = if csv { "" } else { "\\N" };
        let null = self.null.unwrap_or_else(|| default_null.into());
        if matches!(delimiter, b'\n' | b'\r') {
            return Err(invalid(
                "COPY delimiter cannot be newline or carriage return",
            ));
        }
        if null.contains(['\n', '\r']) {
            return Err(invalid(
                "COPY null representation cannot use newline or carriage return",
            ));
        }
        if let Some(default) = &self.default
            && default.contains(['\n', '\r'])
        {
            return Err(invalid(
                "COPY default representation cannot use newline or carriage return",
            ));
        }
        if !csv
            && (b"\\.".contains(&delimiter)
                || delimiter.is_ascii_lowercase()
                || delimiter.is_ascii_digit())
        {
            let shown = delimiter as char;
            return Err(invalid(&format!("COPY delimiter cannot be \"{shown}\"")));
        }
        if !csv {
            for (given, what) in [
                (self.quote.is_some(), "COPY QUOTE requires CSV mode"),
                (self.escape.is_some(), "COPY ESCAPE requires CSV mode"),
                (
                    self.force_quote.is_some(),
                    "COPY FORCE_QUOTE requires CSV mode",
                ),
                (
                    self.force_not_null.is_some(),
                    "COPY FORCE_NOT_NULL requires CSV mode",
                ),
                (
                    self.force_null.is_some(),
                    "COPY FORCE_NULL requires CSV mode",
                ),
            ] {
                if given {
                    return Err(unsupported(what));
                }
            }
        }
        let quote = single(self.quote, b'"', "quote")?;
        let escape = single(self.escape, quote, "escape")?;
        if csv && delimiter == quote {
            return Err(invalid("COPY delimiter and quote must be different"));
        }
        if to_client {
            for (given, option) in [
                (self.force_not_null.is_some(), "FORCE_NOT_NULL"),
                (self.force_null.is_some(), "FORCE_NULL"),
                (self.freeze, "FREEZE"),
                (self.on_error.is_some(), "ON_ERROR"),
            ] {
                if given {
                    let message = format!("COPY {option} cannot be used with COPY TO");
                    return Err(invalid(&message));
                }
            }
            if self.default.is_some() {
                return Err(unsupported("COPY DEFAULT cannot be used with COPY TO"));
            }
        } else if self.force_quote.is_some() {
            let message = "COPY FORCE_QUOTE cannot be used with COPY FROM";
            return Err(unsupported(message));
        }
        match self.on_error.as_deref() {
            None | Some("stop") => {}
            Some("ignore") => {
                return Err(unsupported("COPY supports only ON_ERROR stop"));
            }
            Some(other) => {
                return Err(invalid(&format!(
                    "COPY ON_ERROR \"{other}\" not recognized"
                )));
            }
        }
        if null.as_bytes().contains(&delimiter) {
            return Err(invalid(
                "COPY delimiter character must not appear in the NULL specification",
            ));
        }
        if csv && null.as_bytes().contains(&quote) {
            return Err(invalid(
                "CSV quote character must not appear in the NULL specification",
            ));
        }
        if let Some(default) = &self.default {
            if default.as_bytes().contains(&delimiter) {
                return Err(unsupported(
                    "COPY delimiter character must not appear in the DEFAULT specification",
                ));
            }
            if csv && default.as_bytes().contains(&quote) {
                return Err(unsupported(
                    "CSV quote character must not appear in the DEFAULT specification",
                ));
            }
            if *default == null {
                return Err(unsupported(
                    "NULL specification and DEFAULT specification cannot be the same",
                ));
            }
        }
        let header = self.header.unwrap_or_default();
        if to_client && header == CopyHeader::Match {
            return Err(SqlError::feature_not_supported(
                "cannot use \"match\" with HEADER in COPY TO",
            ));
        }
        let choice = |c: Option<ColumnChoice>| c.unwrap_or(ColumnChoice::Only(Vec::new()));
        Ok(CopyFormat {
            delimiter,
            null,
            default: self.default,
            header,
            csv: csv.then(|| CsvFormat {
                quote,
                escape,
                force_quote: choice(self.force_quote),
                force_not_null: choice(self.force_not_null),
                force_null: choice(self.force_null),
            }),
        })
    }
}

enum KeywordCall {
    Done(Expr),
    Ordinary(Option<Expr>),
}

/// A name, after its schema if that is given.
type ObjectName = (Option<String>, String);

struct Parser {
    tokens: Vec<Token>,
    pos: usize,
    /// Active `nested` calls.
    depth: usize,
    /// Height of the tallest syntax tree built so far inside the innermost `nested` call.
    height: usize,
    /// Nodes in the syntax trees built so far inside the innermost `nested` call, or some more.
    size: usize,
    /// Nodes that are copies of others.
    copied: usize,
    /// Is there an `OVER w` whose `WINDOW w AS (...)` has yet to be found?
    named_windows: bool,
    /// `ORDER BY` of the current query, if it is parsed already.
    order_by: Option<Vec<OrderByExpr>>,
    /// Target table of a top-level `SELECT ... INTO [TABLE] <name>`.
    /// `Some(None)` allows `INTO`, `Some(Some(_))` records it, `None` forbids it.
    select_into: Option<Option<ObjectName>>,
    /// Whether the statement being parsed may have a schema-qualified name or multiple tables in
    /// one `FROM` clause, so [`settle_certain`] should check it.
    has_open_names: bool,
}

pub(crate) fn call(name: &str, args: Vec<Expr>) -> Expr {
    Expr::Function {
        name: name.into(),
        function_id: None,
        args,
        distinct: false,
        over: None,
        filter: None,
        order_by: Vec::new(),
    }
}

/// A type like `regclass`: a number here, but its text is the name of an object. These functions
/// stand for a cast to it.
struct RegType {
    cast: &'static str,
    /// The name.
    text: &'static str,
    /// Always a number, also if it is made from one.
    oid: &'static str,
    /// Coerce a peer operand to an OID (`to_regclass` compares with `regclass` rules so
    /// numeric OIDs and relation names both work).
    peer_oid: &'static str,
}

impl RegType {
    fn is_class(&self) -> bool {
        self.peer_oid == REGCLASS.oid
    }
}

const REGCLASS: RegType = RegType {
    cast: "__kvist_regclass",
    text: "__kvist_regclass_text",
    oid: "__kvist_regclass_oid",
    peer_oid: "__kvist_regclass_oid",
};

const REGPROC: RegType = RegType {
    cast: "__kvist_regproc",
    text: "__kvist_regproc_text",
    oid: "__kvist_regproc_oid",
    peer_oid: "__kvist_regproc_oid",
};

const REGPROCEDURE: RegType = RegType {
    cast: "__kvist_regprocedure",
    text: "__kvist_regprocedure_text",
    oid: "__kvist_regprocedure_oid",
    peer_oid: "__kvist_regprocedure_oid",
};

const TO_REGCLASS: RegType = RegType {
    cast: "to_regclass",
    text: "__kvist_to_regclass_text",
    oid: "__kvist_to_regclass_oid",
    peer_oid: "__kvist_regclass_oid",
};

const REG_TYPES: [&RegType; 4] = [&REGCLASS, &REGPROC, &REGPROCEDURE, &TO_REGCLASS];

/// Show a `regclass` and the like as text.
fn show_regclass(expr: &mut Expr) {
    if let Expr::Function { name, .. } = expr
        && let Some(reg) = REG_TYPES.iter().find(|r| r.cast == name)
    {
        *name = reg.text.into();
    }
}

/// The same for what a query returns to the client. Queries inside it keep the numbers, to compare
/// them with others.
fn show_regclasses(query: &mut Query) {
    for_each_output(query, show_regclass);
}

fn for_each_output(query: &mut Query, f: fn(&mut Expr)) {
    fn visit(body: &mut SetExpr, f: fn(&mut Expr)) {
        match body {
            SetExpr::Select(select) => {
                let items = select.projection.iter_mut().filter_map(|item| match item {
                    SelectItem::Expr { expr, .. } => Some(expr),
                    _ => None,
                });
                // These have to stay equal to the items they stand for.
                items.chain(&mut select.distinct_on).for_each(f);
                select.for_each_group_expr_mut(&mut |e| f(e));
            }
            SetExpr::Query(query) => for_each_output(query, f),
            SetExpr::Union { left, right, .. }
            | SetExpr::Intersect { left, right, .. }
            | SetExpr::Except { left, right, .. } => {
                visit(left, f);
                visit(right, f);
            }
            SetExpr::Values(_) => {}
        }
    }
    visit(&mut query.body, f);
    query.order_by.iter_mut().for_each(|o| f(&mut o.expr));
}

/// Make a `regclass`, or the result of a subquery that is one, a number.
fn regclass_to_oid(expr: &mut Expr) {
    match expr {
        Expr::Function { name, .. } => {
            if let Some(reg) = REG_TYPES.iter().find(|r| r.cast == name) {
                *name = reg.oid.into();
            }
        }
        Expr::Subquery(query) => for_each_output(query, regclass_to_oid),
        _ => {}
    }
}

fn reg_type(expr: &Expr) -> Option<&'static RegType> {
    match expr {
        Expr::Function { name, .. } => {
            (REG_TYPES.into_iter()).find(|r| r.cast == name || r.oid == name)
        }
        Expr::Subquery(query) => output(&query.body, 0).and_then(reg_type),
        _ => None,
    }
}

fn is_regclass(expr: &Expr) -> bool {
    reg_type(expr).is_some()
}

/// The expression of an output column.
fn output(body: &SetExpr, column: usize) -> Option<&Expr> {
    match body {
        SetExpr::Select(select) => match select.projection.get(column)? {
            SelectItem::Expr { expr, .. } => Some(expr),
            _ => None,
        },
        SetExpr::Query(query) => output(&query.body, column),
        SetExpr::Union { left, .. }
        | SetExpr::Intersect { left, .. }
        | SetExpr::Except { left, .. } => output(left, column),
        SetExpr::Values(_) => None,
    }
}

/// `compare_regclasses` for the value or row `left` and the columns of `query`.
fn compare_regclasses_in(left: &mut Expr, query: &mut Query) {
    let is_row = as_row(left).is_some();
    let items = match left {
        Expr::Function { args, .. } if is_row => &mut args[..],
        _ => std::slice::from_mut(left),
    };
    for (i, item) in items.iter_mut().enumerate() {
        let found = output(&query.body, i);
        if is_regclass(item) {
            regclass_to_oid(item);
        } else if let Some(found) = found
            && let Some(reg) = reg_type(found)
            && (!is_constant_regclass(found) || !reg.is_class())
        {
            // It may be the name that another query made of a number.
            let operand = std::mem::replace(item, Expr::Default);
            *item = call(reg.peer_oid, vec![operand]);
        }
    }
    for_each_output(query, regclass_to_oid);
}

/// `compare_regclasses` for two subqueries compared as rows or scalars.
fn compare_regclasses_subqueries(left: &mut Query, right: &mut Query) {
    for_each_output(left, regclass_to_oid);
    for_each_output(right, regclass_to_oid);
}

/// Is it the same for all rows, like `'t'::regclass`?
fn is_constant_regclass(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(_) | Expr::Param(_) => true,
        Expr::Cast { expr, .. } => is_constant_regclass(expr),
        Expr::Function { args, .. } => is_regclass(expr) && args.iter().all(is_constant_regclass),
        _ => false,
    }
}

/// `left` and `right` are being compared. If one is a `regclass`, compare numbers: a string is the
/// name of a relation then.
fn compare_regclasses(left: &mut Expr, right: &mut Expr) {
    let varies = |e: &Expr| is_regclass(e) && !is_constant_regclass(e);
    let any_varies = varies(left) || varies(right);
    let Some(reg) = reg_type(left).or_else(|| reg_type(right)) else {
        return;
    };
    // `pg_type.typinput` and the like are names of functions.
    let any_varies = any_varies || !reg.is_class();
    for side in [left, right] {
        if is_regclass(side) {
            regclass_to_oid(side);
        } else if any_varies || matches!(side, Expr::Literal(Value::Text(_))) {
            // Not next to a constant: this would keep the other side from using an index.
            let operand = std::mem::replace(side, Expr::Default);
            *side = call(reg.peer_oid, vec![operand]);
        }
    }
}

fn binary(left: Expr, op: BinaryOp, right: Expr) -> Expr {
    Expr::Binary {
        left: Box::new(left),
        op,
        right: Box::new(right),
    }
}

/// `a op b op c ...`, as a tree that is as low as possible: lists can be long.
fn join_all(mut items: Vec<Expr>, op: BinaryOp) -> Option<Expr> {
    if items.len() < 2 {
        return items.pop();
    }
    let rest = items.split_off(items.len() / 2);
    Some(binary(join_all(items, op)?, op, join_all(rest, op)?))
}

fn not(expr: Expr) -> Expr {
    Expr::Unary {
        op: UnaryOp::Not,
        expr: Box::new(expr),
    }
}

/// Name of the function that stands for `ROW(a, b)`.
pub(crate) const ROW: &str = "__kvist_row";

fn as_row(expr: &Expr) -> Option<&[Expr]> {
    match expr {
        Expr::Function { name, args, .. } if name == ROW => Some(args),
        _ => None,
    }
}

/// Name of the function that compares two rows with `t.*` in them, given the operator.
pub(crate) const COMPARE_ROWS: &str = "__kvist_compare_rows";

fn row_operator(op: BinaryOp) -> SqlResult<&'static str> {
    Ok(match op {
        BinaryOp::Eq => "=",
        BinaryOp::Neq => "<>",
        BinaryOp::Lt => "<",
        BinaryOp::Lte => "<=",
        BinaryOp::Gt => ">",
        BinaryOp::Gte => ">=",
        _ => return Err(SqlError::feature_not_supported("this operator for rows")),
    })
}

/// Whether this is `t.*`
pub(crate) fn is_row_star(expr: &Expr) -> bool {
    matches!(expr, Expr::CompoundIdent(parts) if parts.last().is_some_and(|n| n == "*"))
}

/// `left op right`, where either or both sides may be rows or multi-column subqueries.
/// `(a, b) < (c, d)` is `a < c OR a = c AND b < d`.
#[inline(never)]
fn compare(mut left: Expr, op: BinaryOp, mut right: Expr) -> SqlResult<Expr> {
    use BinaryOp::{And, Eq, Gt, Gte, Lt, Lte, Neq, Or};
    let binary = |mut left: Expr, op, mut right: Expr| {
        // `AND` and `OR` join the comparisons of rows.
        if !matches!(op, And | Or) {
            compare_regclasses(&mut left, &mut right);
        }
        binary(left, op, right)
    };
    let is_row_cmp = matches!(op, Eq | Neq | Lt | Lte | Gt | Gte);
    let (l, r) = match (as_row(&left), as_row(&right)) {
        (Some(l), Some(r)) => (l, r),
        (Some(_), None) if matches!(right, Expr::Subquery(_)) => {
            if let Expr::Subquery(sq) = &mut right {
                compare_regclasses_in(&mut left, sq);
            }
            let op = Expr::Literal(Value::Text(row_operator(op)?.into()));
            return Ok(call(COMPARE_ROWS, vec![op, left, right]));
        }
        (None, Some(_)) if matches!(left, Expr::Subquery(_)) => {
            if let Expr::Subquery(sq) = &mut left {
                compare_regclasses_in(&mut right, sq);
            }
            let op = Expr::Literal(Value::Text(row_operator(op)?.into()));
            return Ok(call(COMPARE_ROWS, vec![op, left, right]));
        }
        (None, None)
            if is_row_cmp && matches!((&left, &right), (Expr::Subquery(_), Expr::Subquery(_))) =>
        {
            if let (Expr::Subquery(lq), Expr::Subquery(rq)) = (&mut left, &mut right) {
                compare_regclasses_subqueries(lq, rq);
            }
            let op = Expr::Literal(Value::Text(row_operator(op)?.into()));
            return Ok(call(COMPARE_ROWS, vec![op, left, right]));
        }
        (Some(_), _) | (_, Some(_)) => {
            return Err(SqlError::feature_not_supported(
                "a row can only be compared with another ROW(...)",
            ));
        }
        _ => return Ok(binary(left, op, right)),
    };
    // How many columns `t.*` stands for is only known later.
    if l.iter().chain(r).any(is_row_star) {
        let op = Expr::Literal(Value::Text(row_operator(op)?.into()));
        return Ok(call(COMPARE_ROWS, vec![op, left, right]));
    }
    if l.len() != r.len() {
        return Err(SqlError::syntax(
            "unequal number of entries in row expressions",
        ));
    }
    let pairs = || l.iter().cloned().zip(r.iter().cloned());
    let all = |op, join| {
        let each = pairs().map(|(a, b)| binary(a, op, b));
        join_all(each.collect(), join)
    };
    let res = match op {
        Eq => all(Eq, And),
        Neq => all(Neq, Or),
        Lt | Lte | Gt | Gte => {
            let strict = if matches!(op, Lt | Lte) { Lt } else { Gt };
            pairs().rev().fold(None, |rest, (a, b)| {
                Some(match rest {
                    None => binary(a, op, b),
                    Some(rest) => {
                        let equal = binary(a.clone(), Eq, b.clone());
                        binary(binary(a, strict, b), Or, binary(equal, And, rest))
                    }
                })
            })
        }
        _ => None,
    };
    res.ok_or_else(|| SqlError::feature_not_supported("this operator for rows"))
}

/// `lhs IS [NOT] DISTINCT FROM rhs`, supporting rows and multi-column scalar subqueries.
#[inline(never)]
fn build_distinct_from(mut lhs: Expr, mut rhs: Expr, negated: bool) -> SqlResult<Expr> {
    let distinct = |mut a: Expr, mut b: Expr| {
        compare_regclasses(&mut a, &mut b);
        call("__kvist_distinct_from", vec![a, b])
    };
    let op_name = if negated {
        "IS NOT DISTINCT FROM"
    } else {
        "IS DISTINCT FROM"
    };
    let res = match (as_row(&lhs), as_row(&rhs)) {
        (Some(l), Some(r)) if l.iter().chain(r).any(is_row_star) => {
            let op = Expr::Literal(Value::Text(op_name.into()));
            call(COMPARE_ROWS, vec![op, lhs, rhs])
        }
        (Some(l), Some(r)) => {
            if l.len() != r.len() {
                return Err(SqlError::syntax(
                    "unequal number of entries in row expressions",
                ));
            }
            let each = l
                .iter()
                .cloned()
                .zip(r.iter().cloned())
                .map(|(a, b)| distinct(a, b));
            let any = join_all(each.collect(), BinaryOp::Or);
            let any = any.unwrap_or(Expr::Literal(Value::Bool(false)));
            if negated { not(any) } else { any }
        }
        (Some(_), None) if matches!(rhs, Expr::Subquery(_)) => {
            if let Expr::Subquery(sq) = &mut rhs {
                compare_regclasses_in(&mut lhs, sq);
            }
            let op = Expr::Literal(Value::Text(op_name.into()));
            call(COMPARE_ROWS, vec![op, lhs, rhs])
        }
        (None, Some(_)) if matches!(lhs, Expr::Subquery(_)) => {
            if let Expr::Subquery(sq) = &mut lhs {
                compare_regclasses_in(&mut rhs, sq);
            }
            let op = Expr::Literal(Value::Text(op_name.into()));
            call(COMPARE_ROWS, vec![op, lhs, rhs])
        }
        (None, None) if matches!((&lhs, &rhs), (Expr::Subquery(_), Expr::Subquery(_))) => {
            if let (Expr::Subquery(lq), Expr::Subquery(rq)) = (&mut lhs, &mut rhs) {
                compare_regclasses_subqueries(lq, rq);
            }
            let op = Expr::Literal(Value::Text(op_name.into()));
            call(COMPARE_ROWS, vec![op, lhs, rhs])
        }
        _ => {
            compare_regclasses(&mut lhs, &mut rhs);
            if negated {
                call("__kvist_not_distinct_from", vec![lhs, rhs])
            } else {
                call("__kvist_distinct_from", vec![lhs, rhs])
            }
        }
    };
    Ok(res)
}

fn misplaced_window(place: &str) -> SqlError {
    SqlError::Pg {
        code: "42P20",
        message: format!("window functions are not allowed in {place}"),
    }
}

/// Fails for aggregates, grouping operations, and window functions, which have no value yet in `place`.
pub(crate) fn reject_calls(expr: &Expr, place: &str) -> SqlResult<()> {
    if contains_window(expr) {
        return Err(misplaced_window(place));
    }
    if contains_aggregate(expr) {
        return Err(SqlError::Pg {
            code: "42803",
            message: format!("aggregate functions are not allowed in {place}"),
        });
    }
    if contains_grouping(expr) {
        return Err(SqlError::Pg {
            code: "42803",
            message: format!("grouping operations are not allowed in {place}"),
        });
    }
    Ok(())
}

/// Whether all aggregates/grouping ops in `expr` are about tables that are neither in `from` nor `joins`.
pub(crate) fn only_outer_aggregates(expr: &Expr, from: &[TableFactor], joins: &[Join]) -> bool {
    fn is_own(expr: &Expr, from: &[TableFactor], joins: &[Join]) -> bool {
        let mut columns = 0;
        let mut outer = 0;
        for_each_name(expr, &mut |name| {
            columns += 1;
            let mut sources = from.iter().chain(joins.iter().map(|j| &j.right));
            let is_outer = name.len() > 1 && !sources.any(|f| definitely_has(f, name));
            outer += usize::from(is_outer);
        });
        columns == 0 || outer < columns
    }
    if is_aggregate_call(expr) || matches!(expr, Expr::Grouping(_)) {
        return !is_own(expr, from, joins);
    }
    let mut all = true;
    for_each_child(expr, &mut |e| {
        all = all && only_outer_aggregates(e, from, joins)
    });
    all
}

/// Whether `name`, that of a column with its table, is known to be of `factor` without
/// `search_path`. An unqualified table could be in another schema, so it does not match a
/// schema-qualified name here.
fn definitely_has(factor: &TableFactor, name: &[String]) -> bool {
    if let Some((from, joins)) = factor.as_joins() {
        return (from.iter())
            .chain(joins.iter().map(|j| &j.right))
            .any(|f| definitely_has(f, name));
    }
    let [schemas @ .., table, _] = name else {
        return false;
    };
    may_be_named(factor, table)
        && match (schemas.last(), factor) {
            (
                Some(schema),
                TableFactor::Table {
                    schema: Some(of),
                    alias: None,
                    ..
                },
            ) => of.eq_ignore_ascii_case(schema),
            (Some(_), _) => false,
            (None, _) => true,
        }
}

/// Whether `name`, that of a column with its table, may be that of a column of `factor`.
fn may_have(factor: &TableFactor, name: &[String]) -> bool {
    if let Some((from, joins)) = factor.as_joins() {
        return (from.iter())
            .chain(joins.iter().map(|j| &j.right))
            .any(|f| may_have(f, name));
    }
    let [schemas @ .., table, _] = name else {
        return false;
    };
    may_be_named(factor, table)
        && match (schemas.last(), factor) {
            (
                Some(schema),
                TableFactor::Table {
                    schema: of,
                    alias: None,
                    ..
                },
            ) => of.as_ref().is_none_or(|of| of.eq_ignore_ascii_case(schema)),
            (Some(_), _) => false,
            (None, _) => true,
        }
}

/// Whether columns of `factor` may be written as `name.column`.
pub(crate) fn may_be_named(factor: &TableFactor, name: &str) -> bool {
    if let Some((from, joins)) = factor.as_joins() {
        return (from.iter())
            .chain(joins.iter().map(|j| &j.right))
            .any(|f| may_be_named(f, name));
    }
    let alias = match factor {
        TableFactor::Table { name, alias, .. } => alias.as_ref().or(Some(name)),
        TableFactor::Subquery { alias, .. }
        | TableFactor::GenerateSeries { alias, .. }
        | TableFactor::Unnest { alias, .. } => alias.as_ref(),
    };
    alias.is_none_or(|a| a.eq_ignore_ascii_case(name))
}

/// A named window and the number of its nodes.
type Window = (String, WindowSpec, usize);

/// Fill in what `spec` takes from the window it names, and count the nodes of that.
fn use_window(spec: &mut WindowSpec, windows: &[Window], copied: &mut usize) -> SqlResult<()> {
    let Some(name) = spec.name.take() else {
        return Ok(());
    };
    let Some((_, base, size)) = windows.iter().find(|(n, ..)| *n == name) else {
        return Err(SqlError::Pg {
            code: "42704",
            message: format!("window \"{name}\" does not exist"),
        });
    };
    if !spec.partition_by.is_empty() || !(spec.order_by.is_empty() || base.order_by.is_empty()) {
        return Err(SqlError::Pg {
            code: "42P20",
            message: format!("cannot override the clauses of window \"{name}\""),
        });
    }
    *copied = copied.saturating_add(*size);
    if *copied > MAX_COPIED_NODES {
        return Err(SqlError::too_complex());
    }
    spec.partition_by.clone_from(&base.partition_by);
    if spec.order_by.is_empty() {
        spec.order_by.clone_from(&base.order_by);
    }
    if spec.frame.is_none() {
        spec.frame.clone_from(&base.frame);
    }
    Ok(())
}

fn use_windows(expr: &mut Expr, windows: &[Window], copied: &mut usize) -> SqlResult<()> {
    if let Expr::Function {
        over: Some(spec), ..
    } = expr
    {
        use_window(spec, windows, copied)?;
    }
    let mut res = Ok(());
    for_each_child_mut(expr, &mut |e| {
        if res.is_ok() {
            res = use_windows(e, windows, copied);
        }
    });
    res
}

/// Stands for `name => value` in the arguments of a call.
pub(crate) const NAMED_ARG: &str = "__kvist_named";
/// Stands for `VARIADIC array` in the arguments of a call.
pub(crate) const VARIADIC_ARG: &str = "__kvist_variadic";

/// Extract `(name, value)` if `arg` is a named function argument (`name => value`).
pub(crate) fn named_arg_parts(arg: &Expr) -> Option<(&str, &Expr)> {
    match arg {
        Expr::Function { name, args, .. } if name == NAMED_ARG && args.len() == 2 => {
            let Expr::Literal(Value::Text(param)) = &args[0] else {
                return None;
            };
            Some((param.as_str(), &args[1]))
        }
        _ => None,
    }
}

/// Enforce PostgreSQL syntax rules on function call arguments:
/// - No positional (or `VARIADIC`) argument may follow a named argument (`name => expr`).
/// - No argument name may appear more than once.
fn validate_call_args(args: &[Expr]) -> SqlResult<()> {
    let mut seen_named = false;
    let mut seen_names: Vec<&str> = Vec::new();
    for arg in args {
        if let Some((name, _)) = named_arg_parts(arg) {
            if seen_names.contains(&name) {
                return Err(SqlError::syntax(format!(
                    "argument name \"{name}\" used more than once"
                )));
            }
            seen_named = true;
            seen_names.push(name);
        } else if seen_named {
            return Err(SqlError::syntax(
                "positional argument cannot follow named argument",
            ));
        }
    }
    Ok(())
}

/// The name of a function in the syntax tree. The schema only matters if it is not built in.
fn function_name(schema: Option<String>, name: String) -> String {
    match schema {
        Some(s) if s != "pg_catalog" && s != "information_schema" && !is_builtin(&name) => {
            format!("{s}.{name}")
        }
        _ => name,
    }
}

/// The name of a function in a call, without its schema.
pub(crate) fn base_name(name: &str) -> &str {
    name.split_once('.').map_or(name, |(_, name)| name)
}

/// The value of an argument in a call, without its name.
pub(crate) fn argument_value(arg: &Expr) -> &Expr {
    match arg {
        Expr::Function { name, args, .. } if name == NAMED_ARG && args.len() == 2 => &args[1],
        Expr::Function { name, args, .. } if name == VARIADIC_ARG && args.len() == 1 => &args[0],
        arg => arg,
    }
}

pub(crate) fn argument_value_mut(arg: &mut Expr) -> &mut Expr {
    let at = match arg {
        Expr::Function { name, args, .. } if name == NAMED_ARG && args.len() == 2 => 1,
        Expr::Function { name, args, .. } if name == VARIADIC_ARG && args.len() == 1 => 0,
        _ => return arg,
    };
    match arg {
        Expr::Function { args, .. } => &mut args[at],
        _ => arg,
    }
}

fn may_use_tables(expr: &Expr) -> bool {
    let mut found = matches!(
        expr,
        Expr::Identifier(_)
            | Expr::CompoundIdent(_)
            | Expr::Subquery(_)
            | Expr::InSubquery { .. }
            | Expr::Exists { .. }
    );
    for_each_child(expr, &mut |e| found = found || may_use_tables(e));
    found
}

fn record_type() -> FunctionType {
    FunctionType {
        data_type: DataType::Jsonb,
        name: Some("record".into()),
        column: None,
    }
}

/// How strongly `=` and `<` bind. All operators without a level of their own have 40.
const COMPARISON: u8 = 30;

/// Words after a table that are not its alias.
const AFTER_TABLE: &[&str] = &[
    "WHERE",
    "GROUP",
    "HAVING",
    "ORDER",
    "FOR",
    "LIMIT",
    "OFFSET",
    "UNION",
    "INTERSECT",
    "EXCEPT",
    "JOIN",
    "INNER",
    "LEFT",
    "RIGHT",
    "FULL",
    "CROSS",
    "ON",
    "USING",
    "SET",
    "RETURNING",
    "FETCH",
    "WINDOW",
    "WITH",
    "INTO",
];

/// `SELECT * FROM first JOIN ...`, to use where one table is expected.
fn join_group(first: TableFactor, joins: Vec<Join>) -> TableFactor {
    TableFactor::Subquery {
        query: Box::new(select_all(first, joins)),
        alias: None,
        col_aliases: Vec::new(),
        lateral: false,
    }
}

pub(crate) fn select_all(first: TableFactor, joins: Vec<Join>) -> Query {
    simple_select(vec![SelectItem::Wildcard], vec![first], joins, None)
}

fn simple_select(
    projection: Vec<SelectItem>,
    from: Vec<TableFactor>,
    joins: Vec<Join>,
    where_clause: Option<Expr>,
) -> Query {
    Query {
        with: Vec::new(),
        recursive: false,
        body: SetExpr::Select(Box::new(SelectStmt {
            distinct: false,
            distinct_on: Vec::new(),
            projection,
            from,
            joins,
            where_clause,
            group_by: Vec::new(),
            group_by_distinct: false,
            having: None,
        })),
        order_by: Vec::new(),
        limit: None,
        offset: None,
        locking: None,
        id: QueryId::default(),
    }
}

/// Functions in `FROM` may use the columns of tables before them without `LATERAL`.
fn imply_lateral(first: &TableFactor, joins: &mut [Join]) {
    for i in 0..joins.len() {
        let (before, rest) = joins.split_at_mut(i);
        let join = &mut rest[0];
        let on_the_right = matches!(join.join_type, JoinType::Right | JoinType::Full);
        if on_the_right || join.has_using() {
            continue;
        }
        // Columns of an outer query do not need it, and joins are faster without.
        let mut uses_columns = false;
        let mut look = |expr: &Expr| {
            for_each_name(expr, &mut |name| {
                uses_columns |= name.len() < 2
                    || may_have(first, name)
                    || before.iter().any(|j| may_have(&j.right, name));
            });
        };
        match &mut join.right {
            TableFactor::GenerateSeries {
                start,
                stop,
                step,
                lateral,
                ..
            } => {
                look(start);
                look(stop);
                step.iter().for_each(&mut look);
                *lateral |= uses_columns;
            }
            TableFactor::Unnest { exprs, lateral, .. } => {
                exprs.iter().for_each(&mut look);
                *lateral |= uses_columns;
            }
            TableFactor::Table { .. } | TableFactor::Subquery { .. } => {}
        }
    }
}

/// The columns of functions in `FROM` that never return rows: Kvist has no privileges and partitions.
fn empty_set_columns(function: &str) -> Option<&'static [(&'static str, DataType)]> {
    match function {
        "aclexplode" => Some(&[
            ("grantor", DataType::Int4),
            ("grantee", DataType::Int4),
            ("privilege_type", DataType::Text),
            ("is_grantable", DataType::Bool),
        ]),
        "pg_partition_tree" => Some(&[
            ("relid", DataType::Int4),
            ("parentrelid", DataType::Int4),
            ("isleaf", DataType::Bool),
            ("level", DataType::Int4),
        ]),
        _ => None,
    }
}

/// `SELECT NULL::type AS name, ... WHERE FALSE`
fn select_no_rows(columns: &[(&str, DataType)]) -> Query {
    let projection = (columns.iter())
        .map(|(name, data_type)| SelectItem::Expr {
            expr: Expr::Cast {
                expr: Box::new(Expr::Literal(Value::Null)),
                data_type: data_type.clone(),
                numeric_precision: None,
                numeric_scale: None,
                type_name: None,
                implicit: false,
                is_domain: false,
            },
            alias: Some((*name).into()),
        })
        .collect();
    let never = Expr::Literal(Value::Bool(false));
    simple_select(projection, Vec::new(), Vec::new(), Some(never))
}

/// What a foreign key does when the row that it references changes.
#[derive(Default)]
struct ForeignKeyActions {
    on_delete: ForeignKeyAction,
    on_delete_columns: Vec<String>,
    on_update: ForeignKeyAction,
    not_valid: bool,
    deferrable: bool,
    initially_deferred: bool,
}

impl Parser {
    /// Run a recursive production, failing cleanly instead of overflowing the thread's stack.
    fn nested<T>(&mut self, f: impl FnOnce(&mut Self) -> SqlResult<T>) -> SqlResult<T> {
        if self.depth >= MAX_NESTING {
            return Err(SqlError::too_complex());
        }
        self.depth += 1;
        let outer = std::mem::take(&mut self.height);
        let outer_size = std::mem::take(&mut self.size);
        let res = f(self).and_then(|v| self.grow().map(|()| v));
        self.height = self.height.max(outer);
        self.size += outer_size;
        self.depth -= 1;
        res
    }

    /// The tree under construction got one level taller.
    fn grow(&mut self) -> SqlResult<()> {
        self.height += 1;
        self.size += 1;
        if self.height > MAX_TREE_HEIGHT {
            return Err(SqlError::too_complex());
        }
        Ok(())
    }

    /// `nodes` of the tree under construction are about to be written out `times` as often.
    fn repeat(&mut self, nodes: usize, times: usize) -> SqlResult<()> {
        let more = nodes.saturating_mul(times.saturating_sub(1));
        self.size = self.size.saturating_add(more);
        self.copied = self.copied.saturating_add(more);
        if self.copied > MAX_COPIED_NODES {
            return Err(SqlError::too_complex());
        }
        Ok(())
    }

    /// Like `repeat` and `grow` for `row < other`, if that is what `row` is.
    fn grow_rows(&mut self, row: &Expr) -> SqlResult<()> {
        let Some(columns) = as_row(row) else {
            return Ok(());
        };
        self.repeat(self.size, 2)?;
        columns
            .iter()
            .try_for_each(|_| self.grow().and(self.grow()))
    }

    fn peek(&self) -> &Token {
        self.tokens.get(self.pos).unwrap_or(&Token::Eof)
    }

    fn peek_at(&self, offset: usize) -> &Token {
        self.tokens.get(self.pos + offset).unwrap_or(&Token::Eof)
    }

    fn at_eof(&self) -> bool {
        matches!(self.peek(), Token::Eof)
    }

    fn next(&mut self) -> Token {
        let t = self.peek().clone();
        if self.pos < self.tokens.len() {
            self.pos += 1;
        }
        t
    }

    fn eat(&mut self, expected: &Token) -> bool {
        if self.peek() == expected {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn expect(&mut self, expected: &Token) -> SqlResult<()> {
        if self.eat(expected) {
            Ok(())
        } else {
            Err(SqlError::syntax(format!(
                "expected {:?}, found {:?}",
                expected,
                self.peek()
            )))
        }
    }

    /// Does a query start here?
    fn is_query(&self) -> bool {
        let starts = |i: usize| {
            ["SELECT", "WITH", "VALUES"]
                .iter()
                .any(|kw| self.is_kw_at(i, kw))
        };
        let mut open = 0;
        while matches!(self.peek_at(open), Token::LParen) {
            open += 1;
        }
        // `(SELECT ...) + 1` is no query, but `(SELECT ...) UNION ...` is.
        starts(open) && (0..open).all(|i| self.is_operand_of_query(i))
    }

    /// Is the parenthesis at `offset` around a query that is all of a query, or part of `UNION`
    /// and so on? Only right if all parentheses in it are, too.
    fn is_operand_of_query(&self, offset: usize) -> bool {
        let mut depth = 0;
        let after = (offset..).find(|&i| {
            match self.peek_at(i) {
                Token::LParen => depth += 1,
                Token::RParen => depth -= 1,
                Token::Eof => depth = 0,
                _ => {}
            }
            depth == 0
        });
        let after = after.map_or(offset, |i| i + 1);
        const MORE: [&str; 7] = [
            "UNION",
            "INTERSECT",
            "EXCEPT",
            "ORDER",
            "LIMIT",
            "OFFSET",
            "FETCH",
        ];
        matches!(self.peek_at(after), Token::RParen)
            || MORE.iter().any(|kw| self.is_kw_at(after, kw))
    }

    /// Whether `(` starts a parenthesized query rather than an `EXPLAIN (options)` list.
    fn starts_parenthesized_query(&self) -> bool {
        matches!(self.peek(), Token::LParen)
            && (matches!(self.peek_at(1), Token::LParen)
                || self.is_kw_at(1, "SELECT")
                || self.is_kw_at(1, "VALUES")
                || self.is_kw_at(1, "WITH")
                || self.is_kw_at(1, "TABLE"))
    }

    /// Structured `EXPLAIN (option [, ...])` list. Returns whether `ANALYZE` is enabled.
    fn parse_explain_options(&mut self) -> SqlResult<bool> {
        let mut analyze = false;
        loop {
            let opt = match self.next() {
                Token::Ident(name) => name,
                other => {
                    return Err(SqlError::syntax(format!(
                        "expected EXPLAIN option name, found {other:?}"
                    )));
                }
            };
            let has_value = !matches!(self.peek(), Token::Comma | Token::RParen | Token::Eof);
            match opt.to_ascii_lowercase().as_str() {
                "analyze" | "analyse" => {
                    analyze = if has_value {
                        self.parse_explain_bool_opt(&opt)?
                    } else {
                        true
                    };
                }
                "verbose" | "costs" | "settings" | "generic_plan" | "buffers" | "wal"
                | "timing" | "summary" | "memory" => {
                    if has_value {
                        let _ = self.parse_explain_bool_opt(&opt)?;
                    }
                }
                "serialize" => {
                    if has_value {
                        match self.next() {
                            Token::Ident(s) | Token::StringLit(s)
                                if s.eq_ignore_ascii_case("none")
                                    || s.eq_ignore_ascii_case("text")
                                    || s.eq_ignore_ascii_case("binary") => {}
                            other => {
                                return Err(SqlError::syntax(format!(
                                    "invalid EXPLAIN option SERIALIZE value: {other:?}"
                                )));
                            }
                        }
                    }
                }
                "format" => match self.next() {
                    Token::Ident(s) | Token::StringLit(s)
                        if s.eq_ignore_ascii_case("text")
                            || s.eq_ignore_ascii_case("xml")
                            || s.eq_ignore_ascii_case("json")
                            || s.eq_ignore_ascii_case("yaml") => {}
                    other => {
                        return Err(SqlError::syntax(format!(
                            "invalid EXPLAIN option FORMAT value: {other:?}"
                        )));
                    }
                },
                _ => {
                    return Err(SqlError::syntax(format!(
                        "unrecognized EXPLAIN option \"{opt}\""
                    )));
                }
            }
            if !self.eat(&Token::Comma) {
                break;
            }
        }
        self.expect(&Token::RParen)?;
        Ok(analyze)
    }

    /// Boolean value following an `EXPLAIN (...)` flag such as `ANALYZE`.
    fn parse_explain_bool_opt(&mut self, opt: &str) -> SqlResult<bool> {
        match self.next() {
            Token::Ident(s) | Token::StringLit(s)
                if s.eq_ignore_ascii_case("false") || s.eq_ignore_ascii_case("off") || s == "0" =>
            {
                Ok(false)
            }
            Token::Ident(s) | Token::StringLit(s)
                if s.eq_ignore_ascii_case("true") || s.eq_ignore_ascii_case("on") || s == "1" =>
            {
                Ok(true)
            }
            Token::IntLit(0) => Ok(false),
            Token::IntLit(1) => Ok(true),
            other => Err(SqlError::syntax(format!(
                "{opt} requires a Boolean value, found {other:?}"
            ))),
        }
    }

    fn is_kw(&self, kw: &str) -> bool {
        matches!(self.peek(), Token::Ident(s) if s.eq_ignore_ascii_case(kw))
    }

    fn is_kw_at(&self, offset: usize, kw: &str) -> bool {
        matches!(self.peek_at(offset), Token::Ident(s) if s.eq_ignore_ascii_case(kw))
    }

    fn eat_kw(&mut self, kw: &str) -> bool {
        if self.is_kw(kw) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn expect_kw(&mut self, kw: &str) -> SqlResult<()> {
        if self.eat_kw(kw) {
            Ok(())
        } else {
            Err(SqlError::syntax(format!(
                "expected keyword {kw}, found {:?}",
                self.peek()
            )))
        }
    }

    fn parse_ident(&mut self) -> SqlResult<String> {
        match self.next() {
            Token::Ident(s) => Ok(s.to_ascii_lowercase()),
            Token::QuotedIdent(s) => Ok(s),
            other => Err(SqlError::syntax(format!(
                "expected identifier, found {other:?}"
            ))),
        }
    }

    fn parse_object_name(&mut self) -> SqlResult<(Option<String>, String)> {
        let first = self.parse_ident()?;
        if self.eat(&Token::Dot) {
            let second = self.parse_ident()?;
            Ok((Some(first), second))
        } else {
            Ok((None, first))
        }
    }

    fn parse_analyze(&mut self) -> SqlResult<Statement> {
        let mut verbose = false;
        if self.eat(&Token::LParen) {
            loop {
                if self.eat(&Token::RParen) {
                    break;
                }
                let opt = self.parse_ident()?.to_ascii_uppercase();
                let flag = self.parse_optional_bool_option()?;
                if opt == "VERBOSE" {
                    verbose = flag.unwrap_or(true);
                }
                if !self.eat(&Token::Comma) {
                    self.expect(&Token::RParen)?;
                    break;
                }
            }
        } else if self.eat_kw("VERBOSE") {
            verbose = true;
        }
        let targets = self.parse_analyze_targets()?;
        Ok(Statement::Analyze { verbose, targets })
    }

    fn parse_vacuum(&mut self) -> SqlResult<Statement> {
        let mut analyze = false;
        let mut verbose = false;
        if self.eat(&Token::LParen) {
            loop {
                if self.eat(&Token::RParen) {
                    break;
                }
                let opt = self.parse_ident()?.to_ascii_uppercase();
                let flag = self.parse_optional_bool_option()?;
                match opt.as_str() {
                    "ANALYZE" | "ANALYSE" => analyze = flag.unwrap_or(true),
                    "VERBOSE" => verbose = flag.unwrap_or(true),
                    _ => {}
                }
                if !self.eat(&Token::Comma) {
                    self.expect(&Token::RParen)?;
                    break;
                }
            }
        } else {
            loop {
                if self.eat_kw("FULL") || self.eat_kw("FREEZE") {
                    continue;
                }
                if self.eat_kw("VERBOSE") {
                    verbose = true;
                    continue;
                }
                if self.eat_kw("ANALYZE") || self.eat_kw("ANALYSE") {
                    analyze = true;
                    continue;
                }
                break;
            }
        }
        let targets = self.parse_analyze_targets()?;
        if analyze {
            Ok(Statement::VacuumAnalyze { verbose, targets })
        } else {
            Ok(Statement::Vacuum)
        }
    }

    /// Parse an optional option argument inside `ANALYZE (...)` / `VACUUM (...)`.
    /// Returns `Some(bool)` for boolean arguments, `None` when omitted or non-boolean.
    fn parse_optional_bool_option(&mut self) -> SqlResult<Option<bool>> {
        if matches!(self.peek(), Token::Comma | Token::RParen | Token::Eof) {
            return Ok(None);
        }
        if self.eat_kw("TRUE") || self.eat_kw("ON") {
            return Ok(Some(true));
        }
        if self.eat_kw("FALSE") || self.eat_kw("OFF") {
            return Ok(Some(false));
        }
        // Accept numeric/string/ident arguments like `BUFFER_USAGE_LIMIT '256MB'`, `PARALLEL 2`,
        // or string boolean literals like `ANALYZE 'false'`.
        match self.next() {
            Token::IntLit(1) => Ok(Some(true)),
            Token::IntLit(0) => Ok(Some(false)),
            Token::StringLit(s) => match s.trim().to_ascii_lowercase().as_str() {
                "true" | "t" | "on" | "1" | "yes" | "y" => Ok(Some(true)),
                "false" | "f" | "off" | "0" | "no" | "n" => Ok(Some(false)),
                _ => Ok(None),
            },
            _ => Ok(None),
        }
    }

    fn parse_analyze_targets(&mut self) -> SqlResult<Vec<AnalyzeTarget>> {
        let mut targets = Vec::new();
        if self.at_eof() || matches!(self.peek(), Token::Semi) {
            return Ok(targets);
        }
        loop {
            let _ = self.eat_kw("ONLY");
            let (schema, table) = self.parse_object_name()?;
            let _ = self.eat(&Token::Star);
            let mut columns = Vec::new();
            if self.eat(&Token::LParen) {
                loop {
                    columns.push(self.parse_ident()?);
                    if !self.eat(&Token::Comma) {
                        break;
                    }
                }
                self.expect(&Token::RParen)?;
            }
            targets.push(AnalyzeTarget {
                schema,
                table,
                columns,
            });
            if !self.eat(&Token::Comma) {
                break;
            }
        }
        Ok(targets)
    }

    fn parse_reindex(&mut self) -> SqlResult<Statement> {
        let mut concurrently = false;
        let mut verbose = false;
        let mut tablespace = None;
        let mut seen_concurrently = false;
        let mut seen_verbose = false;
        let mut seen_tablespace = false;

        if self.eat(&Token::LParen) {
            loop {
                // `parse_ident` lowercases unquoted identifiers and preserves quoted case,
                // matching PostgreSQL's case-sensitive matching for quoted option names.
                let opt = self.parse_ident()?;
                match opt.as_str() {
                    "verbose" => {
                        if seen_verbose {
                            return Err(SqlError::syntax("conflicting or redundant options"));
                        }
                        seen_verbose = true;
                        verbose = self.parse_reindex_bool_option("VERBOSE")?;
                    }
                    "concurrently" => {
                        if seen_concurrently {
                            return Err(SqlError::syntax("conflicting or redundant options"));
                        }
                        seen_concurrently = true;
                        concurrently = self.parse_reindex_bool_option("CONCURRENTLY")?;
                    }
                    "tablespace" => {
                        if seen_tablespace {
                            return Err(SqlError::syntax("conflicting or redundant options"));
                        }
                        seen_tablespace = true;
                        let ts = match self.peek() {
                            Token::Ident(_) | Token::QuotedIdent(_) => self.parse_ident()?,
                            Token::StringLit(_) => match self.next() {
                                Token::StringLit(s) => s,
                                _ => unreachable!(),
                            },
                            other => {
                                return Err(SqlError::syntax(format!(
                                    "TABLESPACE requires a tablespace name, found {other:?}"
                                )));
                            }
                        };
                        if ts.is_empty() {
                            return Err(SqlError::syntax(
                                "TABLESPACE requires a non-empty tablespace name",
                            ));
                        }
                        tablespace = Some(ts);
                    }
                    _ => {
                        return Err(SqlError::syntax(format!(
                            "unrecognized REINDEX option \"{opt}\""
                        )));
                    }
                }
                if !self.eat(&Token::Comma) {
                    self.expect(&Token::RParen)?;
                    break;
                }
            }
        }

        enum Kind {
            Index,
            Table,
            Schema,
            Database,
        }
        let kind = if self.eat_kw("INDEX") {
            Kind::Index
        } else if self.eat_kw("TABLE") {
            Kind::Table
        } else if self.eat_kw("SCHEMA") {
            Kind::Schema
        } else if self.eat_kw("DATABASE") {
            Kind::Database
        } else {
            return Err(SqlError::syntax(format!(
                "expected INDEX, TABLE, SCHEMA, or DATABASE after REINDEX, found {:?}",
                self.peek()
            )));
        };

        if self.eat_kw("CONCURRENTLY") {
            if seen_concurrently {
                return Err(SqlError::syntax("conflicting or redundant options"));
            }
            concurrently = true;
        }

        let target = match kind {
            Kind::Index => {
                let (schema, name) = self.parse_object_name()?;
                ReindexTarget::Index { schema, name }
            }
            Kind::Table => {
                let (schema, name) = self.parse_object_name()?;
                ReindexTarget::Table { schema, name }
            }
            Kind::Schema => ReindexTarget::Schema(self.parse_ident()?),
            Kind::Database => ReindexTarget::Database(self.parse_ident()?),
        };

        Ok(Statement::Reindex {
            target,
            concurrently,
            verbose,
            tablespace,
        })
    }

    fn parse_reindex_bool_option(&mut self, opt: &str) -> SqlResult<bool> {
        if matches!(self.peek(), Token::Comma | Token::RParen) {
            return Ok(true);
        }
        match self.next() {
            Token::Ident(s) if s.eq_ignore_ascii_case("TRUE") || s.eq_ignore_ascii_case("ON") => {
                Ok(true)
            }
            Token::Ident(s) if s.eq_ignore_ascii_case("FALSE") || s.eq_ignore_ascii_case("OFF") => {
                Ok(false)
            }
            Token::IntLit(1) => Ok(true),
            Token::IntLit(0) => Ok(false),
            Token::StringLit(s) => match s.trim().to_ascii_lowercase().as_str() {
                "true" | "t" | "on" | "1" | "yes" | "y" => Ok(true),
                "false" | "f" | "off" | "0" | "no" | "n" => Ok(false),
                _ => Err(SqlError::syntax(format!("{opt} requires a Boolean value"))),
            },
            _ => Err(SqlError::syntax(format!("{opt} requires a Boolean value"))),
        }
    }

    fn parse_string_lit(&mut self) -> SqlResult<String> {
        match self.next() {
            Token::StringLit(s) => Ok(s),
            Token::Ident(s) => Ok(s),
            other => Err(SqlError::syntax(format!(
                "expected string literal, found {other:?}"
            ))),
        }
    }

    fn parse_statement(&mut self) -> SqlResult<Statement> {
        self.nested(Self::parse_statement_inner)
    }

    /// Branches are managed outside SQL so a connection can never leave its own branch.
    /// Reject the old branch commands explicitly: several of them (`SHOW BRANCHES`,
    /// `RESET BRANCH x`, `BEGIN SPECULATIVE`) would otherwise parse as ordinary Postgres statements.
    fn reject_branch_sql(&self) -> SqlResult<()> {
        const REMOVED: &[(&str, &str)] = &[
            ("CREATE", "BRANCH"),
            ("DROP", "BRANCH"),
            ("USE", "BRANCH"),
            ("RESET", "BRANCH"),
            ("DIFF", "BRANCH"),
            ("MERGE", "BRANCH"),
            ("SHOW", "BRANCHES"),
            ("SHOW", "COMMITS"),
            ("SHOW", "SNAPSHOTS"),
            ("CREATE", "SNAPSHOT"),
            ("DROP", "SNAPSHOT"),
            ("RESTORE", "SNAPSHOT"),
            ("BEGIN", "SPECULATIVE"),
            ("START", "SPECULATIVE"),
            ("COMMIT", "MERGE"),
            ("END", "MERGE"),
        ];
        match REMOVED
            .iter()
            .find(|(a, b)| self.is_kw(a) && self.is_kw_at(1, b))
        {
            Some((a, b)) => Err(SqlError::feature_not_supported(format!(
                "{a} {b} is not available in SQL; manage branches with the `kvistdb branch` \
                 command, the REST API or the dashboard"
            ))),
            None => Ok(()),
        }
    }

    fn parse_statement_inner(&mut self) -> SqlResult<Statement> {
        self.reject_branch_sql()?;
        if self.is_kw("WITH") {
            return self.parse_with_statement();
        }
        if self.is_kw("SELECT") || self.is_kw("VALUES") || matches!(self.peek(), Token::LParen) {
            return self.parse_top_level_query(Vec::new(), false);
        }
        if self.eat_kw("CREATE") {
            return self.parse_create();
        }
        if self.eat_kw("DROP") {
            return self.parse_drop();
        }
        if self.eat_kw("ALTER") {
            return self.parse_alter();
        }
        if self.eat_kw("REFRESH") {
            self.expect_kw("MATERIALIZED")?;
            self.expect_kw("VIEW")?;
            let concurrently = self.eat_kw("CONCURRENTLY");
            let (schema, name) = self.parse_object_name()?;
            let with_data = if self.eat_kw("WITH") {
                let no_data = self.eat_kw("NO");
                self.expect_kw("DATA")?;
                !no_data
            } else {
                true
            };
            return Ok(Statement::RefreshMaterializedView {
                schema,
                name,
                concurrently,
                with_data,
            });
        }
        if self.eat_kw("INSERT") {
            return Ok(Statement::Insert(self.parse_insert(Vec::new(), false)?));
        }
        if self.eat_kw("UPDATE") {
            return Ok(Statement::Update(self.parse_update(Vec::new(), false)?));
        }
        if self.eat_kw("DELETE") {
            return Ok(Statement::Delete(self.parse_delete(Vec::new(), false)?));
        }
        if self.eat_kw("MERGE") {
            return Ok(Statement::Merge(Box::new(
                self.parse_merge(Vec::new(), false)?,
            )));
        }
        if self.eat_kw("TRUNCATE") {
            let _ = self.eat_kw("TABLE");
            let mut tables = Vec::new();
            loop {
                tables.push(self.parse_object_name()?);
                if !self.eat(&Token::Comma) {
                    break;
                }
            }
            let restart_identity = self.eat_kw("RESTART");
            if restart_identity || self.eat_kw("CONTINUE") {
                self.expect_kw("IDENTITY")?;
            }
            let cascade = self.eat_kw("CASCADE");
            let _ = !cascade && self.eat_kw("RESTRICT");
            return Ok(Statement::Truncate {
                tables,
                cascade,
                restart_identity,
            });
        }
        if self.eat_kw("COPY") {
            return self.parse_copy();
        }
        if self.eat_kw("CALL") {
            return self.parse_call();
        }
        if self.eat_kw("DO") {
            return self.parse_do();
        }
        if self.eat_kw("LOCK") {
            return self.parse_lock();
        }
        if self.eat_kw("VACUUM") {
            return self.parse_vacuum();
        }
        if self.eat_kw("ANALYZE") || self.eat_kw("ANALYSE") {
            return self.parse_analyze();
        }
        if self.eat_kw("REINDEX") {
            return self.parse_reindex();
        }
        if self.eat_kw("BEGIN") || self.eat_kw("START") {
            let _ = self.eat_kw("TRANSACTION") || self.eat_kw("WORK");
            let mut isolation: Option<IsolationLevel> = None;
            let mut read_only: Option<bool> = None;
            while !self.at_eof() && !matches!(self.peek(), Token::Semi) {
                if self.eat_kw("ISOLATION") {
                    let _ = self.eat_kw("LEVEL");
                    if self.eat_kw("SERIALIZABLE") {
                        isolation = Some(IsolationLevel::Serializable);
                    } else if self.eat_kw("REPEATABLE") {
                        let _ = self.eat_kw("READ");
                        isolation = Some(IsolationLevel::RepeatableRead);
                    } else if self.eat_kw("READ") {
                        let _ = self.eat_kw("COMMITTED") || self.eat_kw("UNCOMMITTED");
                        isolation = Some(IsolationLevel::ReadCommitted);
                    }
                } else if self.eat_kw("READ") {
                    if self.eat_kw("ONLY") {
                        read_only = Some(true);
                    } else if self.eat_kw("WRITE") {
                        read_only = Some(false);
                    }
                } else {
                    self.next();
                }
            }
            return Ok(Statement::Begin {
                isolation,
                read_only,
            });
        }
        if self.eat_kw("COMMIT") || self.eat_kw("END") {
            let _ = self.eat_kw("TRANSACTION") || self.eat_kw("WORK");
            return Ok(Statement::Commit);
        }
        if self.eat_kw("ROLLBACK") || self.eat_kw("ABORT") {
            let _ = self.eat_kw("TRANSACTION") || self.eat_kw("WORK");
            if self.eat_kw("TO") {
                let _ = self.eat_kw("SAVEPOINT");
                let sp = self.parse_ident()?;
                return Ok(Statement::Rollback {
                    to_savepoint: Some(sp),
                });
            }
            return Ok(Statement::Rollback { to_savepoint: None });
        }
        if self.eat_kw("LISTEN") {
            let channel = self.parse_ident()?;
            return Ok(Statement::Listen { channel });
        }
        if self.eat_kw("UNLISTEN") {
            let channel = if self.eat(&Token::Star) {
                None
            } else {
                Some(self.parse_ident()?)
            };
            return Ok(Statement::Unlisten { channel });
        }
        if self.eat_kw("NOTIFY") {
            let channel = self.parse_ident()?;
            let payload = if self.eat(&Token::Comma) {
                Some(self.parse_string_lit()?)
            } else {
                None
            };
            return Ok(Statement::Notify { channel, payload });
        }
        if self.eat_kw("SAVEPOINT") {
            let sp = self.parse_ident()?;
            return Ok(Statement::Savepoint(sp));
        }
        if self.eat_kw("RELEASE") {
            let _ = self.eat_kw("SAVEPOINT");
            let sp = self.parse_ident()?;
            return Ok(Statement::ReleaseSavepoint(sp));
        }
        if self.eat_kw("SET") {
            if self.eat_kw("CONSTRAINTS") {
                let names = if self.eat_kw("ALL") {
                    Vec::new()
                } else {
                    let mut names = vec![self.parse_object_name()?];
                    while self.eat(&Token::Comma) {
                        names.push(self.parse_object_name()?);
                    }
                    names
                };
                let deferred = if self.eat_kw("DEFERRED") {
                    true
                } else {
                    self.expect_kw("IMMEDIATE")?;
                    false
                };
                return Ok(Statement::SetConstraints { names, deferred });
            }
            let is_local = if self.eat_kw("LOCAL") {
                true
            } else {
                let _ = self.eat_kw("SESSION");
                false
            };
            let mut name = self.parse_ident()?;
            if self.eat(&Token::Dot) {
                let part = self.parse_ident()?;
                name = format!("{name}.{part}");
            }
            let is_time_zone = name.eq_ignore_ascii_case("time") && self.eat_kw("ZONE");
            let is_encoding = name.eq_ignore_ascii_case("names");
            if is_time_zone {
                name = "timezone".into();
            } else if is_encoding {
                name = "client_encoding".into();
            }
            if is_time_zone && self.eat_kw("LOCAL")
                || is_encoding && (self.at_eof() || matches!(self.peek(), Token::Semi))
            {
                return Ok(Statement::Set {
                    name,
                    value: "default".into(),
                    is_local,
                });
            }
            let _ = !is_time_zone && (self.eat(&Token::Eq) || self.eat_kw("TO"));
            let mut val_parts = Vec::new();
            // `SET timezone = 'interval 1'` is not the same.
            if is_time_zone
                && self.is_kw("INTERVAL")
                && let Some(Token::StringLit(interval)) = self.tokens.get(self.pos + 1)
            {
                val_parts.push(format!("INTERVAL '{interval}'"));
                self.pos += 2;
            }
            while !self.at_eof() && !matches!(self.peek(), Token::Semi) {
                match self.next() {
                    Token::StringLit(s) | Token::Ident(s) | Token::QuotedIdent(s) => {
                        val_parts.push(s)
                    }
                    Token::IntLit(i) => val_parts.push(i.to_string()),
                    Token::FloatLit(f) => val_parts.push(f.to_string()),
                    Token::NumericLit(n) => val_parts.push(n),
                    Token::Minus => {
                        let number = match self.peek() {
                            Token::IntLit(i) => i.to_string(),
                            Token::FloatLit(f) => f.to_string(),
                            Token::NumericLit(n) => n.clone(),
                            _ => String::new(),
                        };
                        if !number.is_empty() {
                            self.next();
                        }
                        val_parts.push(format!("-{number}"));
                    }
                    // As in `a, b`.
                    Token::Comma => match val_parts.last_mut() {
                        Some(last) => last.push(','),
                        None => val_parts.push(",".into()),
                    },
                    _ => {}
                }
            }
            return Ok(Statement::Set {
                name,
                value: val_parts.join(" ").replace(" ,", ","),
                is_local,
            });
        }
        if self.eat_kw("SHOW") {
            let mut name = self.parse_ident()?;
            if self.eat(&Token::Dot) {
                let part = self.parse_ident()?;
                name = format!("{name}.{part}");
            } else if name.eq_ignore_ascii_case("time") && self.eat_kw("ZONE") {
                name = "timezone".into();
            } else if name.eq_ignore_ascii_case("transaction") && self.eat_kw("ISOLATION") {
                self.expect_kw("LEVEL")?;
                name = "transaction_isolation".into();
            }
            return Ok(Statement::Show { name });
        }
        if self.eat_kw("EXPLAIN") {
            let analyze =
                if matches!(self.peek(), Token::LParen) && !self.starts_parenthesized_query() {
                    self.next();
                    self.parse_explain_options()?
                } else {
                    let analyze = self.eat_kw("ANALYZE") || self.eat_kw("ANALYSE");
                    let _ = self.eat_kw("VERBOSE");
                    analyze
                };
            let inner = self.parse_statement()?;
            return Ok(Statement::Explain {
                analyze,
                inner: Box::new(inner),
            });
        }
        if self.eat_kw("RESET") {
            if !self.is_kw("ALL") {
                let mut name = self.parse_ident()?;
                if self.eat(&Token::Dot) {
                    name = format!("{name}.{}", self.parse_ident()?);
                } else if name.eq_ignore_ascii_case("time") && self.eat_kw("ZONE") {
                    name = "timezone".into();
                }
                return Ok(Statement::Set {
                    name,
                    value: "default".into(),
                    is_local: false,
                });
            }
            self.next();
            return Ok(Statement::ResetAll);
        }
        if self.eat_kw("PREPARE") {
            return self.parse_prepare();
        }
        if self.eat_kw("EXECUTE") {
            return self.parse_execute();
        }
        if self.eat_kw("DEALLOCATE") {
            let _ = self.eat_kw("PREPARE");
            return Ok(Statement::Deallocate(match self.eat_kw("ALL") {
                true => None,
                false => {
                    let name = self.parse_ident()?;
                    if name.is_empty() {
                        return Err(SqlError::syntax(
                            "zero-length delimited identifier at or near \"\\\"\\\"\"",
                        ));
                    }
                    Some(name)
                }
            }));
        }
        if self.is_kw("DISCARD") && self.is_kw_at(1, "ALL") {
            self.next();
            self.next();
            return Ok(Statement::DiscardAll);
        }
        if self.is_kw("DISCARD") && self.is_kw_at(1, "PLANS") {
            self.next();
            self.next();
            return Ok(Statement::DiscardPlans);
        }
        if self.is_kw("COMMENT")
            && self.is_kw_at(1, "ON")
            && [
                "TABLE",
                "COLUMN",
                "INDEX",
                "SEQUENCE",
                "VIEW",
                "MATERIALIZED",
                "TYPE",
                "DOMAIN",
                "SCHEMA",
                "FUNCTION",
                "PROCEDURE",
                "ROUTINE",
            ]
            .iter()
            .any(|k| self.is_kw_at(2, k))
        {
            return self.parse_comment();
        }
        // Gracefully ignore harmless Postgres session/metadata commands
        if self.eat_kw("DISCARD")
            || self.eat_kw("LISTEN")
            || self.eat_kw("UNLISTEN")
            || self.eat_kw("COMMENT")
            || self.eat_kw("GRANT")
            || self.eat_kw("REVOKE")
        {
            while !self.at_eof() && !matches!(self.peek(), Token::Semi) {
                self.next();
            }
            return Ok(Statement::Empty);
        }

        Err(SqlError::syntax(format!(
            "unexpected token at start of statement: {:?}",
            self.peek()
        )))
    }

    fn parse_comment(&mut self) -> SqlResult<Statement> {
        self.expect_kw("COMMENT")?;
        self.expect_kw("ON")?;
        let mut kind = self.parse_ident()?;
        if kind == "materialized" {
            self.expect_kw("VIEW")?;
            kind.push_str(" view");
        }
        let (mut schema, mut name) = self.parse_object_name()?;
        let target = match kind.as_str() {
            "schema" => {
                if schema.is_some() {
                    return Err(SqlError::syntax(
                        "improper schema name (too many dotted names)",
                    ));
                }
                CommentTarget::Schema(name)
            }
            "type" | "domain" => CommentTarget::Type {
                schema,
                name,
                domain: kind == "domain",
            },
            "function" | "procedure" | "routine" => {
                let args = if self.eat(&Token::LParen) {
                    Some(self.parse_function_args()?)
                } else {
                    None
                };
                let kind = match kind.as_str() {
                    "function" => Some(FunctionKind::Function),
                    "procedure" => Some(FunctionKind::Procedure),
                    _ => None,
                };
                CommentTarget::Function(kind, FunctionRef { schema, name, args })
            }
            _ => {
                let column = if kind != "column" {
                    None
                } else if self.eat(&Token::Dot) {
                    Some(self.parse_ident()?)
                } else {
                    let table = schema
                        .take()
                        .ok_or_else(|| SqlError::syntax("expected table.column"))?;
                    Some(std::mem::replace(&mut name, table))
                };
                CommentTarget::Relation {
                    kind,
                    schema,
                    name,
                    column,
                }
            }
        };
        self.expect_kw("IS")?;
        let comment = if self.eat_kw("NULL") {
            None
        } else {
            Some(self.parse_string_lit()?).filter(|s| !s.is_empty())
        };
        Ok(Statement::Comment { target, comment })
    }

    fn parse_prepare(&mut self) -> SqlResult<Statement> {
        let name = self.parse_ident()?;
        if name.is_empty() {
            return Err(SqlError::syntax(
                "zero-length delimited identifier at or near \"\\\"\\\"\"",
            ));
        }
        let mut param_types = Vec::new();
        if self.eat(&Token::LParen) {
            loop {
                let (
                    data_type,
                    is_serial,
                    numeric_precision,
                    numeric_scale,
                    type_name,
                    char_max_length,
                ) = self.parse_data_type_detailed()?;
                param_types.push(PreparedParamType {
                    data_type,
                    is_serial,
                    numeric_precision,
                    numeric_scale,
                    type_name,
                    char_max_length,
                });
                if !self.eat(&Token::Comma) {
                    break;
                }
            }
            self.expect(&Token::RParen)?;
        }
        self.expect_kw("AS")?;
        let stmt = self.parse_statement()?;
        if !matches!(
            stmt,
            Statement::Query(_)
                | Statement::Insert(_)
                | Statement::Update(_)
                | Statement::Delete(_)
                | Statement::Merge(_)
        ) {
            return Err(SqlError::syntax(
                "PREPARE only supports SELECT, INSERT, UPDATE, DELETE, VALUES, and MERGE statements",
            ));
        }
        Ok(Statement::Prepare(Box::new(PrepareStmt {
            name,
            param_types,
            stmt,
            sql: String::new(),
        })))
    }

    fn parse_execute(&mut self) -> SqlResult<Statement> {
        let name = self.parse_ident()?;
        if name.is_empty() {
            return Err(SqlError::syntax(
                "zero-length delimited identifier at or near \"\\\"\\\"\"",
            ));
        }
        let mut args = Vec::new();
        if self.eat(&Token::LParen) {
            loop {
                args.push(self.parse_expr()?);
                if !self.eat(&Token::Comma) {
                    break;
                }
            }
            self.expect(&Token::RParen)?;
        }
        Ok(Statement::Execute { name, args })
    }

    fn parse_with_clauses(&mut self) -> SqlResult<(Vec<Cte>, bool)> {
        let mut with = Vec::new();
        let mut recursive = false;
        if self.eat_kw("WITH") {
            recursive = self.eat_kw("RECURSIVE");
            loop {
                let name = self.parse_ident()?;
                let columns = if matches!(self.peek(), Token::LParen) {
                    self.parse_ident_list()?
                } else {
                    Vec::new()
                };
                self.expect_kw("AS")?;
                let materialized = self.eat_kw("MATERIALIZED");
                let _ = !materialized && self.eat_kw("NOT") && self.eat_kw("MATERIALIZED");
                self.expect(&Token::LParen)?;
                let body = if self.eat_kw("INSERT") {
                    CteBody::Insert(Box::new(self.parse_insert(Vec::new(), false)?))
                } else if self.eat_kw("UPDATE") {
                    CteBody::Update(Box::new(self.parse_update(Vec::new(), false)?))
                } else if self.eat_kw("DELETE") {
                    CteBody::Delete(Box::new(self.parse_delete(Vec::new(), false)?))
                } else {
                    CteBody::Query(Box::new(self.parse_query()?))
                };
                self.expect(&Token::RParen)?;
                with.push(Cte {
                    name,
                    columns,
                    body,
                    materialized,
                });
                if !self.eat(&Token::Comma) {
                    break;
                }
            }
        }
        Ok((with, recursive))
    }

    fn parse_with_statement(&mut self) -> SqlResult<Statement> {
        let (with, recursive) = self.parse_with_clauses()?;
        if self.eat_kw("INSERT") {
            return Ok(Statement::Insert(self.parse_insert(with, recursive)?));
        }
        if self.eat_kw("UPDATE") {
            return Ok(Statement::Update(self.parse_update(with, recursive)?));
        }
        if self.eat_kw("DELETE") {
            return Ok(Statement::Delete(self.parse_delete(with, recursive)?));
        }
        if self.eat_kw("MERGE") {
            return Ok(Statement::Merge(Box::new(
                self.parse_merge(with, recursive)?,
            )));
        }
        self.parse_top_level_query(with, recursive)
    }

    fn parse_top_level_query(&mut self, with: Vec<Cte>, recursive: bool) -> SqlResult<Statement> {
        let allow_into = self.is_kw("SELECT");
        let prev = self.select_into.take();
        if allow_into {
            self.select_into = Some(None);
        }
        let res = self.nested(|p| p.parse_query_after_with(with, recursive));
        let into = self.select_into.take().flatten();
        self.select_into = prev;
        let mut query = res?;
        show_regclasses(&mut query);
        if let Some((schema, name)) = into {
            Ok(Statement::CreateTableAs(CreateTableAsStmt {
                schema,
                name,
                if_not_exists: false,
                columns: Vec::new(),
                query: Box::new(query),
                with_data: true,
            }))
        } else {
            Ok(Statement::Query(query))
        }
    }

    fn parse_create(&mut self) -> SqlResult<Statement> {
        if self.eat_kw("DATABASE") {
            let if_not_exists = self.parse_if_not_exists()?;
            let name = self.parse_ident()?;
            let mut template = None;
            let _ = self.eat_kw("WITH");
            while !self.at_eof() && !matches!(self.peek(), Token::Semi) {
                if self.eat_kw("TEMPLATE") {
                    let _ = self.eat(&Token::Eq);
                    template = Some(self.parse_ident()?);
                } else {
                    self.next();
                }
            }
            return Ok(Statement::CreateDatabase {
                name,
                if_not_exists,
                template,
            });
        }
        let unique = self.eat_kw("UNIQUE");
        if self.eat_kw("INDEX") {
            let concurrently = self.eat_kw("CONCURRENTLY");
            let if_not_exists = self.parse_if_not_exists()?;
            let name = if self.is_kw("ON") {
                String::new()
            } else {
                self.parse_ident()?
            };
            self.expect_kw("ON")?;
            let (schema, table) = self.parse_object_name()?;
            let mut method = IndexMethod::BTree;
            let mut access_method = None;
            if self.eat_kw("USING") {
                let m = self.parse_ident()?;
                method = match m.as_str() {
                    "btree" => IndexMethod::BTree,
                    "gin" => IndexMethod::Gin,
                    // Queries give the same results with a B-Tree, only faster.
                    "brin" => {
                        access_method = Some(m.clone());
                        IndexMethod::BTree
                    }
                    // The same inverted index. The keys decide below if it can stand in for these.
                    "gist" | "rum" => {
                        access_method = Some(m.clone());
                        IndexMethod::Gin
                    }
                    "bm25" | "fts" => IndexMethod::Bm25,
                    "hnsw" | "ivfflat" | "vector" => IndexMethod::Hnsw,
                    other => {
                        return Err(SqlError::feature_not_supported(format!(
                            "unsupported index method: {other}"
                        )));
                    }
                };
            }
            self.expect(&Token::LParen)?;
            let mut columns = Vec::new();
            let mut expressions = Vec::new();
            let mut has_non_col_expr = false;
            let mut metric = VectorMetric::default();
            let mut operator_classes = Vec::new();
            loop {
                let expr = self.parse_expr()?;
                match &expr {
                    Expr::Identifier(c) => columns.push(c.clone()),
                    _ => {
                        has_non_col_expr = true;
                    }
                }
                expressions.push(expr);
                // Consume optional ASC/DESC/NULLS FIRST|LAST/COLLATE/opclass
                let mut class = String::new();
                while !matches!(self.peek(), Token::Comma | Token::RParen | Token::Eof) {
                    match self.next() {
                        Token::Ident(word) if word.to_ascii_lowercase().ends_with("_ops") => {
                            class = word.to_ascii_lowercase();
                        }
                        Token::QuotedIdent(word) if word.ends_with("_ops") => class = word,
                        // Options of the class, like `gist_trgm_ops (siglen = 32)`.
                        Token::LParen => {
                            while !self.eat(&Token::RParen) && !self.at_eof() {
                                self.next();
                            }
                        }
                        _ => {}
                    }
                }
                if method == IndexMethod::Hnsw && !class.is_empty() {
                    metric = VectorMetric::from_operator_class(&class)?;
                }
                let method_name = access_method.as_deref().unwrap_or(method.name());
                if is_trigram_class(&class) && class != format!("{method_name}_trgm_ops") {
                    return Err(SqlError::Pg {
                        code: "42704",
                        message: format!(
                            "operator class \"{class}\" does not exist for access method \"{method_name}\""
                        ),
                    });
                }
                operator_classes.push(class);
                if !self.eat(&Token::Comma) {
                    break;
                }
            }
            self.expect(&Token::RParen)?;
            if !has_non_col_expr {
                expressions.clear();
            } else {
                columns.clear();
            }
            if access_method.as_deref() == Some("gist")
                && !operator_classes.iter().all(|c| is_trigram_class(c))
            {
                if operator_classes.iter().any(|c| is_trigram_class(c)) {
                    return Err(SqlError::feature_not_supported(
                        "gist indexes with gist_trgm_ops for only some of their columns",
                    ));
                }
                // Only spatial types have this one.
                access_method = None;
                method = IndexMethod::Gist;
            }
            if method != IndexMethod::Gin || operator_classes.iter().all(String::is_empty) {
                operator_classes.clear();
            }
            let mut include = self.parse_include()?;
            // With `gist_trgm_ops` these are `gin` indexes here, which cannot have any.
            if access_method.as_deref() == Some("gist") {
                include.clear();
            }
            let method_name = access_method.as_deref().unwrap_or(method.name());
            if !include.is_empty() && !matches!(method_name, "btree" | "gist") {
                return Err(SqlError::feature_not_supported(format!(
                    "access method \"{method_name}\" does not support included columns"
                )));
            }
            let nulls_not_distinct = self.parse_nulls_not_distinct()?;
            // Storage parameters
            if self.eat_kw("WITH") {
                self.skip_type_modifiers();
            }
            if self.eat_kw("TABLESPACE") {
                let _ = self.parse_ident();
            }
            let where_clause = if self.eat_kw("WHERE") {
                Some(self.parse_expr()?)
            } else {
                None
            };
            return Ok(Statement::CreateIndex(CreateIndexStmt {
                schema,
                name,
                table,
                columns,
                expressions,
                include,
                nulls_not_distinct,
                where_clause,
                unique,
                if_not_exists,
                concurrently,
                method,
                metric,
                access_method,
                operator_classes,
            }));
        }
        if self.eat_kw("TEMP") || self.eat_kw("TEMPORARY") {
            return Err(SqlError::feature_not_supported(
                "TEMP / TEMPORARY relations are not supported",
            ));
        }
        let _ = self.eat_kw("UNLOGGED");
        if self.eat_kw("SCHEMA") {
            return self.parse_create_schema();
        }
        if self.eat_kw("EXTENSION") {
            return self.parse_create_extension();
        }
        if self.eat_kw("SEQUENCE") {
            let if_not_exists = self.parse_if_not_exists()?;
            let (schema, name) = self.parse_object_name()?;
            return Ok(Statement::CreateSequence {
                schema,
                name,
                if_not_exists,
                options: self.parse_sequence_options()?,
            });
        }
        if self.eat_kw("DOMAIN") {
            return self.parse_create_domain();
        }
        if self.eat_kw("TYPE") {
            let (schema, name) = self.parse_object_name()?;
            self.expect_kw("AS")?;
            if matches!(self.peek(), Token::LParen) {
                return self.parse_create_composite(schema, name);
            }
            self.expect_kw("ENUM")?;
            self.expect(&Token::LParen)?;
            let mut variants = Vec::new();
            while !matches!(self.peek(), Token::RParen | Token::Eof) {
                variants.push(self.parse_string_lit()?);
                if !self.eat(&Token::Comma) {
                    break;
                }
            }
            self.expect(&Token::RParen)?;
            return Ok(Statement::CreateEnum {
                schema,
                name,
                variants,
            });
        }
        let or_replace = if self.eat_kw("OR") {
            self.expect_kw("REPLACE")?;
            true
        } else {
            false
        };
        if self.eat_kw("MATERIALIZED") {
            if or_replace {
                return Err(SqlError::syntax(
                    "CREATE OR REPLACE MATERIALIZED VIEW is not supported",
                ));
            }
            self.expect_kw("VIEW")?;
            let if_not_exists = self.parse_if_not_exists()?;
            let (schema, name) = self.parse_object_name()?;
            let mut columns = Vec::new();
            if self.eat(&Token::LParen) {
                loop {
                    columns.push(self.parse_ident()?);
                    if !self.eat(&Token::Comma) {
                        break;
                    }
                }
                self.expect(&Token::RParen)?;
            }
            if self.eat_kw("USING") {
                let _ = self.parse_ident()?;
            }
            self.skip_table_storage_clauses();
            self.expect_kw("AS")?;
            let mut query = self.parse_query()?;
            show_regclasses(&mut query);
            let with_data = if self.eat_kw("WITH") {
                let no_data = self.eat_kw("NO");
                self.expect_kw("DATA")?;
                !no_data
            } else {
                true
            };
            return Ok(Statement::CreateMaterializedView(
                CreateMaterializedViewStmt {
                    schema,
                    name,
                    if_not_exists,
                    columns,
                    query: Box::new(query),
                    with_data,
                },
            ));
        }
        if self.eat_kw("VIEW") {
            let (schema, name) = self.parse_object_name()?;
            self.expect_kw("AS")?;
            let query = self.parse_query()?;
            return Ok(Statement::CreateView {
                schema,
                name,
                or_replace,
                query: Box::new(query),
            });
        }
        if self.eat_kw("FUNCTION") {
            return self.parse_create_function(FunctionKind::Function, or_replace);
        }
        if self.eat_kw("PROCEDURE") {
            return self.parse_create_function(FunctionKind::Procedure, or_replace);
        }
        if self.eat_kw("TRIGGER") {
            return self.parse_create_trigger(or_replace);
        }
        if self.eat_kw("POLICY") {
            if or_replace {
                return Err(SqlError::syntax(
                    "OR REPLACE is not supported for CREATE POLICY",
                ));
            }
            return self.parse_create_policy();
        }
        if self.eat_kw("CONSTRAINT") {
            self.expect_kw("TRIGGER")?;
            return Err(SqlError::feature_not_supported("CREATE CONSTRAINT TRIGGER"));
        }
        self.expect_kw("TABLE")?;
        let if_not_exists = self.parse_if_not_exists()?;
        let (schema, name) = self.parse_object_name()?;

        // Check for `CREATE TABLE [IF NOT EXISTS] <name> [(col, ...)] [WITH (...)] [TABLESPACE ...] AS <query> [WITH [NO] DATA]`
        if let Some(ctas_columns) = self.try_parse_ctas_header()? {
            self.expect_kw("AS")?;
            let mut query = self.parse_query()?;
            show_regclasses(&mut query);
            let with_data = if self.eat_kw("WITH") {
                let no_data = self.eat_kw("NO");
                self.expect_kw("DATA")?;
                !no_data
            } else {
                true
            };
            return Ok(Statement::CreateTableAs(CreateTableAsStmt {
                schema,
                name,
                if_not_exists,
                columns: ctas_columns,
                query: Box::new(query),
                with_data,
            }));
        }

        self.expect(&Token::LParen)?;

        let mut columns = Vec::new();
        let mut table_constraints = Vec::new();
        let mut likes = Vec::new();

        while !matches!(self.peek(), Token::RParen | Token::Eof) {
            if self.eat_kw("LIKE") {
                let (like_schema, like_table) = self.parse_object_name()?;
                let options = self.parse_like_options()?;
                likes.push(TableLike {
                    schema: like_schema,
                    table: like_table,
                    options,
                    insert_at: columns.len(),
                });
            } else if self.is_kw("CONSTRAINT")
                || self.is_kw("PRIMARY")
                || self.is_kw("UNIQUE")
                || self.is_kw("FOREIGN")
                || self.is_kw("CHECK")
            {
                table_constraints.push(self.parse_table_constraint()?);
            } else {
                let (column, constraints) = self.parse_column_def()?;
                columns.push(column);
                table_constraints.extend(constraints);
            }
            if !self.eat(&Token::Comma) {
                break;
            }
        }
        self.expect(&Token::RParen)?;
        self.skip_table_storage_clauses();

        Ok(Statement::CreateTable(CreateTableStmt {
            schema,
            name,
            if_not_exists,
            columns,
            table_constraints,
            likes,
        }))
    }

    /// Optional PostgreSQL storage clauses like `WITH (fillfactor = 100)` or `TABLESPACE ...`.
    fn skip_table_storage_clauses(&mut self) {
        if self.is_kw("WITH") && matches!(self.peek_at(1), Token::LParen) {
            self.next();
            self.next();
            let mut depth = 1usize;
            while !self.at_eof() && depth > 0 {
                match self.next() {
                    Token::LParen => depth += 1,
                    Token::RParen => depth -= 1,
                    _ => {}
                }
            }
        }
        if self.eat_kw("TABLESPACE") {
            let _ = self.parse_ident();
        }
    }

    /// If the upcoming tokens form the header of `CREATE TABLE ... [(col, ...)] [WITH (...)]
    /// [TABLESPACE ...] AS`, consume everything up to (but not including) `AS` and return the
    /// optional column name list. Otherwise restore `self.pos` and return `Ok(None)`.
    fn try_parse_ctas_header(&mut self) -> SqlResult<Option<Vec<String>>> {
        let saved = self.pos;
        if !matches!(self.peek(), Token::LParen) {
            self.skip_table_storage_clauses();
            if self.is_kw("AS") {
                return Ok(Some(Vec::new()));
            }
            self.pos = saved;
            return Ok(None);
        }
        self.next(); // consume '('
        if matches!(self.peek(), Token::RParen) {
            self.pos = saved;
            return Ok(None);
        }
        let mut cols = Vec::new();
        loop {
            let Ok(col) = self.parse_ident() else {
                self.pos = saved;
                return Ok(None);
            };
            cols.push(col);
            if self.eat(&Token::Comma) {
                continue;
            }
            if self.eat(&Token::RParen) {
                break;
            }
            self.pos = saved;
            return Ok(None);
        }
        self.skip_table_storage_clauses();
        if self.is_kw("AS") {
            Ok(Some(cols))
        } else {
            self.pos = saved;
            Ok(None)
        }
    }

    /// Parse zero or more `{ INCLUDING | EXCLUDING } <like_option>` clauses left-to-right.
    fn parse_like_options(&mut self) -> SqlResult<LikeOptions> {
        let mut opts = LikeOptions::default();
        while self.is_kw("INCLUDING") || self.is_kw("EXCLUDING") {
            let include = self.eat_kw("INCLUDING");
            if !include {
                self.expect_kw("EXCLUDING")?;
            }
            if self.eat_kw("DEFAULTS") {
                opts.defaults = include;
            } else if self.eat_kw("CONSTRAINTS") {
                opts.constraints = include;
            } else if self.eat_kw("INDEXES") {
                opts.indexes = include;
            } else if self.eat_kw("IDENTITY") {
                opts.identity = include;
            } else if self.eat_kw("GENERATED") {
                opts.generated = include;
            } else if self.eat_kw("ALL") {
                opts.defaults = include;
                opts.constraints = include;
                opts.indexes = include;
                opts.identity = include;
                opts.generated = include;
            } else if self.eat_kw("COMMENTS")
                || self.eat_kw("COMPRESSION")
                || self.eat_kw("STORAGE")
                || self.eat_kw("STATISTICS")
            {
                // Parsed cleanly as no-ops where Kvist does not store them separately.
            } else {
                return Err(self.syntax_error_here());
            }
        }
        Ok(opts)
    }

    fn syntax_error_here(&self) -> SqlError {
        match self.peek() {
            Token::Ident(word) | Token::QuotedIdent(word) => {
                SqlError::syntax(format!("syntax error at or near \"{word}\""))
            }
            other => SqlError::syntax(format!("unexpected token {other:?}")),
        }
    }

    /// What follows `CREATE SCHEMA`. There are no roles, so its owner only matters for its name.
    fn parse_create_schema(&mut self) -> SqlResult<Statement> {
        let if_not_exists = self.parse_if_not_exists()?;
        let mut name = None;
        if !self.is_kw("AUTHORIZATION") {
            name = Some(self.parse_ident()?);
        }
        if self.eat_kw("AUTHORIZATION") {
            let is_quoted = matches!(self.peek(), Token::QuotedIdent(_));
            let owner = self.parse_ident()?;
            let is_self = ["current_user", "session_user", "current_role"].contains(&&*owner);
            name = name.or(Some(match is_self && !is_quoted {
                true => "postgres".into(),
                false => owner,
            }));
        }
        let mut elements = Vec::new();
        while !self.at_eof() && !matches!(self.peek(), Token::Semi) {
            if self.is_kw("GRANT") {
                return Err(SqlError::feature_not_supported(
                    "GRANT is not supported in CREATE SCHEMA",
                ));
            }
            if !self.eat_kw("CREATE") {
                return Err(self.syntax_error_here());
            }
            let object = self.pos;
            let element = self.parse_create()?;
            if !matches!(
                element,
                Statement::CreateTable(_)
                    | Statement::CreateView { .. }
                    | Statement::CreateIndex(_)
                    | Statement::CreateSequence { .. }
                    | Statement::CreateTrigger(_)
            ) {
                self.pos = object;
                return Err(self.syntax_error_here());
            }
            elements.push(element);
        }
        if if_not_exists && !elements.is_empty() {
            return Err(SqlError::feature_not_supported(
                "CREATE SCHEMA IF NOT EXISTS cannot include schema elements",
            ));
        }
        Ok(Statement::CreateSchema {
            name: name.unwrap_or_default(),
            if_not_exists,
            elements,
        })
    }

    /// The fields in `CREATE TYPE name AS (a int, b text)`.
    fn parse_create_composite(
        &mut self,
        schema: Option<String>,
        name: String,
    ) -> SqlResult<Statement> {
        let fields = self.parse_col_def_list_or_empty()?;
        Ok(Statement::CreateComposite {
            schema,
            name,
            fields,
        })
    }

    /// `(col1 type1 [, col2 type2 ...])`, allowing empty `()` for `CREATE TYPE ... AS ()`.
    fn parse_col_def_list_or_empty(&mut self) -> SqlResult<Vec<RowField>> {
        self.expect(&Token::LParen)?;
        let mut fields = Vec::new();
        while !self.eat(&Token::RParen) {
            if !fields.is_empty() {
                self.expect(&Token::Comma)?;
            }
            fields.push(self.parse_row_field()?);
        }
        Ok(fields)
    }

    /// Non-empty `(col1 type1 [, col2 type2 ...])` for `FROM` function column-definition lists.
    fn parse_col_def_list(&mut self) -> SqlResult<Vec<RowField>> {
        self.expect(&Token::LParen)?;
        let mut fields = Vec::new();
        loop {
            fields.push(self.parse_row_field()?);
            if !self.eat(&Token::Comma) {
                break;
            }
        }
        self.expect(&Token::RParen)?;
        Ok(fields)
    }

    /// Either `(c1, c2)` (untyped column aliases) or `(c1 type1, c2 type2)` (typed column definitions).
    fn parse_col_alias_or_def_list(&mut self) -> SqlResult<(Vec<String>, Vec<RowField>)> {
        self.expect(&Token::LParen)?;
        let first_name = self.parse_ident()?;
        if matches!(self.peek(), Token::Comma | Token::RParen) {
            let mut aliases = vec![first_name];
            while self.eat(&Token::Comma) {
                aliases.push(self.parse_ident()?);
            }
            self.expect(&Token::RParen)?;
            return Ok((aliases, Vec::new()));
        }
        let mut fields = vec![self.parse_row_field_rest(first_name)?];
        while self.eat(&Token::Comma) {
            fields.push(self.parse_row_field()?);
        }
        self.expect(&Token::RParen)?;
        Ok((Vec::new(), fields))
    }

    fn parse_row_field(&mut self) -> SqlResult<RowField> {
        let name = self.parse_ident()?;
        self.parse_row_field_rest(name)
    }

    fn parse_row_field_rest(&mut self, name: String) -> SqlResult<RowField> {
        let (data_type, is_serial, numeric_precision, numeric_scale, type_name, char_max_length) =
            self.parse_data_type_detailed()?;
        if is_serial {
            return Err(SqlError::Pg {
                code: "42704",
                message: "type \"serial\" does not exist".into(),
            });
        }
        if self.eat_kw("COLLATE") {
            self.parse_object_name()?;
        }
        Ok(RowField {
            name,
            data_type,
            type_name,
            numeric_precision,
            numeric_scale,
            char_max_length,
        })
    }

    /// What follows `CREATE [OR REPLACE] FUNCTION` or `PROCEDURE`.
    fn parse_create_function(
        &mut self,
        kind: FunctionKind,
        or_replace: bool,
    ) -> SqlResult<Statement> {
        let invalid = |message: &str| SqlError::Pg {
            code: "42P13",
            message: message.into(),
        };
        let (schema, name) = self.parse_object_name()?;
        self.expect(&Token::LParen)?;
        let mut args = self.parse_function_args()?;
        let mut returns = None;
        if kind == FunctionKind::Function && self.eat_kw("RETURNS") {
            returns = Some(if self.eat_kw("TABLE") {
                self.expect(&Token::LParen)?;
                loop {
                    args.push(FunctionArg {
                        name: Some(self.parse_ident()?),
                        mode: FunctionArgMode::Table,
                        ty: self.parse_function_type()?,
                        default: None,
                    });
                    if !self.eat(&Token::Comma) {
                        break;
                    }
                }
                self.expect(&Token::RParen)?;
                FunctionReturns::SetOf(record_type())
            } else if self.eat_kw("SETOF") {
                FunctionReturns::SetOf(self.parse_function_type()?)
            } else {
                FunctionReturns::One(self.parse_function_type()?)
            });
        }
        let mut options = FunctionOptions::default();
        let mut current_settings = Vec::new();
        let (mut language, mut body) = (None, None);
        while !self.at_eof() && !matches!(self.peek(), Token::Semi) {
            if self.eat_kw("LANGUAGE") {
                let given = self.parse_string_or_ident()?.to_ascii_lowercase();
                if language.replace(given).is_some() {
                    return Err(SqlError::syntax("conflicting or redundant options"));
                }
            } else if self.eat_kw("AS") {
                let Token::StringLit(text) = self.next() else {
                    return Err(SqlError::syntax(
                        "expected the body of the function after AS",
                    ));
                };
                if matches!(self.peek(), Token::Comma) {
                    return Err(SqlError::feature_not_supported("functions in C"));
                }
                if body.replace(text).is_some() {
                    return Err(SqlError::syntax("conflicting or redundant options"));
                }
            } else if self.is_kw("RETURN") || self.is_kw("BEGIN") {
                return Err(SqlError::feature_not_supported(
                    "a function body without quotes; write it as AS $$ ... $$",
                ));
            } else {
                self.parse_function_option(kind, &mut options, &mut current_settings)?;
            }
        }
        let body = body.ok_or_else(|| invalid("no function body specified"))?;
        // The body of `CREATE FUNCTION f() RETURNS int AS '...'` could be in any language.
        let language = language.ok_or_else(|| invalid("no language specified"))?;
        Ok(Statement::CreateFunction(Box::new(CreateFunctionStmt {
            kind,
            schema,
            name,
            or_replace,
            args,
            returns,
            language,
            body,
            options,
            current_settings,
        })))
    }

    /// What follows `CREATE [OR REPLACE] TRIGGER`.
    #[inline(never)]
    fn parse_create_trigger(&mut self, or_replace: bool) -> SqlResult<Statement> {
        let name = self.parse_ident()?;
        let time = if self.eat_kw("BEFORE") {
            TriggerTime::Before
        } else if self.eat_kw("AFTER") {
            TriggerTime::After
        } else {
            self.expect_kw("INSTEAD")?;
            self.expect_kw("OF")?;
            TriggerTime::InsteadOf
        };
        let mut events = TriggerEvents::default();
        loop {
            let event = self.next();
            let word = match &event {
                Token::Ident(word) => word.to_ascii_uppercase(),
                _ => String::new(),
            };
            let seen = match word.as_str() {
                "INSERT" => &mut events.insert,
                "UPDATE" => &mut events.update,
                "DELETE" => &mut events.delete,
                "TRUNCATE" => &mut events.truncate,
                _ => {
                    return Err(SqlError::syntax(format!(
                        "expected INSERT, UPDATE, DELETE or TRUNCATE, found {event:?}"
                    )));
                }
            };
            if std::mem::replace(seen, true) {
                return Err(SqlError::syntax(format!(
                    "duplicate trigger events specified at or near \"{word}\""
                )));
            }
            if word == "UPDATE" && self.eat_kw("OF") {
                events.columns.push(self.parse_ident()?);
                while self.eat(&Token::Comma) {
                    events.columns.push(self.parse_ident()?);
                }
            }
            if !self.eat_kw("OR") {
                break;
            }
        }
        self.expect_kw("ON")?;
        let (schema, table) = self.parse_object_name()?;
        let (mut old_table, mut new_table) = (None, None);
        if self.eat_kw("REFERENCING") {
            loop {
                let is_new = self.eat_kw("NEW");
                if !is_new && !self.eat_kw("OLD") {
                    break;
                }
                if self.eat_kw("ROW") || !self.eat_kw("TABLE") {
                    return Err(SqlError::feature_not_supported(
                        "ROW variable naming in the REFERENCING clause is not supported",
                    )
                    .with_hint("Use OLD TABLE or NEW TABLE for naming transition tables."));
                }
                let _ = self.eat_kw("AS");
                let alias = self.parse_ident()?;
                let (slot, word) = match is_new {
                    true => (&mut new_table, "NEW"),
                    false => (&mut old_table, "OLD"),
                };
                if slot.replace(alias).is_some() {
                    return Err(SqlError::Pg {
                        code: "42P17",
                        message: format!("{word} TABLE cannot be specified multiple times"),
                    });
                }
            }
            if old_table.is_none() && new_table.is_none() {
                return Err(SqlError::syntax(
                    "expected OLD TABLE or NEW TABLE after REFERENCING",
                ));
            }
        }
        let mut level = TriggerLevel::Statement;
        if self.eat_kw("FOR") {
            let _ = self.eat_kw("EACH");
            if self.eat_kw("ROW") {
                level = TriggerLevel::Row;
            } else {
                self.expect_kw("STATEMENT")?;
            }
        }
        let mut condition = None;
        if self.eat_kw("WHEN") {
            self.expect(&Token::LParen)?;
            condition = Some(self.parse_expr()?);
            self.expect(&Token::RParen)?;
        }
        self.expect_kw("EXECUTE")?;
        if !self.eat_kw("FUNCTION") {
            self.expect_kw("PROCEDURE")?;
        }
        let (function_schema, function) = self.parse_object_name()?;
        self.expect(&Token::LParen)?;
        let mut args = Vec::new();
        while !self.eat(&Token::RParen) {
            if !args.is_empty() {
                self.expect(&Token::Comma)?;
            }
            args.push(match self.next() {
                Token::StringLit(s) | Token::QuotedIdent(s) | Token::NumericLit(s) => s,
                Token::Ident(s) => s.to_ascii_lowercase(),
                Token::IntLit(n) => n.to_string(),
                Token::FloatLit(n) => n.to_string(),
                other => {
                    return Err(SqlError::syntax(format!(
                        "expected a literal as the argument of a trigger, found {other:?}"
                    )));
                }
            });
        }
        Ok(Statement::CreateTrigger(Box::new(CreateTriggerStmt {
            name,
            or_replace,
            schema,
            table,
            time,
            level,
            events,
            old_table,
            new_table,
            condition,
            function_schema,
            function,
            args,
        })))
    }

    fn parse_function_option(
        &mut self,
        kind: FunctionKind,
        options: &mut FunctionOptions,
        current_settings: &mut Vec<String>,
    ) -> SqlResult<()> {
        let is_allowed = ["EXTERNAL", "SECURITY", "SET"];
        if kind == FunctionKind::Procedure
            && matches!(self.peek(), Token::Ident(_))
            && !is_allowed.iter().any(|kw| self.is_kw(kw))
        {
            return Err(SqlError::Pg {
                code: "42P13",
                message: "invalid attribute in procedure definition".into(),
            });
        }
        if self.eat_kw("IMMUTABLE") {
            options.volatility = Volatility::Immutable;
        } else if self.eat_kw("STABLE") {
            options.volatility = Volatility::Stable;
        } else if self.eat_kw("VOLATILE") {
            options.volatility = Volatility::Volatile;
        } else if self.eat_kw("STRICT") {
            options.strict = true;
        } else if self.eat_kw("RETURNS") {
            for word in ["NULL", "ON", "NULL", "INPUT"] {
                self.expect_kw(word)?;
            }
            options.strict = true;
        } else if self.eat_kw("CALLED") {
            for word in ["ON", "NULL", "INPUT"] {
                self.expect_kw(word)?;
            }
            options.strict = false;
        } else if self.is_kw("EXTERNAL") || self.is_kw("SECURITY") {
            let _ = self.eat_kw("EXTERNAL");
            self.expect_kw("SECURITY")?;
            options.security_definer = self.eat_kw("DEFINER");
            if !options.security_definer {
                self.expect_kw("INVOKER")?;
            }
        } else if self.eat_kw("PARALLEL") {
            options.parallel = match self.parse_ident()?.to_ascii_lowercase().as_str() {
                "safe" => ParallelSafety::Safe,
                "restricted" => ParallelSafety::Restricted,
                "unsafe" => ParallelSafety::Unsafe,
                _ => {
                    return Err(SqlError::syntax(
                        "parameter \"parallel\" must be SAFE, RESTRICTED, or UNSAFE",
                    ));
                }
            };
        } else if self.eat_kw("LEAKPROOF") {
            options.leakproof = true;
        } else if self.eat_kw("NOT") {
            self.expect_kw("LEAKPROOF")?;
            options.leakproof = false;
        } else if self.eat_kw("COST") || self.eat_kw("ROWS") {
            // Hints for the planner of PostgreSQL.
            if !matches!(
                self.next(),
                Token::IntLit(_) | Token::FloatLit(_) | Token::NumericLit(_)
            ) {
                return Err(SqlError::syntax("expected a number after COST or ROWS"));
            }
        } else if self.eat_kw("SET") {
            let mut name = self.parse_ident()?;
            while self.eat(&Token::Dot) {
                name = format!("{name}.{}", self.parse_ident()?);
            }
            let name = name.to_ascii_lowercase();
            options.settings.retain(|(n, _)| *n != name);
            current_settings.retain(|n| *n != name);
            if self.eat_kw("FROM") {
                self.expect_kw("CURRENT")?;
                current_settings.push(name);
                return Ok(());
            }
            if !self.eat_kw("TO") {
                self.expect(&Token::Eq)?;
            }
            let mut values = Vec::new();
            loop {
                values.push(match self.next() {
                    Token::StringLit(s) if s.is_empty() => "\"\"".into(),
                    Token::StringLit(s) | Token::Ident(s) | Token::QuotedIdent(s) => s,
                    Token::IntLit(n) => n.to_string(),
                    other => {
                        return Err(SqlError::syntax(format!("unexpected {other:?} after SET")));
                    }
                });
                if !self.eat(&Token::Comma) {
                    break;
                }
            }
            options.settings.push((name, values.join(", ")));
        } else {
            return Err(SqlError::syntax(format!(
                "unexpected {:?} in CREATE {}",
                self.peek(),
                kind.name().to_ascii_uppercase()
            )));
        }
        Ok(())
    }

    fn parse_string_or_ident(&mut self) -> SqlResult<String> {
        match self.peek() {
            Token::StringLit(_) => self.parse_string_lit(),
            _ => self.parse_ident(),
        }
    }

    /// The arguments of a function that is created or dropped, and the closing parenthesis.
    fn parse_function_args(&mut self) -> SqlResult<Vec<FunctionArg>> {
        let mut args = Vec::new();
        if self.eat(&Token::RParen) {
            return Ok(args);
        }
        loop {
            let mut mode = self.parse_arg_mode();
            // A single word before a comma and the like is a type.
            let type_goes_on = [
                "PRECISION",
                "VARYING",
                "WITH",
                "WITHOUT",
                "DEFAULT",
                "ARRAY",
            ];
            let has_name = matches!(self.peek(), Token::Ident(_) | Token::QuotedIdent(_))
                && matches!(self.peek_at(1), Token::Ident(_) | Token::QuotedIdent(_))
                && !type_goes_on.iter().any(|kw| self.is_kw_at(1, kw));
            let name = match has_name {
                true => Some(self.parse_ident()?),
                false => None,
            };
            if has_name && mode.is_none() {
                mode = self.parse_arg_mode();
            }
            let ty = self.parse_function_type()?;
            let has_default = self.eat_kw("DEFAULT") || self.eat(&Token::Eq);
            args.push(FunctionArg {
                name,
                mode: mode.unwrap_or_default(),
                ty,
                default: match has_default {
                    true => Some(self.parse_expr()?),
                    false => None,
                },
            });
            if !self.eat(&Token::Comma) {
                break;
            }
        }
        self.expect(&Token::RParen)?;
        Ok(args)
    }

    fn parse_arg_mode(&mut self) -> Option<FunctionArgMode> {
        Some(if self.eat_kw("IN") {
            match self.eat_kw("OUT") {
                true => FunctionArgMode::InOut,
                false => FunctionArgMode::In,
            }
        } else if self.eat_kw("OUT") {
            FunctionArgMode::Out
        } else if self.eat_kw("INOUT") {
            FunctionArgMode::InOut
        } else if self.eat_kw("VARIADIC") {
            FunctionArgMode::Variadic
        } else {
            return None;
        })
    }

    fn parse_function_type(&mut self) -> SqlResult<FunctionType> {
        let start = self.pos;
        // `table.column%TYPE` and `table%ROWTYPE`
        let mut parts = Vec::new();
        while let Token::Ident(part) | Token::QuotedIdent(part) = self.peek().clone() {
            self.next();
            parts.push(part);
            if !self.eat(&Token::Dot) {
                break;
            }
        }
        if self.eat(&Token::Percent) {
            if self.eat_kw("ROWTYPE") {
                return Ok(FunctionType {
                    data_type: DataType::Jsonb,
                    name: Some(parts.join(".")),
                    column: None,
                });
            }
            self.expect_kw("TYPE")?;
            let mut data_type = DataType::Text;
            if self.eat(&Token::LBracket) {
                self.expect(&Token::RBracket)?;
                data_type = DataType::Array(Box::new(data_type));
            }
            return Ok(FunctionType {
                data_type,
                name: None,
                column: Some(parts),
            });
        }
        self.pos = start;
        let (mut data_type, is_serial, _, _, name, _) = self.parse_data_type_detailed()?;
        // The types of its arguments are a part of the name of a function, and older versions
        // called it that. Other oids can still be passed.
        match &mut data_type {
            DataType::Array(item) if **item == DataType::Oid => **item = DataType::Int4,
            DataType::Oid => data_type = DataType::Int4,
            _ => {}
        }
        if self.eat_kw("ARRAY") && !matches!(data_type, DataType::Array(_)) {
            data_type = DataType::Array(Box::new(data_type));
        }
        if is_serial {
            return Err(SqlError::Pg {
                code: "42704",
                message: "type \"serial\" does not exist".into(),
            });
        }
        Ok(FunctionType {
            data_type,
            name,
            column: None,
        })
    }

    /// The rest of `CREATE EXTENSION`. A list of names is a shorthand that PostgreSQL lacks.
    fn parse_create_extension(&mut self) -> SqlResult<Statement> {
        let if_not_exists = self.parse_if_not_exists()?;
        let mut names = vec![self.parse_ident()?];
        while self.eat(&Token::Comma) {
            names.push(self.parse_ident()?);
        }
        let _ = self.eat_kw("WITH");
        let (mut schema, mut version, mut cascade) = (None, None, None);
        while !self.at_eof() && !matches!(self.peek(), Token::Semi) {
            if self.eat_kw("SCHEMA") {
                set_once(&mut schema, self.parse_ident()?)?;
            } else if self.eat_kw("VERSION") {
                let value = match self.next() {
                    Token::StringLit(s) | Token::Ident(s) | Token::QuotedIdent(s) => s,
                    other => {
                        return Err(SqlError::syntax(format!(
                            "expected the version of an extension, found {other:?}"
                        )));
                    }
                };
                set_once(&mut version, value)?;
            } else if self.eat_kw("CASCADE") {
                set_once(&mut cascade, ())?;
            } else {
                return Err(SqlError::syntax(format!(
                    "unexpected {:?} in CREATE EXTENSION",
                    self.peek()
                )));
            }
        }
        Ok(Statement::CreateExtensions {
            names,
            if_not_exists,
            schema,
            version,
        })
    }

    fn parse_table_constraint(&mut self) -> SqlResult<TableConstraint> {
        let name = if self.eat_kw("CONSTRAINT") {
            Some(self.parse_ident()?)
        } else {
            None
        };
        if self.eat_kw("PRIMARY") {
            self.expect_kw("KEY")?;
            let columns = self.parse_ident_list()?;
            let include = self.parse_include()?;
            let (deferrable, initially_deferred, not_valid) = self.parse_constraint_attrs()?;
            if not_valid {
                return Err(SqlError::feature_not_supported(
                    "PRIMARY KEY constraints cannot be marked NOT VALID",
                ));
            }
            Ok(TableConstraint::PrimaryKey {
                name,
                columns,
                include,
                deferrable,
                initially_deferred,
            })
        } else if self.eat_kw("UNIQUE") {
            let nulls_not_distinct = self.parse_nulls_not_distinct()?;
            let columns = self.parse_ident_list()?;
            let include = self.parse_include()?;
            let (deferrable, initially_deferred, not_valid) = self.parse_constraint_attrs()?;
            if not_valid {
                return Err(SqlError::feature_not_supported(
                    "UNIQUE constraints cannot be marked NOT VALID",
                ));
            }
            Ok(TableConstraint::Unique {
                name,
                nulls_not_distinct,
                columns,
                include,
                deferrable,
                initially_deferred,
            })
        } else if self.eat_kw("FOREIGN") {
            self.expect_kw("KEY")?;
            let cols = self.parse_ident_list()?;
            self.expect_kw("REFERENCES")?;
            let (ref_schema, ref_table) = self.parse_object_name()?;
            let ref_columns = if matches!(self.peek(), Token::LParen) {
                self.parse_ident_list()?
            } else {
                Vec::new()
            };
            let actions = self.parse_fk_actions()?;
            Ok(TableConstraint::ForeignKey {
                name,
                columns: cols,
                ref_schema,
                ref_table,
                ref_columns,
                on_delete: actions.on_delete,
                on_delete_columns: actions.on_delete_columns,
                on_update: actions.on_update,
                not_valid: actions.not_valid,
                deferrable: actions.deferrable,
                initially_deferred: actions.initially_deferred,
            })
        } else if self.eat_kw("CHECK") {
            self.expect(&Token::LParen)?;
            let expr = self.parse_expr()?;
            self.expect(&Token::RParen)?;
            let not_valid = self.parse_check_attrs()?;
            Ok(TableConstraint::Check {
                name,
                expr,
                not_valid,
            })
        } else {
            Err(SqlError::syntax(format!(
                "unexpected table constraint token {:?}",
                self.peek()
            )))
        }
    }

    /// `[NOT] DEFERRABLE`, `INITIALLY { DEFERRED | IMMEDIATE }`, and `NOT VALID` in any order.
    fn parse_constraint_attrs(&mut self) -> SqlResult<(bool, bool, bool)> {
        let mut deferrable: Option<bool> = None;
        let mut initially_deferred: Option<bool> = None;
        let mut not_valid = false;
        loop {
            if self.is_kw("NOT") && self.is_kw_at(1, "DEFERRABLE") {
                self.next();
                self.next();
                if deferrable.is_some() {
                    return Err(SqlError::syntax(
                        "multiple DEFERRABLE/NOT DEFERRABLE specifications",
                    ));
                }
                deferrable = Some(false);
            } else if self.eat_kw("DEFERRABLE") {
                if deferrable.is_some() {
                    return Err(SqlError::syntax(
                        "multiple DEFERRABLE/NOT DEFERRABLE specifications",
                    ));
                }
                deferrable = Some(true);
            } else if self.eat_kw("INITIALLY") {
                if initially_deferred.is_some() {
                    return Err(SqlError::syntax(
                        "multiple INITIALLY IMMEDIATE/DEFERRED specifications",
                    ));
                }
                if self.eat_kw("DEFERRED") {
                    initially_deferred = Some(true);
                } else {
                    self.expect_kw("IMMEDIATE")?;
                    initially_deferred = Some(false);
                }
            } else if self.is_kw("NOT") && self.is_kw_at(1, "VALID") {
                self.next();
                self.next();
                if not_valid {
                    return Err(SqlError::syntax("multiple NOT VALID specifications"));
                }
                not_valid = true;
            } else {
                break;
            }
        }
        let deferrable = deferrable.unwrap_or(false);
        let initially_deferred = initially_deferred.unwrap_or(false);
        if initially_deferred && !deferrable {
            return Err(SqlError::Pg {
                code: "42601",
                message: "constraint declared INITIALLY DEFERRED must be DEFERRABLE".into(),
            });
        }
        Ok((deferrable, initially_deferred, not_valid))
    }

    /// `[NO INHERIT]` and `[NOT VALID]` on a `CHECK` constraint in either order.
    fn parse_check_attrs(&mut self) -> SqlResult<bool> {
        let mut no_inherit = false;
        let mut not_valid = false;
        loop {
            if self.is_kw("NO") && self.is_kw_at(1, "INHERIT") {
                self.next();
                self.next();
                if no_inherit {
                    return Err(SqlError::syntax("multiple NO INHERIT specifications"));
                }
                no_inherit = true;
            } else if self.is_kw("NOT") && self.is_kw_at(1, "VALID") {
                self.next();
                self.next();
                if not_valid {
                    return Err(SqlError::syntax("multiple NOT VALID specifications"));
                }
                not_valid = true;
            } else {
                break;
            }
        }
        Ok(not_valid)
    }

    /// `[ON DELETE action] [ON UPDATE action] [[NOT] DEFERRABLE] [INITIALLY DEFERRED | IMMEDIATE] [NOT VALID]`.
    fn parse_fk_actions(&mut self) -> SqlResult<ForeignKeyActions> {
        let mut actions = ForeignKeyActions::default();
        while self.eat_kw("ON") {
            let is_delete = self.eat_kw("DELETE");
            if !is_delete {
                self.expect_kw("UPDATE")?;
            }
            let mut columns = Vec::new();
            let action = if self.eat_kw("CASCADE") {
                ForeignKeyAction::Cascade
            } else if self.eat_kw("RESTRICT") {
                ForeignKeyAction::Restrict
            } else if self.eat_kw("SET") {
                let (action, name) = if self.eat_kw("DEFAULT") {
                    (ForeignKeyAction::SetDefault, "SET DEFAULT")
                } else {
                    self.expect_kw("NULL")?;
                    (ForeignKeyAction::SetNull, "SET NULL")
                };
                if matches!(self.peek(), Token::LParen) {
                    columns = self.parse_ident_list()?;
                    if !is_delete {
                        return Err(SqlError::feature_not_supported(format!(
                            "a column list with {name} is only supported for ON DELETE actions"
                        )));
                    }
                }
                action
            } else {
                self.expect_kw("NO")?;
                self.expect_kw("ACTION")?;
                ForeignKeyAction::NoAction
            };
            if is_delete {
                actions.on_delete = action;
                actions.on_delete_columns = columns;
            } else {
                actions.on_update = action;
            }
        }
        let (deferrable, initially_deferred, not_valid) = self.parse_constraint_attrs()?;
        actions.deferrable = deferrable;
        actions.initially_deferred = initially_deferred;
        actions.not_valid = not_valid;
        Ok(actions)
    }

    /// A column, and those of its constraints that have a name of their own or come on top of
    /// another one of the same kind.
    fn parse_column_def(&mut self) -> SqlResult<(ColumnDef, Vec<TableConstraint>)> {
        let name = self.parse_ident()?;
        let (
            data_type,
            auto_increment,
            numeric_precision,
            numeric_scale,
            type_display,
            char_max_length,
        ) = self.parse_data_type_detailed()?;
        let mut col = ColumnDef {
            comment: None,
            name,
            data_type,
            nullable: !auto_increment,
            primary_key: false,
            unique: false,
            auto_increment,
            default_expr: None,
            check_expr: None,
            references: None,
            numeric_precision,
            numeric_scale,
            type_display,
            is_domain: false,
            char_max_length,
            generated_expr: None,
            identity: None,
            sequence_options: None,
            missing: None,
            missing_value: None,
        };
        let mut constraints = Vec::new();
        loop {
            let named = if self.eat_kw("CONSTRAINT") {
                Some(self.parse_ident()?)
            } else {
                None
            };
            if self.eat_kw("NOT") {
                self.expect_kw("NULL")?;
                col.nullable = false;
            } else if self.eat_kw("NULL") {
                col.nullable = true;
            } else if self.eat_kw("PRIMARY") {
                self.expect_kw("KEY")?;
                col.nullable = false;
                let (deferrable, initially_deferred, not_valid) = self.parse_constraint_attrs()?;
                if not_valid {
                    return Err(SqlError::feature_not_supported(
                        "PRIMARY KEY constraints cannot be marked NOT VALID",
                    ));
                }
                match named {
                    None if !deferrable => col.primary_key = true,
                    name => constraints.push(TableConstraint::PrimaryKey {
                        name,
                        columns: vec![col.name.clone()],
                        include: Vec::new(),
                        deferrable,
                        initially_deferred,
                    }),
                }
            } else if self.eat_kw("UNIQUE") {
                let nulls_not_distinct = self.parse_nulls_not_distinct()?;
                let (deferrable, initially_deferred, not_valid) = self.parse_constraint_attrs()?;
                if not_valid {
                    return Err(SqlError::feature_not_supported(
                        "UNIQUE constraints cannot be marked NOT VALID",
                    ));
                }
                match named {
                    None if !nulls_not_distinct && !deferrable => col.unique = true,
                    name => constraints.push(TableConstraint::Unique {
                        name,
                        columns: vec![col.name.clone()],
                        include: Vec::new(),
                        nulls_not_distinct,
                        deferrable,
                        initially_deferred,
                    }),
                }
            } else if self.eat_kw("DEFAULT") {
                if col.default_expr.is_some() {
                    return Err(SqlError::syntax(format!(
                        "multiple default values specified for column \"{}\"",
                        col.name
                    )));
                }
                col.default_expr = Some(self.parse_expr_bp(0)?);
            } else if self.eat_kw("CHECK") {
                self.expect(&Token::LParen)?;
                let expr = self.parse_expr()?;
                self.expect(&Token::RParen)?;
                let not_valid = self.parse_check_attrs()?;
                constraints.push(TableConstraint::Check {
                    name: named,
                    expr,
                    not_valid,
                });
            } else if self.eat_kw("REFERENCES") {
                let (schema, table) = self.parse_object_name()?;
                let column = if self.eat(&Token::LParen) {
                    let c = self.parse_ident()?;
                    self.expect(&Token::RParen)?;
                    Some(c)
                } else {
                    None
                };
                let actions = self.parse_fk_actions()?;
                let is_simple = named.is_none()
                    && actions.on_delete_columns.is_empty()
                    && !actions.not_valid
                    && !actions.deferrable;
                if is_simple && col.references.is_none() {
                    col.references = Some(ForeignKeyRef {
                        schema,
                        table,
                        column,
                        on_delete: actions.on_delete,
                        on_update: actions.on_update,
                    });
                } else {
                    constraints.push(TableConstraint::ForeignKey {
                        name: named,
                        columns: vec![col.name.clone()],
                        ref_schema: schema,
                        ref_table: table,
                        ref_columns: column.into_iter().collect(),
                        on_delete: actions.on_delete,
                        on_delete_columns: actions.on_delete_columns,
                        on_update: actions.on_update,
                        not_valid: actions.not_valid,
                        deferrable: actions.deferrable,
                        initially_deferred: actions.initially_deferred,
                    });
                }
            } else if self.eat_kw("GENERATED") {
                let always = self.eat_kw("ALWAYS");
                if !always {
                    self.expect_kw("BY")?;
                    self.expect_kw("DEFAULT")?;
                }
                self.expect_kw("AS")?;
                if self.eat(&Token::LParen) {
                    if !always {
                        return Err(SqlError::syntax(
                            "for a generated column, GENERATED ALWAYS must be specified",
                        ));
                    }
                    if col.generated_expr.is_some() {
                        return Err(SqlError::syntax(format!(
                            "multiple generation clauses specified for column \"{}\"",
                            col.name
                        )));
                    }
                    col.generated_expr = Some(self.parse_expr()?);
                    self.expect(&Token::RParen)?;
                    if !self.eat_kw("STORED") {
                        return Err(SqlError::feature_not_supported(
                            "virtual generated columns are not supported; add STORED",
                        ));
                    }
                } else {
                    self.expect_kw("IDENTITY")?;
                    if col.identity.is_some() {
                        return Err(SqlError::syntax(format!(
                            "multiple identity specifications for column \"{}\"",
                            col.name
                        )));
                    }
                    col.auto_increment = true;
                    col.identity = Some(match always {
                        true => Identity::Always,
                        false => Identity::ByDefault,
                    });
                    col.nullable = false;
                    col.sequence_options = Some(Box::new(self.parse_identity_options()?));
                }
            } else if named.is_some() {
                return Err(SqlError::syntax(format!(
                    "unexpected token after a constraint name: {:?}",
                    self.peek()
                )));
            } else if self.eat_kw("COLLATE") {
                let _ = self.parse_ident()?;
                if self.eat(&Token::Dot) {
                    let _ = self.parse_ident()?;
                }
            } else {
                break;
            }
        }
        Ok((col, constraints))
    }

    /// A number in the parentheses after a type.
    fn parse_type_modifier(&mut self) -> SqlResult<i64> {
        let negative = self.eat(&Token::Minus);
        match self.next() {
            Token::IntLit(n) => Ok(if negative { -n } else { n }),
            _ => Err(SqlError::syntax("the modifiers of a type must be numbers")),
        }
    }

    /// The rest of a type like `geometry(Point, 4326)`.
    fn parse_spatial_modifiers(&mut self, kind: SpatialKind) -> SqlResult<GeometryTypeConstraint> {
        let mut modifiers = Vec::new();
        if self.eat(&Token::LParen) {
            loop {
                modifiers.push(match self.peek() {
                    Token::IntLit(_) | Token::Minus => self.parse_type_modifier()?.to_string(),
                    Token::StringLit(_) => self.parse_string_lit()?,
                    _ => self.parse_ident()?,
                });
                if !self.eat(&Token::Comma) {
                    break;
                }
            }
            self.expect(&Token::RParen)?;
        }
        let modifiers: Vec<&str> = modifiers.iter().map(String::as_str).collect();
        GeometryTypeConstraint::parse(kind, &modifiers)
    }

    fn parse_data_type_detailed(&mut self) -> SqlResult<ParsedDataType> {
        let mut base_ident = self.parse_ident()?;
        let mut type_schema: Option<String> = None;
        // Support schema-qualified type names like `pg_catalog.regclass` or `auth.role_enum`
        if self.eat(&Token::Dot) {
            type_schema = Some(base_ident);
            base_ident = self.parse_ident()?;
        }
        let base_lower = base_ident.to_ascii_lowercase();
        let mut is_serial = false;
        let mut numeric_precision = None;
        let mut numeric_scale = None;
        let mut type_display = None;
        let mut char_max_length = None;

        let mut dt = match base_lower.as_str() {
            "bool" | "boolean" => DataType::Bool,
            "smallint" | "int2" => DataType::Int2,
            "int" | "integer" | "int4" => DataType::Int4,
            "bigint" | "int8" => DataType::Int8,
            "smallserial" | "serial2" => {
                is_serial = true;
                DataType::Int2
            }
            "serial" | "serial4" => {
                is_serial = true;
                DataType::Int4
            }
            "bigserial" | "serial8" => {
                is_serial = true;
                DataType::Int8
            }
            "real" | "float4" => DataType::Float4,
            "float" | "float8" => DataType::Float8,
            "double" => {
                let _ = self.eat_kw("PRECISION");
                DataType::Float8
            }
            "numeric" | "decimal" => {
                if self.eat(&Token::LParen) {
                    let precision = self.parse_type_modifier()?;
                    let out_of_range = |what: &str, n: i64, min: i64| SqlError::Pg {
                        code: "22023",
                        message: format!("NUMERIC {what} {n} must be between {min} and 1000"),
                    };
                    if !(1..=1000).contains(&precision) {
                        return Err(out_of_range("precision", precision, 1));
                    }
                    numeric_precision = Some(precision as u16);
                    if self.eat(&Token::Comma) {
                        let scale = self.parse_type_modifier()?;
                        if !(-1000..=1000).contains(&scale) {
                            return Err(out_of_range("scale", scale, -1000));
                        }
                        numeric_scale = Some(u16::try_from(scale).map_err(|_| {
                            SqlError::feature_not_supported("a negative NUMERIC scale")
                        })?);
                    }
                    self.expect(&Token::RParen)?;
                }
                DataType::Numeric
            }
            "text" | "varchar" | "char" | "character" | "citext" | "name" | "bpchar"
            | "refcursor" => {
                let varying = self.eat_kw("VARYING") || base_lower == "varchar";
                if self.eat(&Token::LParen) {
                    let problem = match self.next() {
                        Token::IntLit(n @ 1..=10_485_760) => {
                            char_max_length = Some(n as u32);
                            None
                        }
                        Token::IntLit(n) if n > 0 => Some("cannot exceed 10485760"),
                        Token::IntLit(_) | Token::Minus => Some("must be at least 1"),
                        _ => return Err(SqlError::syntax("the length of a type must be a number")),
                    };
                    if let Some(problem) = problem {
                        return Err(SqlError::Pg {
                            code: "22023",
                            message: format!("length for type {base_lower} {problem}"),
                        });
                    }
                    self.expect(&Token::RParen)?;
                } else if !varying && matches!(base_lower.as_str(), "char" | "character") {
                    char_max_length = Some(1);
                }
                // Casts only know this one. Longer than what fits is as good as no limit.
                numeric_precision = char_max_length.and_then(|n| u16::try_from(n).ok());
                DataType::Text
            }
            "bytea" | "blob" => DataType::Bytea,
            "uuid" => DataType::Uuid,
            "inet" => DataType::Inet,
            "cidr" => DataType::Cidr,
            "date" => DataType::Date,
            "timestamp" => {
                self.skip_type_modifiers();
                match self.eat_time_zone()? {
                    true => DataType::Timestamptz,
                    false => DataType::Timestamp,
                }
            }
            "timestamptz" => {
                self.skip_type_modifiers();
                DataType::Timestamptz
            }
            "time" => {
                self.skip_type_modifiers();
                match self.eat_time_zone()? {
                    true => DataType::Timetz,
                    false => DataType::Time,
                }
            }
            "timetz" => {
                self.skip_type_modifiers();
                DataType::Timetz
            }
            "interval" => {
                self.skip_type_modifiers();
                DataType::Interval
            }
            "json" | "jsonb" => DataType::Jsonb,
            "tsvector" => DataType::TsVector,
            "tsquery" => DataType::TsQuery,
            "geometry" => DataType::Spatial(self.parse_spatial_modifiers(SpatialKind::Geometry)?),
            "geography" => DataType::Spatial(self.parse_spatial_modifiers(SpatialKind::Geography)?),
            "vector" => {
                let mut dim = 0usize;
                if self.eat(&Token::LParen) {
                    let n = self.parse_type_modifier()?;
                    let max = crate::types::MAX_VECTOR_DIM;
                    dim = usize::try_from(n)
                        .ok()
                        // Older versions wrote a vector of any size like this.
                        .filter(|n| (0..=max).contains(n))
                        .ok_or_else(|| SqlError::Pg {
                            code: "22023",
                            message: format!(
                                "dimensions for type vector must be between 1 and {max}"
                            ),
                        })?;
                    self.expect(&Token::RParen)?;
                }
                DataType::Vector(dim)
            }
            "oid" => DataType::Oid,
            "xid" => DataType::Xid,
            "regclass" | "regtype" | "regnamespace" | "regproc" | "regprocedure" | "regrole"
            | "regconfig" | "regdictionary" | "regoper" | "regoperator" | "regcollation" => {
                DataType::Int4
            }
            _ => {
                self.skip_type_modifiers();
                type_display = Some(match type_schema {
                    Some(schema) => format!("{}.{base_ident}", schema.to_ascii_lowercase()),
                    None => base_ident.clone(),
                });
                DataType::Text
            }
        };

        // Optional array brackets `TEXT[]`, `INT[]`
        while self.eat(&Token::LBracket) {
            if matches!(self.peek(), Token::IntLit(_)) {
                self.next();
            }
            self.expect(&Token::RBracket)?;
            // The number of dimensions is not part of the type.
            if !matches!(dt, DataType::Array(_)) {
                dt = DataType::Array(Box::new(dt));
            }
        }

        Ok((
            dt,
            is_serial,
            numeric_precision,
            numeric_scale,
            type_display,
            char_max_length,
        ))
    }

    /// `expr` with a cast to the type that follows.
    fn parse_cast(&mut self, expr: Expr) -> SqlResult<Expr> {
        let (data_type, _, numeric_precision, numeric_scale, type_name, _) =
            self.parse_data_type_detailed()?;
        Ok(Expr::Cast {
            expr: Box::new(expr),
            data_type,
            numeric_precision,
            numeric_scale,
            type_name,
            implicit: false,
            is_domain: false,
        })
    }

    /// `WITH TIME ZONE`, or an optional `WITHOUT TIME ZONE`, after the name of a type. Returns
    /// whether it was the first one.
    fn eat_time_zone(&mut self) -> SqlResult<bool> {
        let with = self.is_kw("WITH");
        if !(with || self.is_kw("WITHOUT")) || !self.is_kw_at(1, "TIME") {
            return Ok(false);
        }
        self.pos += 2;
        self.expect_kw("ZONE")?;
        Ok(with)
    }

    fn skip_type_modifiers(&mut self) {
        if self.eat(&Token::LParen) {
            while !self.eat(&Token::RParen) && !self.at_eof() {
                self.next();
            }
        }
    }

    fn parse_if_not_exists(&mut self) -> SqlResult<bool> {
        if self.eat_kw("IF") {
            self.expect_kw("NOT")?;
            self.expect_kw("EXISTS")?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    fn parse_if_exists(&mut self) -> SqlResult<bool> {
        if self.eat_kw("IF") {
            self.expect_kw("EXISTS")?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// `[NULLS [NOT] DISTINCT]`
    fn parse_nulls_not_distinct(&mut self) -> SqlResult<bool> {
        if !self.eat_kw("NULLS") {
            return Ok(false);
        }
        let not = self.eat_kw("NOT");
        self.expect_kw("DISTINCT")?;
        Ok(not)
    }

    /// `[INCLUDE (column, ...)]`
    fn parse_include(&mut self) -> SqlResult<Vec<String>> {
        if !self.eat_kw("INCLUDE") {
            return Ok(Vec::new());
        }
        self.expect(&Token::LParen)?;
        let mut columns = Vec::new();
        loop {
            let is_call = matches!(self.peek_at(1), Token::LParen);
            if is_call || matches!(self.peek(), Token::LParen) {
                return Err(SqlError::feature_not_supported(
                    "expressions are not supported in included columns",
                ));
            }
            columns.push(self.parse_ident()?);
            if !self.eat(&Token::Comma) {
                break;
            }
        }
        self.expect(&Token::RParen)?;
        Ok(columns)
    }

    fn parse_ident_list(&mut self) -> SqlResult<Vec<String>> {
        self.expect(&Token::LParen)?;
        let mut out = Vec::new();
        loop {
            out.push(self.parse_ident()?);
            if !self.eat(&Token::Comma) {
                break;
            }
        }
        self.expect(&Token::RParen)?;
        Ok(out)
    }

    fn parse_drop(&mut self) -> SqlResult<Statement> {
        if self.eat_kw("DATABASE") {
            let if_exists = self.parse_if_exists()?;
            let name = self.parse_ident()?;
            // Consume optional WITH (FORCE)
            while !self.at_eof() && !matches!(self.peek(), Token::Semi) {
                self.next();
            }
            return Ok(Statement::DropDatabase { name, if_exists });
        }
        if self.eat_kw("SCHEMA") {
            let if_exists = self.parse_if_exists()?;
            let name = self.parse_ident()?;
            let cascade = self.eat_kw("CASCADE");
            let _ = self.eat_kw("RESTRICT");
            return Ok(Statement::DropSchema {
                name,
                if_exists,
                cascade,
            });
        }
        if self.eat_kw("EXTENSION") {
            let if_exists = self.parse_if_exists()?;
            let mut names = vec![self.parse_ident()?];
            while self.eat(&Token::Comma) {
                names.push(self.parse_ident()?);
            }
            let cascade = self.eat_kw("CASCADE");
            let _ = !cascade && self.eat_kw("RESTRICT");
            return Ok(Statement::DropExtensions {
                names,
                if_exists,
                cascade,
            });
        }
        if self.eat_kw("SEQUENCE") {
            let (names, if_exists, cascade) = self.parse_drop_names()?;
            return Ok(Statement::DropSequences {
                names,
                if_exists,
                cascade,
            });
        }
        if self.eat_kw("TABLE") {
            let (names, if_exists, cascade) = self.parse_drop_names()?;
            return Ok(Statement::DropTables {
                names,
                if_exists,
                cascade,
            });
        }
        if self.eat_kw("INDEX") {
            let concurrently = self.eat_kw("CONCURRENTLY");
            let if_exists = self.parse_if_exists()?;
            let (schema, name) = self.parse_object_name()?;
            let _ = self.eat_kw("CASCADE") || self.eat_kw("RESTRICT");
            return Ok(Statement::DropIndex {
                schema,
                name,
                if_exists,
                concurrently,
            });
        }
        if self.eat_kw("MATERIALIZED") {
            self.expect_kw("VIEW")?;
            let (names, if_exists, cascade) = self.parse_drop_names()?;
            return Ok(Statement::DropMaterializedViews {
                names,
                if_exists,
                cascade,
            });
        }
        if self.eat_kw("VIEW") {
            let (names, if_exists, cascade) = self.parse_drop_names()?;
            return Ok(Statement::DropViews {
                names,
                if_exists,
                cascade,
            });
        }
        if self.eat_kw("TRIGGER") {
            let if_exists = self.parse_if_exists()?;
            let name = self.parse_ident()?;
            self.expect_kw("ON")?;
            let (schema, table) = self.parse_object_name()?;
            let _ = self.eat_kw("CASCADE") || self.eat_kw("RESTRICT");
            return Ok(Statement::DropTrigger {
                name,
                schema,
                table,
                if_exists,
            });
        }
        if self.eat_kw("POLICY") {
            let if_exists = self.parse_if_exists()?;
            let name = self.parse_ident()?;
            self.expect_kw("ON")?;
            let (schema, table) = self.parse_object_name()?;
            let _ = self.eat_kw("CASCADE") || self.eat_kw("RESTRICT");
            return Ok(Statement::DropPolicy {
                name,
                schema,
                table,
                if_exists,
            });
        }
        let kinds = [
            ("FUNCTION", Some(FunctionKind::Function)),
            ("PROCEDURE", Some(FunctionKind::Procedure)),
            ("ROUTINE", None),
        ];
        if let Some((_, kind)) = kinds.into_iter().find(|(kw, _)| self.eat_kw(kw)) {
            let if_exists = self.parse_if_exists()?;
            let mut functions = Vec::new();
            loop {
                let (schema, name) = self.parse_object_name()?;
                let args = match self.eat(&Token::LParen) {
                    true => Some(self.parse_function_args()?),
                    false => None,
                };
                functions.push(FunctionRef { schema, name, args });
                if !self.eat(&Token::Comma) {
                    break;
                }
            }
            let cascade = self.eat_kw("CASCADE");
            if !cascade {
                self.eat_kw("RESTRICT");
            }
            return Ok(Statement::DropFunctions {
                kind,
                functions,
                if_exists,
                cascade,
            });
        }
        if self.eat_kw("DOMAIN") {
            let (names, if_exists, cascade) = self.parse_drop_names()?;
            return Ok(Statement::DropDomains {
                names,
                if_exists,
                cascade,
            });
        }
        if self.eat_kw("TYPE") {
            let if_exists = self.parse_if_exists()?;
            let (schema, name) = self.parse_object_name()?;
            let cascade = self.eat_kw("CASCADE");
            let _ = !cascade && self.eat_kw("RESTRICT");
            return Ok(Statement::DropType {
                schema,
                name,
                if_exists,
                cascade,
            });
        }
        Err(SqlError::syntax(format!(
            "unsupported DROP target {:?}",
            self.peek()
        )))
    }

    /// `[IF EXISTS] a, b [CASCADE | RESTRICT]`
    fn parse_drop_names(&mut self) -> SqlResult<(Vec<ObjectName>, bool, bool)> {
        let if_exists = self.parse_if_exists()?;
        let mut names = vec![self.parse_object_name()?];
        while self.eat(&Token::Comma) {
            names.push(self.parse_object_name()?);
        }
        let cascade = self.eat_kw("CASCADE");
        let _ = !cascade && self.eat_kw("RESTRICT");
        Ok((names, if_exists, cascade))
    }

    fn parse_alter(&mut self) -> SqlResult<Statement> {
        if self.eat_kw("MATERIALIZED") {
            self.expect_kw("VIEW")?;
            return self.parse_alter_materialized_view();
        }
        if self.eat_kw("SEQUENCE") {
            return self.parse_alter_sequence();
        }
        if self.eat_kw("DOMAIN") {
            return self.parse_alter_domain();
        }
        if self.eat_kw("TYPE") {
            return self.parse_alter_type();
        }
        if self.eat_kw("INDEX") {
            let if_exists = self.parse_if_exists()?;
            let (schema, name) = self.parse_object_name()?;
            if !self.eat_kw("RENAME") {
                return Err(SqlError::syntax("unsupported ALTER INDEX action"));
            }
            self.expect_kw("TO")?;
            return Ok(Statement::RenameIndex {
                schema,
                name,
                if_exists,
                new: self.parse_ident()?,
            });
        }
        if self.eat_kw("POLICY") {
            return self.parse_alter_policy();
        }
        if self.eat_kw("DATABASE") || self.eat_kw("SCHEMA") {
            while !self.at_eof() && !matches!(self.peek(), Token::Semi) {
                self.next();
            }
            return Ok(Statement::Empty);
        }
        self.expect_kw("TABLE")?;
        let if_exists = self.parse_if_exists()?;
        let _ = self.eat_kw("ONLY");
        let (schema, name) = self.parse_object_name()?;
        let mut actions = Vec::new();
        loop {
            actions.push(self.parse_alter_table_action()?);
            if !self.eat(&Token::Comma) {
                break;
            }
        }
        Ok(Statement::AlterTable {
            schema,
            name,
            if_exists,
            actions,
        })
    }

    fn parse_alter_table_action(&mut self) -> SqlResult<AlterTableAction> {
        if self.eat_kw("ADD") {
            if self.is_kw("CONSTRAINT")
                || self.is_kw("PRIMARY")
                || self.is_kw("UNIQUE")
                || self.is_kw("FOREIGN")
                || self.is_kw("CHECK")
            {
                let tc = self.parse_table_constraint()?;
                return Ok(AlterTableAction::AddConstraint(tc));
            }
            let _ = self.eat_kw("COLUMN");
            let if_not_exists = self.parse_if_not_exists()?;
            let (col, constraints) = self.parse_column_def()?;
            return Ok(AlterTableAction::AddColumn {
                col,
                constraints,
                if_not_exists,
            });
        }
        if self.eat_kw("DROP") {
            if self.eat_kw("CONSTRAINT") {
                let if_exists = self.parse_if_exists()?;
                let cname = self.parse_ident()?;
                let cascade = self.eat_kw("CASCADE");
                let _ = !cascade && self.eat_kw("RESTRICT");
                return Ok(AlterTableAction::DropConstraint {
                    name: cname,
                    if_exists,
                    cascade,
                });
            }
            let _ = self.eat_kw("COLUMN");
            let if_exists = self.parse_if_exists()?;
            let col_name = self.parse_ident()?;
            let cascade = self.eat_kw("CASCADE");
            let _ = !cascade && self.eat_kw("RESTRICT");
            return Ok(AlterTableAction::DropColumn {
                name: col_name,
                if_exists,
                cascade,
            });
        }
        if self.eat_kw("ALTER") {
            if self.eat_kw("CONSTRAINT") {
                let name = self.parse_ident()?;
                let (deferrable, initially_deferred, not_valid) = self.parse_constraint_attrs()?;
                if not_valid {
                    return Err(SqlError::syntax(
                        "NOT VALID is not allowed in ALTER CONSTRAINT",
                    ));
                }
                return Ok(AlterTableAction::AlterConstraint {
                    name,
                    deferrable,
                    initially_deferred,
                });
            }
            let _ = self.eat_kw("COLUMN");
            let col_name = self.parse_ident()?;
            let sets_identity = [
                "GENERATED",
                "START",
                "INCREMENT",
                "MINVALUE",
                "MAXVALUE",
                "NO",
                "CACHE",
                "CYCLE",
            ]
            .iter()
            .any(|kw| self.is_kw_at(1, kw));
            if self.is_kw("RESTART") || (self.is_kw("SET") && sets_identity) {
                return self.parse_alter_identity(col_name);
            }
            if self.eat_kw("SET") {
                if self.eat_kw("NOT") {
                    self.expect_kw("NULL")?;
                    return Ok(AlterTableAction::AlterColumnSetNotNull(col_name));
                }
                if self.eat_kw("DEFAULT") {
                    let expr = self.parse_expr()?;
                    return Ok(AlterTableAction::AlterColumnSetDefault {
                        name: col_name,
                        expr,
                    });
                }
                if self.eat_kw("EXPRESSION") {
                    self.expect_kw("AS")?;
                    self.expect(&Token::LParen)?;
                    let expr = self.parse_expr()?;
                    self.expect(&Token::RParen)?;
                    return Ok(AlterTableAction::AlterColumnSetExpression {
                        name: col_name,
                        expr,
                    });
                }
                if self.eat_kw("DATA") {
                    self.expect_kw("TYPE")?;
                    let (dt, _, p, s, td, char_len) = self.parse_data_type_detailed()?;
                    let using = if self.eat_kw("USING") {
                        Some(self.parse_expr()?)
                    } else {
                        None
                    };
                    return Ok(AlterTableAction::AlterColumnType {
                        name: col_name,
                        data_type: dt,
                        numeric_precision: p,
                        numeric_scale: s,
                        type_display: td,
                        char_max_length: char_len,
                        using,
                    });
                }
            } else if self.eat_kw("DROP") {
                if self.eat_kw("NOT") {
                    self.expect_kw("NULL")?;
                    return Ok(AlterTableAction::AlterColumnDropNotNull(col_name));
                }
                if self.eat_kw("DEFAULT") {
                    return Ok(AlterTableAction::AlterColumnDropDefault(col_name));
                }
                if self.eat_kw("EXPRESSION") {
                    return Ok(AlterTableAction::AlterColumnDropExpression {
                        name: col_name,
                        if_exists: self.parse_if_exists()?,
                    });
                }
                if self.eat_kw("IDENTITY") {
                    return Ok(AlterTableAction::AlterColumnDropIdentity {
                        name: col_name,
                        if_exists: self.parse_if_exists()?,
                    });
                }
            } else if self.eat_kw("ADD") {
                self.expect_kw("GENERATED")?;
                let identity = self.parse_identity()?;
                self.expect_kw("AS")?;
                self.expect_kw("IDENTITY")?;
                return Ok(AlterTableAction::AlterColumnAddIdentity {
                    name: col_name,
                    identity,
                    options: Box::new(self.parse_identity_options()?),
                });
            } else if self.eat_kw("TYPE") {
                let (dt, _, p, s, td, char_len) = self.parse_data_type_detailed()?;
                let using = if self.eat_kw("USING") {
                    Some(self.parse_expr()?)
                } else {
                    None
                };
                return Ok(AlterTableAction::AlterColumnType {
                    name: col_name,
                    data_type: dt,
                    numeric_precision: p,
                    numeric_scale: s,
                    type_display: td,
                    char_max_length: char_len,
                    using,
                });
            }
            return Err(SqlError::syntax("unsupported ALTER COLUMN action"));
        }
        if self.eat_kw("VALIDATE") {
            self.expect_kw("CONSTRAINT")?;
            return Ok(AlterTableAction::ValidateConstraint(self.parse_ident()?));
        }
        if self.eat_kw("RENAME") {
            if self.eat_kw("TO") {
                let new_name = self.parse_ident()?;
                return Ok(AlterTableAction::RenameTable(new_name));
            }
            if self.eat_kw("CONSTRAINT") {
                let old = self.parse_ident()?;
                self.expect_kw("TO")?;
                let new = self.parse_ident()?;
                return Ok(AlterTableAction::RenameConstraint { old, new });
            }
            let _ = self.eat_kw("COLUMN");
            let old = self.parse_ident()?;
            self.expect_kw("TO")?;
            let new = self.parse_ident()?;
            return Ok(AlterTableAction::RenameColumn { old, new });
        }
        if self.eat_kw("OWNER") {
            self.expect_kw("TO")?;
            self.parse_ident()?;
            return Ok(AlterTableAction::Nothing);
        }
        if self.eat_kw("DISABLE") {
            if self.eat_kw("ROW") {
                self.expect_kw("LEVEL")?;
                self.expect_kw("SECURITY")?;
                return Ok(AlterTableAction::DisableRowLevelSecurity);
            }
            self.expect_kw("TRIGGER")?;
            return Ok(AlterTableAction::SetTriggerEnabled {
                target: self.parse_trigger_target(true)?,
                enabled: false,
            });
        }
        if self.eat_kw("ENABLE") {
            if self.eat_kw("ROW") {
                self.expect_kw("LEVEL")?;
                self.expect_kw("SECURITY")?;
                return Ok(AlterTableAction::EnableRowLevelSecurity);
            }
            let mode_specific = self.eat_kw("ALWAYS") || self.eat_kw("REPLICA");
            self.expect_kw("TRIGGER")?;
            return Ok(AlterTableAction::SetTriggerEnabled {
                target: self.parse_trigger_target(!mode_specific)?,
                enabled: true,
            });
        }
        if self.eat_kw("FORCE") {
            self.expect_kw("ROW")?;
            self.expect_kw("LEVEL")?;
            self.expect_kw("SECURITY")?;
            return Ok(AlterTableAction::ForceRowLevelSecurity);
        }
        if self.eat_kw("NO") {
            self.expect_kw("FORCE")?;
            self.expect_kw("ROW")?;
            self.expect_kw("LEVEL")?;
            self.expect_kw("SECURITY")?;
            return Ok(AlterTableAction::NoForceRowLevelSecurity);
        }
        Err(SqlError::syntax("unsupported ALTER TABLE action"))
    }

    fn parse_policy_roles(&mut self) -> SqlResult<Vec<PolicyRoleSpec>> {
        let mut roles = Vec::new();
        loop {
            let role = if matches!(self.peek(), Token::QuotedIdent(_)) {
                PolicyRoleSpec::Named(self.parse_ident()?)
            } else if self.eat_kw("PUBLIC") {
                PolicyRoleSpec::Public
            } else if self.eat_kw("CURRENT_ROLE") {
                PolicyRoleSpec::CurrentRole
            } else if self.eat_kw("CURRENT_USER") {
                PolicyRoleSpec::CurrentUser
            } else if self.eat_kw("SESSION_USER") {
                PolicyRoleSpec::SessionUser
            } else {
                PolicyRoleSpec::Named(self.parse_ident()?)
            };
            roles.push(role);
            if !self.eat(&Token::Comma) {
                break;
            }
        }
        Ok(roles)
    }

    fn parse_create_policy(&mut self) -> SqlResult<Statement> {
        let name = self.parse_ident()?;
        self.expect_kw("ON")?;
        let (schema, table) = self.parse_object_name()?;
        let permissive = if self.eat_kw("AS") {
            if self.eat_kw("PERMISSIVE") {
                true
            } else if self.eat_kw("RESTRICTIVE") {
                false
            } else {
                return Err(SqlError::syntax(
                    "expected PERMISSIVE or RESTRICTIVE after AS in CREATE POLICY",
                ));
            }
        } else {
            true
        };
        let command = if self.eat_kw("FOR") {
            if self.eat_kw("ALL") {
                PolicyCommand::All
            } else if self.eat_kw("SELECT") {
                PolicyCommand::Select
            } else if self.eat_kw("INSERT") {
                PolicyCommand::Insert
            } else if self.eat_kw("UPDATE") {
                PolicyCommand::Update
            } else if self.eat_kw("DELETE") {
                PolicyCommand::Delete
            } else {
                return Err(SqlError::syntax(
                    "expected ALL, SELECT, INSERT, UPDATE, or DELETE after FOR in CREATE POLICY",
                ));
            }
        } else {
            PolicyCommand::All
        };
        let roles = if self.eat_kw("TO") {
            self.parse_policy_roles()?
        } else {
            vec![PolicyRoleSpec::Public]
        };
        let using_expr = if self.eat_kw("USING") {
            self.expect(&Token::LParen)?;
            let expr = self.parse_expr()?;
            self.expect(&Token::RParen)?;
            Some(expr)
        } else {
            None
        };
        let with_check_expr = if self.eat_kw("WITH") {
            self.expect_kw("CHECK")?;
            self.expect(&Token::LParen)?;
            let expr = self.parse_expr()?;
            self.expect(&Token::RParen)?;
            Some(expr)
        } else {
            None
        };
        Ok(Statement::CreatePolicy(Box::new(CreatePolicyStmt {
            name,
            schema,
            table,
            permissive,
            command,
            roles,
            using_expr,
            with_check_expr,
        })))
    }

    fn parse_alter_policy(&mut self) -> SqlResult<Statement> {
        let name = self.parse_ident()?;
        self.expect_kw("ON")?;
        let (schema, table) = self.parse_object_name()?;
        if self.eat_kw("RENAME") {
            self.expect_kw("TO")?;
            let new_name = self.parse_ident()?;
            return Ok(Statement::AlterPolicy(Box::new(AlterPolicyStmt {
                name,
                schema,
                table,
                action: AlterPolicyAction::Rename(new_name),
            })));
        }
        let roles = if self.eat_kw("TO") {
            Some(self.parse_policy_roles()?)
        } else {
            None
        };
        let using_expr = if self.eat_kw("USING") {
            self.expect(&Token::LParen)?;
            let expr = self.parse_expr()?;
            self.expect(&Token::RParen)?;
            Some(expr)
        } else {
            None
        };
        let with_check_expr = if self.eat_kw("WITH") {
            self.expect_kw("CHECK")?;
            self.expect(&Token::LParen)?;
            let expr = self.parse_expr()?;
            self.expect(&Token::RParen)?;
            Some(expr)
        } else {
            None
        };
        if roles.is_none() && using_expr.is_none() && with_check_expr.is_none() {
            return Err(SqlError::syntax(
                "ALTER POLICY requires RENAME TO, TO, USING, or WITH CHECK",
            ));
        }
        Ok(Statement::AlterPolicy(Box::new(AlterPolicyStmt {
            name,
            schema,
            table,
            action: AlterPolicyAction::Modify {
                roles,
                using_expr: using_expr.map(Box::new),
                with_check_expr: with_check_expr.map(Box::new),
            },
        })))
    }

    fn parse_trigger_target(&mut self, allow_all_user: bool) -> SqlResult<TriggerTarget> {
        if self.eat_kw("ALL") {
            if !allow_all_user {
                return Err(SqlError::syntax(
                    "ENABLE ALWAYS/REPLICA TRIGGER requires a trigger name",
                ));
            }
            return Ok(TriggerTarget::All);
        }
        if self.eat_kw("USER") {
            if !allow_all_user {
                return Err(SqlError::syntax(
                    "ENABLE ALWAYS/REPLICA TRIGGER requires a trigger name",
                ));
            }
            return Ok(TriggerTarget::User);
        }
        Ok(TriggerTarget::Named(self.parse_ident()?))
    }

    /// `[(option ...)]` of an identity column.
    /// `ALWAYS` or `BY DEFAULT`
    fn parse_identity(&mut self) -> SqlResult<Identity> {
        if self.eat_kw("ALWAYS") {
            return Ok(Identity::Always);
        }
        self.expect_kw("BY")?;
        self.expect_kw("DEFAULT")?;
        Ok(Identity::ByDefault)
    }

    /// What follows `ALTER COLUMN name` for an identity column: any number of `SET GENERATED ...`,
    /// `SET <sequence option>` and `RESTART`.
    fn parse_alter_identity(&mut self, name: String) -> SqlResult<AlterTableAction> {
        let mut identity = None;
        let mut options = SequenceOptions::default();
        loop {
            if self.is_kw("SET") && self.is_kw_at(1, "GENERATED") {
                self.pos += 2;
                identity = Some(self.parse_identity()?);
            } else if self.eat_kw("SET") || self.is_kw("RESTART") {
                options = self.parse_more_sequence_options(options)?;
            } else {
                return Ok(AlterTableAction::AlterColumnSetIdentity {
                    name,
                    identity,
                    options: Box::new(options),
                });
            }
        }
    }

    fn parse_identity_options(&mut self) -> SqlResult<SequenceOptions> {
        if !self.eat(&Token::LParen) {
            return Ok(SequenceOptions::default());
        }
        let options = self.parse_sequence_options()?;
        self.expect(&Token::RParen)?;
        Ok(options)
    }

    fn parse_sequence_options(&mut self) -> SqlResult<SequenceOptions> {
        self.parse_more_sequence_options(SequenceOptions::default())
    }

    /// Adds to the options that came before.
    fn parse_more_sequence_options(
        &mut self,
        mut o: SequenceOptions,
    ) -> SqlResult<SequenceOptions> {
        loop {
            if self.eat_kw("AS") {
                let data_type = self.parse_data_type_detailed()?.0;
                if !matches!(data_type, DataType::Int2 | DataType::Int4 | DataType::Int8) {
                    return Err(SqlError::Pg {
                        code: "22023",
                        message: "sequence type must be smallint, integer, or bigint".into(),
                    });
                }
                set_once(&mut o.data_type, data_type)?;
            } else if self.eat_kw("START") {
                let _ = self.eat_kw("WITH");
                set_once(&mut o.start, self.parse_integer()?)?;
            } else if self.eat_kw("RESTART") {
                let given = self.eat_kw("WITH")
                    || matches!(
                        self.peek(),
                        Token::IntLit(_) | Token::Minus | Token::Plus | Token::NumericLit(_)
                    );
                let value = given.then(|| self.parse_integer()).transpose()?;
                set_once(&mut o.restart, value)?;
            } else if self.eat_kw("INCREMENT") {
                let _ = self.eat_kw("BY");
                set_once(&mut o.increment, self.parse_integer()?)?;
            } else if self.eat_kw("MINVALUE") {
                set_once(&mut o.min_value, Some(self.parse_integer()?))?;
            } else if self.eat_kw("MAXVALUE") {
                set_once(&mut o.max_value, Some(self.parse_integer()?))?;
            } else if self.eat_kw("CACHE") {
                let n = self.parse_integer()?;
                if n < 1 {
                    return Err(SqlError::Pg {
                        code: "22023",
                        message: format!("CACHE ({n}) must be greater than zero"),
                    });
                }
                set_once(&mut o.cache, n)?;
            } else if self.eat_kw("CYCLE") {
                set_once(&mut o.cycle, true)?;
            } else if self.is_kw("NO") {
                self.next();
                if self.eat_kw("MINVALUE") {
                    set_once(&mut o.min_value, None)?;
                } else if self.eat_kw("MAXVALUE") {
                    set_once(&mut o.max_value, None)?;
                } else {
                    self.expect_kw("CYCLE")?;
                    set_once(&mut o.cycle, false)?;
                }
            } else if self.is_kw("SEQUENCE") && self.is_kw_at(1, "NAME") {
                self.pos += 2;
                set_once(&mut o.name, self.parse_object_name()?)?;
            } else if self.eat_kw("OWNED") {
                self.expect_kw("BY")?;
                let mut parts = vec![self.parse_ident()?];
                while self.eat(&Token::Dot) {
                    parts.push(self.parse_ident()?);
                }
                let owner = match (parts.pop(), parts.pop(), parts.pop()) {
                    (Some(none), None, None) if none.eq_ignore_ascii_case("none") => None,
                    (Some(column), Some(table), schema) => Some(SequenceOwner {
                        schema,
                        table,
                        column,
                    }),
                    _ => {
                        return Err(SqlError::syntax("invalid OWNED BY option")
                            .with_hint("Specify OWNED BY table.column or OWNED BY NONE."));
                    }
                };
                set_once(&mut o.owned_by, owner)?;
            } else {
                return Ok(o);
            }
        }
    }

    /// An integer with an optional sign.
    fn parse_integer(&mut self) -> SqlResult<i64> {
        let negative = self.eat(&Token::Minus);
        let _ = !negative && self.eat(&Token::Plus);
        let digits = match self.next() {
            Token::IntLit(n) => n.to_string(),
            Token::NumericLit(s) => s,
            other => {
                return Err(SqlError::syntax(format!(
                    "expected an integer, found {other:?}"
                )));
            }
        };
        let text = format!("{}{digits}", if negative { "-" } else { "" });
        text.parse().map_err(|_| SqlError::Pg {
            code: "22003",
            message: format!("value \"{text}\" is out of range for type bigint"),
        })
    }

    fn parse_alter_materialized_view(&mut self) -> SqlResult<Statement> {
        let if_exists = self.parse_if_exists()?;
        let (schema, name) = self.parse_object_name()?;
        let action = if self.eat_kw("RENAME") {
            if self.eat_kw("TO") {
                AlterMaterializedViewAction::RenameTo(self.parse_ident()?)
            } else {
                let _ = self.eat_kw("COLUMN");
                let old = self.parse_ident()?;
                self.expect_kw("TO")?;
                let new = self.parse_ident()?;
                AlterMaterializedViewAction::RenameColumn { old, new }
            }
        } else if self.eat_kw("SET") {
            if self.eat_kw("SCHEMA") {
                AlterMaterializedViewAction::SetSchema(self.parse_ident()?)
            } else if self.eat_kw("TABLESPACE") {
                let _ = self.parse_ident()?;
                AlterMaterializedViewAction::Nothing
            } else {
                return Err(SqlError::syntax(
                    "unsupported ALTER MATERIALIZED VIEW action",
                ));
            }
        } else if self.eat_kw("OWNER") {
            self.expect_kw("TO")?;
            let _ = self.parse_ident()?;
            AlterMaterializedViewAction::Nothing
        } else {
            return Err(SqlError::syntax(
                "unsupported ALTER MATERIALIZED VIEW action",
            ));
        };
        Ok(Statement::AlterMaterializedView {
            schema,
            name,
            if_exists,
            action,
        })
    }

    fn parse_alter_sequence(&mut self) -> SqlResult<Statement> {
        let if_exists = self.parse_if_exists()?;
        let (schema, name) = self.parse_object_name()?;
        let action = if self.eat_kw("RENAME") {
            self.expect_kw("TO")?;
            AlterSequenceAction::Rename(self.parse_ident()?)
        } else if self.eat_kw("SET") {
            self.expect_kw("SCHEMA")?;
            AlterSequenceAction::SetSchema(self.parse_ident()?)
        } else if self.eat_kw("OWNER") {
            self.expect_kw("TO")?;
            self.parse_ident()?;
            AlterSequenceAction::Set(Box::default())
        } else {
            AlterSequenceAction::Set(Box::new(self.parse_sequence_options()?))
        };
        Ok(Statement::AlterSequence {
            schema,
            name,
            if_exists,
            action,
        })
    }

    fn parse_create_domain(&mut self) -> SqlResult<Statement> {
        let (schema, name) = self.parse_object_name()?;
        let _ = self.eat_kw("AS");
        let (
            base_type,
            is_serial,
            numeric_precision,
            numeric_scale,
            base_type_name,
            char_max_length,
        ) = self.parse_data_type_detailed()?;
        if is_serial {
            return Err(SqlError::Pg {
                code: "42704",
                message: "serial types cannot be used as domain base types".into(),
            });
        }
        let mut default_expr = None;
        let mut nullability: Option<bool> = None;
        let mut checks = Vec::new();
        while !self.at_eof() && !matches!(self.peek(), Token::Semi) {
            if self.eat_kw("COLLATE") {
                let _ = self.parse_ident()?;
                if self.eat(&Token::Dot) {
                    let _ = self.parse_ident()?;
                }
            } else if self.eat_kw("DEFAULT") {
                if default_expr.is_some() {
                    return Err(SqlError::syntax(
                        "multiple default values specified for domain",
                    ));
                }
                default_expr = Some(self.parse_expr()?);
            } else {
                let constraint_name = if self.eat_kw("CONSTRAINT") {
                    Some(self.parse_ident()?)
                } else {
                    None
                };
                if self.eat_kw("NOT") {
                    self.expect_kw("NULL")?;
                    if nullability == Some(false) {
                        return Err(SqlError::syntax(
                            "conflicting NULL/NOT NULL declarations for domain",
                        ));
                    }
                    nullability = Some(true);
                } else if self.eat_kw("NULL") {
                    if nullability == Some(true) {
                        return Err(SqlError::syntax(
                            "conflicting NULL/NOT NULL declarations for domain",
                        ));
                    }
                    nullability = Some(false);
                } else if self.eat_kw("CHECK") {
                    self.expect(&Token::LParen)?;
                    let expr = self.parse_expr()?;
                    self.expect(&Token::RParen)?;
                    checks.push((constraint_name, expr));
                } else {
                    return Err(SqlError::syntax(format!(
                        "unexpected token in CREATE DOMAIN: {:?}",
                        self.peek()
                    )));
                }
            }
        }
        Ok(Statement::CreateDomain(Box::new(CreateDomainStmt {
            schema,
            name,
            base_type,
            base_type_name,
            char_max_length,
            numeric_precision,
            numeric_scale,
            default_expr,
            not_null: nullability.unwrap_or(false),
            checks,
        })))
    }

    fn parse_alter_domain(&mut self) -> SqlResult<Statement> {
        let (schema, name) = self.parse_object_name()?;
        let action = if self.eat_kw("SET") {
            if self.eat_kw("DEFAULT") {
                AlterDomainAction::SetDefault(self.parse_expr()?)
            } else if self.eat_kw("NOT") {
                self.expect_kw("NULL")?;
                AlterDomainAction::SetNotNull
            } else if self.eat_kw("SCHEMA") {
                AlterDomainAction::SetSchema(self.parse_ident()?)
            } else {
                return Err(SqlError::syntax("unsupported ALTER DOMAIN SET action"));
            }
        } else if self.eat_kw("DROP") {
            if self.eat_kw("DEFAULT") {
                AlterDomainAction::DropDefault
            } else if self.eat_kw("NOT") {
                self.expect_kw("NULL")?;
                AlterDomainAction::DropNotNull
            } else if self.eat_kw("CONSTRAINT") {
                let if_exists = self.parse_if_exists()?;
                let cname = self.parse_ident()?;
                let cascade = self.eat_kw("CASCADE");
                let _ = !cascade && self.eat_kw("RESTRICT");
                AlterDomainAction::DropConstraint {
                    name: cname,
                    if_exists,
                    cascade,
                }
            } else {
                return Err(SqlError::syntax("unsupported ALTER DOMAIN DROP action"));
            }
        } else if self.eat_kw("ADD") {
            let cname = if self.eat_kw("CONSTRAINT") {
                Some(self.parse_ident()?)
            } else {
                None
            };
            self.expect_kw("CHECK")?;
            self.expect(&Token::LParen)?;
            let expr = self.parse_expr()?;
            self.expect(&Token::RParen)?;
            let not_valid = if self.eat_kw("NOT") {
                self.expect_kw("VALID")?;
                true
            } else {
                false
            };
            AlterDomainAction::AddCheck {
                name: cname,
                expr,
                not_valid,
            }
        } else if self.eat_kw("VALIDATE") {
            self.expect_kw("CONSTRAINT")?;
            AlterDomainAction::ValidateConstraint(self.parse_ident()?)
        } else if self.eat_kw("RENAME") {
            if self.eat_kw("CONSTRAINT") {
                let old_name = self.parse_ident()?;
                self.expect_kw("TO")?;
                let new_name = self.parse_ident()?;
                AlterDomainAction::RenameConstraint { old_name, new_name }
            } else {
                self.expect_kw("TO")?;
                AlterDomainAction::RenameTo(self.parse_ident()?)
            }
        } else if self.eat_kw("OWNER") {
            self.expect_kw("TO")?;
            let _ = self.parse_ident()?;
            AlterDomainAction::Nothing
        } else {
            return Err(SqlError::syntax("unsupported ALTER DOMAIN action"));
        };
        Ok(Statement::AlterDomain {
            schema,
            name,
            action,
        })
    }

    fn parse_alter_type(&mut self) -> SqlResult<Statement> {
        let (schema, name) = self.parse_object_name()?;
        let action = if self.eat_kw("ADD") {
            if self.eat_kw("ATTRIBUTE") {
                return Err(SqlError::feature_not_supported(
                    "ALTER TYPE ... ADD ATTRIBUTE",
                ));
            }
            self.expect_kw("VALUE")?;
            let if_not_exists = self.parse_if_not_exists()?;
            let value = self.parse_string()?;
            let position = if self.eat_kw("BEFORE") {
                Some(EnumPosition::Before(self.parse_string()?))
            } else if self.eat_kw("AFTER") {
                Some(EnumPosition::After(self.parse_string()?))
            } else {
                None
            };
            AlterEnumAction::AddValue {
                value,
                if_not_exists,
                position,
            }
        } else if self.eat_kw("DROP") && self.eat_kw("ATTRIBUTE") {
            return Err(SqlError::feature_not_supported(
                "ALTER TYPE ... DROP ATTRIBUTE",
            ));
        } else if self.eat_kw("ALTER") && self.eat_kw("ATTRIBUTE") {
            return Err(SqlError::feature_not_supported(
                "ALTER TYPE ... ALTER ATTRIBUTE",
            ));
        } else if self.eat_kw("RENAME") {
            if self.eat_kw("TO") {
                AlterEnumAction::Rename(self.parse_ident()?)
            } else if self.eat_kw("ATTRIBUTE") {
                return Err(SqlError::feature_not_supported(
                    "ALTER TYPE ... RENAME ATTRIBUTE",
                ));
            } else {
                self.expect_kw("VALUE")?;
                let from = self.parse_string()?;
                self.expect_kw("TO")?;
                AlterEnumAction::RenameValue {
                    from,
                    to: self.parse_string()?,
                }
            }
        } else if self.eat_kw("OWNER") {
            self.expect_kw("TO")?;
            self.parse_ident()?;
            AlterEnumAction::Nothing
        } else {
            return Err(SqlError::syntax("unsupported ALTER TYPE action"));
        };
        Ok(Statement::AlterEnum {
            schema,
            name,
            action,
        })
    }

    /// A string in quotes.
    fn parse_string(&mut self) -> SqlResult<String> {
        match self.next() {
            Token::StringLit(s) => Ok(s),
            other => Err(SqlError::syntax(format!(
                "expected string literal, found {other:?}"
            ))),
        }
    }

    fn parse_copy(&mut self) -> SqlResult<Statement> {
        if matches!(self.peek(), Token::LParen) {
            self.next();
            if ["INSERT", "UPDATE", "DELETE", "MERGE"]
                .iter()
                .any(|kw| self.is_kw(kw))
            {
                return Err(SqlError::feature_not_supported(
                    "COPY (INSERT, UPDATE or DELETE ...) is not supported",
                ));
            }
            let query = Box::new(self.parse_query()?);
            self.expect(&Token::RParen)?;
            self.expect_kw("TO")?;
            self.parse_copy_peer("STDOUT")?;
            return Ok(Statement::CopyToStdout {
                source: CopySource::Query(query),
                format: self.parse_copy_format(true)?,
            });
        }
        let (schema, table) = self.parse_object_name()?;
        let columns = if matches!(self.peek(), Token::LParen) {
            Some(self.parse_ident_list()?)
        } else {
            None
        };
        if self.eat_kw("TO") {
            self.parse_copy_peer("STDOUT")?;
            return Ok(Statement::CopyToStdout {
                source: CopySource::Table {
                    schema,
                    table,
                    columns,
                },
                format: self.parse_copy_format(true)?,
            });
        }
        self.expect_kw("FROM")?;
        self.parse_copy_peer("STDIN")?;
        Ok(Statement::CopyFromStdin {
            schema,
            table,
            columns,
            format: self.parse_copy_format(false)?,
        })
    }

    fn parse_copy_peer(&mut self, client: &str) -> SqlResult<()> {
        if self.eat_kw("STDIN") || self.eat_kw("STDOUT") {
            return Ok(());
        }
        if self.is_kw("PROGRAM") || matches!(self.peek(), Token::StringLit(_)) {
            return Err(SqlError::feature_not_supported(format!(
                "COPY can't use files or programs of the server; use {client}"
            )));
        }
        self.expect_kw(client)
    }

    /// The options, in parentheses or in the syntax from before PostgreSQL 9.0.
    fn parse_copy_format(&mut self, to_client: bool) -> SqlResult<CopyFormat> {
        let mut o = CopyOptions::default();
        let _ = self.eat_kw("WITH");
        if self.eat(&Token::LParen) {
            loop {
                let name = self.parse_ident()?.to_ascii_lowercase();
                self.parse_copy_option(&mut o, &name)?;
                if !self.eat(&Token::Comma) {
                    break;
                }
            }
            self.expect(&Token::RParen)?;
        } else {
            while !self.is_kw("WHERE")
                && let Token::Ident(word) = self.peek().clone()
            {
                self.next();
                match word.to_ascii_uppercase().as_str() {
                    "BINARY" => o.set_format("binary")?,
                    "CSV" => o.set_format("csv")?,
                    "FREEZE" => o.freeze = true,
                    "HEADER" => set_once(&mut o.header, CopyHeader::Present)?,
                    "DELIMITER" | "DELIMITERS" => self.parse_copy_string(&mut o.delimiter)?,
                    "NULL" => self.parse_copy_string(&mut o.null)?,
                    "QUOTE" => self.parse_copy_string(&mut o.quote)?,
                    "ESCAPE" => self.parse_copy_string(&mut o.escape)?,
                    "ENCODING" => self.parse_copy_encoding()?,
                    "FORCE" if self.eat_kw("QUOTE") => {
                        let columns = self.parse_copy_columns(false)?;
                        set_once(&mut o.force_quote, columns)?;
                    }
                    "FORCE" if self.eat_kw("NOT") => {
                        self.expect_kw("NULL")?;
                        let columns = self.parse_copy_columns(false)?;
                        set_once(&mut o.force_not_null, columns)?;
                    }
                    "FORCE" => {
                        self.expect_kw("NULL")?;
                        let columns = self.parse_copy_columns(false)?;
                        set_once(&mut o.force_null, columns)?;
                    }
                    _ => return Err(SqlError::syntax(format!("unexpected {word:?} in COPY"))),
                }
            }
        }
        if self.is_kw("WHERE") {
            if to_client {
                return Err(SqlError::syntax("WHERE clause not allowed with COPY TO"));
            }
            return Err(SqlError::feature_not_supported(
                "COPY FROM ... WHERE is not supported",
            ));
        }
        o.finish(to_client)
    }

    fn parse_copy_option(&mut self, o: &mut CopyOptions, name: &str) -> SqlResult<()> {
        match name {
            "format" => {
                let format = self.parse_string_lit()?.to_ascii_lowercase();
                o.set_format(&format)
            }
            "delimiter" => self.parse_copy_string(&mut o.delimiter),
            "null" => self.parse_copy_string(&mut o.null),
            "default" => self.parse_copy_string(&mut o.default),
            "quote" => self.parse_copy_string(&mut o.quote),
            "escape" => self.parse_copy_string(&mut o.escape),
            "encoding" => self.parse_copy_encoding(),
            "header" => {
                let header = match self.parse_copy_word()?.as_deref() {
                    None | Some("true" | "on" | "1") => CopyHeader::Present,
                    Some("false" | "off" | "0") => CopyHeader::None,
                    Some("match") => CopyHeader::Match,
                    Some(_) => {
                        return Err(SqlError::syntax(
                            "header requires a Boolean value or \"match\"",
                        ));
                    }
                };
                set_once(&mut o.header, header)
            }
            "freeze" => {
                let word = self.parse_copy_word()?;
                o.freeze = !matches!(word.as_deref(), Some("false" | "off" | "0"));
                Ok(())
            }
            // There are no messages about skipped rows, as none are.
            "log_verbosity" => self.parse_copy_word().map(|_| ()),
            "force_quote" => {
                let columns = self.parse_copy_columns(true)?;
                set_once(&mut o.force_quote, columns)
            }
            "force_not_null" => {
                let columns = self.parse_copy_columns(true)?;
                set_once(&mut o.force_not_null, columns)
            }
            "force_null" => {
                let columns = self.parse_copy_columns(true)?;
                set_once(&mut o.force_null, columns)
            }
            "on_error" => {
                let word = self.parse_copy_word()?.unwrap_or_default();
                set_once(&mut o.on_error, word)
            }
            _ => Err(SqlError::syntax(format!(
                "option \"{name}\" not recognized"
            ))),
        }
    }

    /// The value of an option in lower case, if there is one.
    fn parse_copy_word(&mut self) -> SqlResult<Option<String>> {
        if matches!(self.peek(), Token::Comma | Token::RParen) {
            return Ok(None);
        }
        Ok(Some(match self.next() {
            Token::IntLit(n) => n.to_string(),
            Token::Ident(s) | Token::StringLit(s) => s.to_ascii_lowercase(),
            other => return Err(SqlError::syntax(format!("unexpected {other:?} in COPY"))),
        }))
    }

    fn parse_copy_string(&mut self, slot: &mut Option<String>) -> SqlResult<()> {
        let _ = self.eat_kw("AS");
        let value = self.parse_string()?;
        set_once(slot, value)
    }

    fn parse_copy_encoding(&mut self) -> SqlResult<()> {
        let name = self.parse_string()?;
        match name.to_ascii_lowercase().as_str() {
            "utf8" | "utf-8" | "unicode" => Ok(()),
            _ => Err(SqlError::feature_not_supported(format!(
                "COPY supports only the encoding UTF8, not \"{name}\""
            ))),
        }
    }

    /// `*` or a list, which only old syntax writes without parentheses.
    fn parse_copy_columns(&mut self, in_parens: bool) -> SqlResult<ColumnChoice> {
        if self.eat(&Token::Star) {
            return Ok(ColumnChoice::All);
        }
        if in_parens {
            return Ok(ColumnChoice::Only(self.parse_ident_list()?));
        }
        let mut names = vec![self.parse_ident()?];
        while self.eat(&Token::Comma) {
            names.push(self.parse_ident()?);
        }
        Ok(ColumnChoice::Only(names))
    }

    fn parse_insert(&mut self, with: Vec<Cte>, recursive: bool) -> SqlResult<InsertStmt> {
        self.expect_kw("INTO")?;
        let (schema, table) = self.parse_object_name()?;
        let alias = match self.eat_kw("AS") {
            true => Some(self.parse_ident()?),
            false => None,
        };
        let columns = if matches!(self.peek(), Token::LParen) && !self.is_kw_at(1, "SELECT") {
            Some(self.parse_ident_list()?)
        } else {
            None
        };

        let overriding = if self.eat_kw("OVERRIDING") {
            let overriding = match self.eat_kw("USER") {
                true => Overriding::User,
                false => {
                    self.expect_kw("SYSTEM")?;
                    Overriding::System
                }
            };
            self.expect_kw("VALUE")?;
            Some(overriding)
        } else {
            None
        };
        let source = if self.eat_kw("DEFAULT") {
            self.expect_kw("VALUES")?;
            InsertSource::DefaultValues
        } else if self.eat_kw("VALUES") {
            let mut rows = Vec::new();
            loop {
                self.expect(&Token::LParen)?;
                let mut row = Vec::new();
                if !matches!(self.peek(), Token::RParen) {
                    loop {
                        row.push(if self.eat_kw("DEFAULT") {
                            Expr::Default
                        } else {
                            self.parse_expr()?
                        });
                        if !self.eat(&Token::Comma) {
                            break;
                        }
                    }
                }
                self.expect(&Token::RParen)?;
                rows.push(row);
                if !self.eat(&Token::Comma) {
                    break;
                }
            }
            InsertSource::Values(rows)
        } else {
            InsertSource::Query(Box::new(self.parse_query()?))
        };

        let on_conflict = if self.eat_kw("ON") {
            self.expect_kw("CONFLICT")?;
            let mut constraint_name = None;
            let mut target_columns = Vec::new();
            let mut target_where = None;
            if self.eat_kw("ON") {
                self.expect_kw("CONSTRAINT")?;
                constraint_name = Some(self.parse_ident()?);
            } else if matches!(self.peek(), Token::LParen) {
                target_columns = self.parse_ident_list()?;
                if self.eat_kw("WHERE") {
                    target_where = Some(self.parse_expr()?);
                }
            }
            self.expect_kw("DO")?;
            let action = if self.eat_kw("NOTHING") {
                OnConflictAction::DoNothing
            } else {
                self.expect_kw("UPDATE")?;
                if constraint_name.is_none() && target_columns.is_empty() {
                    return Err(SqlError::syntax(
                        "ON CONFLICT DO UPDATE requires inference specification or constraint name",
                    ));
                }
                self.expect_kw("SET")?;
                let assignments = self.parse_assignments()?;
                let where_clause = if self.eat_kw("WHERE") {
                    Some(self.parse_expr()?)
                } else {
                    None
                };
                OnConflictAction::DoUpdate {
                    assignments,
                    where_clause,
                }
            };
            Some(OnConflict {
                constraint_name,
                target_columns,
                target_where,
                action,
            })
        } else {
            None
        };

        let returning = if self.eat_kw("RETURNING") {
            self.parse_select_items(false)?
        } else {
            Vec::new()
        };

        Ok(InsertStmt {
            with,
            recursive,
            schema,
            table,
            alias,
            columns,
            overriding,
            source,
            on_conflict,
            returning,
        })
    }

    fn parse_assignments(&mut self) -> SqlResult<Vec<(String, Expr)>> {
        let mut out: Vec<(String, Expr)> = Vec::new();
        loop {
            if matches!(self.peek(), Token::LParen) {
                let cols = self.parse_ident_list()?;
                self.expect(&Token::Eq)?;
                let values = match self.parse_expr()? {
                    Expr::Subquery(query) => (0..cols.len())
                        .map(|i| {
                            let names: Vec<_> = (1..=cols.len()).map(|i| format!("c{i}")).collect();
                            let mut one = select_all(
                                TableFactor::Subquery {
                                    query: query.clone(),
                                    alias: Some("source".into()),
                                    col_aliases: names.clone(),
                                    lateral: false,
                                },
                                Vec::new(),
                            );
                            if let SetExpr::Select(sel) = &mut one.body {
                                sel.projection = vec![SelectItem::Expr {
                                    expr: Expr::Identifier(names[i].clone()),
                                    alias: None,
                                }];
                            }
                            Expr::Subquery(Box::new(one))
                        })
                        .collect(),
                    e => match as_row(&e) {
                        Some(values) => values.to_vec(),
                        None => vec![e],
                    },
                };
                if values.len() != cols.len() {
                    return Err(SqlError::syntax(
                        "number of columns does not match number of values",
                    ));
                }
                out.extend(cols.into_iter().zip(values));
            } else {
                let col = self.parse_ident()?;
                self.expect(&Token::Eq)?;
                let value = self.parse_value()?;
                out.push((col, value));
            }
            if !self.eat(&Token::Comma) {
                break;
            }
        }
        for (i, (col, _)) in out.iter().enumerate() {
            if out[..i].iter().any(|(c, _)| c.eq_ignore_ascii_case(col)) {
                return Err(SqlError::syntax(format!(
                    "multiple assignments to same column \"{col}\""
                )));
            }
        }
        Ok(out)
    }

    fn parse_update(&mut self, with: Vec<Cte>, recursive: bool) -> SqlResult<UpdateStmt> {
        let _ = self.eat_kw("ONLY");
        let (schema, table) = self.parse_object_name()?;
        let alias = self.parse_optional_alias(&["SET"])?;
        self.expect_kw("SET")?;
        let mut assignments = self.parse_assignments()?;
        let mut from = Vec::new();
        let mut from_joins = Vec::new();
        if self.eat_kw("FROM") {
            self.has_open_names = true;
            let (first, joined) = self.parse_from_list()?;
            from.push(first);
            from_joins = joined;
        }
        let mut where_clause = if self.eat_kw("WHERE") {
            Some(self.parse_expr()?)
        } else {
            None
        };
        let mut returning = if self.eat_kw("RETURNING") {
            self.parse_select_items(false)?
        } else {
            Vec::new()
        };
        let exprs = (assignments.iter_mut().map(|(_, e)| e))
            .chain(&mut where_clause)
            .chain(optional_rows::exprs_of(&mut returning));
        optional_rows::mark_write(&mut from, &mut from_joins, exprs);
        Ok(UpdateStmt {
            with,
            recursive,
            schema,
            table,
            alias,
            assignments,
            from,
            from_joins,
            where_clause,
            returning,
        })
    }

    fn parse_delete(&mut self, with: Vec<Cte>, recursive: bool) -> SqlResult<DeleteStmt> {
        self.expect_kw("FROM")?;
        let _ = self.eat_kw("ONLY");
        let (schema, table) = self.parse_object_name()?;
        let alias = self.parse_optional_alias(&["USING", "WHERE", "RETURNING"])?;
        let mut using = Vec::new();
        let mut using_joins = Vec::new();
        if self.eat_kw("USING") {
            self.has_open_names = true;
            let (first, joined) = self.parse_from_list()?;
            using.push(first);
            using_joins = joined;
        }
        let mut where_clause = if self.eat_kw("WHERE") {
            Some(self.parse_expr()?)
        } else {
            None
        };
        let mut returning = if self.eat_kw("RETURNING") {
            self.parse_select_items(false)?
        } else {
            Vec::new()
        };
        let exprs = optional_rows::exprs_of(&mut returning).chain(&mut where_clause);
        optional_rows::mark_write(&mut using, &mut using_joins, exprs);
        Ok(DeleteStmt {
            with,
            recursive,
            schema,
            table,
            alias,
            using,
            using_joins,
            where_clause,
            returning,
        })
    }

    fn parse_merge(&mut self, with: Vec<Cte>, recursive: bool) -> SqlResult<MergeStmt> {
        self.has_open_names = true;
        self.expect_kw("INTO")?;
        let _ = self.eat_kw("ONLY");
        let (schema, table) = self.parse_object_name()?;
        let _ = self.eat(&Token::Star);
        let alias = self.parse_optional_alias(&["USING"])?;
        self.expect_kw("USING")?;
        let _ = self.eat_kw("ONLY");
        let source = self.parse_table_factor()?;
        self.expect_kw("ON")?;
        let on = self.parse_expr()?;
        let mut clauses = Vec::new();
        while self.eat_kw("WHEN") {
            let match_kind = if self.eat_kw("MATCHED") {
                MergeMatchKind::Matched
            } else {
                self.expect_kw("NOT")?;
                self.expect_kw("MATCHED")?;
                if self.eat_kw("BY") {
                    if self.eat_kw("SOURCE") {
                        MergeMatchKind::NotMatchedBySource
                    } else if self.eat_kw("TARGET") {
                        MergeMatchKind::NotMatchedByTarget
                    } else {
                        return Err(SqlError::syntax(
                            "expected SOURCE or TARGET after WHEN NOT MATCHED BY",
                        ));
                    }
                } else {
                    MergeMatchKind::NotMatchedByTarget
                }
            };
            let condition = if self.eat_kw("AND") {
                Some(self.parse_expr()?)
            } else {
                None
            };
            self.expect_kw("THEN")?;
            let action = if self.eat_kw("DO") {
                self.expect_kw("NOTHING")?;
                MergeAction::DoNothing
            } else if self.eat_kw("UPDATE") {
                if match_kind == MergeMatchKind::NotMatchedByTarget {
                    return Err(SqlError::syntax(
                        "UPDATE is not supported in WHEN NOT MATCHED BY TARGET",
                    ));
                }
                self.expect_kw("SET")?;
                MergeAction::Update {
                    assignments: self.parse_assignments()?,
                }
            } else if self.eat_kw("DELETE") {
                if match_kind == MergeMatchKind::NotMatchedByTarget {
                    return Err(SqlError::syntax(
                        "DELETE is not supported in WHEN NOT MATCHED BY TARGET",
                    ));
                }
                MergeAction::Delete
            } else if self.eat_kw("INSERT") {
                if match_kind != MergeMatchKind::NotMatchedByTarget {
                    return Err(SqlError::syntax(
                        "INSERT is only supported in WHEN NOT MATCHED [BY TARGET]",
                    ));
                }
                let columns = if matches!(self.peek(), Token::LParen) {
                    Some(self.parse_ident_list()?)
                } else {
                    None
                };
                let overriding = if self.eat_kw("OVERRIDING") {
                    let overriding = match self.eat_kw("USER") {
                        true => Overriding::User,
                        false => {
                            self.expect_kw("SYSTEM")?;
                            Overriding::System
                        }
                    };
                    self.expect_kw("VALUE")?;
                    Some(overriding)
                } else {
                    None
                };
                let values = if self.eat_kw("DEFAULT") {
                    self.expect_kw("VALUES")?;
                    None
                } else {
                    self.expect_kw("VALUES")?;
                    self.expect(&Token::LParen)?;
                    let mut row = Vec::new();
                    if !matches!(self.peek(), Token::RParen) {
                        loop {
                            row.push(if self.eat_kw("DEFAULT") {
                                Expr::Default
                            } else {
                                self.parse_expr()?
                            });
                            if !self.eat(&Token::Comma) {
                                break;
                            }
                        }
                    }
                    self.expect(&Token::RParen)?;
                    Some(row)
                };
                MergeAction::Insert {
                    columns,
                    overriding,
                    values,
                }
            } else {
                return Err(SqlError::syntax(format!(
                    "expected UPDATE, DELETE, INSERT, or DO NOTHING after THEN, found {:?}",
                    self.peek()
                )));
            };
            clauses.push(MergeWhenClause {
                match_kind,
                condition,
                action,
            });
        }
        if clauses.is_empty() {
            return Err(SqlError::syntax("MERGE requires at least one WHEN clause"));
        }
        let returning = if self.eat_kw("RETURNING") {
            self.parse_select_items(false)?
        } else {
            Vec::new()
        };
        Ok(MergeStmt {
            with,
            recursive,
            schema,
            table,
            alias,
            source,
            on,
            clauses,
            returning,
        })
    }

    fn parse_query(&mut self) -> SqlResult<Query> {
        let prev = self.select_into.take();
        let res = self.nested(Self::parse_query_inner);
        self.select_into = prev;
        res
    }

    fn parse_query_inner(&mut self) -> SqlResult<Query> {
        let (with, recursive) = self.parse_with_clauses()?;
        self.parse_query_after_with(with, recursive)
    }

    fn parse_query_after_with(&mut self, with: Vec<Cte>, recursive: bool) -> SqlResult<Query> {
        let mut body = self.parse_intersect()?;
        loop {
            let union = self.eat_kw("UNION");
            if !union && !self.eat_kw("EXCEPT") {
                break;
            }
            self.grow()?;
            let all = self.eat_kw("ALL");
            let _ = self.eat_kw("DISTINCT");
            let left = Box::new(body);
            let prev = self.select_into.take();
            let right = self.parse_intersect();
            self.select_into = prev;
            let right = Box::new(right?);
            body = if union {
                SetExpr::Union { left, right, all }
            } else {
                SetExpr::Except { left, right, all }
            };
        }

        let order_by = if let Some(order_by) = self.order_by.take() {
            order_by
        } else if self.eat_kw("ORDER") {
            self.expect_kw("BY")?;
            self.parse_order_by_list()?
        } else {
            Vec::new()
        };

        let mut limit = None;
        let mut offset = None;
        let mut locking = None;
        loop {
            if self.eat_kw("LIMIT") {
                if self.eat_kw("ALL") {
                    limit = None;
                } else {
                    limit = Some(self.parse_expr()?);
                }
            } else if self.eat_kw("OFFSET") {
                offset = Some(self.parse_expr()?);
                let _ = self.eat_kw("ROW") || self.eat_kw("ROWS");
            } else if self.eat_kw("FETCH") {
                let _ = self.eat_kw("FIRST") || self.eat_kw("NEXT");
                limit = Some(self.parse_expr()?);
                let _ = self.eat_kw("ROW") || self.eat_kw("ROWS");
                let _ = self.eat_kw("ONLY");
            } else if self.eat_kw("FOR") {
                let mode = if self.eat_kw("UPDATE") {
                    RowLockMode::Update
                } else if self.eat_kw("SHARE") {
                    RowLockMode::Share
                } else if self.eat_kw("NO") {
                    self.expect_kw("KEY")?;
                    self.expect_kw("UPDATE")?;
                    RowLockMode::NoKeyUpdate
                } else {
                    self.expect_kw("KEY")?;
                    self.expect_kw("SHARE")?;
                    RowLockMode::KeyShare
                };
                let mut of_tables = Vec::new();
                if self.eat_kw("OF") {
                    loop {
                        of_tables.push(self.parse_ident()?);
                        if !self.eat(&Token::Comma) {
                            break;
                        }
                    }
                }
                let wait = if self.eat_kw("NOWAIT") {
                    LockWaitPolicy::NoWait
                } else if self.eat_kw("SKIP") {
                    self.expect_kw("LOCKED")?;
                    LockWaitPolicy::SkipLocked
                } else {
                    LockWaitPolicy::Wait
                };
                if locking.is_some() {
                    return Err(SqlError::feature_not_supported(
                        "more than one FOR UPDATE / FOR SHARE clause is not supported",
                    ));
                }
                locking = Some(LockClause {
                    mode,
                    of_tables,
                    wait,
                });
            } else {
                break;
            }
        }

        let mut query = Query {
            with,
            recursive,
            body,
            order_by,
            limit,
            offset,
            locking,
            id: QueryId::default(),
        };
        // `(SELECT ... LIMIT 3) ORDER BY i` is one query, whose clauses can stand on either side.
        if let SetExpr::Query(inner) = query.body {
            let inner = *inner;
            let twice = [
                (!inner.with.is_empty() && !query.with.is_empty(), "WITH"),
                (
                    !inner.order_by.is_empty() && !query.order_by.is_empty(),
                    "ORDER BY",
                ),
                (inner.limit.is_some() && query.limit.is_some(), "LIMIT"),
                (inner.offset.is_some() && query.offset.is_some(), "OFFSET"),
                (
                    inner.locking.is_some() && query.locking.is_some(),
                    "FOR UPDATE",
                ),
            ];
            if let Some((_, clause)) = twice.iter().find(|(twice, _)| *twice) {
                return Err(SqlError::syntax(format!(
                    "multiple {clause} clauses not allowed"
                )));
            }
            if query.with.is_empty() {
                (query.with, query.recursive) = (inner.with, inner.recursive);
            }
            if query.order_by.is_empty() {
                query.order_by = inner.order_by;
            }
            query.limit = query.limit.or(inner.limit);
            query.offset = query.offset.or(inner.offset);
            query.locking = query.locking.or(inner.locking);
            query.body = inner.body;
        }
        optional_rows::mark(&mut query);
        Ok(query)
    }

    /// `INTERSECT` binds tighter than `UNION` and `EXCEPT`.
    fn parse_intersect(&mut self) -> SqlResult<SetExpr> {
        let mut body = self.parse_set_expr_atom()?;
        while self.eat_kw("INTERSECT") {
            self.grow()?;
            let all = self.eat_kw("ALL");
            let _ = self.eat_kw("DISTINCT");
            let prev = self.select_into.take();
            let right = self.parse_set_expr_atom();
            self.select_into = prev;
            body = SetExpr::Intersect {
                left: Box::new(body),
                right: Box::new(right?),
                all,
            };
        }
        Ok(body)
    }

    fn parse_set_expr_atom(&mut self) -> SqlResult<SetExpr> {
        if self.eat(&Token::LParen) {
            let q = self.parse_query()?;
            self.expect(&Token::RParen)?;
            if q.with.is_empty()
                && q.order_by.is_empty()
                && q.limit.is_none()
                && q.offset.is_none()
                && q.locking.is_none()
            {
                return Ok(q.body);
            }
            return Ok(SetExpr::Query(Box::new(q)));
        }
        if self.eat_kw("VALUES") {
            let mut rows = Vec::new();
            loop {
                self.expect(&Token::LParen)?;
                let mut r = Vec::new();
                loop {
                    r.push(self.parse_expr()?);
                    if !self.eat(&Token::Comma) {
                        break;
                    }
                }
                self.expect(&Token::RParen)?;
                rows.push(r);
                if !self.eat(&Token::Comma) {
                    break;
                }
            }
            return Ok(SetExpr::Values(rows));
        }
        self.expect_kw("SELECT")?;
        let outer_named_windows = std::mem::take(&mut self.named_windows);
        let mut distinct = false;
        let mut distinct_on = Vec::new();
        let _ = self.eat_kw("ALL");
        if self.eat_kw("DISTINCT") {
            distinct = true;
            if self.eat_kw("ON") {
                self.expect(&Token::LParen)?;
                loop {
                    distinct_on.push(self.parse_expr()?);
                    if !self.eat(&Token::Comma) {
                        break;
                    }
                }
                self.expect(&Token::RParen)?;
            }
        } else {
            let _ = self.eat_kw("ALL");
        }

        let projection = self.parse_select_items(true)?;
        self.parse_opt_into()?;

        let mut from = Vec::new();
        let mut joins = Vec::new();
        if self.eat_kw("FROM") {
            let (first, joined) = self.parse_from_list()?;
            from.push(first);
            joins = joined;
            self.parse_opt_into()?;
        }

        let where_clause = if self.eat_kw("WHERE") {
            let expr = self.parse_expr()?;
            self.parse_opt_into()?;
            Some(expr)
        } else {
            None
        };

        let (group_by, group_by_distinct) = if self.eat_kw("GROUP") {
            self.expect_kw("BY")?;
            let group_by_distinct = if self.eat_kw("DISTINCT") {
                true
            } else {
                let _ = self.eat_kw("ALL");
                false
            };
            let g = self.parse_grouping_elements()?;
            self.parse_opt_into()?;
            (g, group_by_distinct)
        } else {
            (Vec::new(), false)
        };

        let having = if self.eat_kw("HAVING") {
            let expr = self.parse_expr()?;
            self.parse_opt_into()?;
            Some(expr)
        } else {
            None
        };
        let ons = joins
            .iter()
            .filter_map(|j| Some((j.on.as_ref()?, "JOIN conditions")));
        for (e, place) in ons.chain(where_clause.as_ref().map(|e| (e, "WHERE"))) {
            // Those of a query further out are fine.
            if place != "WHERE" || contains_window(e) || !only_outer_aggregates(e, &from, &joins) {
                reject_calls(e, place)?;
            }
        }
        for g in &group_by {
            g.try_for_each_expr(&mut |e| reject_calls(e, "GROUP BY"))?;
        }
        if having.as_ref().is_some_and(contains_window) {
            return Err(misplaced_window("HAVING"));
        }

        let mut sel = SelectStmt {
            distinct,
            distinct_on,
            projection,
            from,
            joins,
            where_clause,
            group_by,
            group_by_distinct,
            having,
        };
        let mut windows = Vec::new();
        if self.eat_kw("WINDOW") {
            loop {
                let name = self.parse_ident()?;
                self.expect_kw("AS")?;
                self.expect(&Token::LParen)?;
                let (size, copied) = (self.size, self.copied);
                let mut spec = self.parse_window_spec()?;
                use_window(&mut spec, &windows, &mut self.copied)?;
                if windows.iter().any(|(n, ..)| *n == name) {
                    return Err(SqlError::Pg {
                        code: "42P20",
                        message: format!("window \"{name}\" is already defined"),
                    });
                }
                windows.push((name, spec, self.size - size + self.copied - copied));
                if !self.eat(&Token::Comma) {
                    break;
                }
            }
            self.parse_opt_into()?;
        }
        if self.named_windows {
            // `ORDER BY` follows, and belongs to this query as well.
            let order_by = match self.eat_kw("ORDER") {
                true => {
                    self.expect_kw("BY")?;
                    self.parse_order_by_list()?
                }
                false => Vec::new(),
            };
            let mut order_by = order_by;
            let items = sel.projection.iter_mut().filter_map(|i| match i {
                SelectItem::Expr { expr, .. } => Some(expr),
                _ => None,
            });
            for e in items.chain(order_by.iter_mut().map(|ob| &mut ob.expr)) {
                use_windows(e, &windows, &mut self.copied)?;
            }
            self.order_by = Some(order_by).filter(|o| !o.is_empty());
        }
        self.named_windows = outer_named_windows;
        Ok(SetExpr::Select(Box::new(sel)))
    }

    /// Comma-separated list of grouping elements for `GROUP BY` or `GROUPING SETS (...)`.
    fn parse_grouping_elements(&mut self) -> SqlResult<Vec<GroupingElement>> {
        let mut elems = Vec::new();
        loop {
            elems.push(self.nested(Self::parse_grouping_element)?);
            if !self.eat(&Token::Comma) {
                break;
            }
        }
        Ok(elems)
    }

    fn parse_grouping_element(&mut self) -> SqlResult<GroupingElement> {
        if self.is_kw("GROUPING")
            && self.is_kw_at(1, "SETS")
            && matches!(self.peek_at(2), Token::LParen)
        {
            self.next();
            self.next();
            self.next();
            let elems = self.parse_grouping_elements()?;
            self.expect(&Token::RParen)?;
            return Ok(GroupingElement::Set(GroupingSetExpr::GroupingSets(elems)));
        }
        if self.is_kw("ROLLUP") && matches!(self.peek_at(1), Token::LParen) {
            self.next();
            self.next();
            let items = self.parse_rollup_or_cube_items()?;
            self.expect(&Token::RParen)?;
            return Ok(GroupingElement::Set(GroupingSetExpr::Rollup(items)));
        }
        if self.is_kw("CUBE") && matches!(self.peek_at(1), Token::LParen) {
            self.next();
            self.next();
            let items = self.parse_rollup_or_cube_items()?;
            self.expect(&Token::RParen)?;
            return Ok(GroupingElement::Set(GroupingSetExpr::Cube(items)));
        }
        if matches!(self.peek(), Token::LParen) && matches!(self.peek_at(1), Token::RParen) {
            self.next();
            self.next();
            return Ok(GroupingElement::Set(GroupingSetExpr::Tuple(Vec::new())));
        }
        if let Some(items) = self.try_parse_grouping_tuple()? {
            return Ok(GroupingElement::Set(GroupingSetExpr::Tuple(items)));
        }
        Ok(GroupingElement::Expr(self.parse_expr()?))
    }

    /// If the input starts with a bare parenthesized tuple `(e1, e2, ...)` (not `((e1, e2))`,
    /// not `(ROW(e1, e2))`, and not followed by an operator or cast suffix), consume it and
    /// return `Some(exprs)`. Otherwise restore `self.pos` and return `None`.
    fn try_parse_grouping_tuple(&mut self) -> SqlResult<Option<Vec<Expr>>> {
        if !matches!(self.peek(), Token::LParen) {
            return Ok(None);
        }
        let start = self.pos;
        self.next(); // '('
        if self.is_query() || matches!(self.peek(), Token::RParen) {
            self.pos = start;
            return Ok(None);
        }
        let Ok(first) = self.parse_expr() else {
            self.pos = start;
            return Ok(None);
        };
        if !self.eat(&Token::Comma) {
            self.pos = start;
            return Ok(None);
        }
        let mut items = vec![first];
        loop {
            let Ok(e) = self.parse_expr() else {
                self.pos = start;
                return Ok(None);
            };
            items.push(e);
            if !self.eat(&Token::Comma) {
                break;
            }
        }
        if !self.eat(&Token::RParen) {
            self.pos = start;
            return Ok(None);
        }
        let ends_item = matches!(
            self.peek(),
            Token::Comma | Token::RParen | Token::Semi | Token::Eof
        ) || [
            "HAVING",
            "WINDOW",
            "ORDER",
            "LIMIT",
            "OFFSET",
            "FETCH",
            "FOR",
            "UNION",
            "INTERSECT",
            "EXCEPT",
            "INTO",
        ]
        .iter()
        .any(|kw| self.is_kw(kw));
        if !ends_item {
            self.pos = start;
            return Ok(None);
        }
        Ok(Some(items))
    }

    /// Items inside `ROLLUP(...)` or `CUBE(...)`: each item is either an expression `e` or
    /// a parenthesized composite list `(e1, e2, ...)`.
    fn parse_rollup_or_cube_items(&mut self) -> SqlResult<Vec<Vec<Expr>>> {
        let mut items = Vec::new();
        loop {
            if let Some(tuple) = self.try_parse_grouping_tuple()? {
                items.push(tuple);
            } else {
                items.push(vec![self.parse_expr()?]);
            }
            if !self.eat(&Token::Comma) {
                break;
            }
        }
        Ok(items)
    }

    fn parse_opt_into(&mut self) -> SqlResult<()> {
        if !self.is_kw("INTO") {
            return Ok(());
        }
        match &self.select_into {
            None => {
                return Err(SqlError::syntax("SELECT ... INTO is not allowed here"));
            }
            Some(Some(_)) => {
                return Err(SqlError::syntax("INTO specified more than once"));
            }
            Some(None) => {}
        }
        self.next();
        if self.eat_kw("TEMP") || self.eat_kw("TEMPORARY") {
            return Err(SqlError::feature_not_supported(
                "temporary tables are not supported",
            ));
        }
        if self.eat_kw("UNLOGGED") {
            return Err(SqlError::feature_not_supported(
                "UNLOGGED tables are not supported",
            ));
        }
        let _ = self.eat_kw("TABLE");
        let target = self.parse_object_name()?;
        self.select_into = Some(Some(target));
        Ok(())
    }

    fn parse_select_items(&mut self, allow_empty: bool) -> SqlResult<Vec<SelectItem>> {
        let mut items = Vec::new();
        // PostgreSQL allows an empty SELECT target list (e.g., `EXISTS (SELECT FROM tbl WHERE ...)`),
        // but NOT an empty RETURNING list.
        if allow_empty
            && (matches!(self.peek(), Token::RParen | Token::Semi | Token::Eof)
                || self.is_kw("FROM")
                || self.is_kw("INTO")
                || self.is_kw("WHERE")
                || self.is_kw("GROUP")
                || self.is_kw("HAVING")
                || self.is_kw("WINDOW")
                || self.is_kw("UNION")
                || self.is_kw("INTERSECT")
                || self.is_kw("EXCEPT")
                || self.is_kw("ORDER")
                || self.is_kw("LIMIT")
                || self.is_kw("OFFSET")
                || self.is_kw("FETCH")
                || self.is_kw("FOR")
                || self.is_kw("WITH"))
        {
            return Ok(items);
        }
        loop {
            if self.eat(&Token::Star) {
                items.push(SelectItem::Wildcard);
            } else {
                let expr = self.parse_expr()?;
                // Handle `t.*`
                if let Expr::CompoundIdent(parts) = &expr
                    && let [table @ .., star] = &parts[..]
                    && star == "*"
                {
                    items.push(SelectItem::QualifiedWildcard(match table {
                        [table] => table.clone(),
                        _ => same_names::star_with_schema(table),
                    }));
                } else {
                    let alias = if self.eat_kw("AS") {
                        Some(self.parse_ident()?)
                    } else {
                        self.parse_optional_alias(&[
                            "FROM",
                            "WHERE",
                            "GROUP",
                            "HAVING",
                            "ORDER",
                            "LIMIT",
                            "OFFSET",
                            "UNION",
                            "INTERSECT",
                            "EXCEPT",
                            "ON",
                            "JOIN",
                            "INNER",
                            "LEFT",
                            "RIGHT",
                            "FULL",
                            "CROSS",
                            "INTO",
                            "FOR",
                            "FETCH",
                            "WINDOW",
                            "RETURNING",
                            "WITH",
                        ])?
                    };
                    items.push(SelectItem::Expr { expr, alias });
                }
            }
            if !self.eat(&Token::Comma) {
                break;
            }
        }
        Ok(items)
    }

    fn parse_table_factor(&mut self) -> SqlResult<TableFactor> {
        self.nested(Self::parse_table_factor_inner)
    }

    fn parse_table_factor_inner(&mut self) -> SqlResult<TableFactor> {
        let lateral = self.eat_kw("LATERAL");
        if self.eat(&Token::LParen) {
            if self.is_query() {
                let query = self.parse_query()?;
                self.expect(&Token::RParen)?;
                let alias = self.parse_optional_alias(AFTER_TABLE)?;
                let col_aliases = if alias.is_some() && matches!(self.peek(), Token::LParen) {
                    self.parse_ident_list()?
                } else {
                    Vec::new()
                };
                return Ok(TableFactor::Subquery {
                    query: Box::new(query),
                    alias,
                    col_aliases,
                    lateral,
                });
            }
            // Parenthesized table/join expression: `FROM (tab0 AS cor0 CROSS JOIN tab0 cor1)`
            let (first, joins) = self.parse_from_list()?;
            self.expect(&Token::RParen)?;
            return Ok(match joins.is_empty() {
                true => first,
                false => join_group(first, joins),
            });
        }
        let (schema, name) = self.parse_object_name()?;
        // Table-valued function: `generate_series(start, stop [, step]) [AS alias]`
        if name == "generate_series" && self.eat(&Token::LParen) {
            let start = self.parse_expr()?;
            self.expect(&Token::Comma)?;
            let stop = self.parse_expr()?;
            let step = if self.eat(&Token::Comma) {
                Some(self.parse_expr()?)
            } else {
                None
            };
            self.expect(&Token::RParen)?;
            let alias = self.parse_optional_alias(AFTER_TABLE)?;
            let column = match alias.is_some() && matches!(self.peek(), Token::LParen) {
                true => self.parse_ident_list()?.into_iter().next(),
                false => None,
            };
            return Ok(TableFactor::GenerateSeries {
                start,
                stop,
                step,
                alias,
                column,
                lateral,
            });
        }
        // Table-valued function: `unnest(arr1 [, arr2 ...]) [WITH ORDINALITY] [AS alias [(c1, c2)]]`
        if name == "unnest" && self.eat(&Token::LParen) {
            let mut exprs = Vec::new();
            if !matches!(self.peek(), Token::RParen) {
                loop {
                    exprs.push(self.parse_expr()?);
                    if !self.eat(&Token::Comma) {
                        break;
                    }
                }
            }
            self.expect(&Token::RParen)?;
            let with_ordinality = if self.is_kw("WITH") && self.is_kw_at(1, "ORDINALITY") {
                self.next();
                self.next();
                true
            } else {
                false
            };
            let alias = self.parse_optional_alias(AFTER_TABLE)?;
            let col_aliases = if alias.is_some() && matches!(self.peek(), Token::LParen) {
                self.parse_ident_list()?
            } else {
                Vec::new()
            };
            return Ok(TableFactor::Unnest {
                exprs,
                is_call: false,
                without_unnest: false,
                with_ordinality,
                alias,
                col_aliases,
                col_defs: Vec::new(),
                lateral,
            });
        }
        // Generic table-valued function in FROM: e.g. `pg_catalog.pg_partition_ancestors(x) [WITH ORDINALITY] [AS a(c1, c2)]`
        // or `jsonb_to_recordset(x) [AS] a(c1 int, c2 text)` or `jsonb_to_recordset(x) AS (c1 int, c2 text)`
        if self.eat(&Token::LParen) {
            let mut args = Vec::new();
            if !matches!(self.peek(), Token::RParen) {
                loop {
                    args.push(self.parse_argument()?);
                    if !self.eat(&Token::Comma) {
                        break;
                    }
                }
            }
            self.expect(&Token::RParen)?;
            validate_call_args(&args)?;
            let name = function_name(schema, name);
            // Functions can always use the tables before them.
            let mut lateral = lateral;
            if !is_builtin(&name) {
                lateral = lateral || args.iter().any(may_use_tables);
            }
            let mut col_defs = Vec::new();
            let (with_ordinality, mut alias, col_aliases) = if self.is_kw("AS")
                && matches!(self.peek_at(1), Token::LParen)
            {
                self.next();
                col_defs = self.parse_col_def_list()?;
                let with_ordinality = if self.is_kw("WITH") && self.is_kw_at(1, "ORDINALITY") {
                    self.next();
                    self.next();
                    true
                } else {
                    false
                };
                let alias = self.parse_optional_alias(AFTER_TABLE)?;
                let col_aliases = if alias.is_some() && matches!(self.peek(), Token::LParen) {
                    self.parse_ident_list()?
                } else {
                    Vec::new()
                };
                (with_ordinality, alias, col_aliases)
            } else {
                let with_ordinality = if self.is_kw("WITH") && self.is_kw_at(1, "ORDINALITY") {
                    self.next();
                    self.next();
                    true
                } else {
                    false
                };
                if self.is_kw("AS") && matches!(self.peek_at(1), Token::LParen) {
                    self.next();
                    col_defs = self.parse_col_def_list()?;
                    (with_ordinality, None, Vec::new())
                } else {
                    let alias = self.parse_optional_alias(AFTER_TABLE)?;
                    let col_aliases = if alias.is_some() && matches!(self.peek(), Token::LParen) {
                        let (aliases, defs) = self.parse_col_alias_or_def_list()?;
                        col_defs = defs;
                        aliases
                    } else {
                        Vec::new()
                    };
                    (with_ordinality, alias, col_aliases)
                }
            };
            if let Some(columns) = empty_set_columns(&name) {
                if !col_defs.is_empty() {
                    return Err(SqlError::syntax(
                        "a column definition list is only allowed for functions returning \"record\"",
                    ));
                }
                return Ok(TableFactor::Subquery {
                    query: Box::new(select_no_rows(columns)),
                    alias: alias.or(Some(name)),
                    col_aliases,
                    lateral,
                });
            }
            let is_call = !is_builtin(&name);
            // Those with other column names are left alone.
            if alias.is_none() && !is_builtin_srf(&name) {
                alias = Some(base_name(&name).to_string());
            }
            return Ok(TableFactor::Unnest {
                is_call,
                without_unnest: true,
                exprs: vec![Expr::Function {
                    name,
                    function_id: None,
                    args,
                    distinct: false,
                    over: None,
                    filter: None,
                    order_by: Vec::new(),
                }],
                with_ordinality,
                alias,
                col_aliases,
                col_defs,
                lateral,
            });
        }
        if matches!(self.peek(), Token::At) {
            return Err(SqlError::feature_not_supported(
                "table@branch is not available in SQL; connect to the other branch instead",
            ));
        }
        // Time travel on this branch's own history: `AS OF '-5m'` (look ahead so `AS alias` still works!)
        let as_of = if self.is_kw("AS") && self.is_kw_at(1, "OF") {
            self.next();
            self.next();
            Some(self.parse_string_lit()?)
        } else {
            None
        };
        let alias = self.parse_optional_alias(AFTER_TABLE)?;
        if alias.is_some() && matches!(self.peek(), Token::LParen) {
            let col_aliases = self.parse_ident_list()?;
            let table = TableFactor::Table {
                schema,
                name,
                as_of,
                alias: None,
            };
            return Ok(TableFactor::Subquery {
                query: Box::new(select_all(table, Vec::new())),
                alias,
                col_aliases,
                lateral: false,
            });
        }
        Ok(TableFactor::Table {
            schema,
            name,
            as_of,
            alias,
        })
    }

    /// Tables and joins, separated by commas.
    fn parse_from_list(&mut self) -> SqlResult<(TableFactor, Vec<Join>)> {
        let first = self.parse_table_factor()?;
        let mut joins = Vec::new();
        while let Some(j) = self.try_parse_join()? {
            joins.push(j);
        }
        while self.eat(&Token::Comma) {
            let table = self.parse_table_factor()?;
            let mut own = Vec::new();
            while let Some(j) = self.try_parse_join()? {
                own.push(j);
            }
            // These joins do not reach the tables before the comma. In `ON`, the name of one of those is
            // that of a table of the query around this one. For the others it is the same.
            let has_name = |table: &TableFactor, joins: &[Join], name: &[String]| {
                may_have(table, name) || joins.iter().any(|j| may_have(&j.right, name))
            };
            let has_certain = |table: &TableFactor, joins: &[Join], name: &[String]| {
                definitely_has(table, name) || joins.iter().any(|j| definitely_has(&j.right, name))
            };
            let names_table_before = |on: &Expr| {
                let mut found = false;
                for_each_name(on, &mut |name| {
                    // A schema-qualified name that definitely matches an explicit table after the
                    // comma cannot refer to a table before it (a duplicate schema.table is 42712).
                    found |= has_name(&first, &joins, name)
                        && !(name.len() > 2 && has_certain(&table, &own, name));
                });
                found
            };
            let is_group = (own.iter()).any(|j| {
                matches!(j.join_type, JoinType::Right | JoinType::Full)
                    || j.has_using()
                    || j.on.as_ref().is_some_and(names_table_before)
            }) || {
                // Which table has a column without one is only known later. See `Session::open_groups`.
                let mut is_bare = false;
                for on in own.iter().filter_map(|j| j.on.as_ref()) {
                    for_each_name(on, &mut |name| is_bare |= name.len() == 1);
                }
                // These may use the tables before the comma.
                let is_call = |t: &TableFactor| match t {
                    TableFactor::Subquery { lateral, .. } => *lateral,
                    TableFactor::Table { .. } => false,
                    _ => true,
                };
                is_bare && !is_call(&table) && !own.iter().any(|j| is_call(&j.right))
            };
            let (right, rest) = match is_group {
                true => {
                    imply_lateral(&table, &mut own);
                    (join_group(table, own), Vec::new())
                }
                false => (table, own),
            };
            joins.push(Join {
                join_type: JoinType::Cross,
                right,
                on: None,
                using: Vec::new(),
                natural: false,
            });
            joins.extend(rest);
        }
        imply_lateral(&first, &mut joins);
        if !joins.is_empty() {
            self.has_open_names = true;
        }
        Ok((first, joins))
    }

    fn try_parse_join(&mut self) -> SqlResult<Option<Join>> {
        let natural = self.eat_kw("NATURAL");
        let join_type = if self.eat_kw("JOIN") {
            JoinType::Inner
        } else if self.eat_kw("INNER") {
            self.expect_kw("JOIN")?;
            JoinType::Inner
        } else if self.eat_kw("LEFT") {
            let _ = self.eat_kw("OUTER");
            self.expect_kw("JOIN")?;
            JoinType::Left
        } else if self.eat_kw("RIGHT") {
            let _ = self.eat_kw("OUTER");
            self.expect_kw("JOIN")?;
            JoinType::Right
        } else if self.eat_kw("FULL") {
            let _ = self.eat_kw("OUTER");
            self.expect_kw("JOIN")?;
            JoinType::Full
        } else if self.eat_kw("CROSS") {
            if natural {
                return Err(SqlError::syntax(
                    "CROSS JOIN cannot be combined with NATURAL",
                ));
            }
            self.expect_kw("JOIN")?;
            JoinType::Cross
        } else if natural {
            return Err(SqlError::syntax("expected JOIN after NATURAL"));
        } else {
            return Ok(None);
        };

        let right = self.parse_table_factor()?;
        let mut on = None;
        let mut using = Vec::new();
        if natural {
            if self.is_kw("ON") || self.is_kw("USING") {
                return Err(SqlError::syntax("NATURAL JOIN cannot have ON or USING"));
            }
        } else {
            if self.eat_kw("ON") {
                on = Some(self.parse_expr()?);
            } else if self.eat_kw("USING") {
                using = self.parse_ident_list()?;
            }
            if (join_type == JoinType::Cross) != (on.is_none() && using.is_empty()) {
                let message = match join_type {
                    JoinType::Cross => "CROSS JOIN takes no condition",
                    _ => "a join needs ON or USING",
                };
                return Err(SqlError::syntax(message));
            }
        }
        Ok(Some(Join {
            join_type,
            right,
            on,
            using,
            natural,
        }))
    }

    fn parse_optional_alias(&mut self, stop_kws: &[&str]) -> SqlResult<Option<String>> {
        if self.eat_kw("AS") {
            return Ok(Some(self.parse_ident()?));
        }
        match self.peek() {
            Token::Ident(s) if s.eq_ignore_ascii_case("NATURAL") => Ok(None),
            Token::Ident(s) => {
                // `CREATE` starts the next element of a `CREATE SCHEMA`.
                if (stop_kws.iter().chain(&["CREATE", "GRANT"]))
                    .any(|kw| s.eq_ignore_ascii_case(kw))
                {
                    Ok(None)
                } else {
                    Ok(Some(self.parse_ident()?))
                }
            }
            Token::QuotedIdent(_) => Ok(Some(self.parse_ident()?)),
            _ => Ok(None),
        }
    }

    fn parse_order_by_list(&mut self) -> SqlResult<Vec<OrderByExpr>> {
        let mut out = Vec::new();
        loop {
            let expr = self.parse_expr()?;
            let asc = if self.eat_kw("DESC") {
                false
            } else {
                let _ = self.eat_kw("ASC");
                true
            };
            let nulls_first = if self.eat_kw("NULLS") {
                if self.eat_kw("FIRST") {
                    Some(true)
                } else {
                    self.expect_kw("LAST")?;
                    Some(false)
                }
            } else {
                None
            };
            out.push(OrderByExpr {
                expr,
                asc,
                nulls_first,
            });
            if !self.eat(&Token::Comma) {
                break;
            }
        }
        Ok(out)
    }

    // ---- Pratt expression parser ----

    /// An expression, or `DEFAULT`.
    fn parse_value(&mut self) -> SqlResult<Expr> {
        match self.eat_kw("DEFAULT") {
            true => Ok(Expr::Default),
            false => self.parse_expr(),
        }
    }

    fn parse_expr(&mut self) -> SqlResult<Expr> {
        self.parse_expr_bp(0)
    }

    fn parse_expr_bp(&mut self, min_bp: u8) -> SqlResult<Expr> {
        self.nested(|p| p.parse_expr_bp_inner(min_bp))
    }

    fn parse_expr_bp_inner(&mut self, min_bp: u8) -> SqlResult<Expr> {
        let mut lhs = self.parse_prefix_expr()?;
        // Comparisons do not chain: `a < b < c` is an error.
        let mut is_comparison = false;

        loop {
            // Every round wraps `lhs` in one more node.
            self.grow()?;
            // Postfix array subscript `expr[idx]`
            if self.eat(&Token::LBracket) {
                lhs = self.parse_subscript(lhs)?;
                continue;
            }

            // `(row).field`
            if self.eat(&Token::Dot) {
                let name = match self.eat(&Token::Star) {
                    true => "*".into(),
                    false => self.parse_ident()?,
                };
                lhs = Expr::Field {
                    expr: Box::new(lhs),
                    name,
                };
                continue;
            }

            // Postfix `::type` cast (highest precedence)
            if self.eat(&Token::DoubleColon) {
                lhs = self.parse_cast_suffix(lhs)?;
                continue;
            }

            // Postfix `IS [NOT] NULL` / `IS [NOT] TRUE|FALSE` / `IS [NOT] DISTINCT FROM expr`
            if min_bp <= 28 && self.eat_kw("IS") {
                is_comparison = false;
                lhs = self.parse_is(lhs)?;
                continue;
            }

            // `[NOT] IN (...)`, `[NOT] BETWEEN a AND b`, `[NOT] LIKE / ILIKE / SIMILAR TO`
            if min_bp <= 34
                && (self.is_kw("IN")
                    || self.is_kw("BETWEEN")
                    || self.is_kw("LIKE")
                    || self.is_kw("ILIKE")
                    || (self.is_kw("SIMILAR") && self.is_kw_at(1, "TO"))
                    || (self.is_kw("NOT")
                        && (self.is_kw_at(1, "IN")
                            || self.is_kw_at(1, "BETWEEN")
                            || self.is_kw_at(1, "LIKE")
                            || self.is_kw_at(1, "ILIKE")
                            || (self.is_kw_at(1, "SIMILAR") && self.is_kw_at(2, "TO")))))
            {
                lhs = self.parse_in_between_like(lhs)?;
                continue;
            }

            // Postfix `COLLATE <schema.collation | collation>` (standard PG no-op pass-through)
            if self.eat_kw("COLLATE") {
                let _ = self.parse_ident()?;
                if self.eat(&Token::Dot) {
                    let _ = self.parse_ident()?;
                }
                continue;
            }

            // PostgreSQL `OPERATOR(schema.op)` infix operator syntax (used by `psql \d`)
            if min_bp <= 30 && self.eat_kw("OPERATOR") {
                lhs = self.parse_named_operator(lhs)?;
                continue;
            }

            if min_bp <= 66
                && self.is_kw("AT")
                && self.is_kw_at(1, "TIME")
                && self.is_kw_at(2, "ZONE")
            {
                self.pos += 3;
                let zone = self.parse_expr_bp(67)?;
                lhs = call("timezone", vec![zone, lhs]);
                continue;
            }

            if min_bp <= 64 && self.eat(&Token::Caret) {
                let rhs = self.parse_expr_bp(65)?;
                lhs = call("power", vec![lhs, rhs]);
                continue;
            }

            if min_bp <= 40 && self.eat(&Token::CaretAt) {
                if self.is_kw("ANY") || self.is_kw("SOME") || self.is_kw("ALL") {
                    lhs = self.parse_any_all(lhs, BinaryOp::StartsWith)?;
                } else {
                    let rhs = self.parse_expr_bp(41)?;
                    lhs = call("starts_with", vec![lhs, rhs]);
                }
                continue;
            }

            // Infix binary operators
            let Some((op, l_bp, r_bp)) = self.peek_infix_op() else {
                break;
            };
            if l_bp < min_bp {
                break;
            }
            let compares = l_bp == COMPARISON;
            if compares && is_comparison {
                return Err(SqlError::syntax("comparisons cannot be chained"));
            }
            is_comparison = compares;
            self.next();
            // Check for `expr op ANY(...)` / `expr op SOME(...)` / `expr op ALL(...)`
            if (self.is_kw("ANY") || self.is_kw("SOME") || self.is_kw("ALL"))
                && matches!(self.peek_at(1), Token::LParen)
            {
                lhs = self.parse_any_all(lhs, op)?;
                continue;
            }
            let mut rhs = self.parse_expr_bp(r_bp)?;
            if op == BinaryOp::Concat {
                show_regclass(&mut lhs);
                show_regclass(&mut rhs);
            }
            lhs = match compares {
                true => {
                    if !matches!(op, BinaryOp::Eq | BinaryOp::Neq) {
                        self.grow_rows(&lhs)?;
                    }
                    compare(lhs, op, rhs)?
                }
                false => binary(lhs, op, rhs),
            };
        }

        Ok(lhs)
    }

    /// `expr[idx]` or `expr[from:to]`, after the bracket.
    fn parse_subscript(&mut self, mut lhs: Expr) -> SqlResult<Expr> {
        let from = match self.peek() {
            Token::Colon => Expr::Literal(Value::Int64(1)),
            _ => self.parse_expr()?,
        };
        if self.eat(&Token::Colon) {
            let to = match self.peek() {
                Token::RBracket => Expr::Literal(Value::Int64(i64::MAX)),
                _ => self.parse_expr()?,
            };
            self.expect(&Token::RBracket)?;
            lhs = call("__kvist_slice", vec![lhs, from, to]);
            return Ok(lhs);
        }
        let index = from;
        self.expect(&Token::RBracket)?;
        lhs = Expr::Subscript {
            expr: Box::new(lhs),
            index: Box::new(index),
        };
        Ok(lhs)
    }

    /// The type after `expr::`.
    fn parse_cast_suffix(&mut self, mut lhs: Expr) -> SqlResult<Expr> {
        let save = self.pos;
        let mut tname = self.parse_ident().unwrap_or_default();
        if self.eat(&Token::Dot) {
            tname = self.parse_ident().unwrap_or_default();
        }
        let consume_array = |parser: &mut Self| -> bool {
            let mut is_array = false;
            while matches!(parser.peek(), Token::LBracket)
                && matches!(parser.peek_at(1), Token::RBracket)
            {
                parser.next();
                parser.next();
                is_array = true;
            }
            is_array
        };
        let lower = tname.to_ascii_lowercase();
        match lower.as_str() {
            "regclass" => {
                let is_array = consume_array(self);
                lhs = call(
                    if is_array {
                        "__kvist_regclass_array"
                    } else {
                        REGCLASS.cast
                    },
                    vec![lhs],
                );
            }
            "regproc" => {
                let is_array = consume_array(self);
                if is_array {
                    lhs = call("__kvist_regproc_array", vec![lhs]);
                } else {
                    regclass_to_oid(&mut lhs);
                    lhs = call(REGPROC.cast, vec![lhs]);
                }
            }
            "regprocedure" => {
                let is_array = consume_array(self);
                if is_array {
                    lhs = call("__kvist_regprocedure_array", vec![lhs]);
                } else {
                    regclass_to_oid(&mut lhs);
                    lhs = call(REGPROCEDURE.cast, vec![lhs]);
                }
            }
            "regtype" => {
                let is_array = consume_array(self);
                lhs = call(
                    if is_array {
                        "__kvist_regtype_array"
                    } else {
                        "__kvist_regtype"
                    },
                    vec![lhs],
                );
            }
            "regnamespace" => {
                let is_array = consume_array(self);
                lhs = call(
                    if is_array {
                        "__kvist_regnamespace_array"
                    } else {
                        "__kvist_regnamespace"
                    },
                    vec![lhs],
                );
            }
            "regrole" | "regconfig" | "regdictionary" | "regoper" | "regoperator"
            | "regcollation" => {
                let is_array = consume_array(self);
                let fn_name = if is_array {
                    format!("__kvist_{lower}_array")
                } else {
                    format!("__kvist_{lower}")
                };
                lhs = call(&fn_name, vec![lhs]);
            }
            _ => {
                self.pos = save;
                lhs = self.parse_cast(lhs)?;
                if let Expr::Cast {
                    expr,
                    data_type: DataType::Text,
                    ..
                } = &mut lhs
                {
                    show_regclass(expr);
                } else if let Expr::Cast { expr, .. } = &mut lhs {
                    regclass_to_oid(expr);
                }
            }
        }
        Ok(lhs)
    }

    /// What follows `expr IS`.
    fn parse_is(&mut self, mut lhs: Expr) -> SqlResult<Expr> {
        let negated = self.eat_kw("NOT");
        if let Some(values) = as_row(&lhs)
            && self.is_kw("NULL")
        {
            self.next();
            let each = values.iter().map(|e| match as_row(e) {
                // A row in a row is not NULL, whatever is in it.
                Some(_) => Expr::Literal(Value::Bool(negated)),
                None => Expr::IsNull {
                    expr: Box::new(e.clone()),
                    negated,
                },
            });
            lhs =
                join_all(each.collect(), BinaryOp::And).unwrap_or(Expr::Literal(Value::Bool(true)));
            return Ok(lhs);
        }
        if self.eat_kw("NULL") || self.eat_kw("UNKNOWN") {
            lhs = Expr::IsNull {
                expr: Box::new(lhs),
                negated,
            };
            Ok(lhs)
        } else if self.eat_kw("DISTINCT") {
            self.expect_kw("FROM")?;
            let rhs = self.parse_expr_bp(31)?;
            build_distinct_from(lhs, rhs, negated)
        } else if self.is_kw("TRUE") || self.is_kw("FALSE") {
            // Never NULL: `NULL IS TRUE` is false, and `NULL IS NOT TRUE` is true.
            let value = Expr::Literal(Value::Bool(self.eat_kw("TRUE") || !self.eat_kw("FALSE")));
            let name = match negated {
                true => "__kvist_distinct_from",
                false => "__kvist_not_distinct_from",
            };
            Ok(call(name, vec![lhs, value]))
        } else {
            Err(SqlError::syntax(
                "expected NULL, TRUE, FALSE, or DISTINCT FROM after IS",
            ))
        }
    }

    /// `[NOT] IN | BETWEEN | LIKE | ILIKE` after an expression.
    fn parse_in_between_like(&mut self, mut lhs: Expr) -> SqlResult<Expr> {
        let negated = self.eat_kw("NOT");
        if self.eat_kw("IN") {
            self.expect(&Token::LParen)?;
            if self.is_query() {
                let mut sq = self.parse_query()?;
                self.expect(&Token::RParen)?;
                compare_regclasses_in(&mut lhs, &mut sq);
                lhs = Expr::InSubquery {
                    expr: Box::new(lhs),
                    subquery: Box::new(sq),
                    negated,
                };
            } else {
                let size = self.size;
                let mut list = Vec::new();
                if !matches!(self.peek(), Token::RParen) {
                    loop {
                        list.push(self.parse_expr()?);
                        if !self.eat(&Token::Comma) {
                            break;
                        }
                    }
                }
                self.expect(&Token::RParen)?;
                if as_row(&lhs).is_some() || list.iter().any(|r| as_row(r).is_some()) {
                    self.repeat(size, list.len())?;
                    let each = (list.into_iter())
                        .map(|r| compare(lhs.clone(), BinaryOp::Eq, r))
                        .collect::<SqlResult<Vec<_>>>()?;
                    let any = join_all(each, BinaryOp::Or);
                    let any = any.unwrap_or(Expr::Literal(Value::Bool(false)));
                    lhs = if negated { not(any) } else { any };
                    return Ok(lhs);
                }
                for item in &mut list {
                    compare_regclasses(&mut lhs, item);
                }
                lhs = Expr::InList {
                    expr: Box::new(lhs),
                    list,
                    negated,
                };
            }
            return Ok(lhs);
        }
        if self.eat_kw("BETWEEN") {
            let symmetric = self.eat_kw("SYMMETRIC");
            let _ = !symmetric && self.eat_kw("ASYMMETRIC");
            let low = self.parse_expr_bp(35)?;
            self.expect_kw("AND")?;
            let high = self.parse_expr_bp(35)?;
            if symmetric
                || as_row(&lhs).is_some()
                || as_row(&low).is_some()
                || as_row(&high).is_some()
            {
                self.repeat(self.size, if symmetric { 4 } else { 2 })?;
                self.grow_rows(&lhs)?;
                let between = |low: &Expr, high: &Expr| -> SqlResult<Expr> {
                    let from = compare(lhs.clone(), BinaryOp::Gte, low.clone())?;
                    let to = compare(lhs.clone(), BinaryOp::Lte, high.clone())?;
                    Ok(binary(from, BinaryOp::And, to))
                };
                let mut res = between(&low, &high)?;
                if symmetric {
                    res = binary(res, BinaryOp::Or, between(&high, &low)?);
                }
                lhs = if negated { not(res) } else { res };
                return Ok(lhs);
            }
            lhs = Expr::Between {
                expr: Box::new(lhs),
                low: Box::new(low),
                high: Box::new(high),
                negated,
            };
            return Ok(lhs);
        }
        if self.eat_kw("SIMILAR") {
            self.expect_kw("TO")?;
            let rhs = self.parse_expr_bp(35)?;
            let mut args = vec![lhs, rhs];
            if self.eat_kw("ESCAPE") {
                args.push(self.parse_expr_bp(35)?);
            }
            let mut e = call("__kvist_similar_to", args);
            if negated {
                e = Expr::Unary {
                    op: UnaryOp::Not,
                    expr: Box::new(e),
                };
            }
            return Ok(e);
        }
        let is_ilike = self.eat_kw("ILIKE");
        if !is_ilike {
            self.expect_kw("LIKE")?;
        }
        if (self.is_kw("ANY") || self.is_kw("SOME") || self.is_kw("ALL"))
            && matches!(self.peek_at(1), Token::LParen)
        {
            let op = match (is_ilike, negated) {
                (false, false) => BinaryOp::Like,
                (true, false) => BinaryOp::ILike,
                (false, true) => BinaryOp::NotLike,
                (true, true) => BinaryOp::NotILike,
            };
            return self.parse_any_all(lhs, op);
        }
        let mut rhs = self.parse_expr_bp(35)?;
        if self.eat_kw("ESCAPE") {
            let escape = self.parse_expr_bp(35)?;
            rhs = call("__kvist_like_escape", vec![rhs, escape]);
        }
        let mut e = Expr::Binary {
            left: Box::new(lhs),
            op: if is_ilike {
                BinaryOp::ILike
            } else {
                BinaryOp::Like
            },
            right: Box::new(rhs),
        };
        if negated {
            e = Expr::Unary {
                op: UnaryOp::Not,
                expr: Box::new(e),
            };
        }
        lhs = e;
        Ok(lhs)
    }

    /// What follows `expr OPERATOR`.
    fn parse_named_operator(&mut self, mut lhs: Expr) -> SqlResult<Expr> {
        self.expect(&Token::LParen)?;
        if matches!(self.peek(), Token::Ident(_)) && matches!(self.peek_at(1), Token::Dot) {
            self.next();
            self.next();
        }
        let op = match self.next() {
            Token::Tilde => BinaryOp::RegexMatch,
            Token::TildeStar => BinaryOp::RegexIMatch,
            Token::BangTilde => BinaryOp::RegexNotMatch,
            Token::BangTildeStar => BinaryOp::RegexNotIMatch,
            Token::Eq => BinaryOp::Eq,
            Token::Neq => BinaryOp::Neq,
            Token::Lt => BinaryOp::Lt,
            Token::Lte => BinaryOp::Lte,
            Token::Gt => BinaryOp::Gt,
            Token::Gte => BinaryOp::Gte,
            Token::Plus => BinaryOp::Add,
            Token::Minus => BinaryOp::Sub,
            Token::Star => BinaryOp::Mul,
            Token::Slash => BinaryOp::Div,
            Token::AtAt => BinaryOp::TsMatch,
            Token::AtQuestion => BinaryOp::JsonPathExists,
            Token::Percent => BinaryOp::Mod,
            Token::Similar => BinaryOp::WordSimilar,
            Token::SimilarBy => BinaryOp::HasSimilarWord,
            Token::StrictSimilar => BinaryOp::StrictWordSimilar,
            Token::StrictSimilarBy => BinaryOp::HasStrictSimilarWord,
            Token::ShiftLeft => BinaryOp::ShiftLeft,
            Token::ShiftRight => BinaryOp::ShiftRight,
            Token::ShiftLeftEq => BinaryOp::NetWithinEq,
            Token::ShiftRightEq => BinaryOp::NetContainsEq,
            Token::Hash => BinaryOp::BitXor,
            Token::Amp => BinaryOp::BitAnd,
            Token::Pipe => BinaryOp::BitOr,
            Token::AmpAmp => BinaryOp::ArrayOverlap,
            Token::Concat => BinaryOp::Concat,
            Token::AtGt => BinaryOp::JsonContains,
            Token::LtAt => BinaryOp::ContainedBy,
            Token::Like => BinaryOp::Like,
            Token::ILike => BinaryOp::ILike,
            Token::NotLike => BinaryOp::NotLike,
            Token::NotILike => BinaryOp::NotILike,
            Token::CaretAt => {
                self.expect(&Token::RParen)?;
                if self.is_kw("ANY") || self.is_kw("SOME") || self.is_kw("ALL") {
                    return self.parse_any_all(lhs, BinaryOp::StartsWith);
                }
                let rhs = self.parse_expr_bp(31)?;
                return Ok(call("starts_with", vec![lhs, rhs]));
            }
            Token::VecL2 => BinaryOp::VecL2,
            Token::VecCosine => BinaryOp::VecCosine,
            Token::VecIp => BinaryOp::VecIp,
            other => {
                return Err(SqlError::syntax(format!("unsupported OPERATOR({other:?})")));
            }
        };
        self.expect(&Token::RParen)?;
        let rhs = self.parse_expr_bp(31)?;
        lhs = if matches!(
            op,
            BinaryOp::Eq
                | BinaryOp::Neq
                | BinaryOp::Lt
                | BinaryOp::Lte
                | BinaryOp::Gt
                | BinaryOp::Gte
        ) && (as_row(&lhs).is_some()
            || as_row(&rhs).is_some()
            || matches!((&lhs, &rhs), (Expr::Subquery(_), Expr::Subquery(_))))
        {
            compare(lhs, op, rhs)?
        } else {
            Expr::Binary {
                left: Box::new(lhs),
                op,
                right: Box::new(rhs),
            }
        };
        Ok(lhs)
    }

    /// `ANY (...)`, `SOME (...)` or `ALL (...)` after an operator.
    fn parse_any_all(&mut self, mut lhs: Expr, op: BinaryOp) -> SqlResult<Expr> {
        let is_all = self.eat_kw("ALL");
        if !is_all {
            self.next();
        }
        self.expect(&Token::LParen)?;
        let mut right = if self.is_query() {
            Expr::Subquery(Box::new(self.parse_query()?))
        } else {
            self.parse_expr()?
        };
        self.expect(&Token::RParen)?;
        match &mut right {
            Expr::Subquery(query) => compare_regclasses_in(&mut lhs, query),
            Expr::ArrayLiteral(items) => {
                for item in items {
                    compare_regclasses(&mut lhs, item);
                }
            }
            // The names in an array of texts are compared as they are.
            _ => {}
        }
        lhs = Expr::AnyAll {
            expr: Box::new(lhs),
            op,
            all: is_all,
            right: Box::new(right),
        };
        Ok(lhs)
    }

    fn peek_infix_op(&self) -> Option<(BinaryOp, u8, u8)> {
        match self.peek() {
            Token::Ident(s) if s.eq_ignore_ascii_case("OR") => Some((BinaryOp::Or, 10, 11)),
            Token::Ident(s) if s.eq_ignore_ascii_case("AND") => Some((BinaryOp::And, 20, 21)),
            Token::Eq => Some((BinaryOp::Eq, COMPARISON, 31)),
            Token::Neq => Some((BinaryOp::Neq, COMPARISON, 31)),
            Token::Lt => Some((BinaryOp::Lt, COMPARISON, 31)),
            Token::Lte => Some((BinaryOp::Lte, COMPARISON, 31)),
            Token::Gt => Some((BinaryOp::Gt, COMPARISON, 31)),
            Token::Gte => Some((BinaryOp::Gte, COMPARISON, 31)),
            Token::Tilde => Some((BinaryOp::RegexMatch, 40, 41)),
            Token::TildeStar => Some((BinaryOp::RegexIMatch, 40, 41)),
            Token::BangTilde => Some((BinaryOp::RegexNotMatch, 40, 41)),
            Token::BangTildeStar => Some((BinaryOp::RegexNotIMatch, 40, 41)),
            Token::AtGt => Some((BinaryOp::JsonContains, 40, 41)),
            Token::LtAt => Some((BinaryOp::ContainedBy, 40, 41)),
            Token::AmpAmp => Some((BinaryOp::ArrayOverlap, 40, 41)),
            Token::Question => Some((BinaryOp::JsonKeyExists, 40, 41)),
            Token::QuestionPipe => Some((BinaryOp::JsonKeyAny, 40, 41)),
            Token::QuestionAmp => Some((BinaryOp::JsonKeyAll, 40, 41)),
            Token::Concat => Some((BinaryOp::Concat, 40, 41)),
            Token::VecL2 => Some((BinaryOp::VecL2, 40, 41)),
            Token::VecCosine => Some((BinaryOp::VecCosine, 40, 41)),
            Token::VecIp => Some((BinaryOp::VecIp, 40, 41)),
            Token::AtAt => Some((BinaryOp::TsMatch, 40, 41)),
            Token::AtQuestion => Some((BinaryOp::JsonPathExists, 40, 41)),
            Token::Similar => Some((BinaryOp::WordSimilar, 40, 41)),
            Token::SimilarBy => Some((BinaryOp::HasSimilarWord, 40, 41)),
            Token::StrictSimilar => Some((BinaryOp::StrictWordSimilar, 40, 41)),
            Token::StrictSimilarBy => Some((BinaryOp::HasStrictSimilarWord, 40, 41)),
            Token::ShiftLeft => Some((BinaryOp::ShiftLeft, 40, 41)),
            Token::ShiftRight => Some((BinaryOp::ShiftRight, 40, 41)),
            Token::ShiftLeftEq => Some((BinaryOp::NetWithinEq, 40, 41)),
            Token::ShiftRightEq => Some((BinaryOp::NetContainsEq, 40, 41)),
            Token::Hash => Some((BinaryOp::BitXor, 40, 41)),
            Token::Like => Some((BinaryOp::Like, 40, 41)),
            Token::ILike => Some((BinaryOp::ILike, 40, 41)),
            Token::NotLike => Some((BinaryOp::NotLike, 40, 41)),
            Token::NotILike => Some((BinaryOp::NotILike, 40, 41)),
            Token::Plus => Some((BinaryOp::Add, 50, 51)),
            Token::Minus => Some((BinaryOp::Sub, 50, 51)),
            Token::Star => Some((BinaryOp::Mul, 60, 61)),
            Token::Slash => Some((BinaryOp::Div, 60, 61)),
            Token::Percent => Some((BinaryOp::Mod, 60, 61)),
            Token::Amp => Some((BinaryOp::BitAnd, 40, 41)),
            Token::Pipe => Some((BinaryOp::BitOr, 40, 41)),
            Token::Arrow => Some((BinaryOp::JsonGet, 40, 41)),
            Token::DoubleArrow => Some((BinaryOp::JsonGetText, 40, 41)),
            Token::HashArrow => Some((BinaryOp::JsonPath, 40, 41)),
            Token::HashDoubleArrow => Some((BinaryOp::JsonPathText, 40, 41)),
            _ => None,
        }
    }

    fn parse_prefix_expr(&mut self) -> SqlResult<Expr> {
        if self.eat_kw("NOT") {
            if self.eat_kw("EXISTS") {
                self.expect(&Token::LParen)?;
                let sq = self.parse_query()?;
                self.expect(&Token::RParen)?;
                return Ok(Expr::Exists {
                    subquery: Box::new(sq),
                    negated: true,
                });
            }
            let inner = self.parse_expr_bp(25)?;
            return Ok(Expr::Unary {
                op: UnaryOp::Not,
                expr: Box::new(inner),
            });
        }
        if self.eat(&Token::Minus) {
            let inner = self.parse_expr_bp(75)?;
            // Part of the number: `-9223372036854775808` fits into a bigint.
            let smallest = |n: &crate::numeric::PgNumeric| n.to_string() == "9223372036854775808";
            match &inner {
                Expr::Literal(Value::Int64(n)) if *n != i64::MIN => {
                    return Ok(Expr::Literal(Value::Int64(-n)));
                }
                Expr::Literal(Value::Numeric(n)) if smallest(n) => {
                    return Ok(Expr::Literal(Value::Int64(i64::MIN)));
                }
                _ => {}
            }
            return Ok(Expr::Unary {
                op: UnaryOp::Neg,
                expr: Box::new(inner),
            });
        }
        if self.eat(&Token::BangBang) {
            let inner = self.parse_expr_bp(41)?;
            return Ok(call("tsquery_not", vec![inner]));
        }
        if self.eat(&Token::Plus) {
            let inner = self.parse_expr_bp(75)?;
            return Ok(Expr::Unary {
                op: UnaryOp::Plus,
                expr: Box::new(inner),
            });
        }
        if self.eat_kw("EXISTS") {
            self.expect(&Token::LParen)?;
            let sq = self.parse_query()?;
            self.expect(&Token::RParen)?;
            return Ok(Expr::Exists {
                subquery: Box::new(sq),
                negated: false,
            });
        }
        if let Some(e) = self.parse_keyword_expr()? {
            return Ok(e);
        }
        if self.is_kw("ARRAY") && matches!(self.peek_at(1), Token::LBracket) {
            self.next();
            self.next();
            return self.parse_array_items();
        }
        if self.is_kw("ARRAY") && matches!(self.peek_at(1), Token::LParen) {
            self.next();
            self.next();
            let sq = self.parse_query()?;
            self.expect(&Token::RParen)?;
            return Ok(call(
                "__kvist_array_subquery",
                vec![Expr::Subquery(Box::new(sq))],
            ));
        }

        if let Some(cast) = self.parse_typed_literal()? {
            return Ok(cast);
        }
        match self.next() {
            Token::IntLit(i) => Ok(Expr::Literal(Value::Int64(i))),
            Token::FloatLit(f) => Ok(Expr::Literal(Value::Float64(f))),
            Token::NumericLit(s) => Ok(Expr::Literal(Value::Numeric(
                crate::numeric::PgNumeric::parse(&s)?,
            ))),
            Token::StringLit(s) => Ok(Expr::Literal(Value::Text(s))),
            Token::Param(n) => Ok(Expr::Param(n)),
            Token::Star => Ok(Expr::Wildcard),
            Token::LParen => self.parse_parens(),
            Token::Ident(s) => self.parse_named(s.to_ascii_lowercase()),
            Token::QuotedIdent(s) if self.eat(&Token::LParen) => self.parse_quoted_call(s),
            Token::QuotedIdent(s) => self.parse_column(s),
            other => Err(SqlError::syntax(format!(
                "unexpected token in expression: {other:?}"
            ))),
        }
    }

    /// `(SELECT ...)`, `(expr)` or a row `(a, b)`, after the parenthesis.
    fn parse_parens(&mut self) -> SqlResult<Expr> {
        if self.is_query() {
            let sq = self.parse_query()?;
            self.expect(&Token::RParen)?;
            Ok(Expr::Subquery(Box::new(sq)))
        } else {
            let first = self.parse_expr()?;
            if !matches!(self.peek(), Token::Comma) {
                self.expect(&Token::RParen)?;
                return Ok(first);
            }
            let mut items = vec![first];
            while self.eat(&Token::Comma) {
                items.push(self.parse_expr()?);
            }
            self.expect(&Token::RParen)?;
            Ok(call(ROW, items))
        }
    }

    /// `LOCALTIME` or `LOCALTIME(2)`, after the name.
    #[inline(never)]
    fn parse_clock_precision(&mut self, name: &str) -> SqlResult<Expr> {
        let mut args = Vec::new();
        if self.eat(&Token::LParen) {
            let decimals = self.parse_type_modifier()?;
            args.push(Expr::Literal(Value::Int64(decimals)));
            self.expect(&Token::RParen)?;
        }
        Ok(call(name, args))
    }

    /// Constants, `INTERVAL`, `EXTRACT`, `CAST` and `CASE`.
    fn parse_keyword_expr(&mut self) -> SqlResult<Option<Expr>> {
        if self.eat_kw("NULL") {
            return Ok(Some(Expr::Literal(Value::Null)));
        }
        if self.eat_kw("TRUE") {
            return Ok(Some(Expr::Literal(Value::Bool(true))));
        }
        if self.eat_kw("FALSE") {
            return Ok(Some(Expr::Literal(Value::Bool(false))));
        }
        if self.eat_kw("CURRENT_TIMESTAMP") {
            return Ok(Some(call("now", Vec::new())));
        }
        if self.eat_kw("CURRENT_DATE") {
            return Ok(Some(call("current_date", Vec::new())));
        }
        for name in ["localtime", "localtimestamp", "current_time"] {
            if self.eat_kw(name) {
                return self.parse_clock_precision(name).map(Some);
            }
        }
        if self.eat_kw("CURRENT_SCHEMA") && !matches!(self.peek(), Token::LParen) {
            return Ok(Some(call("current_schema", Vec::new())));
        }
        if self.eat_kw("CURRENT_USER") && !matches!(self.peek(), Token::LParen) {
            return Ok(Some(call("current_user", Vec::new())));
        }
        if self.eat_kw("CURRENT_ROLE") && !matches!(self.peek(), Token::LParen) {
            return Ok(Some(call("current_role", Vec::new())));
        }
        if self.eat_kw("SESSION_USER") && !matches!(self.peek(), Token::LParen) {
            return Ok(Some(call("session_user", Vec::new())));
        }
        if self.eat_kw("CURRENT_CATALOG") && !matches!(self.peek(), Token::LParen) {
            return Ok(Some(call("current_database", Vec::new())));
        }
        if self.eat_kw("INTERVAL") {
            let spec = self.parse_string_lit()?;
            // Optional trailing SQL unit qualifier: `INTERVAL '30' DAY`
            let iv = if let Token::Ident(u) = self.peek()
                && matches!(
                    u.to_ascii_lowercase().as_str(),
                    "year"
                        | "years"
                        | "month"
                        | "months"
                        | "week"
                        | "weeks"
                        | "day"
                        | "days"
                        | "hour"
                        | "hours"
                        | "minute"
                        | "minutes"
                        | "second"
                        | "seconds"
                ) {
                let unit = self.parse_ident()?;
                crate::interval::PgInterval::parse_with_unit(&spec, &unit)?
            } else {
                crate::interval::PgInterval::parse(&spec)?
            };
            return Ok(Some(Expr::Literal(Value::Interval(iv))));
        }
        if self.eat_kw("EXTRACT") {
            self.expect(&Token::LParen)?;
            let field = if let Token::StringLit(s) = self.peek().clone() {
                self.next();
                s
            } else {
                self.parse_ident()?
            };
            self.expect_kw("FROM")?;
            let target = self.parse_expr()?;
            self.expect(&Token::RParen)?;
            return Ok(Some(call(
                "extract",
                vec![Expr::Literal(Value::Text(field)), target],
            )));
        }
        if self.eat_kw("CAST") {
            self.expect(&Token::LParen)?;
            let expr = self.parse_expr()?;
            self.expect_kw("AS")?;
            let cast = self.parse_cast_suffix(expr)?;
            self.expect(&Token::RParen)?;
            return Ok(Some(cast));
        }
        if self.eat_kw("CASE") {
            let operand = if !self.is_kw("WHEN") {
                Some(Box::new(self.parse_expr()?))
            } else {
                None
            };
            let mut when_then = Vec::new();
            while self.eat_kw("WHEN") {
                let cond = self.parse_expr()?;
                self.expect_kw("THEN")?;
                let res = self.parse_expr()?;
                when_then.push((cond, res));
            }
            let else_expr = if self.eat_kw("ELSE") {
                Some(Box::new(self.parse_expr()?))
            } else {
                None
            };
            self.expect_kw("END")?;
            return Ok(Some(Expr::Case {
                operand,
                when_then,
                else_expr,
            }));
        }
        Ok(None)
    }

    /// A column or function call that starts with an unquoted name.
    fn parse_named(&mut self, name: String) -> SqlResult<Expr> {
        match self.eat(&Token::LParen) {
            true => self.parse_function_call(name),
            false => self.parse_column(name),
        }
    }

    /// A call like `"left"(s, 3)`, after the parenthesis. The name is only that of a function here,
    /// also if it is a keyword.
    fn parse_quoted_call(&mut self, name: String) -> SqlResult<Expr> {
        let is_syntax = matches!(
            name.as_str(),
            "coalesce" | "nullif" | "greatest" | "least" | "row" | "trim"
        );
        let has_other_case = name.bytes().any(|b| b.is_ascii_uppercase()) && is_builtin(&name);
        if is_syntax || has_other_case {
            return Err(SqlError::Pg {
                code: "42883",
                message: format!("function {name}() does not exist"),
            });
        }
        self.parse_function_call_inner(name, true)
    }

    /// `col`, `table.col`, `table.*` or `schema.fn(...)`.
    fn parse_column(&mut self, first: String) -> SqlResult<Expr> {
        if !self.eat(&Token::Dot) {
            return Ok(Expr::Identifier(first));
        }
        let mut parts = vec![first];
        loop {
            if self.eat(&Token::Star) {
                parts.push("*".into());
                break;
            }
            parts.push(self.parse_ident()?);
            if !self.eat(&Token::Dot) {
                break;
            }
        }
        if self.eat(&Token::LParen) {
            let name = parts.pop().unwrap_or_default();
            let schema = parts.pop();
            let qualified = schema.is_some();
            return self.parse_function_call_inner(function_name(schema, name), qualified);
        }
        if parts.len() > 2 {
            self.has_open_names = true;
        }
        Ok(Expr::CompoundIdent(parts))
    }

    /// `date '2024-01-01'`
    fn parse_typed_literal(&mut self) -> SqlResult<Option<Expr>> {
        const TYPES: &[&str] = &[
            "bool",
            "boolean",
            "smallint",
            "int2",
            "int",
            "integer",
            "int4",
            "bigint",
            "int8",
            "real",
            "float4",
            "float",
            "float8",
            "double",
            "numeric",
            "decimal",
            "text",
            "varchar",
            "uuid",
            "inet",
            "cidr",
            "date",
            "time",
            "timetz",
            "timestamp",
            "timestamptz",
            "json",
            "jsonb",
            "jsonpath",
            "bytea",
            "geometry",
            "geography",
        ];
        let is_type = matches!(self.peek(), Token::Ident(s)
            if TYPES.iter().any(|t| s.eq_ignore_ascii_case(t)));
        let may_follow = matches!(self.peek_at(1), Token::StringLit(_) | Token::LParen)
            || ["PRECISION", "WITH", "WITHOUT"]
                .iter()
                .any(|kw| self.is_kw_at(1, kw));
        if !is_type || !may_follow {
            return Ok(None);
        }
        let start = self.pos;
        if let Ok(mut cast) = self.parse_cast(Expr::Default)
            && let Token::StringLit(s) = self.peek().clone()
            && let Expr::Cast { expr, .. } = &mut cast
        {
            **expr = Expr::Literal(Value::Text(s));
            self.next();
            return Ok(Some(cast));
        }
        self.pos = start;
        Ok(None)
    }

    /// The rest of a call with keywords between the arguments: `substring(s FROM 2 FOR 3)`,
    /// `overlay(s PLACING 'x' FROM 2 FOR 3)`, `trim(LEADING 'x' FROM s)` and `position('x' IN s)`. For ordinary arguments, this is the
    /// first of them, if it had to be parsed to find that out.
    fn parse_keyword_call(&mut self, name: &str) -> SqlResult<KeywordCall> {
        let args = match name {
            "grouping" => {
                let mut args = Vec::new();
                loop {
                    args.push(self.parse_expr()?);
                    if !self.eat(&Token::Comma) {
                        break;
                    }
                }
                self.expect(&Token::RParen)?;
                if args.len() > 31 {
                    return Err(SqlError::Pg {
                        code: "54023",
                        message: "arguments to GROUPING must be fewer than 32".into(),
                    });
                }
                return Ok(KeywordCall::Done(Expr::Grouping(args)));
            }
            "row" => {
                let mut items = Vec::new();
                while !self.eat(&Token::RParen) {
                    items.push(self.parse_expr()?);
                    if !matches!(self.peek(), Token::RParen) {
                        self.expect(&Token::Comma)?;
                    }
                }
                return Ok(KeywordCall::Done(call(ROW, items)));
            }
            "position" => {
                let needle = self.parse_expr_bp(35)?;
                if !self.eat_kw("IN") {
                    return Ok(KeywordCall::Ordinary(Some(needle)));
                }
                return self.finish_call("position", |p| Ok(vec![p.parse_expr()?, needle]));
            }
            "overlay" => {
                let text = self.parse_expr()?;
                if !self.eat_kw("PLACING") {
                    return Ok(KeywordCall::Ordinary(Some(text)));
                }
                let new = self.parse_expr()?;
                self.expect_kw("FROM")?;
                let mut args = vec![text, new, self.parse_expr()?];
                if self.eat_kw("FOR") {
                    args.push(self.parse_expr()?);
                }
                args
            }
            "substring" => {
                let text = self.parse_expr()?;
                let from = match self.eat_kw("FROM") {
                    true => Some(self.parse_expr()?),
                    false => None,
                };
                let length = match self.eat_kw("FOR") {
                    true => Some(self.parse_expr()?),
                    false => None,
                };
                match (from, length) {
                    (None, None) => return Ok(KeywordCall::Ordinary(Some(text))),
                    (Some(from), None) => vec![text, from],
                    (from, Some(length)) => {
                        let from = from.unwrap_or(Expr::Literal(Value::Int64(1)));
                        vec![text, from, length]
                    }
                }
            }
            "trim" => {
                let name = if self.eat_kw("LEADING") {
                    "ltrim"
                } else if self.eat_kw("TRAILING") {
                    "rtrim"
                } else if self.eat_kw("BOTH") {
                    "btrim"
                } else {
                    "trim"
                };
                let chars = match self.is_kw("FROM") {
                    true => None,
                    false => Some(self.parse_expr()?),
                };
                if !self.eat_kw("FROM") {
                    let Some(text) = chars else {
                        return Err(SqlError::syntax("expected FROM in trim()"));
                    };
                    if name == "trim" {
                        return Ok(KeywordCall::Ordinary(Some(text)));
                    }
                    return self.finish_call(name, |_| Ok(vec![text]));
                }
                let name = if name == "trim" { "btrim" } else { name };
                return self.finish_call(name, |p| {
                    Ok([p.parse_expr()?].into_iter().chain(chars).collect())
                });
            }
            "normalize" => {
                let text = self.parse_expr()?;
                if self.eat(&Token::Comma) {
                    let form = match self.peek() {
                        Token::Ident(s)
                            if matches!(
                                s.to_ascii_uppercase().as_str(),
                                "NFC" | "NFD" | "NFKC" | "NFKD"
                            ) =>
                        {
                            let form = s.to_ascii_uppercase();
                            self.next();
                            form
                        }
                        _ => {
                            return Err(SqlError::syntax(
                                "NORMALIZE form must be NFC, NFD, NFKC, or NFKD",
                            ));
                        }
                    };
                    vec![text, Expr::Literal(Value::Text(form))]
                } else {
                    vec![text]
                }
            }
            _ => return Ok(KeywordCall::Ordinary(None)),
        };
        self.finish_call(name, |_| Ok(args))
    }

    fn finish_call(
        &mut self,
        name: &str,
        args: impl FnOnce(&mut Self) -> SqlResult<Vec<Expr>>,
    ) -> SqlResult<KeywordCall> {
        let args = args(self)?;
        self.expect(&Token::RParen)?;
        Ok(KeywordCall::Done(call(name, args)))
    }

    /// The rest of `ARRAY[...]`.
    fn parse_array_items(&mut self) -> SqlResult<Expr> {
        let mut items = Vec::new();
        if !matches!(self.peek(), Token::RBracket) {
            loop {
                items.push(match self.eat(&Token::LBracket) {
                    true => self.nested(Self::parse_array_items)?,
                    false => self.parse_expr()?,
                });
                if !self.eat(&Token::Comma) {
                    break;
                }
            }
        }
        self.expect(&Token::RBracket)?;
        Ok(Expr::ArrayLiteral(items))
    }

    /// The rest of `(PARTITION BY ... ORDER BY ... ROWS ...)`.
    fn parse_window_spec(&mut self) -> SqlResult<WindowSpec> {
        let is_clause = ["PARTITION", "ORDER", "ROWS", "RANGE", "GROUPS"]
            .iter()
            .any(|kw| self.is_kw(kw));
        let name = match self.peek() {
            Token::Ident(_) | Token::QuotedIdent(_) if !is_clause => {
                self.named_windows = true;
                Some(self.parse_ident()?)
            }
            _ => None,
        };
        let mut partition_by = Vec::new();
        let mut order_by = Vec::new();
        if self.eat_kw("PARTITION") {
            self.expect_kw("BY")?;
            loop {
                partition_by.push(self.parse_expr()?);
                if !self.eat(&Token::Comma) {
                    break;
                }
            }
        }
        if self.eat_kw("ORDER") {
            self.expect_kw("BY")?;
            order_by = self.parse_order_by_list()?;
        }
        let frame = self.parse_window_frame()?;
        self.expect(&Token::RParen)?;
        Ok(WindowSpec {
            name,
            partition_by,
            order_by,
            frame,
        })
    }

    fn parse_window_frame(&mut self) -> SqlResult<Option<Box<WindowFrame>>> {
        let by_rows = self.eat_kw("ROWS");
        let by_groups = !by_rows && self.eat_kw("GROUPS");
        if !by_rows && !by_groups && !self.eat_kw("RANGE") {
            return Ok(None);
        }
        let (start, end) = if self.eat_kw("BETWEEN") {
            let start = self.parse_frame_bound()?;
            self.expect_kw("AND")?;
            (start, self.parse_frame_bound()?)
        } else {
            (self.parse_frame_bound()?, FrameBound::CurrentRow)
        };
        let order = |b: &FrameBound| match b {
            FrameBound::UnboundedPreceding => 0,
            FrameBound::Preceding(_) => 1,
            FrameBound::CurrentRow => 2,
            FrameBound::Following(_) => 3,
            FrameBound::UnboundedFollowing => 4,
        };
        if order(&start) == 4 || order(&end) == 0 || order(&start) > order(&end) {
            return Err(SqlError::Pg {
                code: "42P20",
                message: "window frame ends before it starts".into(),
            });
        }
        let mut exclude = FrameExclusion::NoOthers;
        if self.eat_kw("EXCLUDE") {
            exclude = if self.eat_kw("GROUP") {
                FrameExclusion::Group
            } else if self.eat_kw("TIES") {
                FrameExclusion::Ties
            } else if self.eat_kw("CURRENT") {
                self.expect_kw("ROW")?;
                FrameExclusion::CurrentRow
            } else {
                self.expect_kw("NO")?;
                self.expect_kw("OTHERS")?;
                FrameExclusion::NoOthers
            };
        }
        Ok(Some(Box::new(WindowFrame {
            by_rows,
            by_groups,
            start,
            end,
            exclude,
        })))
    }

    fn parse_frame_bound(&mut self) -> SqlResult<FrameBound> {
        if self.eat_kw("CURRENT") {
            self.expect_kw("ROW")?;
            return Ok(FrameBound::CurrentRow);
        }
        if self.eat_kw("UNBOUNDED") {
            if self.eat_kw("PRECEDING") {
                return Ok(FrameBound::UnboundedPreceding);
            }
            self.expect_kw("FOLLOWING")?;
            return Ok(FrameBound::UnboundedFollowing);
        }
        let offset = Box::new(self.parse_expr()?);
        if self.eat_kw("PRECEDING") {
            return Ok(FrameBound::Preceding(offset));
        }
        self.expect_kw("FOLLOWING")?;
        Ok(FrameBound::Following(offset))
    }

    /// An argument of a call: `x`, `name => x`, `name := x` or `VARIADIC array`.
    fn parse_argument(&mut self) -> SqlResult<Expr> {
        let may_be_named = matches!(self.peek(), Token::Ident(_) | Token::QuotedIdent(_));
        let is_named = matches!(
            (self.peek_at(1), self.peek_at(2)),
            (Token::Eq, Token::Gt) | (Token::Colon, Token::Eq)
        );
        if may_be_named && is_named {
            let name = self.parse_ident()?;
            self.next();
            self.next();
            let name = Expr::Literal(Value::Text(name));
            return Ok(call(NAMED_ARG, vec![name, self.parse_expr()?]));
        }
        let is_variadic = self.is_kw("VARIADIC")
            && !matches!(self.peek_at(1), Token::Comma | Token::RParen | Token::Dot);
        if is_variadic {
            self.next();
            return Ok(call(VARIADIC_ARG, vec![self.parse_expr()?]));
        }
        self.parse_expr()
    }

    fn parse_function_call(&mut self, name: String) -> SqlResult<Expr> {
        self.parse_function_call_inner(name, false)
    }

    fn parse_function_call_inner(&mut self, mut name: String, qualified: bool) -> SqlResult<Expr> {
        let mut first = if qualified {
            None
        } else {
            match self.parse_keyword_call(&name)? {
                KeywordCall::Done(e) => return Ok(e),
                KeywordCall::Ordinary(first) => first,
            }
        };
        if name == "trim" {
            name = "btrim".into();
        }
        let mut distinct = false;
        let mut args = Vec::new();
        let mut order_by = Vec::new();
        if first.is_some() || !self.eat(&Token::RParen) {
            if first.is_some() {
                // Nothing can stand before it.
            } else if self.eat_kw("DISTINCT") {
                distinct = true;
            } else {
                let _ = self.eat_kw("ALL");
            }
            loop {
                if let Some(e) = first.take() {
                    args.push(e);
                } else if self.eat(&Token::Star) {
                    args.push(Expr::Wildcard);
                } else {
                    args.push(self.parse_argument()?);
                }
                if self.eat_kw("ORDER") {
                    self.expect_kw("BY")?;
                    order_by = self.parse_order_by_list()?;
                    break;
                }
                if !self.eat(&Token::Comma) {
                    break;
                }
            }
            self.expect(&Token::RParen)?;
            validate_call_args(&args)?;
        }
        let is_ordered_set = is_ordered_set(&name);
        let within_group = self.is_kw("WITHIN")
            && self.peek_at(2) == &Token::LParen
            && matches!(self.peek_at(1), Token::Ident(w) if w.eq_ignore_ascii_case("group"));
        if within_group {
            (args, order_by) = self.parse_within_group(&name, distinct, args, order_by)?;
        } else if is_ordered_set {
            if name.eq_ignore_ascii_case("mode") {
                if args.is_empty() {
                    return Err(SqlError::Pg {
                        code: "42809",
                        message: format!(
                            "WITHIN GROUP is required for ordered-set aggregate {name}"
                        ),
                    });
                }
                return Err(SqlError::Pg {
                    code: "42883",
                    message: format!("function {name}(...) does not exist"),
                });
            } else if args.len() > 1 {
                return Err(SqlError::Pg {
                    code: "42809",
                    message: format!("WITHIN GROUP is required for ordered-set aggregate {name}"),
                });
            }
        }

        let filter = if self.eat_kw("FILTER") {
            self.expect(&Token::LParen)?;
            self.expect_kw("WHERE")?;
            let f = self.parse_expr()?;
            self.expect(&Token::RParen)?;
            Some(Box::new(f))
        } else {
            None
        };

        let over = if !self.eat_kw("OVER") {
            None
        } else if self.eat(&Token::LParen) {
            Some(self.parse_window_spec()?)
        } else {
            self.named_windows = true;
            Some(WindowSpec {
                name: Some(self.parse_ident()?),
                partition_by: Vec::new(),
                order_by: Vec::new(),
                frame: None,
            })
        };

        if over.is_some() && is_ordered_set {
            return Err(SqlError::feature_not_supported(format!(
                "OVER is not supported for ordered-set aggregate {name}"
            )));
        }
        Ok(Expr::Function {
            name,
            function_id: None,
            args,
            distinct,
            over,
            filter,
            order_by,
        })
    }

    /// `WITHIN GROUP (ORDER BY x)`. Returns the arguments, with `x` as the first one, and the order.
    fn parse_within_group(
        &mut self,
        name: &str,
        distinct: bool,
        mut args: Vec<Expr>,
        own_order: Vec<OrderByExpr>,
    ) -> SqlResult<(Vec<Expr>, Vec<OrderByExpr>)> {
        let problem = |code, message: String| Err(SqlError::Pg { code, message });
        for _ in 0..3 {
            self.next();
        }
        self.expect_kw("ORDER")?;
        self.expect_kw("BY")?;
        let order_by = self.parse_order_by_list()?;
        self.expect(&Token::RParen)?;
        if !own_order.is_empty() {
            let message = "cannot use multiple ORDER BY clauses with WITHIN GROUP";
            return problem("42601", message.into());
        }
        if distinct {
            return problem("42601", "cannot use DISTINCT with WITHIN GROUP".into());
        }
        if !is_ordered_set(name) {
            return match is_agg_name(name) {
                true => problem(
                    "42809",
                    format!(
                        "{name} is not an ordered-set aggregate, so it cannot have WITHIN GROUP"
                    ),
                ),
                false => problem("42883", format!("function {name}() does not exist")),
            };
        }
        if name.eq_ignore_ascii_case("mode") {
            if !args.is_empty() || order_by.len() != 1 {
                return problem("42883", format!("function {name}() does not exist"));
            }
            args.push(order_by[0].expr.clone());
            return Ok((args, order_by));
        }
        let sorted = order_by.iter().map(|ob| ob.expr.clone());
        match (args.len(), order_by.len()) {
            (1, 1) => args.splice(0..0, sorted).for_each(drop),
            (0, 2) => return problem("42883", format!("function {name}() does not exist")),
            // There is no such function. The error shows all types.
            _ => args.extend(sorted),
        }
        Ok((args, order_by))
    }
}
