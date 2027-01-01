//! Standard PostgreSQL JSONPath parser and evaluator for `jsonb_path_exists`, `jsonb_path_match`,
//! `jsonb_path_query`, `jsonb_path_query_array`, `jsonb_path_query_first`, and the operators `@?`
//! and `@@`.

use std::borrow::Cow;
use std::cmp::Ordering;

use serde_json::Value as Json;

use crate::error::{SqlError, SqlResult};
use crate::extensions::undefined_function;
use crate::format::sorted_entries;
use crate::interrupt::Interrupt;
use crate::json_number::{self, Kind};
use crate::numeric::PgNumeric;
use crate::regex;
use crate::types::{DataType, Value};

/// Fails if this is not a valid `jsonpath`.
pub(crate) fn check(path: &str) -> SqlResult<()> {
    Parser::new(path).parse().map(drop)
}

/// `target @? path`. Other than `jsonb_path_exists`, this is `NULL` after an error in the document.
#[inline(never)]
pub(crate) fn exists_operator(target: Value, path: Value) -> SqlResult<Value> {
    let vars = Value::Jsonb(Json::Object(serde_json::Map::new()));
    let args = [target, path, vars, Value::Bool(true)];
    let found = eval_jsonb_path("jsonb_path_exists", &args)?;
    Ok(found.map_or(Value::Null, |found| Value::Bool(!found.is_empty())))
}

/// `target @@ path`. Other than `jsonb_path_match`, this is `NULL` after an error in the document
/// and if the path does not give one boolean.
#[inline(never)]
pub(crate) fn match_operator(target: Value, path: Value) -> SqlResult<Value> {
    let vars = Value::Jsonb(Json::Object(serde_json::Map::new()));
    eval_jsonb_path_match(&[target, path, vars, Value::Bool(true)])
}

/// `jsonb_path_match`: the boolean that the path gives.
#[inline(never)]
pub(crate) fn eval_jsonb_path_match(args: &[Value]) -> SqlResult<Value> {
    let Some(found) = eval_jsonb_path("jsonb_path_match", args)? else {
        return Ok(Value::Null);
    };
    match &found[..] {
        [Json::Bool(b)] => Ok(Value::Bool(*b)),
        [Json::Null] => Ok(Value::Null),
        _ if is_silent("jsonb_path_match", args)? => Ok(Value::Null),
        _ => Err(SqlError::Pg {
            code: "22038",
            message: "single boolean result is expected".into(),
        }),
    }
}

/// The last argument of the functions.
fn is_silent(name: &str, args: &[Value]) -> SqlResult<bool> {
    match args.get(3) {
        None => Ok(false),
        Some(Value::Bool(b)) => Ok(*b),
        Some(v @ Value::Text(_)) => Ok(v.as_bool()?.unwrap_or(false)),
        Some(_) => Err(undefined_function(name, args)),
    }
}

/// Evaluate `jsonb_path_*` arguments into the matched JSON values.
///
/// Returns `Ok(None)` when any argument is SQL `NULL` (all these functions are `STRICT`).
#[inline(never)]
pub(crate) fn eval_jsonb_path(
    name: &str,
    args: &[Value],
) -> SqlResult<Option<Vec<serde_json::Value>>> {
    if !(2..=4).contains(&args.len()) {
        return Err(undefined_function(name, args));
    }
    if args.iter().any(Value::is_null) {
        return Ok(None);
    }

    let target = match &args[0] {
        Value::Jsonb(j) => Cow::Borrowed(j),
        Value::Text(_) => match args[0].cast_to(&DataType::Jsonb)? {
            Value::Jsonb(j) => Cow::Owned(j),
            _ => return Ok(None),
        },
        _ => return Err(undefined_function(name, args)),
    };

    let path_str = match &args[1] {
        Value::Text(s) => s.as_str(),
        _ => return Err(undefined_function(name, args)),
    };

    let vars = match args.get(2) {
        None => serde_json::Map::new(),
        Some(v) => {
            let j = match v {
                Value::Jsonb(j) => j.clone(),
                Value::Text(_) => match v.cast_to(&DataType::Jsonb)? {
                    Value::Jsonb(j) => j,
                    _ => return Ok(None),
                },
                _ => return Err(undefined_function(name, args)),
            };
            match j {
                serde_json::Value::Object(map) => map,
                _ => {
                    return Err(SqlError::Pg {
                        code: "22023",
                        message: "\"vars\" argument is not an object".into(),
                    }
                    .with_detail(
                        "Jsonpath parameters should be encoded as key-value pairs of \"vars\" object.",
                    ));
                }
            }
        }
    };

    let silent = is_silent(name, args)?;

    let path = Parser::new(path_str).parse()?;
    // Whether something exists is not known after an error.
    let is_exists = name == "jsonb_path_exists";
    let mut run = Run {
        mode: path.mode,
        silent: silent && !is_exists,
        skips_missing: path.mode == Mode::Lax,
        root: &target,
        vars: &vars,
        ops: 0,
        interrupt: None,
    };
    let path = match &path.body {
        Body::Path(path) => path,
        Body::Predicate(predicate) => {
            let result = run.test(predicate, run.root)?;
            return Ok(Some(vec![result.map_or(Json::Null, Json::Bool)]));
        }
    };
    if is_exists {
        return match run.exists(path, None) {
            Ok(true) => Ok(Some(vec![Json::Bool(true)])),
            Ok(false) => Ok(Some(Vec::new())),
            Err(e) if silent && is_path_error(&e) => Ok(None),
            Err(e) => Err(e),
        };
    }
    match run.items(path, None) {
        Ok(found) => Ok(Some(found.into_iter().cloned().collect())),
        Err(e) => Err(e),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Lax,
    Strict,
}

#[derive(Debug)]
struct JsonPath {
    mode: Mode,
    body: Body,
}

#[derive(Debug)]
enum Body {
    Path(Path),
    /// A condition on the whole document, such as `$.a == 1`. It gives a boolean, or `null` if it
    /// is unknown.
    Predicate(Predicate),
}

#[derive(Debug)]
struct Path {
    root: Root,
    steps: Vec<Step>,
}

#[derive(Debug)]
enum Root {
    Context,
    /// `@`, the item that a filter looks at.
    Current,
    Var(String),
    Literal(serde_json::Value),
}

#[derive(Debug)]
enum Step {
    Member(String),
    WildcardMember,
    WildcardArray,
    Subscripts(Vec<SubscriptItem>),
    Any(Levels),
    Filter(Predicate),
}

/// Of `.**{min to max}`. `None` is `last`.
#[derive(Debug, Clone, Copy)]
struct Levels {
    min: Option<usize>,
    max: Option<usize>,
}

/// What stands in `? (...)`.
#[derive(Debug)]
enum Predicate {
    And(Vec<Predicate>),
    Or(Vec<Predicate>),
    Not(Box<Predicate>),
    IsUnknown(Box<Predicate>),
    Exists(Path),
    Compare(Path, CompareOp, Path),
    StartsWith(Path, Path),
    LikeRegex(Path, String, regex::Flags),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CompareOp {
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
}

#[derive(Debug)]
enum SubscriptItem {
    Single(IndexExpr),
    Range(IndexExpr, IndexExpr),
}

#[derive(Debug)]
enum IndexExpr {
    Int(i64),
    Last,
    Var(String),
    Add(Box<IndexExpr>, Box<IndexExpr>),
    Sub(Box<IndexExpr>, Box<IndexExpr>),
    Neg(Box<IndexExpr>),
}

// ---- Parser ----

const MAX_INDEX_NODES: usize = 256;
const MAX_JSONPATH_ITEMS: usize = 100_000;
const MAX_JSONPATH_OPS: usize = 50_000_000;
/// How deep conditions can be inside of others.
const MAX_CONDITION_DEPTH: usize = 64;

struct Parser<'a> {
    src: &'a str,
    pos: usize,
    nodes: usize,
    /// Conditions around this position, also those around their paths.
    depth: usize,
    /// Whether this is in `? (...)`, where `@` has a meaning.
    in_filter: bool,
}

impl<'a> Parser<'a> {
    fn new(src: &'a str) -> Self {
        Self {
            src,
            pos: 0,
            nodes: 0,
            depth: 0,
            in_filter: false,
        }
    }

    fn bump_node(&mut self) -> SqlResult<()> {
        self.nodes += 1;
        if self.nodes > MAX_INDEX_NODES {
            return Err(SqlError::too_complex());
        }
        Ok(())
    }

    fn rest(&self) -> &'a str {
        &self.src[self.pos..]
    }

    fn peek(&self) -> Option<char> {
        self.rest().chars().next()
    }

    fn bump(&mut self) -> Option<char> {
        let ch = self.peek()?;
        self.pos += ch.len_utf8();
        Some(ch)
    }

    fn skip_ws(&mut self) {
        while let Some(ch) = self.peek() {
            if ch.is_ascii_whitespace() {
                self.pos += ch.len_utf8();
            } else {
                break;
            }
        }
    }

    fn syntax(&self, detail: impl std::fmt::Display) -> SqlError {
        SqlError::syntax(format!("syntax error in jsonpath: {detail}"))
    }

    fn peek_keyword(&self, kw_lower: &str) -> bool {
        let rest = self.rest();
        if rest.len() < kw_lower.len() {
            return false;
        }
        let head = &rest.as_bytes()[..kw_lower.len()];
        if !head.eq_ignore_ascii_case(kw_lower.as_bytes()) {
            return false;
        }
        !rest[kw_lower.len()..]
            .chars()
            .next()
            .is_some_and(is_ident_continue)
    }

    fn eat_keyword(&mut self, kw_lower: &str) -> bool {
        if !self.peek_keyword(kw_lower) {
            return false;
        }
        self.pos += kw_lower.len();
        true
    }

    fn parse(mut self) -> SqlResult<JsonPath> {
        self.skip_ws();
        let mode = if self.eat_keyword("strict") {
            self.skip_ws();
            Mode::Strict
        } else if self.eat_keyword("lax") {
            self.skip_ws();
            Mode::Lax
        } else {
            Mode::Lax
        };

        let body = self.parse_body()?;
        self.skip_ws();
        if let Some(ch) = self.peek() {
            return Err(self.syntax(format!("unexpected character '{ch}'")));
        }
        Ok(JsonPath { mode, body })
    }

    fn parse_body(&mut self) -> SqlResult<Body> {
        let (start, nodes) = (self.pos, self.nodes);
        if !matches!(self.peek(), Some('!' | '(' | 'e' | 'E')) {
            let path = self.parse_path()?;
            // `==`, `!=`, `<`, `>`, `starts with` and `like_regex`
            if !matches!(
                self.peek(),
                Some('=' | '!' | '<' | '>' | 's' | 'S' | 'l' | 'L')
            ) {
                return Ok(Body::Path(path));
            }
            // It is the first part of a condition.
            (self.pos, self.nodes) = (start, nodes);
        }
        self.parse_or().map(Body::Predicate)
    }

    /// A path, up to the first character that is not part of it.
    fn parse_path(&mut self) -> SqlResult<Path> {
        let root = self.parse_root()?;
        let mut steps = Vec::new();
        loop {
            self.skip_ws();
            steps.push(match self.peek() {
                Some('.') => {
                    self.bump();
                    self.parse_dot_step()?
                }
                Some('[') => {
                    self.bump();
                    self.parse_bracket_step()?
                }
                Some('?') => {
                    self.bump();
                    self.expect('(')?;
                    let outer = std::mem::replace(&mut self.in_filter, true);
                    let predicate = self.parse_or()?;
                    self.in_filter = outer;
                    self.expect(')')?;
                    Step::Filter(predicate)
                }
                _ => return Ok(Path { root, steps }),
            });
        }
    }

    fn eat(&mut self, token: &str) -> bool {
        self.skip_ws();
        let found = self.rest().starts_with(token);
        if found {
            self.pos += token.len();
        }
        found
    }

    fn expect(&mut self, ch: char) -> SqlResult<()> {
        match self.eat(ch.encode_utf8(&mut [0; 4])) {
            true => Ok(()),
            false => Err(self.syntax(format!("expected '{ch}'"))),
        }
    }

    fn eat_word(&mut self, word: &str) -> bool {
        self.skip_ws();
        self.eat_keyword(word)
    }

    fn parse_or(&mut self) -> SqlResult<Predicate> {
        let first = self.parse_and()?;
        let mut all = vec![first];
        while self.eat("||") {
            all.push(self.parse_and()?);
        }
        Ok(match all.len() {
            1 => all.remove(0),
            _ => Predicate::Or(all),
        })
    }

    fn parse_and(&mut self) -> SqlResult<Predicate> {
        let first = self.parse_predicate()?;
        let mut all = vec![first];
        while self.eat("&&") {
            all.push(self.parse_predicate()?);
        }
        Ok(match all.len() {
            1 => all.remove(0),
            _ => Predicate::And(all),
        })
    }

    fn parse_predicate(&mut self) -> SqlResult<Predicate> {
        self.bump_node()?;
        self.depth += 1;
        if self.depth > MAX_CONDITION_DEPTH {
            return Err(SqlError::too_complex());
        }
        let predicate = self.parse_predicate_inside()?;
        self.depth -= 1;
        Ok(predicate)
    }

    fn parse_predicate_inside(&mut self) -> SqlResult<Predicate> {
        if self.eat("!") {
            self.skip_ws();
            let is_delimited = self.peek() == Some('(') || self.peek_keyword("exists");
            if !is_delimited {
                return Err(self.syntax("expected '(' or 'exists' after '!'"));
            }
            return Ok(Predicate::Not(Box::new(self.parse_predicate()?)));
        }
        if self.eat("(") {
            let inner = self.parse_or()?;
            self.expect(')')?;
            if self.eat_word("is") {
                return match self.eat_word("unknown") {
                    true => Ok(Predicate::IsUnknown(Box::new(inner))),
                    false => Err(self.syntax("expected 'unknown' after 'is'")),
                };
            }
            return Ok(inner);
        }
        if self.eat_word("exists") {
            self.expect('(')?;
            let path = self.parse_path()?;
            self.expect(')')?;
            return Ok(Predicate::Exists(path));
        }
        let left = self.parse_path()?;
        if self.eat_word("starts") {
            if !self.eat_word("with") {
                return Err(self.syntax("expected 'with' after 'starts'"));
            }
            self.skip_ws();
            let right = self.parse_path()?;
            let is_initial = right.steps.is_empty()
                && matches!(
                    right.root,
                    Root::Var(_) | Root::Literal(serde_json::Value::String(_))
                );
            return match is_initial {
                true => Ok(Predicate::StartsWith(left, right)),
                false => Err(self.syntax("expected a string or a variable after 'starts with'")),
            };
        }
        if self.eat_word("like_regex") {
            let pattern = self.parse_string()?;
            let flags = match self.eat_word("flag") {
                true => self.parse_string()?,
                false => String::new(),
            };
            let flags = regex_flags(&flags)?;
            // An invalid pattern is an error even if there is nothing to compare it with.
            regex::match_first("", &pattern, flags)?;
            return Ok(Predicate::LikeRegex(left, pattern, flags));
        }
        // The longer ones come first.
        let ops = [
            ("==", CompareOp::Eq),
            ("!=", CompareOp::NotEq),
            ("<>", CompareOp::NotEq),
            ("<=", CompareOp::LtEq),
            (">=", CompareOp::GtEq),
            ("<", CompareOp::Lt),
            (">", CompareOp::Gt),
        ];
        let Some((_, op)) = ops.into_iter().find(|(token, _)| self.eat(token)) else {
            return Err(self.syntax("expected a comparison"));
        };
        self.skip_ws();
        Ok(Predicate::Compare(left, op, self.parse_path()?))
    }

    fn parse_string(&mut self) -> SqlResult<String> {
        self.skip_ws();
        match self.peek() {
            Some('"') => self.parse_quoted_string(),
            _ => Err(self.syntax("expected a string")),
        }
    }

    fn parse_root(&mut self) -> SqlResult<Root> {
        self.skip_ws();
        match self.peek() {
            Some('@') if self.in_filter => {
                self.bump();
                Ok(Root::Current)
            }
            Some('@') => Err(SqlError::syntax("@ is not allowed in root expressions")),
            Some('$') => {
                self.bump();
                match self.peek() {
                    Some('"') => Ok(Root::Var(self.parse_quoted_string()?)),
                    Some(ch) if is_var_start(ch) => Ok(Root::Var(self.parse_var_name())),
                    _ => Ok(Root::Context),
                }
            }
            Some('"') => Ok(Root::Literal(serde_json::Value::String(
                self.parse_quoted_string()?,
            ))),
            Some('+' | '-' | '0'..='9') => self.parse_number_literal().map(Root::Literal),
            Some(_) if self.eat_keyword("true") => Ok(Root::Literal(serde_json::Value::Bool(true))),
            Some(_) if self.eat_keyword("false") => {
                Ok(Root::Literal(serde_json::Value::Bool(false)))
            }
            Some(_) if self.eat_keyword("null") => Ok(Root::Literal(serde_json::Value::Null)),
            Some(ch) => Err(self.syntax(format!("unexpected character '{ch}'"))),
            None => Err(self.syntax("unexpected end of jsonpath input")),
        }
    }

    fn parse_dot_step(&mut self) -> SqlResult<Step> {
        self.skip_ws();
        if self.rest().starts_with("**") {
            self.pos += 2;
            self.skip_ws();
            if self.peek() == Some('{') {
                self.bump();
                self.skip_ws();
                let min = self.parse_level()?;
                self.skip_ws();
                let max = if self.eat_keyword("to") {
                    self.skip_ws();
                    self.parse_level()?
                } else {
                    min
                };
                self.skip_ws();
                if self.bump() != Some('}') {
                    return Err(self.syntax("expected '}' after level range"));
                }
                return Ok(Step::Any(Levels { min, max }));
            }
            return Ok(Step::Any(Levels {
                min: Some(0),
                max: None,
            }));
        }
        if self.peek() == Some('*') {
            self.bump();
            return Ok(Step::WildcardMember);
        }
        if self.peek() == Some('"') {
            return Ok(Step::Member(self.parse_quoted_string()?));
        }
        if let Some(ch) = self.peek()
            && is_ident_start(ch)
        {
            return Ok(Step::Member(self.parse_ident()));
        }
        Err(self.syntax("expected member name or '*' after '.'"))
    }

    fn parse_bracket_step(&mut self) -> SqlResult<Step> {
        self.skip_ws();
        if self.peek() == Some('*') {
            self.bump();
            self.skip_ws();
            if self.bump() != Some(']') {
                return Err(self.syntax("expected ']' after '[*'"));
            }
            return Ok(Step::WildcardArray);
        }
        let mut items = Vec::new();
        loop {
            self.skip_ws();
            let first = self.parse_index_expr(0)?;
            self.skip_ws();
            let item = if self.eat_keyword("to") {
                self.skip_ws();
                let second = self.parse_index_expr(0)?;
                SubscriptItem::Range(first, second)
            } else {
                SubscriptItem::Single(first)
            };
            items.push(item);
            self.skip_ws();
            match self.peek() {
                Some(',') => {
                    self.bump();
                }
                Some(']') => {
                    self.bump();
                    break;
                }
                _ => return Err(self.syntax("expected ',' or ']' in array subscript")),
            }
        }
        Ok(Step::Subscripts(items))
    }

    fn parse_index_expr(&mut self, depth: usize) -> SqlResult<IndexExpr> {
        if depth > 64 {
            return Err(SqlError::too_complex());
        }
        self.skip_ws();
        let mut left = self.parse_index_atom(depth)?;
        let mut chain_depth = depth;
        loop {
            self.skip_ws();
            match self.peek() {
                Some('+') => {
                    self.bump();
                    self.bump_node()?;
                    chain_depth += 1;
                    if chain_depth > 64 {
                        return Err(SqlError::too_complex());
                    }
                    let right = self.parse_index_atom(chain_depth)?;
                    left = IndexExpr::Add(Box::new(left), Box::new(right));
                }
                Some('-') => {
                    self.bump();
                    self.bump_node()?;
                    chain_depth += 1;
                    if chain_depth > 64 {
                        return Err(SqlError::too_complex());
                    }
                    let right = self.parse_index_atom(chain_depth)?;
                    left = IndexExpr::Sub(Box::new(left), Box::new(right));
                }
                _ => return Ok(left),
            }
        }
    }

    fn parse_index_atom(&mut self, depth: usize) -> SqlResult<IndexExpr> {
        if depth > 64 {
            return Err(SqlError::too_complex());
        }
        self.bump_node()?;
        self.skip_ws();
        match self.peek() {
            Some('(') => {
                self.bump();
                let inner = self.parse_index_expr(depth + 1)?;
                self.skip_ws();
                if self.bump() != Some(')') {
                    return Err(self.syntax("expected ')' in array subscript"));
                }
                Ok(inner)
            }
            Some('-') => {
                self.bump();
                let inner = self.parse_index_atom(depth + 1)?;
                Ok(IndexExpr::Neg(Box::new(inner)))
            }
            Some('+') => {
                self.bump();
                self.parse_index_atom(depth + 1)
            }
            Some('$') => {
                self.bump();
                let name = match self.peek() {
                    Some('"') => self.parse_quoted_string()?,
                    Some(ch) if is_var_start(ch) => self.parse_var_name(),
                    _ => return Err(self.syntax("expected variable name after '$' in subscript")),
                };
                Ok(IndexExpr::Var(name))
            }
            Some('0'..='9') => {
                let start = self.pos;
                while self.peek().is_some_and(|c| c.is_ascii_digit()) {
                    self.bump();
                }
                let n: i64 = self.src[start..self.pos]
                    .parse()
                    .map_err(|_| self.syntax("integer out of range in subscript"))?;
                Ok(IndexExpr::Int(n))
            }
            Some(_) if self.eat_keyword("last") => Ok(IndexExpr::Last),
            _ => Err(self.syntax("expected integer, 'last', or variable in array subscript")),
        }
    }

    /// A level of `.**{...}`. `None` is `last`.
    fn parse_level(&mut self) -> SqlResult<Option<usize>> {
        if self.eat_keyword("last") {
            return Ok(None);
        }
        let start = self.pos;
        while self.peek().is_some_and(|c| c.is_ascii_digit()) {
            self.bump();
        }
        if start == self.pos {
            return Err(self.syntax("expected non-negative integer or 'last' in .**{...}"));
        }
        let n: u32 = self.src[start..self.pos]
            .parse()
            .map_err(|_| self.syntax("level out of range in .**{...}"))?;
        Ok(Some(n as usize))
    }

    fn parse_number_literal(&mut self) -> SqlResult<serde_json::Value> {
        let start = self.pos;
        if matches!(self.peek(), Some('+' | '-')) {
            self.bump();
        }
        let digits_start = self.pos;
        while self.peek().is_some_and(|c| c.is_ascii_digit()) {
            self.bump();
        }
        if self.pos == digits_start {
            return Err(self.syntax("invalid numeric literal"));
        }
        if self.peek() == Some('.') {
            self.bump();
            while self.peek().is_some_and(|c| c.is_ascii_digit()) {
                self.bump();
            }
        }
        if matches!(self.peek(), Some('e' | 'E')) {
            self.bump();
            if matches!(self.peek(), Some('+' | '-')) {
                self.bump();
            }
            let exp_start = self.pos;
            while self.peek().is_some_and(|c| c.is_ascii_digit()) {
                self.bump();
            }
            if self.pos == exp_start {
                return Err(self.syntax("invalid numeric literal exponent"));
            }
        }
        let slice = self.src[start..self.pos]
            .strip_prefix('+')
            .unwrap_or(&self.src[start..self.pos]);
        let number = PgNumeric::parse(slice).map_err(|_| self.syntax("invalid numeric literal"))?;
        Ok(json_number::from_numeric_text(&number.to_pg_text()))
    }

    fn parse_ident(&mut self) -> String {
        let start = self.pos;
        while self.peek().is_some_and(is_ident_continue) {
            self.bump();
        }
        self.src[start..self.pos].to_string()
    }

    fn parse_var_name(&mut self) -> String {
        let start = self.pos;
        while self
            .peek()
            .is_some_and(|c| c != '$' && is_ident_continue(c))
        {
            self.bump();
        }
        self.src[start..self.pos].to_string()
    }

    fn parse_quoted_string(&mut self) -> SqlResult<String> {
        debug_assert_eq!(self.peek(), Some('"'));
        self.bump();
        let mut out = String::new();
        while let Some(ch) = self.bump() {
            match ch {
                '"' => return Ok(out),
                '\\' => {
                    let esc = self
                        .bump()
                        .ok_or_else(|| self.syntax("unterminated string escape"))?;
                    match esc {
                        '"' => out.push('"'),
                        '\\' => out.push('\\'),
                        '/' => out.push('/'),
                        'b' => out.push('\u{0008}'),
                        'f' => out.push('\u{000C}'),
                        'n' => out.push('\n'),
                        'r' => out.push('\r'),
                        't' => out.push('\t'),
                        'u' => {
                            let code = self.parse_json_hex4()?;
                            let ch = if (0xD800..=0xDBFF).contains(&code) {
                                if !self.rest().starts_with("\\u") {
                                    return Err(self.syntax("unpaired Unicode high surrogate"));
                                }
                                self.pos += 2;
                                let low = self.parse_json_hex4()?;
                                if !(0xDC00..=0xDFFF).contains(&low) {
                                    return Err(self.syntax("invalid Unicode surrogate pair"));
                                }
                                let cp = 0x10000 + ((code - 0xD800) << 10) + (low - 0xDC00);
                                char::from_u32(cp)
                                    .ok_or_else(|| self.syntax("invalid Unicode escape"))?
                            } else if (0xDC00..=0xDFFF).contains(&code) {
                                return Err(self.syntax("unpaired Unicode low surrogate"));
                            } else {
                                char::from_u32(code)
                                    .ok_or_else(|| self.syntax("invalid Unicode escape"))?
                            };
                            if ch == '\0' {
                                return Err(self.syntax("\\u0000 cannot be converted to text"));
                            }
                            out.push(ch);
                        }
                        other => out.push(other),
                    }
                }
                c if (c as u32) < 0x20 => {
                    return Err(self.syntax("unescaped control character in quoted string"));
                }
                c => out.push(c),
            }
        }
        Err(self.syntax("unterminated quoted string"))
    }

    fn parse_json_hex4(&mut self) -> SqlResult<u32> {
        let mut code = 0u32;
        for _ in 0..4 {
            let d = self
                .bump()
                .and_then(|c| c.to_digit(16))
                .ok_or_else(|| self.syntax("invalid \\uXXXX escape"))?;
            code = (code << 4) | d;
        }
        Ok(code)
    }
}

fn is_ident_start(ch: char) -> bool {
    ch.is_ascii_alphabetic() || ch == '_' || ch == '$' || !ch.is_ascii()
}

fn is_var_start(ch: char) -> bool {
    ch.is_ascii_alphabetic() || ch == '_' || !ch.is_ascii()
}

fn is_ident_continue(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || ch == '_' || ch == '$' || !ch.is_ascii()
}

// ---- Evaluator ----

fn too_large() -> SqlError {
    SqlError::Pg {
        code: "54000",
        message: "jsonpath result exceeds maximum size".into(),
    }
}

/// Errors that `silent` hides, and that make a condition unknown.
fn is_path_error(e: &SqlError) -> bool {
    e.sqlstate().starts_with("2203")
}

/// How a depth-first step finished.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Outcome {
    /// Keep visiting remaining items.
    Continue,
    /// In `exists` mode (`out.is_none()`), a match was found: stop immediately.
    Found,
    /// A hidden error (`silent`) stopped the traversal, keeping what was already collected.
    Stopped,
}

/// Evaluates a path against a document.
struct Run<'a> {
    mode: Mode,
    /// A step ends at its first error, and keeps what it found before.
    silent: bool,
    /// Whether steps skip items that they don't fit, such as an object without the key: always with
    /// `lax`, and after `.**` also with `strict`.
    skips_missing: bool,
    root: &'a Json,
    vars: &'a serde_json::Map<String, Json>,
    ops: usize,
    interrupt: Option<&'a Interrupt>,
}

impl<'a> Run<'a> {
    fn check_interrupt(&self) -> SqlResult<()> {
        match self.interrupt {
            Some(interrupt) => interrupt.check(),
            None => crate::interrupt::check_running(),
        }
    }

    fn count(&mut self) -> SqlResult<()> {
        self.count_work(1)
    }

    /// Now and then this looks if the statement has to stop.
    fn count_work(&mut self, ops: usize) -> SqlResult<()> {
        const CHECK_EVERY: usize = 1_024;
        let before = self.ops;
        self.ops = before.saturating_add(ops);
        if self.ops > MAX_JSONPATH_OPS {
            return Err(too_large());
        }
        if before / CHECK_EVERY != self.ops / CHECK_EVERY {
            self.check_interrupt()?;
        }
        Ok(())
    }

    fn push(&mut self, out: &mut Vec<&'a Json>, item: &'a Json) -> SqlResult<()> {
        self.count()?;
        if out.len() >= MAX_JSONPATH_ITEMS {
            return Err(too_large());
        }
        out.push(item);
        Ok(())
    }

    /// Without `strict`, most steps take the items of an array instead of the array.
    fn unwrap(&mut self, items: Vec<&'a Json>) -> SqlResult<Vec<&'a Json>> {
        if self.mode == Mode::Strict || !items.iter().any(|j| j.is_array()) {
            return Ok(items);
        }
        let mut out = Vec::with_capacity(items.len());
        for item in items {
            match item {
                Json::Array(inner) => {
                    for item in inner {
                        self.push(&mut out, item)?;
                    }
                }
                other => self.push(&mut out, other)?,
            }
        }
        Ok(out)
    }

    /// For an item that the step does not fit.
    fn skip_outcome(&self, code: &'static str, message: impl Into<String>) -> SqlResult<Outcome> {
        if self.skips_missing {
            return Ok(Outcome::Continue);
        }
        if self.silent {
            return Ok(Outcome::Stopped);
        }
        let message = message.into();
        Err(SqlError::Pg { code, message })
    }

    fn root_item(&self, path: &'a Path, current: Option<&'a Json>) -> SqlResult<&'a Json> {
        Ok(match &path.root {
            Root::Context => self.root,
            Root::Current => current.unwrap_or(self.root),
            Root::Var(name) => lookup_var(self.vars, name)?,
            Root::Literal(v) => v,
        })
    }

    /// Whether `path` finds at least one item, evaluated depth-first so a first match
    /// short-circuits before later structural errors (matching PostgreSQL's `jsonb_path_exists`).
    fn exists(&mut self, path: &'a Path, current: Option<&'a Json>) -> SqlResult<bool> {
        let skips_missing = self.skips_missing;
        let start = self.root_item(path, current)?;
        let res = self.exec_steps(&path.steps, start, None);
        self.skips_missing = skips_missing;
        Ok(res? == Outcome::Found)
    }

    /// The items that `path` finds. `current` is the one that `@` stands for.
    fn items(&mut self, path: &'a Path, current: Option<&'a Json>) -> SqlResult<Vec<&'a Json>> {
        let skips_missing = self.skips_missing;
        let start = self.root_item(path, current)?;
        let mut out = Vec::new();
        let res = self.exec_steps(&path.steps, start, Some(&mut out));
        // What a `.**` in this path allowed ends with it.
        self.skips_missing = skips_missing;
        res?;
        Ok(out)
    }

    /// Evaluate `steps` depth-first starting at `item`. When `out` is `None` (`exists` mode),
    /// returns `Outcome::Found` on the first reached item.
    fn exec_steps(
        &mut self,
        mut steps: &'a [Step],
        mut item: &'a Json,
        mut out: Option<&mut Vec<&'a Json>>,
    ) -> SqlResult<Outcome> {
        while let Some((step, rest)) = steps.split_first() {
            self.count()?;
            match step {
                Step::Member(key) => {
                    if self.mode == Mode::Lax
                        && let Json::Array(elems) = item
                    {
                        for elem in elems {
                            let outcome = self.exec_member(key, elem, rest, out.as_deref_mut())?;
                            if outcome != Outcome::Continue {
                                return Ok(outcome);
                            }
                        }
                        return Ok(Outcome::Continue);
                    }
                    if json_number::kind(item) != Kind::Object {
                        return self.skip_outcome(
                            "2203A",
                            "jsonpath member accessor can only be applied to an object",
                        );
                    }
                    let Some(v) = item.get(key) else {
                        return self.skip_outcome(
                            "2203A",
                            format!("JSON object does not contain key \"{key}\""),
                        );
                    };
                    item = v;
                    steps = rest;
                }
                Step::WildcardMember => {
                    if self.mode == Mode::Lax
                        && let Json::Array(elems) = item
                    {
                        for elem in elems {
                            let outcome =
                                self.exec_wildcard_member(elem, rest, out.as_deref_mut())?;
                            if outcome != Outcome::Continue {
                                return Ok(outcome);
                            }
                        }
                        return Ok(Outcome::Continue);
                    }
                    return self.exec_wildcard_member(item, rest, out);
                }
                Step::WildcardArray => match item {
                    Json::Array(elems) => {
                        for elem in elems {
                            let outcome = self.exec_steps(rest, elem, out.as_deref_mut())?;
                            if outcome != Outcome::Continue {
                                return Ok(outcome);
                            }
                        }
                        return Ok(Outcome::Continue);
                    }
                    other if self.mode == Mode::Lax => {
                        item = other;
                        steps = rest;
                    }
                    _ => {
                        return self.skip_outcome(
                            "22039",
                            "jsonpath wildcard array accessor can only be applied to an array",
                        );
                    }
                },
                Step::Subscripts(subscripts) => {
                    let slice = match item {
                        Json::Array(elems) => elems.as_slice(),
                        other if self.mode == Mode::Lax => std::slice::from_ref(other),
                        _ => {
                            return self.skip_outcome(
                                "22039",
                                "jsonpath array accessor can only be applied to an array",
                            );
                        }
                    };
                    for subscript in subscripts {
                        self.count()?;
                        let outcome =
                            self.exec_subscript(subscript, slice, rest, out.as_deref_mut())?;
                        if outcome != Outcome::Continue {
                            return Ok(outcome);
                        }
                    }
                    return Ok(Outcome::Continue);
                }
                Step::Any(levels) => {
                    let saved = self.skips_missing;
                    let res = self.exec_any(item, 0, *levels, rest, out);
                    self.skips_missing = saved;
                    return res;
                }
                Step::Filter(predicate) => {
                    if self.mode == Mode::Lax
                        && let Json::Array(elems) = item
                    {
                        for elem in elems {
                            if self.test(predicate, elem)? == Some(true) {
                                let outcome = self.exec_steps(rest, elem, out.as_deref_mut())?;
                                if outcome != Outcome::Continue {
                                    return Ok(outcome);
                                }
                            }
                        }
                        return Ok(Outcome::Continue);
                    }
                    if self.test(predicate, item)? != Some(true) {
                        return Ok(Outcome::Continue);
                    }
                    steps = rest;
                }
            }
        }
        match out {
            Some(out) => {
                self.push(out, item)?;
                Ok(Outcome::Continue)
            }
            None => Ok(Outcome::Found),
        }
    }

    fn exec_member(
        &mut self,
        key: &str,
        item: &'a Json,
        rest: &'a [Step],
        out: Option<&mut Vec<&'a Json>>,
    ) -> SqlResult<Outcome> {
        self.count()?;
        if json_number::kind(item) != Kind::Object {
            return self.skip_outcome(
                "2203A",
                "jsonpath member accessor can only be applied to an object",
            );
        }
        match item.get(key) {
            Some(v) => self.exec_steps(rest, v, out),
            None => self.skip_outcome(
                "2203A",
                format!("JSON object does not contain key \"{key}\""),
            ),
        }
    }

    fn exec_wildcard_member(
        &mut self,
        item: &'a Json,
        rest: &'a [Step],
        mut out: Option<&mut Vec<&'a Json>>,
    ) -> SqlResult<Outcome> {
        self.count()?;
        match item {
            Json::Object(map) if json_number::digits(item).is_none() => {
                for (_, v) in sorted_entries(map) {
                    let outcome = self.exec_steps(rest, v, out.as_deref_mut())?;
                    if outcome != Outcome::Continue {
                        return Ok(outcome);
                    }
                }
                Ok(Outcome::Continue)
            }
            _ => self.skip_outcome(
                "2203C",
                "jsonpath wildcard member accessor can only be applied to an object",
            ),
        }
    }

    fn exec_subscript(
        &mut self,
        subscript: &SubscriptItem,
        slice: &'a [Json],
        rest: &'a [Step],
        mut out: Option<&mut Vec<&'a Json>>,
    ) -> SqlResult<Outcome> {
        let len = slice.len() as i64;
        let index = |e| {
            eval_index_expr(
                e,
                len - 1,
                self.vars,
                self.mode,
                self.silent,
                self.skips_missing,
            )
        };
        let (from, to) = match subscript {
            SubscriptItem::Single(e) => {
                let i = index(e)?;
                (i, i)
            }
            SubscriptItem::Range(from, to) => (index(from)?, index(to)?),
        };
        let (Some(from), Some(to)) = (from, to) else {
            return Ok(
                if self.silent && !self.skips_missing && self.mode == Mode::Strict {
                    Outcome::Stopped
                } else {
                    Outcome::Continue
                },
            );
        };
        if from < 0 || to >= len || from > to {
            let outcome =
                self.skip_outcome("22033", "jsonpath array subscript is out of bounds")?;
            if outcome != Outcome::Continue {
                return Ok(outcome);
            }
        }
        for i in from.max(0)..=to.min(len - 1) {
            let outcome = self.exec_steps(rest, &slice[i as usize], out.as_deref_mut())?;
            if outcome != Outcome::Continue {
                return Ok(outcome);
            }
        }
        Ok(Outcome::Continue)
    }

    /// `.**{min to max}`
    fn exec_any(
        &mut self,
        item: &'a Json,
        depth: usize,
        levels: Levels,
        rest: &'a [Step],
        mut out: Option<&mut Vec<&'a Json>>,
    ) -> SqlResult<Outcome> {
        self.count()?;
        let is_scalar = json_number::is_scalar(item);
        let is_found = match levels.min {
            Some(min) => depth >= min,
            // `{last}` has all that nothing is in, but not the document itself.
            None => depth > 0 && levels.max.is_none() && is_scalar,
        };
        if is_found && levels.max.is_none_or(|max| depth <= max) {
            self.skips_missing = true;
            let outcome = self.exec_steps(rest, item, out.as_deref_mut())?;
            if outcome != Outcome::Continue {
                return Ok(outcome);
            }
        }
        if is_scalar || levels.max.is_some_and(|max| depth >= max) {
            return Ok(Outcome::Continue);
        }
        match item {
            Json::Array(items) => {
                for v in items {
                    let outcome = self.exec_any(v, depth + 1, levels, rest, out.as_deref_mut())?;
                    if outcome != Outcome::Continue {
                        return Ok(outcome);
                    }
                }
            }
            Json::Object(map) => {
                for (_, v) in sorted_entries(map) {
                    let outcome = self.exec_any(v, depth + 1, levels, rest, out.as_deref_mut())?;
                    if outcome != Outcome::Continue {
                        return Ok(outcome);
                    }
                }
            }
            _ => {}
        }
        Ok(Outcome::Continue)
    }

    /// The result of a condition. `None` is `unknown`.
    fn test(&mut self, predicate: &'a Predicate, item: &'a Json) -> SqlResult<Option<bool>> {
        self.count()?;
        Ok(match predicate {
            Predicate::And(all) => self.test_all(all, item, false)?,
            Predicate::Or(all) => self.test_all(all, item, true)?,
            Predicate::Not(a) => self.test(a, item)?.map(|b| !b),
            Predicate::IsUnknown(a) => Some(self.test(a, item)?.is_none()),
            Predicate::Exists(path) => {
                let silent = std::mem::replace(&mut self.silent, false);
                let found = self.exists(path, Some(item));
                self.silent = silent;
                match found {
                    Ok(found) => Some(found),
                    Err(e) if is_path_error(&e) => None,
                    Err(e) => return Err(e),
                }
            }
            Predicate::Compare(a, op, b) => {
                let (Some(a), Some(b)) = (self.operand(a, item)?, self.operand(b, item)?) else {
                    return Ok(None);
                };
                let (a, b) = (self.unwrap(a)?, self.unwrap(b)?);
                self.any_pair(&a, &b, |a, b| Ok(compare(a, *op, b)))?
            }
            Predicate::StartsWith(a, b) => {
                let (Some(a), Some(b)) = (self.operand(a, item)?, self.operand(b, item)?) else {
                    return Ok(None);
                };
                let a = self.unwrap(a)?;
                self.any_pair(&a, &b, |a, b| match (a, b) {
                    (Json::String(a), Json::String(b)) => Ok(Some(a.starts_with(b.as_str()))),
                    _ => Ok(None),
                })?
            }
            Predicate::LikeRegex(a, pattern, flags) => {
                let Some(a) = self.operand(a, item)? else {
                    return Ok(None);
                };
                let a = self.unwrap(a)?;
                self.any_pair(&a, &[&Json::Null], |a, _| match a {
                    Json::String(a) => {
                        regex::match_first(a, pattern, *flags).map(|m| Some(m.is_some()))
                    }
                    _ => Ok(None),
                })?
            }
        })
    }

    /// `&&` or `||`, which end at the first part that is `last`.
    fn test_all(
        &mut self,
        all: &'a [Predicate],
        item: &'a Json,
        last: bool,
    ) -> SqlResult<Option<bool>> {
        let mut result = Some(!last);
        for predicate in all {
            match self.test(predicate, item)? {
                Some(found) if found == last => return Ok(Some(last)),
                Some(_) => {}
                None => result = None,
            }
        }
        Ok(result)
    }

    /// What a part of a condition finds. `None` after an error.
    fn operand(&mut self, path: &'a Path, item: &'a Json) -> SqlResult<Option<Vec<&'a Json>>> {
        let silent = std::mem::replace(&mut self.silent, false);
        let found = self.items(path, Some(item));
        self.silent = silent;
        match found {
            Ok(found) => Ok(Some(found)),
            Err(e) if is_path_error(&e) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Whether `test` is true for one of `a` and one of `b`.
    fn any_pair(
        &mut self,
        a: &[&Json],
        b: &[&Json],
        test: impl Fn(&Json, &Json) -> SqlResult<Option<bool>>,
    ) -> SqlResult<Option<bool>> {
        let (mut found, mut is_unknown) = (false, false);
        /// Long texts and numbers take longer.
        fn size(j: &Json) -> usize {
            j.as_str().or(json_number::digits(j)).map_or(0, str::len)
        }
        for a in a {
            for b in b {
                self.count_work(1 + (size(a) + size(b)) / 64)?;
                match test(a, b)? {
                    None if self.mode == Mode::Strict => return Ok(None),
                    None => is_unknown = true,
                    Some(true) if self.mode == Mode::Lax => return Ok(Some(true)),
                    Some(true) => found = true,
                    Some(false) => {}
                }
            }
        }
        Ok(match found {
            true => Some(true),
            false if is_unknown => None,
            false => Some(false),
        })
    }
}

/// Compare two items. `None` if they have no order.
fn compare(a: &Json, op: CompareOp, b: &Json) -> Option<bool> {
    let order = match (json_number::kind(a), json_number::kind(b)) {
        (Kind::Null, Kind::Null) => Ordering::Equal,
        (Kind::Null, _) | (_, Kind::Null) => return Some(op == CompareOp::NotEq),
        (Kind::Number, Kind::Number) => json_number::compare(a, b),
        (Kind::Bool, Kind::Bool) => a.as_bool().cmp(&b.as_bool()),
        (Kind::String, Kind::String) => {
            let (a, b) = (a.as_str().unwrap_or(""), b.as_str().unwrap_or(""));
            a.encode_utf16().cmp(b.encode_utf16())
        }
        _ => return None,
    };
    Some(match op {
        CompareOp::Eq => order.is_eq(),
        CompareOp::NotEq => order.is_ne(),
        CompareOp::Lt => order.is_lt(),
        CompareOp::LtEq => order.is_le(),
        CompareOp::Gt => order.is_gt(),
        CompareOp::GtEq => order.is_ge(),
    })
}

/// The flags of `like_regex`.
fn regex_flags(flags: &str) -> SqlResult<regex::Flags> {
    // A dot does not stand for a line break, other than in PostgreSQL's own expressions.
    let mut out = regex::Flags {
        dot_matches_new_line: false,
        ..regex::Flags::default()
    };
    for flag in flags.chars() {
        match flag {
            'i' => out.ignore_case = true,
            's' => out.dot_matches_new_line = true,
            'm' => out.multi_line = true,
            'q' => out.literal = true,
            'x' => {
                return Err(SqlError::feature_not_supported(
                    "XQuery \"x\" flag (expanded regular expressions) is not implemented",
                ));
            }
            other => {
                return Err(SqlError::syntax("invalid input syntax for type jsonpath")
                    .with_detail(format!(
                        "Unrecognized flag character \"{other}\" in LIKE_REGEX predicate."
                    )));
            }
        }
    }
    Ok(out)
}

fn lookup_var<'a>(
    vars: &'a serde_json::Map<String, serde_json::Value>,
    name: &str,
) -> SqlResult<&'a serde_json::Value> {
    vars.get(name).ok_or_else(|| SqlError::Pg {
        code: "42704",
        message: format!("could not find jsonpath variable \"{name}\""),
    })
}

fn out_of_bounds() -> SqlError {
    SqlError::Pg {
        code: "22033",
        message: "jsonpath array subscript is out of bounds".into(),
    }
}

fn invalid_subscript(msg: &str) -> SqlError {
    SqlError::Pg {
        code: "22033",
        message: msg.into(),
    }
}

fn eval_index_expr(
    expr: &IndexExpr,
    last: i64,
    vars: &serde_json::Map<String, serde_json::Value>,
    mode: Mode,
    silent: bool,
    skips_missing: bool,
) -> SqlResult<Option<i64>> {
    let suppress_oob = silent || mode == Mode::Lax || skips_missing;
    match expr {
        IndexExpr::Int(n) => Ok(Some(*n)),
        IndexExpr::Last => Ok(Some(last)),
        IndexExpr::Var(name) => {
            let val = lookup_var(vars, name)?;
            match json_number::kind(val) {
                Kind::Number => {
                    let n = val.as_i64().or_else(|| {
                        json_number::to_f64(val)
                            .filter(|f| f.is_finite())
                            .and_then(|f| {
                                let t = f.trunc();
                                (t >= i64::MIN as f64 && t < i64::MAX as f64).then_some(t as i64)
                            })
                    });
                    match n {
                        Some(v) => Ok(Some(v)),
                        None if suppress_oob => Ok(None),
                        None => Err(out_of_bounds()),
                    }
                }
                _ if silent => Ok(None),
                _ => Err(invalid_subscript(
                    "jsonpath array subscript is not a single numeric value",
                )),
            }
        }
        IndexExpr::Add(a, b) => {
            let (Some(a), Some(b)) = (
                eval_index_expr(a, last, vars, mode, silent, skips_missing)?,
                eval_index_expr(b, last, vars, mode, silent, skips_missing)?,
            ) else {
                return Ok(None);
            };
            match a.checked_add(b) {
                Some(v) => Ok(Some(v)),
                None if suppress_oob => Ok(None),
                None => Err(out_of_bounds()),
            }
        }
        IndexExpr::Sub(a, b) => {
            let (Some(a), Some(b)) = (
                eval_index_expr(a, last, vars, mode, silent, skips_missing)?,
                eval_index_expr(b, last, vars, mode, silent, skips_missing)?,
            ) else {
                return Ok(None);
            };
            match a.checked_sub(b) {
                Some(v) => Ok(Some(v)),
                None if suppress_oob => Ok(None),
                None => Err(out_of_bounds()),
            }
        }
        IndexExpr::Neg(a) => {
            let Some(a) = eval_index_expr(a, last, vars, mode, silent, skips_missing)? else {
                return Ok(None);
            };
            match a.checked_neg() {
                Some(v) => Ok(Some(v)),
                None if suppress_oob => Ok(None),
                None => Err(out_of_bounds()),
            }
        }
    }
}
