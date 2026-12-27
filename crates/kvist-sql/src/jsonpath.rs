//! Standard PostgreSQL JSONPath parser and evaluator for `jsonb_path_query`,
//! `jsonb_path_query_array`, and `jsonb_path_query_first`.

use crate::error::{SqlError, SqlResult};
use crate::extensions::undefined_function;
use crate::types::{DataType, Value};

/// Evaluate `jsonb_path_query*` arguments into the matched JSON values.
///
/// Returns `Ok(None)` when any argument is SQL `NULL` (all three functions are `STRICT`).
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
        Value::Jsonb(j) => j.clone(),
        Value::Text(_) => match args[0].cast_to(&DataType::Jsonb)? {
            Value::Jsonb(j) => j,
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
                    });
                }
            }
        }
    };

    let silent = match args.get(3) {
        None => false,
        Some(Value::Bool(b)) => *b,
        Some(v @ Value::Text(_)) => v.as_bool()?.unwrap_or(false),
        Some(_) => return Err(undefined_function(name, args)),
    };

    let path = Parser::new(path_str).parse()?;
    let results = eval_path(&path, &target, &vars, silent)?;
    Ok(Some(results))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Lax,
    Strict,
}

#[derive(Debug)]
struct JsonPath {
    mode: Mode,
    root: Root,
    steps: Vec<Step>,
}

#[derive(Debug)]
enum Root {
    Context,
    Var(String),
    Literal(serde_json::Value),
}

#[derive(Debug)]
enum Step {
    Member(String),
    WildcardMember,
    WildcardArray,
    Subscripts(Vec<SubscriptItem>),
    Any { min: usize, max: Option<usize> },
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
const MAX_JSONPATH_OPS: usize = 500_000;

struct Parser<'a> {
    src: &'a str,
    pos: usize,
    nodes: usize,
}

impl<'a> Parser<'a> {
    fn new(src: &'a str) -> Self {
        Self {
            src,
            pos: 0,
            nodes: 0,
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

    fn eat_keyword(&mut self, kw_lower: &str) -> bool {
        let rest = self.rest();
        if rest.len() < kw_lower.len() {
            return false;
        }
        let head = &rest.as_bytes()[..kw_lower.len()];
        if !head.eq_ignore_ascii_case(kw_lower.as_bytes()) {
            return false;
        }
        if let Some(next) = rest[kw_lower.len()..].chars().next()
            && is_ident_continue(next)
        {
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

        let root = self.parse_root()?;
        let mut steps = Vec::new();
        loop {
            self.skip_ws();
            match self.peek() {
                None => break,
                Some('.') => {
                    self.bump();
                    steps.push(self.parse_dot_step()?);
                }
                Some('[') => {
                    self.bump();
                    steps.push(self.parse_bracket_step()?);
                }
                Some(ch) => {
                    return Err(self.syntax(format!("unexpected character '{ch}'")));
                }
            }
        }

        Ok(JsonPath { mode, root, steps })
    }

    fn parse_root(&mut self) -> SqlResult<Root> {
        match self.peek() {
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
                let min = self.parse_level_uint()?;
                self.skip_ws();
                let max = if self.eat_keyword("to") {
                    self.skip_ws();
                    if self.eat_keyword("last") {
                        None
                    } else {
                        Some(self.parse_level_uint()?)
                    }
                } else {
                    Some(min)
                };
                self.skip_ws();
                if self.bump() != Some('}') {
                    return Err(self.syntax("expected '}' after level range"));
                }
                return Ok(Step::Any { min, max });
            }
            return Ok(Step::Any { min: 0, max: None });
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

    fn parse_level_uint(&mut self) -> SqlResult<usize> {
        let start = self.pos;
        while self.peek().is_some_and(|c| c.is_ascii_digit()) {
            self.bump();
        }
        if start == self.pos {
            return Err(self.syntax("expected non-negative integer level in .**{...}"));
        }
        let n: u32 = self.src[start..self.pos]
            .parse()
            .map_err(|_| self.syntax("level out of range in .**{...}"))?;
        Ok(n as usize)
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
        serde_json::from_str::<serde_json::Value>(slice)
            .map_err(|_| self.syntax("invalid numeric literal"))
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

fn push_item(
    out: &mut Vec<serde_json::Value>,
    val: serde_json::Value,
    ops: &mut usize,
) -> SqlResult<()> {
    *ops += 1;
    if *ops > MAX_JSONPATH_OPS || out.len() >= MAX_JSONPATH_ITEMS {
        return Err(too_large());
    }
    out.push(val);
    Ok(())
}

fn unwrap_lax_arrays<'a>(
    item: &'a serde_json::Value,
    out: &mut Vec<&'a serde_json::Value>,
    ops: &mut usize,
) -> SqlResult<()> {
    *ops += 1;
    if *ops > MAX_JSONPATH_OPS {
        return Err(too_large());
    }
    match item {
        serde_json::Value::Array(elems) => {
            for elem in elems {
                unwrap_lax_arrays(elem, out, ops)?;
            }
        }
        other => out.push(other),
    }
    Ok(())
}

fn eval_path(
    path: &JsonPath,
    target: &serde_json::Value,
    vars: &serde_json::Map<String, serde_json::Value>,
    silent: bool,
) -> SqlResult<Vec<serde_json::Value>> {
    let initial: serde_json::Value = match &path.root {
        Root::Context => target.clone(),
        Root::Var(name) => lookup_var(vars, name)?.clone(),
        Root::Literal(v) => v.clone(),
    };

    let mut current: Vec<serde_json::Value> = vec![initial];
    let mut ops: usize = 0;

    for step in &path.steps {
        let mut next: Vec<serde_json::Value> = Vec::new();
        match step {
            Step::Member(key) => match path.mode {
                Mode::Lax => {
                    let mut unwrapped = Vec::new();
                    for item in &current {
                        unwrapped.clear();
                        unwrap_lax_arrays(item, &mut unwrapped, &mut ops)?;
                        for elem in &unwrapped {
                            if let serde_json::Value::Object(map) = elem
                                && let Some(v) = map.get(key)
                            {
                                push_item(&mut next, v.clone(), &mut ops)?;
                            }
                        }
                    }
                }
                Mode::Strict => {
                    for item in &current {
                        match item {
                            serde_json::Value::Object(map) => match map.get(key) {
                                Some(v) => push_item(&mut next, v.clone(), &mut ops)?,
                                None if silent => {}
                                None => {
                                    return Err(SqlError::Pg {
                                        code: "2203A",
                                        message: format!(
                                            "JSON object does not contain key \"{key}\""
                                        ),
                                    });
                                }
                            },
                            _ if silent => {}
                            _ => {
                                return Err(SqlError::Pg {
                                    code: "2203C",
                                    message:
                                        "jsonpath member accessor can only be applied to an object"
                                            .into(),
                                });
                            }
                        }
                    }
                }
            },
            Step::WildcardMember => match path.mode {
                Mode::Lax => {
                    let mut unwrapped = Vec::new();
                    for item in &current {
                        unwrapped.clear();
                        unwrap_lax_arrays(item, &mut unwrapped, &mut ops)?;
                        for elem in &unwrapped {
                            if let serde_json::Value::Object(map) = elem {
                                for v in map.values() {
                                    push_item(&mut next, v.clone(), &mut ops)?;
                                }
                            }
                        }
                    }
                }
                Mode::Strict => {
                    for item in &current {
                        match item {
                            serde_json::Value::Object(map) => {
                                for v in map.values() {
                                    push_item(&mut next, v.clone(), &mut ops)?;
                                }
                            }
                            _ if silent => {}
                            _ => {
                                return Err(SqlError::Pg {
                                    code: "2203C",
                                    message: "jsonpath wildcard member accessor can only be applied to an object"
                                        .into(),
                                });
                            }
                        }
                    }
                }
            },
            Step::WildcardArray => match path.mode {
                Mode::Lax => {
                    for item in current {
                        match item {
                            serde_json::Value::Array(elems) => {
                                for elem in elems {
                                    push_item(&mut next, elem, &mut ops)?;
                                }
                            }
                            other => push_item(&mut next, other, &mut ops)?,
                        }
                    }
                }
                Mode::Strict => {
                    for item in current {
                        match item {
                            serde_json::Value::Array(elems) => {
                                for elem in elems {
                                    push_item(&mut next, elem, &mut ops)?;
                                }
                            }
                            _ if silent => {}
                            _ => {
                                return Err(SqlError::Pg {
                                    code: "22039",
                                    message: "jsonpath wildcard array accessor can only be applied to an array"
                                        .into(),
                                });
                            }
                        }
                    }
                }
            },
            Step::Subscripts(sub_items) => {
                for item in &current {
                    let slice: &[serde_json::Value] = match item {
                        serde_json::Value::Array(elems) => elems.as_slice(),
                        other if path.mode == Mode::Lax => std::slice::from_ref(other),
                        _ if silent => continue,
                        _ => {
                            return Err(SqlError::Pg {
                                code: "22039",
                                message: "jsonpath array accessor can only be applied to an array"
                                    .into(),
                            });
                        }
                    };
                    let len = slice.len() as i64;
                    let last = len - 1;
                    for sub in sub_items {
                        match sub {
                            SubscriptItem::Single(expr) => {
                                let Some(idx) =
                                    eval_index_expr(expr, last, vars, path.mode, silent)?
                                else {
                                    continue;
                                };
                                if idx >= 0 && idx < len {
                                    push_item(&mut next, slice[idx as usize].clone(), &mut ops)?;
                                } else if path.mode == Mode::Strict && !silent {
                                    return Err(out_of_bounds());
                                }
                            }
                            SubscriptItem::Range(from_e, to_e) => {
                                let (Some(from), Some(to)) = (
                                    eval_index_expr(from_e, last, vars, path.mode, silent)?,
                                    eval_index_expr(to_e, last, vars, path.mode, silent)?,
                                ) else {
                                    continue;
                                };
                                if path.mode == Mode::Strict {
                                    if from < 0 || to < 0 || from >= len || to >= len || from > to {
                                        if !silent {
                                            return Err(out_of_bounds());
                                        }
                                        continue;
                                    }
                                    for elem in &slice[from as usize..=to as usize] {
                                        push_item(&mut next, elem.clone(), &mut ops)?;
                                    }
                                } else if from <= to && to >= 0 && from < len {
                                    let lo = from.max(0) as usize;
                                    let hi = to.min(len - 1) as usize;
                                    for elem in &slice[lo..=hi] {
                                        push_item(&mut next, elem.clone(), &mut ops)?;
                                    }
                                }
                            }
                        }
                    }
                }
            }
            Step::Any { min, max } => {
                for item in &current {
                    collect_any(item, 0, *min, *max, &mut next, &mut ops)?;
                }
            }
        }
        current = next;
    }

    Ok(current)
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
) -> SqlResult<Option<i64>> {
    let suppress_oob = silent || mode == Mode::Lax;
    match expr {
        IndexExpr::Int(n) => Ok(Some(*n)),
        IndexExpr::Last => Ok(Some(last)),
        IndexExpr::Var(name) => {
            let val = lookup_var(vars, name)?;
            match val {
                serde_json::Value::Number(num) => {
                    let n = num.as_i64().or_else(|| {
                        num.as_f64().filter(|f| f.is_finite()).and_then(|f| {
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
                eval_index_expr(a, last, vars, mode, silent)?,
                eval_index_expr(b, last, vars, mode, silent)?,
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
                eval_index_expr(a, last, vars, mode, silent)?,
                eval_index_expr(b, last, vars, mode, silent)?,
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
            let Some(a) = eval_index_expr(a, last, vars, mode, silent)? else {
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

fn collect_any(
    val: &serde_json::Value,
    level: usize,
    min: usize,
    max: Option<usize>,
    out: &mut Vec<serde_json::Value>,
    ops: &mut usize,
) -> SqlResult<()> {
    *ops += 1;
    if *ops > MAX_JSONPATH_OPS {
        return Err(too_large());
    }
    if level >= min {
        push_item(out, val.clone(), ops)?;
    }
    if max.is_some_and(|m| level >= m) {
        return Ok(());
    }
    match val {
        serde_json::Value::Array(elems) => {
            for elem in elems {
                collect_any(elem, level + 1, min, max, out, ops)?;
            }
        }
        serde_json::Value::Object(map) => {
            for child in map.values() {
                collect_any(child, level + 1, min, max, out, ops)?;
            }
        }
        _ => {}
    }
    Ok(())
}
