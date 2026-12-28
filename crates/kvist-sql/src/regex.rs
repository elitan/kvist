//! PostgreSQL regular expressions (`~`, `substring(s FROM pattern)`), run by the `regex` crate.

use std::cell::RefCell;
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, OnceLock};

use regex::{Captures, Regex, RegexBuilder};

use crate::error::{SqlError, SqlResult};
use crate::helpers::check_text_size;

/// Maximum compiled regular expressions kept in the process-global cache.
const GLOBAL_MAX_ENTRIES: usize = 256;
/// Maximum estimated compiled NFA byte budget kept in the process-global cache (32 MiB).
const GLOBAL_MAX_BYTES: usize = 32 << 20;
/// Fast per-thread cache size pointing at the same shared `Arc<Regex>` instances.
const TLS_CACHE_SIZE: usize = 4;
/// Tiered compiled-size bounds so typical patterns account cleanly against `GLOBAL_MAX_BYTES`.
const SMALL_BYTES: usize = 64 << 10;
const MEDIUM_BYTES: usize = 1 << 20;
/// Maximum compiled NFA size allowed for complex patterns like `\w{1,255}`.
const MAX_BYTES: usize = 16 << 20;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct CompileFlags {
    ignore_case: bool,
    multi_line: bool,
    dot_matches_new_line: bool,
    expanded: bool,
    literal: bool,
    pretranslated: bool,
}

impl From<Flags> for CompileFlags {
    fn from(flags: Flags) -> Self {
        Self {
            ignore_case: flags.ignore_case,
            multi_line: flags.multi_line,
            dot_matches_new_line: flags.dot_matches_new_line,
            expanded: flags.expanded,
            literal: flags.literal,
            pretranslated: false,
        }
    }
}

type CacheKey = (String, CompileFlags);

#[derive(Default)]
struct GlobalCache {
    entries: HashMap<CacheKey, (Arc<Regex>, usize)>,
    order: VecDeque<CacheKey>,
    total_bytes: usize,
}

impl GlobalCache {
    fn get(&self, key: &CacheKey) -> Option<(Arc<Regex>, usize)> {
        self.entries.get(key).map(|(re, sz)| (Arc::clone(re), *sz))
    }

    fn insert_or_get(&mut self, key: CacheKey, re: Arc<Regex>, est_bytes: usize) -> Arc<Regex> {
        if let Some((existing, _)) = self.entries.get(&key) {
            return Arc::clone(existing);
        }
        while !self.order.is_empty()
            && (self.entries.len() >= GLOBAL_MAX_ENTRIES
                || self.total_bytes.saturating_add(est_bytes) > GLOBAL_MAX_BYTES)
        {
            if let Some(oldest) = self.order.pop_front()
                && let Some((_, sz)) = self.entries.remove(&oldest)
            {
                self.total_bytes = self.total_bytes.saturating_sub(sz);
            }
        }
        if est_bytes <= GLOBAL_MAX_BYTES {
            self.entries
                .insert(key.clone(), (Arc::clone(&re), est_bytes));
            self.order.push_back(key);
            self.total_bytes = self.total_bytes.saturating_add(est_bytes);
        }
        re
    }
}

fn global_cache() -> &'static Mutex<GlobalCache> {
    static GLOBAL: OnceLock<Mutex<GlobalCache>> = OnceLock::new();
    GLOBAL.get_or_init(|| Mutex::new(GlobalCache::default()))
}

/// Maximum regex haystack and pattern sizes allowed during an inline attempt on a Tokio worker.
const INLINE_MAX_REGEX_TEXT: usize = 2048;
const INLINE_MAX_REGEX_PATTERN: usize = 128;

#[inline]
fn check_inline_regex(text: &str, pattern: &str) -> SqlResult<()> {
    if (text.len() > INLINE_MAX_REGEX_TEXT || pattern.len() > INLINE_MAX_REGEX_PATTERN)
        && kvist_store::is_inline_attempt()
    {
        return Err(SqlError::needs_offload());
    }
    Ok(())
}

thread_local! {
    /// Tiny lock-free per-thread MRU ring of shared `Arc<Regex>` handles and estimated NFA bytes.
    static CACHE: RefCell<VecDeque<(CacheKey, Arc<Regex>, usize)>> = const { RefCell::new(VecDeque::new()) };
}

fn tls_get(pattern: &str, compile: CompileFlags) -> Option<(Arc<Regex>, usize)> {
    CACHE.with_borrow(|cache| {
        cache
            .iter()
            .find(|((p, f), _, _)| *f == compile && p == pattern)
            .map(|(_, re, est)| (Arc::clone(re), *est))
    })
}

fn tls_put(key: CacheKey, re: Arc<Regex>, est_bytes: usize) {
    CACHE.with_borrow_mut(|cache| {
        if let Some(pos) = cache.iter().position(|(k, _, _)| *k == key) {
            cache.remove(pos);
        }
        if cache.len() >= TLS_CACHE_SIZE {
            cache.pop_back();
        }
        cache.push_front((key, re, est_bytes));
    });
}

fn compile_regex(pattern: &str, compile: CompileFlags) -> SqlResult<(Arc<Regex>, usize)> {
    let translated = if compile.pretranslated {
        pattern.to_string()
    } else if compile.literal {
        regex::escape(pattern)
    } else {
        translate(pattern, compile.expanded)?
    };
    let build = |max_bytes| {
        RegexBuilder::new(&translated)
            .case_insensitive(compile.ignore_case)
            .multi_line(compile.multi_line)
            .dot_matches_new_line(compile.dot_matches_new_line)
            .ignore_whitespace(compile.expanded && !compile.literal && !compile.pretranslated)
            .size_limit(max_bytes)
            .build()
    };
    for &limit in &[SMALL_BYTES, MEDIUM_BYTES, MAX_BYTES] {
        match build(limit) {
            Ok(re) => return Ok((Arc::new(re), limit)),
            Err(regex::Error::CompiledTooBig(_)) if limit < MAX_BYTES => continue,
            Err(regex::Error::CompiledTooBig(_)) => return Err(invalid("it is too complex")),
            Err(_) => return Err(invalid(&format!("\"{pattern}\""))),
        }
    }
    Err(invalid("it is too complex"))
}

fn get_or_compile_with(pattern: &str, compile: CompileFlags) -> SqlResult<Arc<Regex>> {
    if let Some((re, est_bytes)) = tls_get(pattern, compile) {
        if est_bytes > SMALL_BYTES && kvist_store::is_inline_attempt() {
            return Err(SqlError::needs_offload());
        }
        return Ok(re);
    }
    let key = (pattern.to_string(), compile);
    {
        let cache = global_cache()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some((re, est_bytes)) = cache.get(&key) {
            drop(cache);
            if est_bytes > SMALL_BYTES && kvist_store::is_inline_attempt() {
                return Err(SqlError::needs_offload());
            }
            if est_bytes <= MEDIUM_BYTES {
                tls_put(key, Arc::clone(&re), est_bytes);
            }
            return Ok(re);
        }
    }
    // Never compile an uncached regex on a Tokio worker thread.
    if kvist_store::is_inline_attempt() {
        return Err(SqlError::needs_offload());
    }
    // Compile outside the global lock so slow regex builds never stall other sessions.
    let (compiled, est_bytes) = compile_regex(pattern, compile)?;
    let shared = {
        let mut cache = global_cache()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        cache.insert_or_get(key.clone(), compiled, est_bytes)
    };
    if est_bytes <= MEDIUM_BYTES {
        tls_put(key, Arc::clone(&shared), est_bytes);
    }
    Ok(shared)
}

#[cfg(test)]
pub(crate) fn get_or_compile(pattern: &str, flags: Flags) -> SqlResult<Arc<Regex>> {
    get_or_compile_with(pattern, CompileFlags::from(flags))
}

fn with_regex<T>(pattern: &str, ignore_case: bool, f: impl Fn(&Regex) -> T) -> SqlResult<T> {
    with_regex_flags(
        pattern,
        Flags {
            ignore_case,
            ..Flags::default()
        },
        f,
    )
}

fn with_regex_flags<T>(pattern: &str, flags: Flags, f: impl Fn(&Regex) -> T) -> SqlResult<T> {
    with_regex_compile(pattern, CompileFlags::from(flags), f)
}

fn with_regex_compile<T>(
    pattern: &str,
    compile: CompileFlags,
    f: impl Fn(&Regex) -> T,
) -> SqlResult<T> {
    let re = get_or_compile_with(pattern, compile)?;
    Ok(f(&re))
}

pub fn is_match(text: &str, pattern: &str, ignore_case: bool) -> SqlResult<bool> {
    check_inline_regex(text, pattern)?;
    with_regex(pattern, ignore_case, |re| re.is_match(text))
}

/// Validate the escape string and ensure `pattern` does not end with an unescaped escape char.
pub fn validate_similar_escape(pattern: &str, escape: Option<&str>) -> SqlResult<Option<char>> {
    let esc = match escape {
        None => Some('\\'),
        Some("") => None,
        Some(s) => {
            let mut chars = s.chars();
            let first = chars.next();
            if chars.next().is_some() {
                return Err(SqlError::Pg {
                    code: "22019",
                    message: "invalid escape string".into(),
                });
            }
            first
        }
    };
    if let Some(esc_char) = esc {
        let mut after_escape = false;
        for c in pattern.chars() {
            if after_escape {
                after_escape = false;
            } else if c == esc_char {
                after_escape = true;
            }
        }
        if after_escape {
            return Err(SqlError::Pg {
                code: "22025",
                message: "SIMILAR TO pattern must not end with escape character".into(),
            });
        }
    }
    Ok(esc)
}

/// Convert a SQL `SIMILAR TO` pattern (with optional escape string; default `\`) into an anchored
/// Rust regex string.
pub fn translate_similar(pattern: &str, escape: Option<&str>) -> SqlResult<String> {
    let esc = validate_similar_escape(pattern, escape)?;

    let mut out = String::with_capacity(pattern.len() + 12);
    out.push_str(r"\A(?:");
    let mut chars = pattern.chars().peekable();
    let mut in_class = false;
    let mut class_start = false;
    let mut after_open_hat = false;
    let mut has_range_start = false;
    let mut in_range = false;
    let mut paren_depth: usize = 0;
    let mut can_repeat = false;

    while let Some(c) = chars.next() {
        if Some(c) == esc {
            let Some(next) = chars.next() else {
                return Err(SqlError::Pg {
                    code: "22025",
                    message: "SIMILAR TO pattern must not end with escape character".into(),
                });
            };
            if in_class {
                if matches!(next, '\\' | ']' | '[' | '-' | '^' | '&' | '~') {
                    out.extend(['\\', next]);
                } else {
                    out.push(next);
                }
                class_start = false;
                after_open_hat = false;
                if in_range {
                    in_range = false;
                    has_range_start = false;
                } else {
                    has_range_start = true;
                }
            } else {
                out.push_str(&regex::escape(next.encode_utf8(&mut [0; 4])));
                can_repeat = true;
            }
            continue;
        }

        if in_class {
            if after_open_hat && c == '^' {
                out.push('^');
                after_open_hat = false;
                continue;
            }
            if class_start && c == ']' {
                out.push_str(r"\]");
                class_start = false;
                after_open_hat = false;
                has_range_start = true;
                continue;
            }
            let was_class_start = class_start;
            class_start = false;
            after_open_hat = false;
            match c {
                ']' => {
                    in_class = false;
                    has_range_start = false;
                    in_range = false;
                    out.push(']');
                    can_repeat = true;
                }
                '-' => {
                    if was_class_start || in_range || !has_range_start || chars.peek() == Some(&']')
                    {
                        out.push_str(r"\-");
                        if in_range {
                            in_range = false;
                            has_range_start = false;
                        } else {
                            has_range_start = true;
                        }
                    } else {
                        out.push('-');
                        has_range_start = false;
                        in_range = true;
                    }
                }
                '[' if chars.peek() == Some(&':') => {
                    out.push('[');
                    while let Some(ch) = chars.next() {
                        out.push(ch);
                        if ch == ':' && chars.peek() == Some(&']') {
                            out.extend(chars.next());
                            break;
                        }
                    }
                    has_range_start = false;
                    in_range = false;
                }
                '[' => {
                    out.push_str(r"\[");
                    if in_range {
                        in_range = false;
                        has_range_start = false;
                    } else {
                        has_range_start = true;
                    }
                }
                '\\' | '&' | '~' => {
                    out.extend(['\\', c]);
                    if in_range {
                        in_range = false;
                        has_range_start = false;
                    } else {
                        has_range_start = true;
                    }
                }
                _ => {
                    out.push(c);
                    if in_range {
                        in_range = false;
                        has_range_start = false;
                    } else {
                        has_range_start = true;
                    }
                }
            }
            continue;
        }

        let is_quantifier = matches!(c, '*' | '+' | '?')
            || c == '{' && chars.peek().is_some_and(char::is_ascii_digit);
        if is_quantifier {
            if !can_repeat {
                return Err(invalid("quantifier operand invalid"));
            }
            if c == '{' {
                let read_bound =
                    |chars: &mut std::iter::Peekable<std::str::Chars<'_>>| -> SqlResult<u32> {
                        let mut val: u32 = 0;
                        let mut saw = false;
                        while let Some(d) = chars.next_if(char::is_ascii_digit) {
                            saw = true;
                            val = val
                                .saturating_mul(10)
                                .saturating_add(d.to_digit(10).unwrap_or(0));
                            if val > 255 {
                                return Err(invalid("invalid repetition count(s)"));
                            }
                        }
                        if !saw {
                            return Err(invalid("invalid repetition count(s)"));
                        }
                        Ok(val)
                    };
                let min = read_bound(&mut chars)?;
                match chars.next() {
                    Some('}') => out.push_str(&format!("{{{min}}}")),
                    Some(',') => {
                        if chars.next_if_eq(&'}').is_some() {
                            out.push_str(&format!("{{{min},}}"));
                        } else {
                            let max = read_bound(&mut chars)?;
                            if chars.next() != Some('}') || min > max {
                                return Err(invalid("invalid repetition count(s)"));
                            }
                            out.push_str(&format!("{{{min},{max}}}"));
                        }
                    }
                    _ => return Err(invalid("invalid repetition count(s)")),
                }
            } else {
                out.push(c);
            }
            out.extend(chars.next_if_eq(&'?'));
            can_repeat = false;
            continue;
        }

        match c {
            '%' => {
                out.push_str(".*");
                can_repeat = false;
            }
            '_' => {
                out.push('.');
                can_repeat = true;
            }
            '|' => {
                out.push('|');
                can_repeat = false;
            }
            '(' => {
                paren_depth += 1;
                out.push_str("(?:");
                can_repeat = false;
            }
            ')' => {
                if paren_depth == 0 {
                    return Err(invalid("parentheses () not balanced"));
                }
                paren_depth -= 1;
                out.push(')');
                can_repeat = true;
            }
            '[' => {
                in_class = true;
                class_start = true;
                after_open_hat = true;
                has_range_start = false;
                in_range = false;
                can_repeat = false;
                out.push('[');
            }
            '.' | '^' | '$' | '\\' | '{' | '}' | ']' => {
                out.extend(['\\', c]);
                can_repeat = true;
            }
            _ => {
                out.push(c);
                can_repeat = true;
            }
        }
    }

    if in_class {
        return Err(invalid("brackets [] not balanced"));
    }
    if paren_depth != 0 {
        return Err(invalid("parentheses () not balanced"));
    }
    out.push_str(r")\z");
    Ok(out)
}

/// Match `text` against a pattern already converted by [`translate_similar`].
pub fn is_similar_match(text: &str, translated: &str) -> SqlResult<bool> {
    check_inline_regex(text, translated)?;
    let compile = CompileFlags {
        ignore_case: false,
        multi_line: false,
        dot_matches_new_line: true,
        expanded: false,
        literal: false,
        pretranslated: true,
    };
    with_regex_compile(translated, compile, |re| re.is_match(text))
}

/// The first match, or its first group if the pattern has one.
pub fn first_match(text: &str, pattern: &str) -> SqlResult<Option<String>> {
    check_inline_regex(text, pattern)?;
    with_regex(pattern, false, |re| {
        let found = re.captures(text)?;
        let part = found.get(usize::from(found.len() > 1))?;
        Some(part.as_str().to_string())
    })
}

fn extract_groups(re: &Regex, found: &Captures<'_>) -> Vec<Option<String>> {
    if re.captures_len() > 1 {
        (1..re.captures_len())
            .map(|i| found.get(i).map(|m| m.as_str().to_string()))
            .collect()
    } else {
        vec![found.get(0).map(|m| m.as_str().to_string())]
    }
}

/// The capturing groups of the first match (or the whole match if there are none).
pub fn match_first(
    text: &str,
    pattern: &str,
    flags: Flags,
) -> SqlResult<Option<Vec<Option<String>>>> {
    check_inline_regex(text, pattern)?;
    with_regex_flags(pattern, flags, |re| {
        let found = re.captures(text)?;
        Some(extract_groups(re, &found))
    })
}

/// All matches (or just the first if `!flags.global`), each as its capturing groups.
pub fn match_all(text: &str, pattern: &str, flags: Flags) -> SqlResult<Vec<Vec<Option<String>>>> {
    check_inline_regex(text, pattern)?;
    with_regex_flags(pattern, flags, |re| {
        if !flags.global {
            return re
                .captures(text)
                .map(|found| vec![extract_groups(re, &found)])
                .unwrap_or_default();
        }
        re.captures_iter(text)
            .map(|found| extract_groups(re, &found))
            .collect()
    })
}

/// Split `text` using `pattern` as delimiter, matching PostgreSQL's `regexp_split_to_array` /
/// `regexp_split_to_table` semantics. Zero-length matches at the start of the current piece or at
/// the end of `text` are skipped so e.g. `split("abc", "") == ["a", "b", "c"]` and
/// `split("", "") == [""]`.
pub fn split(text: &str, pattern: &str, flags: Flags) -> SqlResult<Vec<String>> {
    check_inline_regex(text, pattern)?;
    with_regex_flags(pattern, flags, |re| {
        let mut out = Vec::new();
        let mut prev_end = 0;
        let mut search = 0;
        while search <= text.len() {
            let Some(m) = re.find_at(text, search) else {
                break;
            };
            if m.is_empty() && (m.start() == prev_end || m.start() == text.len()) {
                let Some(c) = text[m.end()..].chars().next() else {
                    break;
                };
                search = m.end() + c.len_utf8();
                continue;
            }
            out.push(text[prev_end..m.start()].to_string());
            prev_end = m.end();
            if m.is_empty() {
                let Some(c) = text[m.end()..].chars().next() else {
                    break;
                };
                search = m.end() + c.len_utf8();
            } else {
                search = m.end();
            }
        }
        out.push(text[prev_end..].to_string());
        out
    })
}

/// The flags of functions like `regexp_replace`, `regexp_match`, and `regexp_matches`.
#[derive(Clone, Copy, Debug)]
pub struct Flags {
    pub global: bool,
    pub(crate) ignore_case: bool,
    pub(crate) multi_line: bool,
    pub(crate) dot_matches_new_line: bool,
    pub(crate) expanded: bool,
    pub(crate) literal: bool,
}

impl Default for Flags {
    fn default() -> Self {
        Self {
            global: false,
            ignore_case: false,
            multi_line: false,
            dot_matches_new_line: true,
            expanded: false,
            literal: false,
        }
    }
}

impl Flags {
    pub fn parse(flags: &str) -> SqlResult<Self> {
        let mut out = Self::default();
        for c in flags.chars() {
            match c {
                'g' => out.global = true,
                'i' => out.ignore_case = true,
                'c' => out.ignore_case = false,
                's' => {
                    out.multi_line = false;
                    out.dot_matches_new_line = true;
                }
                'n' | 'm' => {
                    out.multi_line = true;
                    out.dot_matches_new_line = false;
                }
                'p' => {
                    out.multi_line = false;
                    out.dot_matches_new_line = false;
                }
                'w' => {
                    out.multi_line = true;
                    out.dot_matches_new_line = true;
                }
                'x' => out.expanded = true,
                't' => out.expanded = false,
                'e' => {}
                'q' => out.literal = true,
                'b' => {
                    return Err(SqlError::feature_not_supported(format!(
                        "regular expression option \"{c}\""
                    )));
                }
                _ => {
                    return Err(SqlError::Pg {
                        code: "22023",
                        message: format!("invalid regular expression option: \"{c}\""),
                    });
                }
            }
        }
        Ok(out)
    }
}

/// Replace the `nth` match from the character `start` on, which counts from 1, or all if `nth` is 0.
pub fn replace(
    text: &str,
    pattern: &str,
    replacement: &str,
    (start, nth): (usize, usize),
    flags: Flags,
) -> SqlResult<String> {
    check_inline_regex(text, pattern)?;
    with_regex_flags(pattern, flags, |re| {
        let mut out = String::with_capacity(text.len());
        // Up to where `text` is in `out`, and where to look for the next match.
        let mut copied = 0;
        let mut next = text.char_indices().nth(start - 1).map(|(at, _)| at);
        if next.is_none() && start == text.chars().count() + 1 {
            next = Some(text.len());
        }
        let mut count = 0;
        while let Some(at) = next {
            let Some(found) = re.captures_at(text, at) else {
                break;
            };
            let whole = found.get_match();
            next = match whole.is_empty() {
                // The same one would be found again.
                true => (text[whole.end()..].chars().next()).map(|c| whole.end() + c.len_utf8()),
                false => Some(whole.end()),
            };
            count += 1;
            if nth > 0 && count < nth {
                continue;
            }
            out.push_str(&text[copied..whole.start()]);
            expand(replacement, &found, &mut out)?;
            copied = whole.end();
            if nth > 0 {
                break;
            }
        }
        out.push_str(&text[copied..]);
        Ok(out)
    })?
}

/// `replacement` with what `\1` and `\&` stand for.
fn expand(replacement: &str, found: &Captures<'_>, out: &mut String) -> SqlResult<()> {
    let mut rest = replacement;
    while let Some(at) = rest.find('\\') {
        out.push_str(&rest[..at]);
        rest = &rest[at + 1..];
        let group = match rest.as_bytes().first() {
            Some(b'&') => 0,
            Some(digit @ b'1'..=b'9') => usize::from(digit - b'0'),
            Some(b'\\') => {
                out.push('\\');
                rest = &rest[1..];
                continue;
            }
            // It stands for itself.
            _ => {
                out.push('\\');
                continue;
            }
        };
        out.push_str(found.get(group).map_or("", |m| m.as_str()));
        check_text_size(out.len())?;
        rest = &rest[1..];
    }
    out.push_str(rest);
    check_text_size(out.len())
}

fn invalid(problem: &str) -> SqlError {
    SqlError::Pg {
        code: "2201B",
        message: format!("invalid regular expression: {problem}"),
    }
}

/// Rewrite PostgreSQL's syntax where the `regex` crate has another one.
fn translate(pattern: &str, expanded: bool) -> SqlResult<String> {
    let mut out = String::with_capacity(pattern.len() + 8);
    let mut chars = pattern.chars().peekable();
    let mut in_class = false;
    // `*` and the like need something to repeat.
    let mut can_repeat = false;
    while let Some(c) = chars.next() {
        if expanded && !in_class && c == '#' {
            for comment_char in chars.by_ref() {
                if comment_char == '\n' {
                    break;
                }
            }
            continue;
        }
        let is_quantifier = matches!(c, '*' | '+' | '?')
            || c == '{' && chars.peek().is_some_and(char::is_ascii_digit);
        if !in_class && is_quantifier {
            if !can_repeat {
                return Err(invalid("quantifier operand invalid"));
            }
            out.push(c);
            if c == '{' {
                let mut count = 0;
                while let Some(c) = chars.next_if(|c| c.is_ascii_digit() || matches!(c, ',' | '}'))
                {
                    out.push(c);
                    count = c.to_digit(10).map_or(0, |digit| count * 10 + digit);
                    if count > 255 {
                        return Err(invalid("invalid repetition count(s)"));
                    }
                    if c == '}' {
                        break;
                    }
                }
            }
            // As few as possible.
            out.extend(chars.next_if_eq(&'?'));
            can_repeat = false;
            continue;
        }
        can_repeat = in_class || !matches!(c, '^' | '|' | '(');
        match c {
            '\\' => match chars.next() {
                Some('y') if !in_class => out.push_str(r"\b"),
                Some('Y') if !in_class => out.push_str(r"\B"),
                Some('m') if !in_class => out.push_str(r"\b{start}"),
                Some('M') if !in_class => out.push_str(r"\b{end}"),
                Some('Z') if !in_class => out.push_str(r"\z"),
                Some('e') => out.push_str(r"\x1B"),
                Some('1'..='9') if !in_class => {
                    return Err(SqlError::feature_not_supported(
                        "back references in regular expressions are not supported",
                    ));
                }
                Some(c) if c.is_ascii_alphanumeric() => out.extend(['\\', c]),
                // Itself, also if it means something after a backslash to the crate, like `\<`.
                Some(c) => out.push_str(&regex::escape(c.encode_utf8(&mut [0; 4]))),
                None => out.push('\\'),
            },
            '[' if in_class => match chars.peek() {
                // `[:alpha:]` inside brackets.
                Some(':') => {
                    out.push('[');
                    while let Some(c) = chars.next() {
                        out.push(c);
                        if c == ':' && chars.peek() == Some(&']') {
                            out.extend(chars.next());
                            break;
                        }
                    }
                }
                _ => out.push_str(r"\["),
            },
            '[' => {
                in_class = true;
                out.push('[');
                out.extend(chars.next_if_eq(&'^'));
                // A bracket right at the start is an ordinary character.
                if chars.next_if_eq(&']').is_some() {
                    out.push_str(r"\]");
                }
            }
            ']' if in_class => {
                in_class = false;
                out.push(']');
            }
            '&' | '~' if in_class => out.extend(['\\', c]),
            // Not before a digit, which would start a repetition.
            '{' if !in_class => out.push_str(r"\{"),
            // `(?:...)` and flags.
            '(' if !in_class => {
                out.push('(');
                if chars.next_if_eq(&'?').is_some() {
                    out.push('?');
                    if matches!(chars.peek(), Some('=' | '!' | '<')) {
                        return Err(SqlError::feature_not_supported(
                            "lookaround in regular expressions is not supported",
                        ));
                    }
                }
            }
            c => out.push(c),
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn patterns_work_like_in_postgres() {
        for (text, pattern, expected) in [
            ("foobar", "^foo.*r$", Ok(true)),
            ("a{b", "a{b", Ok(true)),
            ("aaa", "^a{2,3}?$", Ok(true)),
            ("ab", "(?:a|b)+", Ok(true)),
            ("a*", "[*+?]$", Ok(true)),
            ("x<b>", r"x\<b\>$", Ok(true)),
            ("a-<", r"^[\<\-a]+$", Ok(true)),
            ("a", r"^\w{0,255}$", Ok(true)),
            ("a b", r"\mb\M", Ok(true)),
            ("]", "[]]", Ok(true)),
            ("a", "a**", Err("2201B")),
            ("a", "a{2}{3}", Err("2201B")),
            ("a", "a{256}", Err("2201B")),
            ("a", "a{1,99999999999}", Err("2201B")),
            ("a", "a{0,255}", Ok(true)),
            ("a", "*a", Err("2201B")),
            ("a", "^*", Err("2201B")),
            ("a", "b|+", Err("2201B")),
            ("a", "(*a)", Err("2201B")),
            ("a", "(a", Err("2201B")),
            ("a", "a(?=b)", Err("0A000")),
            ("a", r"(a)\1", Err("0A000")),
        ] {
            let found = is_match(text, pattern, false);
            assert_eq!(
                found.as_ref().map_err(|e| e.sqlstate()),
                expected.as_ref().map_err(|e| *e),
                "{pattern}"
            );
        }
    }

    #[test]
    fn split_works_like_in_postgres() {
        for (text, pattern, flags, expected) in [
            ("abc", "", "", vec!["a", "b", "c"]),
            ("héllo🚀", "", "", vec!["h", "é", "l", "l", "o", "🚀"]),
            ("", "", "", vec![""]),
            ("", ",", "", vec![""]),
            ("a,,b", ",", "", vec!["a", "", "b"]),
            (",a,", ",", "", vec!["", "a", ""]),
            ("abc", "x", "", vec!["abc"]),
            ("ab", "a*", "", vec!["", "b"]),
            ("aaa", "a*", "", vec!["", ""]),
            ("aba", "b*", "", vec!["a", "a"]),
            ("abcda", "b*", "", vec!["a", "c", "d", "a"]),
            ("a,b,", ",*", "", vec!["a", "b", ""]),
            ("a,,b", ",?", "", vec!["a", "", "b"]),
            ("a  b", " *", "", vec!["a", "b"]),
            ("abc", "^", "", vec!["abc"]),
            ("abc", "$", "", vec!["abc"]),
            ("a\n\nb", "^", "n", vec!["a\n", "\n", "b"]),
            ("a\nb", "$", "n", vec!["a", "\nb"]),
            ("a b", r"\y", "", vec!["a", " ", "b"]),
            ("aXa", "x", "i", vec!["a", "a"]),
        ] {
            let parsed = Flags::parse(flags).unwrap();
            let got = split(text, pattern, parsed).unwrap();
            assert_eq!(
                got, expected,
                "text={text:?} pattern={pattern:?} flags={flags:?}"
            );
        }
    }

    #[test]
    fn global_cache_shares_arc_across_threads_and_bounds_entries_and_bytes() {
        let shared_pat = "^kvist_shared_regex_arc_[0-9]+$";
        let first = get_or_compile(shared_pat, Flags::default()).unwrap();
        let handles: Vec<_> = (0..4)
            .map(|_| {
                std::thread::spawn(move || get_or_compile(shared_pat, Flags::default()).unwrap())
            })
            .collect();
        for h in handles {
            let other = h.join().unwrap();
            assert!(
                Arc::ptr_eq(&first, &other),
                "threads must share the same compiled Arc<Regex>"
            );
        }

        // Flood more than GLOBAL_MAX_ENTRIES distinct patterns across threads.
        for i in 0..(GLOBAL_MAX_ENTRIES + 64) {
            let pat = format!("^kvist_evict_pat_{i}_[a-z]+$");
            let re = get_or_compile(&pat, Flags::default()).unwrap();
            assert!(re.is_match(&format!("kvist_evict_pat_{i}_abc")));
        }

        let (entries, order, bytes) = {
            let cache = global_cache().lock().unwrap();
            (cache.entries.len(), cache.order.len(), cache.total_bytes)
        };
        assert!(
            entries <= GLOBAL_MAX_ENTRIES,
            "entries {entries} > {GLOBAL_MAX_ENTRIES}"
        );
        assert_eq!(entries, order);
        assert!(
            bytes <= GLOBAL_MAX_BYTES,
            "bytes {bytes} > {GLOBAL_MAX_BYTES}"
        );

        // Large patterns stay within GLOBAL_MAX_BYTES and do not leak into TLS.
        for i in 0..4 {
            let large = format!(r"^p{i}_\w{{0,255}}$");
            assert!(is_match(&format!("p{i}_abc"), &large, false).unwrap());
        }
        let bytes_after_large = global_cache().lock().unwrap().total_bytes;
        assert!(
            bytes_after_large <= GLOBAL_MAX_BYTES,
            "bytes after large patterns {bytes_after_large} > {GLOBAL_MAX_BYTES}"
        );
    }
}
