//! Finds a small script with the same difference.

use std::time::{Duration, Instant};

use crate::generate::Statement;

/// Leaves out statements and then parts of them for as long as `fails` says that the difference
/// that the statement `at` shows is still there.
pub fn shrink(
    mut script: Vec<Statement>,
    at: usize,
    limit: Duration,
    mut fails: impl FnMut(&[Statement]) -> bool,
) -> Vec<Statement> {
    let end = Instant::now() + limit;
    let last = script[at].clone();
    // Other queries hardly ever matter.
    let mut writes: Vec<_> = script[..at].iter().filter(|s| !s.reads).cloned().collect();
    writes.push(last.clone());
    for smaller in [writes, vec![last]] {
        if fails(&smaller) {
            script = smaller;
        }
    }
    loop {
        let before = size(&script);
        script = without_parts(script, end, &mut fails);
        script = without_columns(script, end, &mut fails);
        for at in 0..script.len() {
            let words = words(&script[at].sql);
            let order = words.last().cloned();
            let with = |words: &[String]| {
                let mut statement = script[at].clone();
                statement.sql = words.concat().trim().into();
                statement.ordered &= words.last() == order.as_ref();
                statement
            };
            let words = without_parts(words, end, |words| {
                let mut smaller = script.clone();
                smaller[at] = with(words);
                // Without `ORDER BY`, `DISTINCT ON` could take any row.
                let unclear = !smaller[at].ordered && smaller[at].sql.contains("DISTINCT ON");
                !unclear && fails(&smaller)
            });
            script[at] = with(&words);
        }
        if size(&script) == before || Instant::now() > end {
            return script;
        }
    }
}

fn size(script: &[Statement]) -> usize {
    script.iter().map(|s| s.sql.len() + 1).sum()
}

/// Leaves out parts of the list, first large and then small ones.
fn without_parts<T: Clone>(
    mut list: Vec<T>,
    end: Instant,
    mut fails: impl FnMut(&[T]) -> bool,
) -> Vec<T> {
    let mut part = list.len().div_ceil(2);
    while part > 0 {
        let mut at = list.len();
        while at > 0 && Instant::now() < end {
            let from = at.saturating_sub(part);
            let smaller = [&list[..from], &list[at..]].concat();
            if !smaller.is_empty() && fails(&smaller) {
                list = smaller;
            }
            at = from;
        }
        part /= 2;
    }
    list
}

/// Leaves out columns, each from its table and all `INSERT ... VALUES` at once.
fn without_columns(
    mut script: Vec<Statement>,
    end: Instant,
    fails: &mut impl FnMut(&[Statement]) -> bool,
) -> Vec<Statement> {
    let mut columns = Vec::new();
    for statement in &script {
        if let Some((name, lists)) = lists(&statement.sql, "CREATE TABLE ") {
            let parts = lists[0].1.iter();
            columns.extend(parts.map(|part| (name.to_string(), first_word(part).to_string())));
        }
    }
    for (table, column) in columns {
        let smaller: Vec<_> = (script.iter().cloned())
            .map(|mut statement| {
                if let Some(sql) = without_column(&statement.sql, &table, &column) {
                    statement.sql = sql;
                }
                statement
            })
            .collect();
        if Instant::now() < end && size(&smaller) < size(&script) && fails(&smaller) {
            script = smaller;
        }
    }
    script
}

fn first_word(sql: &str) -> &str {
    sql.trim().split(' ').next().unwrap_or_default()
}

fn without_column(sql: &str, table: &str, column: &str) -> Option<String> {
    for start in ["CREATE TABLE ", "INSERT INTO "] {
        let Some((name, lists)) = lists(sql, start) else {
            continue;
        };
        let at = lists[0].1.iter().position(|p| first_word(p) == column);
        let (true, Some(at)) = (name == table, at) else {
            continue;
        };
        let mut out = sql.to_string();
        // From the end, so that the places of the others stay right.
        for (range, mut parts) in lists.into_iter().rev() {
            if at < parts.len() {
                parts.remove(at);
            }
            out.replace_range(range, &parts.join(","));
        }
        return Some(out);
    }
    None
}

type List<'a> = (std::ops::Range<usize>, Vec<&'a str>);

/// The name after `start`, and the lists in parentheses that follow: the columns and the rows.
fn lists<'a>(sql: &'a str, start: &str) -> Option<(&'a str, Vec<List<'a>>)> {
    let name = first_word(sql.strip_prefix(start)?);
    let mut lists: Vec<List> = Vec::new();
    let (mut depth, mut quoted, mut from) = (0, false, 0);
    let mut between = start.len() + name.len();
    let after = between;
    for (at, c) in sql.char_indices().skip_while(|(at, _)| *at < after) {
        match c {
            '\'' => quoted = !quoted,
            _ if quoted => {}
            '(' | '[' => {
                depth += 1;
                if depth == 1 {
                    if !["", ",", "VALUES"].contains(&sql[between..at].trim()) {
                        break;
                    }
                    from = at + 1;
                    lists.push((from..from, Vec::new()));
                }
            }
            ')' | ']' | ',' if depth == 1 => {
                let list = lists.last_mut()?;
                list.1.push(&sql[from..at]);
                list.0.end = at;
                from = at + 1;
                if c != ',' {
                    depth = 0;
                    between = at + 1;
                }
            }
            ')' | ']' => depth -= 1,
            _ => {}
        }
    }
    (!lists.is_empty()).then_some((name, lists))
}

/// Splits SQL so that every part can go. Keeps each `ORDER BY` with what depends on it, as a
/// smaller script must not show a difference that is only in the order of rows.
fn words(sql: &str) -> Vec<String> {
    let words = single_words(sql);
    let is = |at: usize, what: &str| words.get(at).is_some_and(|w| w.trim() == what);
    let mut out: Vec<String> = Vec::new();
    let mut at = 0;
    while at < words.len() {
        if !(is(at, "ORDER") && is(at + 1, "BY")) {
            out.push(words[at].clone());
            at += 1;
            continue;
        }
        let from = at;
        let mut depth = 0;
        while at < words.len() && (depth > 0 || !is(at, ")")) {
            depth += i32::from(is(at, "(")) - i32::from(is(at, ")"));
            at += 1;
        }
        let clause = words[from..at].concat();
        match out.last_mut() {
            // In an aggregate or window, where it can only go together with the rest.
            Some(last) if at < words.len() && !clause.contains("LIMIT ") => last.push_str(&clause),
            _ => out.push(clause),
        }
    }
    out
}

/// Words, quoted text and signs, each with the spaces after it.
fn single_words(sql: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    let mut quoted = false;
    let mut word = false;
    for c in sql.chars() {
        let in_word = c.is_alphanumeric() || "_.$".contains(c);
        match out.last_mut() {
            Some(last) if quoted || (word && in_word) || c == ' ' => last.push(c),
            _ => out.push(c.into()),
        }
        word = in_word;
        if c == '\'' {
            quoted = !quoted;
        }
    }
    out
}
