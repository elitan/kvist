//! What PostgreSQL adds to the error for a column that does not exist: the name that was probably
//! meant, or the table that has the column but cannot be used there.
//!
//! Missing names are also normal control flow, so nothing here runs before an error is certain.
//! Then the statement is visited once more, and `Scopes` collects the tables on the way.

use std::cell::RefCell;

use crate::ast::Expr;
use crate::error::SqlError;

/// `MAX_FUZZY_DISTANCE` of PostgreSQL.
const MAX_DISTANCE: usize = 3;

#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Kind {
    /// Its `ctid` is a system column, which is never suggested.
    Table,
    /// Something else that has columns.
    Result,
}

/// A table as PostgreSQL knows it at some point of a query, even if names cannot refer to it.
struct Table {
    name: String,
    columns: Vec<String>,
    kind: Kind,
    /// Whether a subquery next to it could use it with `LATERAL`.
    lateral: bool,
}

/// The tables of one query, in the order that PostgreSQL gets to them.
#[derive(Default)]
struct Level {
    tables: Vec<Table>,
    /// Inside of the arguments of a function in `FROM`, which are always `LATERAL`.
    in_call: bool,
}

/// The tables around the name that a statement fails on.
pub(crate) struct Scopes {
    /// Text of the error to explain.
    message: String,
    /// Innermost last.
    levels: RefCell<Vec<Level>>,
    found: RefCell<Option<Advice>>,
}

#[derive(Default, Debug, PartialEq)]
struct Advice {
    detail: Option<String>,
    hint: Option<String>,
}

impl Scopes {
    pub fn new(message: String) -> Self {
        Self {
            message,
            levels: RefCell::default(),
            found: RefCell::default(),
        }
    }

    pub fn open(&self) {
        self.levels.borrow_mut().push(Level::default());
    }

    pub fn close(&self) {
        self.levels.borrow_mut().pop();
    }

    /// Add a table to the innermost query that is not in its `FROM`.
    pub fn add(&self, name: &str, columns: Vec<String>, kind: Kind) {
        self.add_table(name, columns, kind, false);
    }

    /// Add an item of the `FROM` of the innermost query.
    pub fn add_from(&self, name: &str, columns: Vec<String>, kind: Kind) {
        self.add_table(name, columns, kind, true);
    }

    fn add_table(&self, name: &str, columns: Vec<String>, kind: Kind, lateral: bool) {
        if let Some(level) = self.levels.borrow_mut().last_mut() {
            level.tables.push(Table {
                name: name.into(),
                columns,
                kind,
                lateral,
            });
        }
    }

    /// Number of tables in the innermost query so far.
    pub fn table_count(&self) -> usize {
        self.levels.borrow().last().map_or(0, |l| l.tables.len())
    }

    /// Call `f` where `LATERAL` does not help to use the tables after the first `start`.
    pub fn without_lateral(&self, start: usize, f: impl FnOnce()) {
        let mut before = Vec::new();
        if let Some(level) = self.levels.borrow_mut().last_mut() {
            before.extend(level.tables.iter().map(|t| t.lateral));
            (level.tables.iter_mut().skip(start)).for_each(|t| t.lateral = false);
        }
        f();
        if let Some(level) = self.levels.borrow_mut().last_mut() {
            for (table, lateral) in level.tables.iter_mut().zip(before) {
                table.lateral = lateral;
            }
        }
    }

    /// Whether what is visited now are the arguments of a function in `FROM`.
    pub fn set_in_call(&self, in_call: bool) {
        if let Some(level) = self.levels.borrow_mut().last_mut() {
            level.in_call = in_call;
        }
    }

    /// `expr` is a name that does not exist. Remember what to say if `error` is the one to explain.
    pub fn explain(&self, error: &SqlError, expr: &Expr) {
        if self.found.borrow().is_some() || error.to_string() != self.message {
            return;
        }
        let (table, column) = match expr {
            Expr::Identifier(name) => (None, name),
            Expr::CompoundIdent(parts) => match &parts[..] {
                [table, name] => (Some(table.as_str()), name),
                _ => return,
            },
            _ => return,
        };
        *self.found.borrow_mut() = Some(advice(&self.levels.borrow(), table, column));
    }

    pub fn add_to(&self, mut error: SqlError) -> SqlError {
        let advice = self.found.take().unwrap_or_default();
        if let Some(detail) = advice.detail {
            error = error.with_detail(detail);
        }
        if let Some(hint) = advice.hint {
            error = error.with_hint(hint);
        }
        error
    }
}

/// `errorMissingColumn` of PostgreSQL.
fn advice(levels: &[Level], table: Option<&str>, column: &str) -> Advice {
    let mut exact: Vec<(usize, &Table)> = Vec::new();
    let mut closest = Closest::default();
    for (depth, level) in levels.iter().rev().enumerate() {
        for t in &level.tables {
            let Some(penalty) = table.map_or(Some(0), |name| distance(name, &t.name)) else {
                continue;
            };
            if penalty == 0 && t.columns.iter().any(|c| c == column) {
                exact.push((depth, t));
            }
            let is_system = |c: &String| t.kind == Kind::Table && crate::ctid::is_system_column(c);
            for c in t.columns.iter().filter(|c| !is_system(c)) {
                // Not if more than half of the name is different, which PostgreSQL counts in bytes.
                if let Some(d) = distance(c, column).filter(|d| *d <= column.len() / 2) {
                    closest.add(penalty + d, (&t.name, c));
                }
            }
        }
    }
    let quoted = |(table, column): (&str, &str)| format!("the column \"{table}.{column}\"");
    match (&exact[..], closest.first, closest.second) {
        ([(depth, t)], ..) => Advice {
            detail: Some(format!(
                "There is a column named \"{column}\" in table \"{}\", but it cannot be referenced \
                 from this part of the query.",
                t.name
            )),
            hint: (t.lateral && *depth > 0 && levels.last().is_some_and(|l| !l.in_call)).then(
                || "To reference that column, you must mark this subquery with LATERAL.".into(),
            ),
        },
        ([_, ..], ..) => Advice {
            detail: Some(format!(
                "There are columns named \"{column}\", but they are in tables that cannot be \
                 referenced from this part of the query."
            )),
            hint: (table.is_none()).then(|| "Try using a table-qualified name.".into()),
        },
        ([], Some(first), second) => {
            let second = second.map_or(String::new(), |s| format!(" or {}", quoted(s)));
            let hint = format!("Perhaps you meant to reference {}{second}.", quoted(first));
            Advice {
                detail: None,
                hint: Some(hint),
            }
        }
        ([], None, _) => Advice::default(),
    }
}

/// The best one or two matches. With more that are equally good, only a better one still counts.
struct Closest<'a> {
    distance: usize,
    first: Option<(&'a str, &'a str)>,
    second: Option<(&'a str, &'a str)>,
}

impl Default for Closest<'_> {
    fn default() -> Self {
        Self {
            distance: MAX_DISTANCE + 1,
            first: None,
            second: None,
        }
    }
}

impl<'a> Closest<'a> {
    fn add(&mut self, distance: usize, name: (&'a str, &'a str)) {
        if distance < self.distance {
            *self = Self {
                distance,
                first: Some(name),
                second: None,
            };
        } else if distance == self.distance && self.first.is_some() {
            match self.second {
                Some(_) => (self.first, self.second) = (None, None),
                None => self.second = Some(name),
            }
        }
    }
}

/// How many characters to add, remove or replace to get from `a` to `b`. `None` if these are more
/// than could ever matter, which keeps long names cheap.
fn distance(a: &str, b: &str) -> Option<usize> {
    const LIMIT: usize = MAX_DISTANCE + 1;
    let b: Vec<char> = b.chars().collect();
    if a.chars().count().abs_diff(b.len()) > LIMIT {
        return None;
    }
    let mut row: Vec<usize> = (0..=b.len()).collect();
    for (i, x) in a.chars().enumerate() {
        let mut diagonal = std::mem::replace(&mut row[0], i + 1);
        for (j, y) in b.iter().enumerate() {
            let replaced = diagonal + usize::from(x != *y);
            diagonal = row[j + 1];
            row[j + 1] = replaced.min(diagonal + 1).min(row[j] + 1);
        }
        if row.iter().all(|d| *d > LIMIT) {
            return None;
        }
    }
    row.last().copied().filter(|d| *d <= LIMIT)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The hint for `name` among tables that are written as `table: column column`.
    fn hint(tables: &[&str], qualifier: Option<&str>, name: &str) -> Option<String> {
        let tables = tables.iter().map(|t| {
            let (name, columns) = t.split_once(": ").unwrap();
            Table {
                name: name.into(),
                columns: columns.split(' ').map(Into::into).collect(),
                kind: Kind::Table,
                lateral: false,
            }
        });
        let level = Level {
            tables: tables.collect(),
            in_call: false,
        };
        let hint = advice(&[level], qualifier, name).hint?;
        let names = hint
            .strip_prefix("Perhaps you meant to reference ")
            .unwrap();
        Some(names.replace("the column ", "").replace('"', ""))
    }

    #[test]
    fn distance_counts_characters_up_to_a_limit() {
        for (a, b, expected) in [
            ("", "", Some(0)),
            ("name", "name", Some(0)),
            ("nmae", "name", Some(2)),
            ("nme", "name", Some(1)),
            ("", "abc", Some(3)),
            ("abc", "", Some(3)),
            ("", "abcd", Some(4)),
            ("", "abcde", None),
            ("åäö", "åaö", Some(1)),
            ("abcde", "vwxyz", None),
            ("Name", "name", Some(1)),
        ] {
            assert_eq!(distance(a, b), expected, "{a} {b}");
            assert_eq!(distance(b, a), expected, "{b} {a}");
        }
        let long = "x".repeat(1 << 20);
        assert_eq!(distance(&long, "x"), None);
    }

    #[test]
    fn only_one_or_two_equally_close_names_are_suggested() {
        let users = "users: id name email";
        assert_eq!(hint(&[users], None, "nme"), Some("users.name.".into()));
        assert_eq!(hint(&[users], None, "xyzzy"), None);
        assert_eq!(hint(&["users: id ctid"], None, "ctidd"), None);
        // More than half is different.
        assert_eq!(hint(&[users], None, "i"), None);
        assert_eq!(
            hint(&[users, "o: name"], None, "nme"),
            Some("users.name or o.name.".into())
        );
        assert_eq!(hint(&[users, "o: name", "p: name"], None, "nme"), None);
        // A better one still counts after too many others.
        assert_eq!(
            hint(&["t: nnnab nnncd nnnef nnnna"], None, "nnnnn"),
            Some("t.nnnna.".into())
        );
    }

    #[test]
    fn the_name_of_the_table_counts_as_well() {
        let tables = ["u: id email", "uu: total"];
        let hint = |q, name| hint(&tables, Some(q), name);
        assert_eq!(hint("u", "emial"), Some("u.email.".into()));
        assert_eq!(hint("u", "total"), Some("uu.total.".into()));
        assert_eq!(hint("uuuuu", "total"), Some("uu.total.".into()));
        assert_eq!(hint("uuuuuu", "total"), None);
    }
}
