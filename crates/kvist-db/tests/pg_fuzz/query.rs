//! Random expressions, conditions and queries.
//!
//! The answer to each has to follow from the data alone. So nothing here depends on the time, on
//! the order of rows without `ORDER BY`, or on which part of a `WHERE` runs first: what can
//! overflow is only in writes.

use crate::expressions::TEMPLATES;
use crate::generate::{Generator, Table};
use crate::known::works;
use crate::types::Type;

/// A column that an expression can use.
#[derive(Clone, Debug)]
pub struct Visible {
    pub sql: String,
    pub kind: Type,
    /// In an index, so more interesting.
    pub indexed: bool,
}

/// What a query reads from.
pub struct Source {
    pub from: String,
    pub columns: Vec<Visible>,
    /// Columns that are different for each row.
    pub key: Vec<String>,
}

const COMPARE: [&str; 6] = ["=", "=", "<", "<=", ">", ">="];

impl Table {
    /// The columns, when the table is called `alias`.
    pub fn visible(&self, alias: &str) -> Vec<Visible> {
        (self.columns.iter())
            .map(|c| Visible {
                sql: format!("{alias}.{}", c.name),
                kind: c.kind,
                indexed: c.indexed,
            })
            .collect()
    }
}

impl Generator {
    fn alias(&mut self) -> String {
        self.aliases += 1;
        format!("x{}", self.aliases)
    }

    fn column(&mut self, from: &[Visible], kind: Option<Type>) -> Option<Visible> {
        let fits: Vec<_> = (from.iter())
            .filter(|c| kind.is_none_or(|k| k == c.kind))
            .collect();
        let indexed: Vec<_> = fits.iter().copied().filter(|c| c.indexed).collect();
        if !indexed.is_empty() && self.random.percent(50) {
            return Some((*self.random.pick(&indexed)).clone());
        }
        (!fits.is_empty()).then(|| (*self.random.pick(&fits)).clone())
    }

    /// An expression of type `kind` that never fails.
    pub fn expression(&mut self, columns: &[Visible], kind: Type, depth: usize) -> String {
        if depth == 0 || self.random.percent(45) {
            return match self.column(columns, Some(kind)) {
                Some(column) if self.random.percent(80) => column.sql,
                _ => kind.literal(&mut self.random),
            };
        }
        let d = depth - 1;
        if self.random.percent(35) {
            let a = self.expression(columns, kind, d);
            let b = self.expression(columns, kind, d);
            return match self.random.below(6) {
                5 => self.first_match(columns, kind, d).unwrap_or(a),
                0 | 1 => format!("coalesce({a}, {b})"),
                2 => format!("nullif({a}, {b})"),
                3 => {
                    let when = self.condition(columns, d);
                    format!("CASE WHEN {when} THEN {a} ELSE {b} END")
                }
                4 if kind == Type::Mood && !works("greatest of enums") => a,
                _ => {
                    let name = *self.random.pick(&["greatest", "least"]);
                    format!("{name}({a}, {b})")
                }
            };
        }
        if kind == Type::Bool && self.random.percent(60) {
            return format!("({})", self.condition(columns, d));
        }
        if kind == Type::IntArray && self.random.percent(30) {
            let (table, alias) = self.inner_table();
            let mut inner = table.visible(&alias);
            let id = self.expression(&inner, Type::Int, 0);
            inner.extend_from_slice(columns);
            let filter = self.condition(&inner, d);
            let key: Vec<_> = table.key.iter().map(|k| format!("{alias}.{k}")).collect();
            return format!(
                "ARRAY(SELECT {id} FROM {} {alias} WHERE {filter} ORDER BY {})",
                table.name,
                key.join(", ")
            );
        }
        if kind == Type::BigInt && self.random.percent(30) {
            let (table, alias) = self.inner_table();
            let mut inner = table.visible(&alias);
            inner.extend_from_slice(columns);
            let filter = self.condition(&inner, d);
            let table = table.name;
            return format!("(SELECT count(*) FROM {table} {alias} WHERE {filter})");
        }
        let templates: Vec<_> = (TEMPLATES.iter())
            .filter(|(gives, sql, _)| *gives == kind && works(sql))
            .filter(|(_, sql, takes)| {
                !(sql.starts_with("to_jsonb") && takes[0] == Type::Numeric)
                    || works("zeros of numbers in jsonb")
            })
            .collect();
        if templates.is_empty() {
            return self.expression(columns, kind, 0);
        }
        let (_, sql, takes) = **self.random.pick(&templates);
        let mut out = sql.to_string();
        for (i, kind) in takes.iter().enumerate() {
            let mut value = self.expression(columns, *kind, d);
            if value.starts_with('\'') || value.contains("::") {
                value = format!("({value})");
            }
            out = out.replace(&format!("${}", i + 1), &value);
        }
        out
    }

    /// One value from a table that may depend on the row outside.
    pub fn first_match(&mut self, columns: &[Visible], kind: Type, depth: usize) -> Option<String> {
        let (table, alias) = self.inner_table();
        let mut inner = table.visible(&alias);
        let value = self.column(&inner, Some(kind))?.sql;
        let key: Vec<_> = table.key.iter().map(|k| format!("{alias}.{k}")).collect();
        inner.extend_from_slice(columns);
        let filter = self.condition(&inner, depth);
        let direction = self.direction();
        Some(format!(
            "(SELECT {value} FROM {} {alias} WHERE {filter} ORDER BY {value}{direction}, {} LIMIT 1)",
            table.name,
            key.join(", ")
        ))
    }

    fn inner_table(&mut self) -> (Table, String) {
        let table = self.random.pick(&self.tables).clone();
        (table, self.alias())
    }

    /// Something for `WHERE` that never fails.
    pub fn condition(&mut self, columns: &[Visible], depth: usize) -> String {
        if depth > 0 && self.random.percent(45) {
            let a = self.condition(columns, depth - 1);
            return match self.random.below(5) {
                0 | 1 => format!("({a} AND {})", self.condition(columns, depth - 1)),
                2 | 3 => format!("({a} OR {})", self.condition(columns, depth - 1)),
                _ => format!("NOT ({a})"),
            };
        }
        let Some(column) = self.column(columns, None) else {
            return "true".into();
        };
        let kind = column.kind;
        let left = if self.random.percent(70) {
            column.sql
        } else {
            self.expression(columns, kind, depth.min(1))
        };
        let not = self.random.maybe(30, "NOT ");
        match self.random.below(20) {
            0..=5 => {
                let op = *self.random.pick(&COMPARE);
                format!("{left} {op} {}", self.operand(columns, kind, depth))
            }
            6 => format!("{left} <> {}", self.operand(columns, kind, depth)),
            7 | 8 => format!("{left} IS {not}NULL"),
            9 => {
                let right = self.operand(columns, kind, depth);
                format!("{left} IS {not}DISTINCT FROM {right}")
            }
            10 | 11 => {
                let nulls = if self.random.percent(20) { 40 } else { 0 };
                let list: Vec<_> = (0..self.random.between(1, 4))
                    .map(|_| kind.column_value(&mut self.random, nulls))
                    .collect();
                format!("{left} {not}IN ({})", list.join(", "))
            }
            12 if !matches!(kind, Type::IntArray | Type::TextArray) => {
                let list: Vec<_> = (0..self.random.between(1, 3))
                    .map(|_| kind.literal(&mut self.random))
                    .collect();
                let op = *self.random.pick(&["= ANY", "= ANY", "<> ALL", "< ANY"]);
                format!("{left} {op} (ARRAY[{}])", list.join(", "))
            }
            13 | 14 => {
                let low = kind.literal(&mut self.random);
                let high = kind.literal(&mut self.random);
                format!("{left} {not}BETWEEN {low} AND {high}")
            }
            15 => {
                // Compares row by row, which an index on both columns can answer.
                let other = self.column(columns, None).unwrap();
                let op = *self.random.pick(&COMPARE);
                let a = kind.literal(&mut self.random);
                let b = other.kind.literal(&mut self.random);
                format!("({left}, {}) {op} ({a}, {b})", other.sql)
            }
            16 if depth > 0 => {
                let (table, alias) = self.inner_table();
                let mut inner = table.visible(&alias);
                let same = self.column(&inner, Some(kind));
                inner.extend_from_slice(columns);
                let filter = self.condition(&inner, depth - 1);
                match same {
                    Some(same) if self.random.percent(50) => format!(
                        "{left} {not}IN (SELECT {} FROM {} {alias} WHERE {filter})",
                        same.sql, table.name
                    ),
                    Some(same) => format!(
                        "{not}EXISTS (SELECT 1 FROM {} {alias} WHERE {} = {left} AND {filter})",
                        table.name, same.sql
                    ),
                    None => format!(
                        "{not}EXISTS (SELECT 1 FROM {} {alias} WHERE {filter})",
                        table.name
                    ),
                }
            }
            _ => self.special_condition(columns, &left, kind, &not),
        }
    }

    fn operand(&mut self, columns: &[Visible], kind: Type, depth: usize) -> String {
        if self.random.percent(65) {
            kind.literal(&mut self.random)
        } else {
            self.expression(columns, kind, depth.min(1))
        }
    }

    /// Conditions that only exist for some types.
    fn special_condition(
        &mut self,
        columns: &[Visible],
        left: &str,
        kind: Type,
        not: &str,
    ) -> String {
        match kind {
            Type::Text => {
                let like = *self.random.pick(&["LIKE", "LIKE", "ILIKE"]);
                let patterns = ["a%", "%b", "_", "%", "a\\_%", "", "ab", "%a%", "_b%", "å%"];
                format!("{left} {not}{like} '{}'", self.random.pick(&patterns))
            }
            Type::Bool => {
                let is = *self.random.pick(&["TRUE", "FALSE", "UNKNOWN"]);
                format!("({left}) IS {not}{is}")
            }
            Type::Jsonb => match self.random.below(4) {
                0 => format!("{left} @> '{{\"k\": 1}}'"),
                1 => format!("{left} ? 'k'"),
                2 => format!("{left} <@ '[1, 2, 3]'"),
                _ => format!("{left} ->> 'k' = 'a'"),
            },
            Type::IntArray | Type::TextArray => {
                let op = *self.random.pick(&["@>", "<@", "&&"]);
                format!("{left} {op} {}", kind.literal(&mut self.random))
            }
            Type::Inet if works("inet contains") => {
                let op = *self.random.pick(&["<<", "<<=", ">>", ">>="]);
                format!("{left} {op} {}", kind.literal(&mut self.random))
            }
            Type::Int => {
                let array = self.expression(columns, Type::IntArray, 0);
                format!("{left} = ANY ({array})")
            }
            _ => format!("({left} = {left}) IS {not}TRUE"),
        }
    }

    /// A table, view or subquery.
    fn relation(&mut self) -> Source {
        let alias = self.alias();
        if !self.views.is_empty() && self.random.percent(15) {
            let view = self.random.pick(&self.views).clone();
            return Source {
                from: format!("{} {alias}", view.name),
                columns: view.visible(&alias),
                key: view.key.iter().map(|k| format!("{alias}.{k}")).collect(),
            };
        }
        let table = self.random.pick(&self.tables).clone();
        let mut from = table.name.clone();
        if self.random.percent(12) {
            let filter = self.condition(&table.visible(&table.name), 1);
            from = format!("(SELECT * FROM {from} WHERE {filter})");
        }
        Source {
            from: format!("{from} {alias}"),
            columns: table.visible(&alias),
            key: table.key.iter().map(|k| format!("{alias}.{k}")).collect(),
        }
    }

    pub fn source(&mut self) -> Source {
        let mut source = self.relation();
        let joins = [0, 0, 0, 0, 1, 1, 1, 2][self.random.below(8)];
        for _ in 0..joins {
            let right = self.relation();
            let left = self.column(&source.columns, None).unwrap();
            let same = self.column(&right.columns, Some(left.kind));
            source.columns.extend(right.columns);
            source.key.extend(right.key);
            let join = *(self.random).pick(&[
                "JOIN",
                "JOIN",
                "LEFT JOIN",
                "LEFT JOIN",
                "RIGHT JOIN",
                "FULL JOIN",
            ]);
            let (join, mut on) = match same {
                Some(same) => (join, format!("{} = {}", left.sql, same.sql)),
                // PostgreSQL can only do a FULL JOIN on `=`.
                None => ("LEFT JOIN", self.condition(&source.columns, 0)),
            };
            if join != "FULL JOIN" && self.random.percent(25) {
                on += &format!(" AND {}", self.condition(&source.columns, 1));
            }
            source.from += &format!(" {join} {} ON {on}", right.from);
        }
        if self.random.percent(12) {
            self.lateral(&mut source);
        }
        source
    }

    /// The first rows of a table for each row so far.
    fn lateral(&mut self, source: &mut Source) {
        let (table, inner) = self.inner_table();
        let alias = self.alias();
        let mut visible = table.visible(&inner);
        let by = self.column(&visible, None).unwrap().sql;
        let key: Vec<_> = table.key.iter().map(|k| format!("{inner}.{k}")).collect();
        visible.extend_from_slice(&source.columns);
        let filter = self.condition(&visible, 1);
        let direction = self.direction();
        let limit = self.random.between(1, 2);
        source.from += &format!(
            " LEFT JOIN LATERAL (SELECT * FROM {} {inner} WHERE {filter} \
             ORDER BY {by}{direction}, {} LIMIT {limit}) {alias} ON true",
            table.name,
            key.join(", ")
        );
        source.columns.extend(table.visible(&alias));
        source
            .key
            .extend(table.key.iter().map(|k| format!("{alias}.{k}")));
    }

    /// `ASC` or `DESC`, and where nulls go.
    pub fn direction(&mut self) -> &'static str {
        self.random.pick(&[
            "",
            "",
            " DESC",
            " NULLS FIRST",
            " DESC NULLS LAST",
            " ASC NULLS LAST",
        ])
    }

    /// `ORDER BY` that leaves no doubt about the order, maybe with a part of the rows.
    fn order(&mut self, first: Vec<String>, key: &[String]) -> String {
        let mut by: Vec<_> = (first.into_iter()).map(|e| e + self.direction()).collect();
        by.extend(key.iter().cloned());
        let mut sql = format!(" ORDER BY {}", by.join(", "));
        if self.random.percent(50) {
            sql += &format!(" LIMIT {}", self.random.below(8));
        }
        if self.random.percent(20) {
            sql += &format!(" OFFSET {}", self.random.below(5));
        }
        sql
    }

    fn filter(&mut self, columns: &[Visible]) -> String {
        if self.random.percent(80) {
            format!(" WHERE {}", self.condition(columns, 2))
        } else {
            String::new()
        }
    }

    /// Different columns out of these.
    fn some_columns(&mut self, columns: &[Visible], count: usize) -> Vec<Visible> {
        let mut out: Vec<Visible> = Vec::new();
        for _ in 0..count {
            let column = self.column(columns, None).unwrap();
            if out.iter().all(|c| c.sql != column.sql) {
                out.push(column);
            }
        }
        out
    }

    fn aggregate(&mut self, source: &Source) -> String {
        let column = self.column(&source.columns, None).unwrap();
        let number = [Type::Int, Type::BigInt, Type::Numeric][self.random.below(3)];
        let by = source.key.join(", ");
        let Visible { sql, kind, .. } = column;
        let mut call = match self.random.below(10) {
            0 => "count(*)".into(),
            1 => format!("count({sql})"),
            2 => format!("count(DISTINCT {sql})"),
            3 => format!("sum({})", self.expression(&source.columns, number, 1)),
            4 => format!("avg({})", self.expression(&source.columns, number, 0)),
            5 if !matches!(kind, Type::Bool | Type::Jsonb | Type::Uuid | Type::Bytea) => {
                format!("{}({sql})", self.random.pick(&["min", "max"]))
            }
            6 if self.random.percent(30) => {
                format!("string_agg(DISTINCT {sql}::text, '|' ORDER BY {sql}::text DESC)")
            }
            6 if !matches!(kind, Type::IntArray | Type::TextArray) => {
                let direction = self.direction();
                format!("array_agg({sql} ORDER BY {sql}{direction}, {by})")
            }
            7 => {
                let name = *self.random.pick(&["bool_or", "bool_and", "every"]);
                format!("{name}({})", self.condition(&source.columns, 0))
            }
            8 => match self.random.below(5) {
                0 | 1 if kind == Type::Numeric && !works("zeros of numbers in jsonb") => {
                    format!("bool_and({sql} > 0)")
                }
                0 => format!("jsonb_agg({sql} ORDER BY {by})"),
                1 => {
                    let key = &source.key[0];
                    return format!(
                        "jsonb_object_agg({key}, {sql} ORDER BY {by}) FILTER (WHERE {key} IS NOT NULL)"
                    );
                }
                2 => format!("array_agg(DISTINCT {sql}::text ORDER BY {sql}::text)"),
                3 if works("bit_or") => {
                    format!("bit_or({})", self.expression(&source.columns, Type::Int, 0))
                }
                _ => return format!("(array_agg({sql}::text ORDER BY {by}))[1:2]"),
            },
            _ => format!("string_agg({sql}::text, ',' ORDER BY {by})"),
        };
        if self.random.percent(15) {
            call += &format!(" FILTER (WHERE {})", self.condition(&source.columns, 0));
        }
        call
    }

    /// A query, and if it says in which order the rows come.
    pub fn query(&mut self) -> (String, bool) {
        self.aliases = 0;
        if self.random.percent(4) {
            return self.recursive();
        }
        let mut source = self.source();
        let mut with = String::new();
        if self.random.percent(10) {
            let kind = self.random.maybe(30, "MATERIALIZED ");
            let table = self.random.pick(&self.tables).clone();
            let filter = self.filter(&table.visible(&table.name));
            with = format!("WITH w AS {kind}(SELECT * FROM {}{filter}) ", table.name);
            source = Source {
                from: "w".into(),
                columns: table.visible("w"),
                key: table.key.iter().map(|k| format!("w.{k}")).collect(),
            };
        }
        let (sql, ordered) = match self.random.below(20) {
            0..=8 => self.plain(&source),
            9..=13 => self.grouped(&source),
            14 | 15 => self.distinct_on(&source),
            16 | 17 => self.set_operation(),
            _ => self.window(&source),
        };
        (with + &sql, ordered)
    }

    /// Follows a column from row to row.
    fn recursive(&mut self) -> (String, bool) {
        let table = self.random.pick(&self.tables).clone();
        let id = table.columns[0].kind;
        let next = self.expression(&table.visible("n"), id, 1);
        let start = self.condition(&table.visible(&table.name), 1);
        let name = &table.name;
        let sql = format!(
            "WITH RECURSIVE r (id, depth) AS (SELECT id, 1 FROM {name} WHERE {start} \
             UNION SELECT {next}, r.depth + 1 FROM {name} n JOIN r ON n.id = r.id WHERE r.depth < 4) \
             SELECT id, depth, count(*) AS c FROM r GROUP BY id, depth"
        );
        (sql, false)
    }

    fn plain(&mut self, source: &Source) -> (String, bool) {
        let mut select: Vec<_> = (0..self.random.between(1, 4))
            .map(|i| {
                let kind = self.column(&source.columns, None).unwrap().kind;
                format!("{} AS c{i}", self.expression(&source.columns, kind, 2))
            })
            .collect();
        select.extend(
            source
                .key
                .iter()
                .enumerate()
                .map(|(i, k)| format!("{k} AS k{i}")),
        );
        let filter = self.filter(&source.columns);
        let mut sql = format!("SELECT {} FROM {}{filter}", select.join(", "), source.from);
        let ordered = self.random.percent(65);
        if ordered {
            let count = self.random.below(3);
            let by = self.some_columns(&source.columns, count);
            sql += &self.order(by.into_iter().map(|c| c.sql).collect(), &source.key);
        }
        (sql, ordered)
    }

    fn grouped(&mut self, source: &Source) -> (String, bool) {
        let count = self.random.below(3);
        let by = self.some_columns(&source.columns, count);
        let by: Vec<_> = (by.into_iter())
            .map(|c| match c.kind {
                Type::Text if self.random.percent(30) => format!("lower({})", c.sql),
                Type::Int if self.random.percent(30) => format!("({} % 3)", c.sql),
                Type::Timestamptz if self.random.percent(30) => format!("{}::date", c.sql),
                _ => c.sql,
            })
            .collect();
        let mut select = by.clone();
        for _ in 0..self.random.between(1, 3) {
            select.push(self.aggregate(source));
        }
        let select: Vec<_> = (select.iter().enumerate())
            .map(|(i, e)| format!("{e} AS c{i}"))
            .collect();
        let filter = self.filter(&source.columns);
        let mut sql = format!("SELECT {} FROM {}{filter}", select.join(", "), source.from);
        if !by.is_empty() {
            sql += &format!(" GROUP BY {}", by.join(", "));
        }
        if self.random.percent(30) {
            let having = match self.random.below(3) {
                0 => "count(*) > 1".into(),
                1 => "count(*) = 1".into(),
                _ => format!("bool_or({})", self.condition(&source.columns, 0)),
            };
            sql += &format!(" HAVING {having}");
        }
        let ordered = !by.is_empty() && self.random.percent(70);
        if ordered {
            sql += &self.order(by, &[]);
        }
        (sql, ordered)
    }

    fn distinct_on(&mut self, source: &Source) -> (String, bool) {
        let count = self.random.between(1, 2);
        let columns = self.some_columns(&source.columns, count);
        let columns: Vec<_> = columns.into_iter().map(|c| c.sql).collect();
        let on = columns.join(", ");
        let filter = self.filter(&source.columns);
        let from = &source.from;
        if self.random.percent(40) {
            let sql = format!("SELECT DISTINCT {on} FROM {from}{filter}");
            return if self.random.percent(50) {
                (sql + &self.order(columns, &[]), true)
            } else {
                (sql, false)
            };
        }
        let other = self.column(&source.columns, None).unwrap().sql;
        let order = self.order(columns, &source.key);
        let sql =
            format!("SELECT DISTINCT ON ({on}) {on}, {other} AS o FROM {from}{filter}{order}");
        (sql, true)
    }

    fn set_operation(&mut self) -> (String, bool) {
        let kind = self.column(&self.tables[0].visible(""), None).unwrap().kind;
        let mut parts = Vec::new();
        for _ in 0..self.random.between(2, 3) {
            let source = self.relation();
            let value = match self.column(&source.columns, Some(kind)) {
                Some(column) => column.sql,
                None => kind.literal(&mut self.random),
            };
            let filter = self.filter(&source.columns);
            parts.push(format!("SELECT {value} AS c FROM {}{filter}", source.from));
        }
        let mut sql = parts.remove(0);
        for part in parts {
            let op =
                *(self.random).pick(&["UNION", "UNION ALL", "INTERSECT", "EXCEPT", "EXCEPT ALL"]);
            sql += &format!(" {op} {part}");
        }
        let ordered = self.random.percent(50);
        if ordered {
            sql += &self.order(vec!["c".into()], &[]);
        }
        (sql, ordered)
    }

    fn window(&mut self, source: &Source) -> (String, bool) {
        let by = self.column(&source.columns, None).unwrap().sql;
        let part = self.column(&source.columns, None).unwrap().sql;
        let key = source.key.join(", ");
        let direction = self.direction();
        let call = *(self.random).pick(&[
            "row_number()",
            "rank()",
            "count(*)",
            "dense_rank()",
            "ntile(3)",
            "sum(1)",
            "max(length(KEY::text))",
            "first_value(KEY)",
            "last_value(KEY)",
        ]);
        let call = &call.replace("KEY", &source.key[0]);
        let peers = ["rank()", "dense_rank()", "count(*)", "sum(1)"].contains(&call.as_str());
        let mut ties = String::new();
        if !peers || self.random.percent(50) {
            ties = format!(", {key}");
            ties += self.random.pick(&[
                "",
                " ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING",
                " ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING",
                " GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW",
                " ROWS 2 PRECEDING EXCLUDE CURRENT ROW",
            ]);
        }
        let filter = self.filter(&source.columns);
        let sql = format!(
            "SELECT {key}, {call} OVER (PARTITION BY {part} ORDER BY {by}{direction}{ties}) AS w, \
             lag({by}) OVER (ORDER BY {key}) AS l FROM {}{filter}",
            source.from
        );
        (sql, false)
    }
}
