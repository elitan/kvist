//! Makes a random script: a schema, then writes, transactions and queries.

use crate::query::Visible;
use crate::random::Random;
use crate::types::Type;

#[derive(Clone, Debug)]
pub struct Statement {
    pub sql: String,
    pub reads: bool,
    /// The query has an `ORDER BY` that leaves no doubt.
    pub ordered: bool,
}

impl Statement {
    fn write(sql: impl Into<String>) -> Self {
        Self {
            sql: sql.into(),
            reads: false,
            ordered: false,
        }
    }
}

#[derive(Clone)]
pub struct Column {
    pub name: String,
    pub kind: Type,
    pub indexed: bool,
    /// Part of something unique, maybe through an expression.
    unique: bool,
    generated: bool,
    not_null: bool,
}

/// A table or a view.
#[derive(Clone)]
pub struct Table {
    pub name: String,
    pub columns: Vec<Column>,
    /// The names of the primary key columns.
    pub key: Vec<String>,
    /// The constraints that `ON CONFLICT` can name.
    unique: Vec<String>,
    /// Has a foreign key.
    refers: bool,
}

pub struct Generator {
    pub random: Random,
    pub tables: Vec<Table>,
    pub views: Vec<Table>,
    pub aliases: usize,
    indexes: usize,
    script: Vec<Statement>,
}

/// Functions that never fail, for expressions, and one that does, for triggers.
const FUNCTIONS: [&str; 3] = [
    "CREATE FUNCTION f_int(x int) RETURNS int LANGUAGE sql IMMUTABLE AS \
     $$ SELECT CASE WHEN x > 3 THEN x % 7 ELSE x END $$",
    "CREATE FUNCTION f_text(x text) RETURNS text LANGUAGE plpgsql IMMUTABLE AS $$ \
     DECLARE out text := ''; BEGIN \
     IF x IS NULL THEN RETURN 'none'; END IF; \
     FOR i IN 1..least(length(x), 3) LOOP out := substr(x, i, 1) || out; END LOOP; \
     RETURN out; END $$",
    "CREATE TABLE log (what text, id text)",
];

/// The script for this seed.
pub fn script(seed: u64, statements: usize) -> Vec<Statement> {
    let mut g = Generator {
        random: Random::new(seed),
        tables: Vec::new(),
        views: Vec::new(),
        aliases: 0,
        indexes: 0,
        script: Vec::new(),
    };
    g.schema();
    g.workload(statements);
    // What is in the tables at the end.
    for table in &g.tables {
        g.script.push(Statement {
            sql: format!("SELECT * FROM {}", table.name),
            reads: true,
            ordered: false,
        });
    }
    g.script.push(Statement {
        sql: "SELECT * FROM log".into(),
        reads: true,
        ordered: false,
    });
    g.script
}

impl Generator {
    fn write(&mut self, sql: impl Into<String>) {
        self.script.push(Statement::write(sql));
    }

    fn schema(&mut self) {
        self.write("CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy')");
        for sql in FUNCTIONS {
            self.write(sql);
        }
        for i in 0..self.random.between(2, 3) {
            self.table(i);
        }
        for _ in 0..self.random.between(2, 5) {
            self.index();
        }
        for i in 0..self.random.below(4) {
            self.view(i);
        }
        for i in 0..self.random.below(3) {
            self.trigger(i);
        }
        for i in 0..self.tables.len() {
            for _ in 0..2 {
                self.insert(i, 5);
            }
        }
    }

    fn table(&mut self, number: usize) {
        let name = format!("t{number}");
        let id = *(self.random).pick(&[Type::Int, Type::Int, Type::Int, Type::BigInt, Type::Text]);
        let mut columns = vec![Column {
            name: "id".into(),
            kind: id,
            indexed: true,
            unique: true,
            generated: false,
            not_null: true,
        }];
        let mut parts = vec![format!("id {}", id.sql())];
        let mut key = vec!["id".to_string()];
        let mut unique = Vec::new();
        for i in 0..self.random.between(4, 8) {
            let kind = *self.random.pick(&Type::ALL);
            let mut column = Column {
                name: format!("c{i}"),
                kind,
                indexed: false,
                unique: false,
                generated: false,
                not_null: false,
            };
            let mut sql = format!("{} {}", column.name, kind.sql());
            match self.random.below(10) {
                0 => {
                    column.not_null = true;
                    sql += " NOT NULL";
                }
                1 => sql += &format!(" DEFAULT {}", kind.literal(&mut self.random)),
                2 => {
                    column.not_null = true;
                    let value = kind.literal(&mut self.random);
                    sql += &format!(" NOT NULL DEFAULT {value}");
                }
                3 | 4 => {
                    column.indexed = true;
                    column.unique = true;
                    let nulls = self.random.maybe(30, " NULLS NOT DISTINCT");
                    sql += &format!(" UNIQUE{nulls}");
                    unique.push(column.name.clone());
                }
                5 => {
                    let value = kind.literal(&mut self.random);
                    sql += &format!(" CHECK ({} <> {value})", column.name);
                }
                6 | 7 => {
                    if let Some((source, from)) = self.generated(&columns, kind) {
                        column.generated = true;
                        // As there may be a unique index on this one later.
                        columns[source].unique = true;
                        sql += &format!(" GENERATED ALWAYS AS ({from}) STORED");
                    }
                }
                _ => {}
            }
            parts.push(sql);
            columns.push(column);
        }
        if self.random.percent(20) && !columns[1].generated {
            columns[1].not_null = true;
            columns[1].indexed = true;
            columns[1].unique = true;
            key.push(columns[1].name.clone());
        }
        parts.push(format!("PRIMARY KEY ({})", key.join(", ")));
        unique.push(key.join(", "));
        if self.random.percent(25) {
            let a = columns[1].name.clone();
            let b = columns[2].name.clone();
            columns[1].unique = true;
            columns[2].unique = true;
            let nulls = self.random.maybe(40, " NULLS NOT DISTINCT");
            parts.push(format!("UNIQUE{nulls} ({a}, {b})"));
            unique.push(format!("{a}, {b}"));
        }
        let before = parts.len();
        self.foreign_key(&columns, &mut parts);
        let refers = parts.len() > before;
        self.write(format!("CREATE TABLE {name} ({})", parts.join(", ")));
        self.tables.push(Table {
            name,
            columns,
            key,
            unique,
            refers,
        });
    }

    fn foreign_key(&mut self, columns: &[Column], parts: &mut Vec<String>) {
        let Some(parent) = self.tables.last().filter(|t| t.key.len() == 1) else {
            return;
        };
        let child = (columns.iter().skip(1)).find(|c| c.kind == parent.columns[0].kind);
        let Some(child) = child.filter(|c| !c.generated) else {
            return;
        };
        let action = |r: &mut Random| {
            *r.pick(&[
                "",
                "CASCADE",
                "CASCADE",
                "SET NULL",
                "RESTRICT",
                "NO ACTION",
            ])
        };
        let mut sql = format!("FOREIGN KEY ({}) REFERENCES {}", child.name, parent.name);
        for event in ["DELETE", "UPDATE"] {
            let action = action(&mut self.random);
            if !action.is_empty() {
                sql += &format!(" ON {event} {action}");
            }
        }
        parts.push(sql);
    }

    /// A column that is not generated, and an immutable expression over it.
    fn generated(&mut self, columns: &[Column], kind: Type) -> Option<(usize, String)> {
        let columns: Vec<_> = (columns.iter().enumerate())
            .filter(|(_, c)| !c.generated)
            .collect();
        let (at, c) = *self.random.pick(&columns);
        let name = &c.name;
        let sql = match (kind, c.kind) {
            (Type::Int, Type::Int) => format!("f_int({name}) % 3"),
            (Type::Int, Type::Text) => format!("length({name})"),
            (Type::BigInt, Type::Int) => format!("{name}::bigint * 2"),
            (Type::BigInt, Type::BigInt) => format!("{name} + 1"),
            (Type::Numeric, Type::Int | Type::Numeric) => format!("{name} * 1.5"),
            (Type::Text, Type::Text) => format!("lower({name}) || '!'"),
            (Type::Text, Type::Int | Type::BigInt | Type::Uuid) => format!("{name}::text"),
            (Type::SmallInt, Type::Bool) => format!("CASE WHEN {name} THEN 1 ELSE 2 END::smallint"),
            (Type::Double, Type::Int) => format!("{name} / 2.5"),
            (Type::Varchar, Type::Text) => format!("left({name}, 2)"),
            (Type::Bool, _) => format!("{name} IS NULL"),
            (Type::IntArray, Type::Int) => format!("ARRAY[{name}, 0]"),
            (Type::Jsonb, Type::Jsonb) => format!("{name} -> 'k'"),
            (Type::Date, Type::Date) => format!("{name} + 1"),
            _ => return None,
        };
        Some((at, sql))
    }

    fn index(&mut self) {
        self.indexes += 1;
        let at = self.random.below(self.tables.len());
        let table = self.tables[at].clone();
        let columns = &table.columns;
        let unique = self.random.maybe(20, "UNIQUE ");
        let mut using = "";
        let keys = match self.random.below(10) {
            0..=5 => {
                let mut names: Vec<String> = Vec::new();
                for _ in 0..self.random.between(1, 3) {
                    let i = self.random.below(columns.len());
                    if names
                        .iter()
                        .all(|n| n.split(' ').next() != Some(&columns[i].name))
                    {
                        self.tables[at].columns[i].indexed = true;
                        names.push(format!("{}{}", columns[i].name, self.direction()));
                    }
                }
                names.join(", ")
            }
            6 | 7 => match self.random.pick(columns) {
                c if c.kind == Type::Text => format!("lower({})", c.name),
                c if c.kind == Type::Int => format!("({} % 5)", c.name),
                c if c.kind == Type::Jsonb => format!("({} ->> 'k')", c.name),
                c => format!("({} IS NULL)", c.name),
            },
            _ => match columns
                .iter()
                .find(|c| matches!(c.kind, Type::Jsonb | Type::IntArray | Type::TextArray))
            {
                Some(c) => {
                    using = " USING gin";
                    c.name.clone()
                }
                None => "id".into(),
            },
        };
        let unique = if using.is_empty() {
            unique
        } else {
            String::new()
        };
        let mut filter = String::new();
        if self.random.percent(35) {
            let c = self.random.pick(columns).clone();
            let value = c.kind.literal(&mut self.random);
            let test = *(self.random).pick(&["IS NOT NULL", "IS NULL", "=", ">", "<="]);
            filter = match test {
                "IS NULL" | "IS NOT NULL" => format!(" WHERE {} {test}", c.name),
                _ => format!(" WHERE {} {test} {value}", c.name),
            };
        }
        if !unique.is_empty() {
            for column in &mut self.tables[at].columns {
                let mut words = keys.split(|c: char| !c.is_alphanumeric());
                column.unique |= words.any(|w| w == column.name)
                    || filter.starts_with(&format!(" WHERE {} ", column.name));
            }
        }
        let sql = format!(
            "CREATE {unique}INDEX i{} ON {}{using} ({keys}){filter}",
            self.indexes, table.name
        );
        self.write(sql);
    }

    fn view(&mut self, number: usize) {
        let mut table = self.random.pick(&self.tables).clone();
        let filter = self.condition(&table.visible(&table.name), 1);
        let name = format!("v{number}");
        if self.random.percent(30) {
            return self.join_view(name);
        }
        self.write(format!(
            "CREATE VIEW {name} AS SELECT * FROM {} WHERE {filter}",
            table.name
        ));
        table.name = name;
        self.views.push(table);
    }

    /// Some columns of a query over several tables.
    fn join_view(&mut self, name: String) {
        let source = self.source();
        let mut columns = Vec::new();
        let mut select = Vec::new();
        let mut add = |kind, sql: String| {
            let name = format!("c{}", columns.len());
            select.push(format!("{sql} AS {name}"));
            columns.push(Column {
                name,
                kind,
                indexed: false,
                unique: false,
                generated: false,
                not_null: false,
            });
        };
        for _ in 0..self.random.between(1, 4) {
            let kind = *self.random.pick(&Type::ALL);
            let mut sql = self.expression(&source.columns, kind, 1);
            if kind == Type::Numeric {
                sql = format!("round({sql}, 2)");
            }
            add(kind, sql);
        }
        let mut key = Vec::new();
        for sql in &source.key {
            key.push(format!("c{}", key.len() + 10));
            select.push(format!("{sql} AS {}", key.last().unwrap()));
        }
        let filter = self.condition(&source.columns, 1);
        self.write(format!(
            "CREATE VIEW {name} AS SELECT {} FROM {} WHERE {filter}",
            select.join(", "),
            source.from
        ));
        self.views.push(Table {
            name,
            columns,
            key,
            unique: Vec::new(),
            refers: false,
        });
    }

    fn trigger(&mut self, number: usize) {
        let table = self.random.pick(&self.tables).clone();
        // A foreign key fires these less often than in PostgreSQL, see docs/sql.md.
        if !table.refers && self.random.percent(35) {
            return self.statement_trigger(number, &table);
        }
        let free: Vec<_> = (table.columns.iter().skip(2))
            .filter(|c| !c.generated)
            .collect();
        let name = format!("r{number}");
        let (when, events, body) = if self.random.percent(50) && !free.is_empty() {
            let c = *self.random.pick(&free);
            let value = c.kind.literal(&mut self.random);
            let (test, c) = (*self.random.pick(&["IS NULL", "IS NOT NULL"]), &c.name);
            let body = match self.random.below(4) {
                0 => format!("IF NEW.{c} {test} THEN RETURN NULL; END IF; RETURN NEW;"),
                1 => format!(
                    "IF NEW.{c} {test} AND NEW.id::text = '3' THEN \
                     RAISE EXCEPTION 'no' USING ERRCODE = '22000'; END IF; RETURN NEW;"
                ),
                _ => format!("IF NEW.{c} {test} THEN NEW.{c} := {value}; END IF; RETURN NEW;"),
            };
            ("BEFORE", "INSERT OR UPDATE", body)
        } else {
            let body = "INSERT INTO log VALUES (TG_OP || ' ' || TG_TABLE_NAME, \
                        CASE TG_OP WHEN 'INSERT' THEN NEW.id::text ELSE OLD.id::text END); \
                        RETURN NULL;";
            ("AFTER", "INSERT OR UPDATE OR DELETE", body.into())
        };
        self.write(format!(
            "CREATE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN {body} END $$"
        ));
        self.write(format!(
            "CREATE TRIGGER {name} {when} {events} ON {} FOR EACH ROW EXECUTE FUNCTION {name}()",
            table.name
        ));
    }

    /// Counts the changed rows.
    fn statement_trigger(&mut self, number: usize, table: &Table) {
        let (event, rows) = *(self.random).pick(&[
            ("INSERT", "NEW"),
            ("UPDATE", "OLD"),
            ("UPDATE", "NEW"),
            ("DELETE", "OLD"),
        ]);
        self.write(format!(
            "CREATE FUNCTION r{number}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             INSERT INTO log SELECT TG_OP, count(*) || ' ' || coalesce(min(id::text), '') \
             FROM changed; RETURN NULL; END $$"
        ));
        self.write(format!(
            "CREATE TRIGGER r{number} AFTER {event} ON {} REFERENCING {rows} TABLE AS changed \
             FOR EACH STATEMENT EXECUTE FUNCTION r{number}()",
            table.name
        ));
    }

    fn workload(&mut self, statements: usize) {
        let end = self.script.len() + statements;
        while self.script.len() < end {
            if self.random.percent(25) {
                self.transaction();
            } else if self.random.percent(4) {
                self.alter();
            } else {
                self.step();
            }
        }
    }

    fn transaction(&mut self) {
        self.write("BEGIN");
        let mut savepoints = 0;
        for _ in 0..self.random.between(2, 8) {
            match self.random.below(10) {
                0 | 1 => {
                    savepoints += 1;
                    self.write(format!("SAVEPOINT s{savepoints}"));
                }
                2 | 3 if savepoints > 0 => {
                    let to = self.random.between(1, savepoints);
                    savepoints = to;
                    self.write(format!("ROLLBACK TO SAVEPOINT s{to}"));
                }
                4 if savepoints > 0 => {
                    self.write(format!("RELEASE SAVEPOINT s{savepoints}"));
                    savepoints -= 1;
                }
                _ => self.step(),
            }
        }
        let end = *self.random.pick(&["COMMIT", "COMMIT", "ROLLBACK"]);
        self.write(end);
    }

    /// Not in a transaction, as a rollback would also undo it.
    fn alter(&mut self) {
        let at = self.random.below(self.tables.len());
        let table = self.tables[at].clone();
        let name = &table.name;
        let column = self.random.pick(&table.columns[1..]).clone();
        match self.random.below(4) {
            0 | 1 => {
                let kind = *self.random.pick(&Type::ALL);
                let new = format!("c{}", table.columns.len() + 20);
                let default = kind.literal(&mut self.random);
                self.write(format!(
                    "ALTER TABLE {name} ADD COLUMN {new} {} DEFAULT {default}",
                    kind.sql()
                ));
                self.tables[at].columns.push(Column {
                    name: new,
                    kind,
                    indexed: false,
                    unique: false,
                    generated: false,
                    not_null: false,
                });
            }
            2 if !column.not_null => {
                // Fails if there are nulls.
                self.write(format!(
                    "ALTER TABLE {name} ALTER COLUMN {} SET NOT NULL",
                    column.name
                ));
            }
            _ => {
                let value = column.kind.literal(&mut self.random);
                self.write(format!(
                    "ALTER TABLE {name} ADD CHECK ({} IS DISTINCT FROM {value})",
                    column.name
                ));
            }
        }
    }

    /// Copies rows from another table.
    fn insert_select(&mut self, at: usize) {
        self.aliases = 0;
        let table = self.tables[at].clone();
        let from = self.random.pick(&self.tables).clone();
        let visible = from.visible("o");
        let mut names = Vec::new();
        let mut values = Vec::new();
        for column in table.columns.iter().filter(|c| !c.generated) {
            names.push(column.name.as_str());
            values.push(if column.name == "id" {
                format!("(length(o.id::text) + 20)::text::{}", column.kind.sql())
            } else {
                self.fitting_expression(&visible, column.kind, 1)
            });
        }
        let filter = self.condition(&visible, 1);
        let key: Vec<_> = from.key.iter().map(|k| format!("o.{k}")).collect();
        let mut sql = format!(
            "INSERT INTO {} ({}) SELECT {} FROM {} o WHERE {filter} ORDER BY {}",
            table.name,
            names.join(", "),
            values.join(", "),
            from.name,
            key.join(", ")
        );
        if self.random.percent(70) {
            sql += " ON CONFLICT DO NOTHING";
        }
        sql += &self.returning(&table.name, &table.visible(&table.name));
        self.write(sql);
    }

    /// A write in a CTE.
    fn with_write(&mut self, at: usize) {
        self.delete(at);
        let write = self.script.pop().unwrap().sql;
        let write = write.split(" RETURNING ").next().unwrap();
        let name = &self.tables[at].name;
        self.write(format!(
            "WITH gone AS ({write} RETURNING {name}.*) \
             SELECT count(*) AS gone, (SELECT count(*) FROM {name}) AS before FROM gone"
        ));
    }

    fn step(&mut self) {
        let at = self.random.below(self.tables.len());
        match self.random.below(100) {
            0..=20 => self.insert(at, 3),
            21..=23 => self.insert_select(at),
            24 => self.with_write(at),
            25..=39 => self.update(at),
            40..=47 => self.delete(at),
            48 => {
                let name = &self.tables[at].name;
                self.write(format!("TRUNCATE {name} CASCADE"));
            }
            49..=50 => self.index(),
            51 => {
                let index = self.random.between(1, self.indexes);
                self.write(format!("DROP INDEX IF EXISTS i{index}"));
            }
            _ => {
                let (sql, ordered) = self.query();
                self.script.push(Statement {
                    sql,
                    reads: true,
                    ordered,
                });
            }
        }
    }

    fn insert(&mut self, at: usize, rows: usize) {
        self.aliases = 0;
        let table = self.tables[at].clone();
        let columns: Vec<_> = (table.columns.iter())
            .filter(|c| !c.generated)
            .filter(|c| c.not_null || self.random.percent(85))
            .collect();
        let names: Vec<_> = columns.iter().map(|c| c.name.as_str()).collect();
        let values: Vec<_> = (0..self.random.between(1, rows))
            .map(|_| {
                let row: Vec<_> = (columns.iter())
                    .map(|c| match c.kind {
                        Type::Int | Type::BigInt | Type::Text if c.name == "id" => {
                            format!("'{}'", self.random.between(1, 14))
                        }
                        _ if self.random.percent(4) => "DEFAULT".into(),
                        kind => {
                            let nulls = if c.not_null { 2 } else { 20 };
                            kind.column_value(&mut self.random, nulls)
                        }
                    })
                    .collect();
                format!("({})", row.join(", "))
            })
            .collect();
        let name = &table.name;
        let mut sql = format!(
            "INSERT INTO {name} ({}) VALUES {}",
            names.join(", "),
            values.join(", ")
        );
        match self.random.below(10) {
            0..=2 => sql += " ON CONFLICT DO NOTHING",
            3 => {
                sql += &format!(
                    " ON CONFLICT ({}) DO NOTHING",
                    self.random.pick(&table.unique)
                )
            }
            4..=6 => {
                let mut visible = table.visible(name);
                visible.extend(table.visible("excluded"));
                let target = self.random.pick(&table.unique).clone();
                let set = self.assignments(&table, &visible);
                sql += &format!(" ON CONFLICT ({target}) DO UPDATE SET {set}");
                if self.random.percent(30) {
                    sql += &format!(" WHERE {}", self.condition(&visible, 1));
                }
            }
            _ => {}
        }
        sql += &self.returning(name, &table.visible(name));
        self.write(sql);
    }

    /// An expression that fits into a column. PostgreSQL computes constants before it knows if
    /// there are any rows, so one that is too large would also fail without rows.
    fn fitting_expression(&mut self, visible: &[Visible], kind: Type, depth: usize) -> String {
        let sql = self.expression(visible, kind, depth);
        match kind {
            Type::Numeric => format!("least(greatest({sql}, -9999999999), 9999999999)"),
            _ => sql,
        }
    }

    /// For `SET`. May overflow or break a constraint, but does so whatever row comes first.
    fn assignments(&mut self, table: &Table, visible: &[Visible]) -> String {
        let free: Vec<_> = (table.columns.iter().skip(1))
            .filter(|c| !c.generated)
            .collect();
        if free.is_empty() {
            return "id = 1".into();
        }
        let mut set: Vec<(String, String)> = Vec::new();
        for _ in 0..self.random.between(1, 3) {
            let c = *self.random.pick(&free);
            if set.iter().any(|(name, _)| *name == c.name) {
                continue;
            }
            let own = visible.iter().find(|v| v.sql.ends_with(&c.name)).unwrap();
            // If two rows have the same value for a moment would depend on their order.
            let value = match c.kind {
                _ if c.unique => c.kind.column_value(&mut self.random, 10),
                Type::Int | Type::BigInt | Type::Numeric if self.random.percent(40) => {
                    format!("{} + 1", own.sql)
                }
                kind if self.random.percent(60) => self.fitting_expression(visible, kind, 2),
                kind => kind.column_value(&mut self.random, 10),
            };
            set.push((c.name.clone(), value));
        }
        let set: Vec<_> = set
            .iter()
            .map(|(c, value)| format!("{c} = {value}"))
            .collect();
        set.join(", ")
    }

    fn returning(&mut self, name: &str, visible: &[Visible]) -> String {
        match self.random.below(10) {
            0 | 1 => format!(" RETURNING {name}.*"),
            2 => {
                let kind = self.random.pick(visible).kind;
                format!(" RETURNING {} AS r", self.expression(visible, kind, 2))
            }
            _ => String::new(),
        }
    }

    fn update(&mut self, at: usize) {
        self.aliases = 0;
        let table = self.tables[at].clone();
        let name = &table.name;
        let mut visible = table.visible(name);
        let own = visible.len();
        let mut from = String::new();
        let mut filter = String::new();
        if self.random.percent(25) {
            // Joined on its key, so that at most one row matches.
            let other = self.random.pick(&self.tables).clone();
            let mine = (table.columns.iter()).find(|c| c.kind == other.columns[0].kind);
            if let (Some(mine), 1) = (mine, other.key.len()) {
                from = format!(" FROM {} o", other.name);
                filter = format!("o.id = {name}.{} AND ", mine.name);
                visible.extend(other.visible("o"));
            }
        }
        let set = if self.random.percent(12) {
            // A new key, for one row.
            let id = self.random.between(1, 14);
            filter = format!("{name}.id = '{}' AND {filter}", self.random.between(1, 14));
            format!("id = '{id}'")
        } else {
            self.assignments(&table, &visible)
        };
        let condition = if self.random.percent(30) {
            format!("{name}.id = '{}'", self.random.between(1, 14))
        } else {
            self.condition(&visible, 2)
        };
        let returning = self.returning(name, &visible[..own]);
        let set = match set.split_once(" = ") {
            // The same as a query over the other table.
            Some((column, _)) if self.random.percent(10) && !set.contains(", ") => {
                let kind = table
                    .columns
                    .iter()
                    .find(|c| c.name == column)
                    .unwrap()
                    .kind;
                let value = self.first_match(&visible, kind, 1);
                value.map_or(set.clone(), |v| format!("({column}) = {v}"))
            }
            _ => set,
        };
        self.write(format!(
            "UPDATE {name} SET {set}{from} WHERE {filter}{condition}{returning}"
        ));
    }

    fn delete(&mut self, at: usize) {
        self.aliases = 0;
        let table = self.tables[at].clone();
        let name = &table.name;
        let mut visible = table.visible(name);
        let own = visible.len();
        let mut using = String::new();
        if self.random.percent(25) {
            let other = self.random.pick(&self.tables).clone();
            using = format!(" USING {} o", other.name);
            visible.extend(other.visible("o"));
        }
        let condition = self.condition(&visible, 2);
        let few = self.random.between(1, 14);
        let returning = self.returning(name, &visible[..own]);
        self.write(format!(
            "DELETE FROM {name}{using} WHERE {name}.id >= '{few}' AND {condition}{returning}"
        ));
    }
}
