//! What needs a type, the rows of a table or view, or a function. `DROP ... CASCADE` drops it, too.
//! Any other `DROP` fails.

use std::cell::Cell;

use super::ddl::uses_column;
use super::enums::{EnumType, Task, TypePart};
use super::view_deps::{DependentView, Needed};
use super::*;
use crate::composite::{CompositeSchema, RowType};
use crate::entry_search::{Ids, Names, may_use_type, tables_where};
use crate::eval::pg_quote_ident;

pub(super) enum Dependent {
    /// A part of the table with this schema and name.
    OfTable(String, String, TablePart),
    /// A trigger of a table or view.
    Trigger {
        kind: &'static str,
        schema: String,
        table: String,
        name: String,
    },
    Field(CompositeSchema, String),
    Domain(Box<DomainSchema>),
    Function(Box<FunctionSchema>),
    View(Box<ViewSchema>),
    MatView(Box<TableSchema>),
}

pub(super) enum TablePart {
    Column(String),
    Default(String),
    Constraint(String),
    Index(String),
}

/// Each comes with what it needs, like `type mood`.
pub(super) type Dependents = Vec<(Dependent, String)>;

/// Sorts dependents like PostgreSQL if they were made in the order of their ids: first those of an
/// array of the type. The parts of a table come in the order of the last number.
type Order = (bool, u32, u8);

impl Dependent {
    fn of_table(table: &TableSchema, part: TablePart) -> Self {
        Self::OfTable(table.schema.clone(), table.name.clone(), part)
    }

    fn trigger(table: &TableSchema, trigger: &TriggerSchema) -> Self {
        Self::Trigger {
            kind: "table",
            schema: table.schema.clone(),
            table: table.name.clone(),
            name: trigger.name.clone(),
        }
    }

    /// Those with a smaller number are dropped first, as others may need them as well.
    fn drop_order(&self) -> u8 {
        match self {
            Self::Domain(_) => 0,
            Self::Function(_) => 1,
            Self::View(_) | Self::MatView(_) => 2,
            Self::Trigger { .. } => 3,
            Self::OfTable(_, _, part) => match part {
                TablePart::Default(_) => 4,
                TablePart::Constraint(_) => 5,
                TablePart::Index(_) => 6,
                TablePart::Column(_) => 7,
            },
            Self::Field(..) => 8,
        }
    }
}

/// The columns, defaults, constraints and indexes of a table that need some part of a type.
struct TypeUsers<'a> {
    session: &'a Session,
    needed: &'a [TypePart<'a>],
    /// Each with its position in `needed`.
    found: Vec<(Order, usize, Dependent)>,
}

impl TypeUsers<'_> {
    /// Run `walk`, and return which part it finds.
    fn part_in(&self, walk: impl FnOnce(Task<'_>) -> SqlResult<()>) -> SqlResult<Option<usize>> {
        let found = Cell::new(None);
        walk(Task::Find {
            needed: self.needed,
            found: &found,
        })?;
        Ok(found.get())
    }

    fn add(&mut self, order: Order, part: Option<usize>, dependent: impl FnOnce() -> Dependent) {
        if let Some(part) = part {
            self.found.push((order, part, dependent()));
        }
    }

    fn table(&mut self, t: &TableSchema) -> SqlResult<()> {
        let session = self.session;
        let mut dropped: Vec<&str> = Vec::new();
        for col in &t.columns {
            let ty = session.enum_type(col.type_display.as_ref(), &col.data_type)?;
            if let Some(ty) = ty.filter(|ty| ty.is(&self.needed[0])) {
                dropped.push(&col.name);
                self.add((!ty.is_array(), t.id, 0), Some(0), || {
                    Dependent::of_table(t, TablePart::Column(col.name.clone()))
                });
            }
        }
        // Those go with the column, and need no mention.
        let is_gone = |e: &Expr| dropped.iter().any(|c| uses_column(e, c));
        let in_row =
            |s: &Self, e: &Expr| s.part_in(|task| session.walk_row_expr(t, &mut e.clone(), task));
        for col in t.columns.iter().filter(|c| !dropped.contains(&&*c.name)) {
            if let Some(e) = &col.generated_expr {
                let part = in_row(self, e)?;
                self.add((true, t.id, 1), part, || {
                    Dependent::of_table(t, TablePart::Column(col.name.clone()))
                });
            } else if col.default_expr.is_some() {
                let part = self.part_in(|task| session.walk_values(&mut col.clone(), task))?;
                self.add((true, t.id, 1), part, || {
                    Dependent::of_table(t, TablePart::Default(col.name.clone()))
                });
            }
        }
        for (i, e) in t.check_constraints.iter().enumerate() {
            if !is_gone(e) {
                let part = in_row(self, e)?;
                self.add((true, t.id, 2), part, || {
                    Dependent::of_table(t, TablePart::Constraint(t.check_constraint_name(i)))
                });
            }
        }
        for index in &t.indexes {
            let is_on = |c: &&str| {
                index.includes(c) || (index.columns.iter()).any(|&i| t.columns[i].name == *c)
            };
            let mut exprs = index.expressions.iter().chain(&index.where_clause);
            if dropped.iter().any(is_on) || exprs.clone().any(is_gone) {
                continue;
            }
            let parts = exprs.try_fold(None, |known: Option<usize>, e| {
                let part = in_row(self, e)?;
                SqlResult::Ok(known.into_iter().chain(part).min())
            });
            self.add((true, index.id, 3), parts?, || {
                Dependent::of_table(t, TablePart::Index(index.name.clone()))
            });
        }
        for trigger in &t.triggers {
            let Some(e) = trigger.condition.as_ref().filter(|e| !is_gone(e)) else {
                continue;
            };
            let part = self.part_in(|task| session.walk_condition(t, &mut e.clone(), task))?;
            self.add((true, trigger.id, 4), part, || {
                Dependent::trigger(t, trigger)
            });
        }
        Ok(())
    }

    fn function(&mut self, f: FunctionSchema) -> SqlResult<()> {
        let session = self.session;
        let mut is_array = false;
        let mut part = None;
        for ty in f.types() {
            if let Some(ty) = session
                .type_of_argument(ty)?
                .filter(|ty| ty.is(&self.needed[0]))
            {
                is_array |= ty.is_array();
                part = Some(0);
            }
        }
        if part.is_none() {
            part = self.part_in(|task| session.walk_function(&mut f.clone(), task))?;
        }
        let order = (!is_array, f.id, 5);
        self.add(order, part, || Dependent::Function(Box::new(f)));
        Ok(())
    }
}

impl Session {
    /// The tables that may use a type, or call a function that does.
    pub(super) fn tables_with_type(&self, ty: &TypePart<'_>) -> SqlResult<Vec<TableSchema>> {
        let key = match ty {
            TypePart::Enum(ty) => enum_catalog_key_in_schema(&ty.schema, &ty.name),
            TypePart::Composite(ty) | TypePart::Field(ty, _) => {
                composite_catalog_key(&ty.schema, &ty.name)
            }
        };
        let mut types = vec![match ty {
            TypePart::Enum(ty) => ty.name.clone(),
            TypePart::Composite(ty) | TypePart::Field(ty, _) => ty.name.clone(),
        }];
        let has_it = |ty: Option<EnumType>| {
            let mut keys = Vec::new();
            ty.iter().for_each(|ty| ty.add_keys(&mut keys));
            keys.contains(&key)
        };
        let (composites, functions) =
            self.with_view(|v| Ok((list_composites(v)?, list_functions(v)?)))?;
        let mut ids = HashSet::new();
        for c in composites {
            let ty = DataType::Composite(RowType::named(c.clone()));
            if has_it(self.enum_type(None, &ty)?) {
                ids.insert(c.id);
                types.push(c.name);
            }
        }
        let (mut names, mut functions_ids) = (Vec::new(), HashSet::new());
        for f in functions {
            for ty in f.types() {
                if has_it(self.type_of_argument(ty)?) {
                    names.extend([f.name.clone(), format!("{}.{}", f.schema, f.name)]);
                    functions_ids.insert(f.id);
                    break;
                }
            }
        }
        let types: Vec<_> = (types.iter())
            .map(|name| may_use_type(name))
            .collect::<SqlResult<_>>()?;
        let ids = Ids {
            field: "\"id\":",
            ids: &ids,
        };
        let called = Names::new("\"name\":", names.iter().map(String::as_str))?;
        let called_ids = Ids {
            field: "\"function_id\":",
            ids: &functions_ids,
        };
        self.with_view(|v| {
            tables_where(v, |raw| {
                types.iter().any(|may_use| may_use(raw))
                    || ids.are_in(raw)
                    || called.are_in(raw)
                    || called_ids.are_in(raw)
            })
        })
    }

    /// What needs a type. That a table or function has a composite type with a field of this type
    /// is no reason: it only loses the field.
    pub(super) fn users_of_type(&self, ty: TypePart<'_>) -> SqlResult<Dependents> {
        let tables = self.tables_with_type(&ty)?;
        let (mut types, functions, views, domains) = self.with_view(|v| {
            Ok((
                list_composites(v)?,
                list_functions(v)?,
                list_views(v)?,
                list_domains(v)?,
            ))
        })?;
        types.sort_by_key(|t| t.id);
        let mut needed = vec![ty];
        let mut fields = Vec::new();
        for d in domains {
            let own = self.enum_type(d.base_type_name.as_ref(), &d.base_type)?;
            if let Some(own) = own.filter(|own| own.is(&ty)) {
                fields.push((
                    (!own.is_array(), d.id, 0),
                    0,
                    Dependent::Domain(Box::new(d)),
                ));
            }
        }
        for t in &types {
            for f in &t.fields {
                let own = self.enum_type(f.type_name.as_ref(), &f.data_type)?;
                if let Some(own) = own.filter(|own| own.is(&ty)) {
                    needed.push(TypePart::Field(t, &f.name));
                    let field = Dependent::Field(t.clone(), f.name.clone());
                    fields.push(((!own.is_array(), t.id, 0), 0, field));
                }
            }
        }
        let mut users = TypeUsers {
            session: self,
            needed: &needed,
            found: fields,
        };
        for t in &tables {
            users.table(t)?;
        }
        for f in functions {
            users.function(f)?;
        }
        for v in views {
            let part = users.part_in(|task| self.walk_query(&mut v.query.clone(), task))?;
            users.add((true, u32::MAX, 6), part, || Dependent::View(Box::new(v)));
        }
        let mut found = users.found;
        found.sort_by_key(|(order, ..)| *order);

        let whats: Vec<String> = needed.iter().map(|part| self.describe_part(part)).collect();
        let mut out = Vec::with_capacity(found.len());
        let (direct, mut on_fields): (Vec<_>, Vec<_>) =
            found.into_iter().partition(|(_, part, _)| *part == 0);
        for ((is_plain, ..), _, dependent) in direct {
            let field = match &dependent {
                Dependent::Field(t, name) => needed.iter().position(
                    |part| matches!(part, TypePart::Field(of, f) if of.id == t.id && f == name),
                ),
                _ => None,
            };
            let array = if is_plain { "" } else { "[]" };
            out.push((dependent, format!("{}{array}", whats[0])));
            // What needs a field comes right after it.
            for (_, part, dependent) in
                on_fields.extract_if(.., |(_, part, _)| Some(*part) == field)
            {
                out.push((dependent, whats[part].clone()));
            }
        }
        Ok(out)
    }

    pub(super) fn describe_part(&self, part: &TypePart<'_>) -> String {
        match part {
            TypePart::Enum(ty) => format!("type {}", self.shown_name(&ty.schema, &ty.name)),
            TypePart::Composite(ty) => format!("type {}", self.shown_name(&ty.schema, &ty.name)),
            TypePart::Field(ty, name) => format!(
                "column {name} of composite type {}",
                self.shown_name(&ty.schema, &ty.name)
            ),
        }
    }

    fn describe_dependent(&self, dependent: &Dependent) -> String {
        match dependent {
            Dependent::OfTable(schema, table, part) => {
                let table = self.shown_name(schema, table);
                match part {
                    TablePart::Column(c) => format!("column {c} of table {table}"),
                    TablePart::Default(c) => {
                        format!("default value for column {c} of table {table}")
                    }
                    TablePart::Constraint(c) => format!("constraint {c} on table {table}"),
                    TablePart::Index(i) => format!("index {}", self.shown_name(schema, i)),
                }
            }
            Dependent::Trigger {
                kind,
                schema,
                table,
                name,
            } => format!(
                "trigger {name} on {kind} {}",
                self.shown_name(schema, table)
            ),
            Dependent::Field(ty, name) => self.describe_part(&TypePart::Field(ty, name)),
            Dependent::Domain(d) => format!("type {}", self.shown_name(&d.schema, &d.name)),
            // PostgreSQL calls procedures that here, too.
            Dependent::Function(f) => {
                let is_in_path =
                    (self.search_path().iter()).any(|s| s.eq_ignore_ascii_case(&f.schema));
                match is_in_path {
                    true => format!("function {}", f.reference()),
                    false => format!("function {}.{}", pg_quote_ident(&f.schema), f.reference()),
                }
            }
            Dependent::View(v) => format!("view {}", self.shown_name(&v.schema, &v.name)),
            Dependent::MatView(t) => {
                format!("materialized view {}", self.shown_name(&t.schema, &t.name))
            }
        }
    }

    /// Functions that take or return rows of a table or view.
    fn functions_on_rows(&self, relations: &[Needed<'_>]) -> SqlResult<Dependents> {
        let is_on = |ty: &FunctionType| -> SqlResult<Option<String>> {
            let Some(found) = self.relation_of_type(ty)? else {
                return Ok(None);
            };
            let is_it = |n: &&Needed<'_>| n.column.is_none() && n.is(&found.0, &found.1);
            Ok(relations.iter().find(is_it).map(|_| {
                let array = match ty.data_type {
                    DataType::Array(_) => "[]",
                    _ => "",
                };
                format!("type {}{array}", self.shown_name(&found.0, &found.1))
            }))
        };
        let mut out = Vec::new();
        for f in self.with_view(|v| list_functions(v))? {
            let mut on = Vec::new();
            for ty in f.types() {
                on.extend(is_on(ty)?);
            }
            // First those of arrays, as in PostgreSQL.
            on.sort_by_key(|what| !what.ends_with("[]"));
            if let Some(what) = on.into_iter().next() {
                out.push(((!what.ends_with("[]"), f.id), f, what));
            }
        }
        out.sort_by_key(|(order, ..)| *order);
        let function = |(_, f, what)| (Dependent::Function(Box::new(f)), what);
        Ok(out.into_iter().map(function).collect())
    }

    /// What goes along with a dependent, unless its table does so without a word.
    fn users_of_dependent(&self, dependent: &Dependent) -> SqlResult<Dependents> {
        let views_on = |needed: &Needed<'_>| -> SqlResult<Dependents> {
            let views = self.readers_of(needed)?.into_iter();
            let on = |dv| match dv {
                DependentView::View(v) => (Dependent::View(Box::new(v)), needed.what.clone()),
                DependentView::MatView(t) => (Dependent::MatView(Box::new(t)), needed.what.clone()),
            };
            Ok(views.map(on).collect())
        };
        match dependent {
            Dependent::OfTable(schema, table, TablePart::Column(column)) => {
                let table = self.require_table(Some(schema), table)?;
                let needed = self.needed_column(&table, column);
                let uses = |e: &Option<Expr>| e.as_ref().is_some_and(|e| uses_column(e, column));
                let columns = (table.columns.iter())
                    .filter(|c| uses(&c.generated_expr))
                    .map(|c| Dependent::of_table(&table, TablePart::Column(c.name.clone())));
                let triggers = (table.triggers.iter())
                    .filter(|t| {
                        let events = &t.events.columns;
                        uses(&t.condition) || events.iter().any(|c| c.eq_ignore_ascii_case(column))
                    })
                    .map(|t| Dependent::trigger(&table, t));
                let mut out: Dependents = (columns.chain(triggers))
                    .map(|d| (d, needed.what.clone()))
                    .collect();
                out.extend(views_on(&needed)?);
                Ok(out)
            }
            Dependent::View(view) => {
                let needed = self.needed_relation("view", &view.schema, &view.name);
                let mut out = views_on(&needed)?;
                out.extend(self.functions_on_rows(std::slice::from_ref(&needed))?);
                Ok(out)
            }
            Dependent::MatView(mv) => {
                let needed = self.needed_relation("materialized view", &mv.schema, &mv.name);
                let mut out = views_on(&needed)?;
                out.extend(self.functions_on_rows(std::slice::from_ref(&needed))?);
                Ok(out)
            }
            Dependent::Function(f) => self.users_of_function(f),
            _ => Ok(Vec::new()),
        }
    }

    /// For the `DETAIL` of the error: a line for each, followed by those of what needs it in turn.
    /// `known` has those that have one already.
    pub(super) fn explain_dependents(
        &self,
        dependents: Dependents,
        known: &mut HashSet<String>,
    ) -> SqlResult<Vec<String>> {
        self.check_stack()?;
        let what: Vec<String> = (dependents.iter())
            .map(|(d, _)| self.describe_dependent(d))
            .collect();
        let is_new: Vec<bool> = what.iter().map(|w| known.insert(w.clone())).collect();
        let mut lines = Vec::new();
        for (((dependent, on), what), is_new) in dependents.into_iter().zip(what).zip(is_new) {
            self.interrupt.check()?;
            if is_new {
                lines.push(format!("{what} depends on {on}"));
                let users = self.users_of_dependent(&dependent)?;
                lines.extend(self.explain_dependents(users, known)?);
            }
        }
        Ok(lines)
    }

    /// The parts of a table that goes as a whole, as `explain_dependents` calls them.
    pub(super) fn describe_parts_of(&self, t: &TableSchema) -> HashSet<String> {
        let columns = t.columns.iter().flat_map(|c| {
            [
                TablePart::Column(c.name.clone()),
                TablePart::Default(c.name.clone()),
            ]
        });
        let checks = (0..t.check_constraints.len())
            .map(|i| TablePart::Constraint(t.check_constraint_name(i)));
        let indexes = t.indexes.iter().map(|i| TablePart::Index(i.name.clone()));
        let parts = columns.chain(checks).chain(indexes);
        (parts.map(|part| Dependent::of_table(t, part)))
            .chain(
                t.triggers
                    .iter()
                    .map(|trigger| Dependent::trigger(t, trigger)),
            )
            .map(|d| self.describe_dependent(&d))
            .collect()
    }

    /// Fails if there are any.
    pub(super) fn reject_dependents(&self, what: &str, dependents: Dependents) -> SqlResult<()> {
        if dependents.is_empty() {
            return Ok(());
        }
        let detail = self.explain_dependents(dependents, &mut HashSet::new())?;
        Err(SqlError::still_needed(what, detail.join("\n")))
    }

    /// `functions_on_rows` for `needed` and for the views that go along with it.
    pub(super) fn functions_on(&self, needed: &[Needed<'_>]) -> SqlResult<Dependents> {
        let has_rows = |f: &FunctionSchema| -> SqlResult<bool> {
            for ty in f.types() {
                if self.relation_of_type(ty)?.is_some() {
                    return Ok(true);
                }
            }
            Ok(false)
        };
        let mut is_any = false;
        for f in self.with_view(|v| list_functions(v))? {
            is_any = is_any || has_rows(&f)?;
        }
        if !is_any {
            return Ok(Vec::new());
        }
        let views = self.views_on(needed.to_vec())?;
        let mut relations = needed.to_vec();
        relations.extend(
            (views.iter()).map(|(v, _)| self.needed_relation(v.kind(), v.schema(), v.name())),
        );
        self.functions_on_rows(&relations)
    }

    /// Drop them, and what needs them in turn.
    pub(super) fn drop_dependents(&mut self, mut dependents: Dependents) -> SqlResult<()> {
        self.check_stack()?;
        dependents.sort_by_key(|(d, _)| d.drop_order());
        for (dependent, _) in &dependents {
            // It may be gone already, along with another one.
            match dependent {
                Dependent::OfTable(schema, table, part) => {
                    self.drop_table_part(schema, table, part)?;
                }
                Dependent::Trigger {
                    schema,
                    table,
                    name,
                    ..
                } => {
                    self.exec_drop_trigger(name, (Some(schema), table), true)?;
                }
                Dependent::Field(ty, name) => self.drop_field(ty.id, name)?,
                Dependent::Domain(d) => {
                    if self.lookup_domain(Some(&d.schema), &d.name)?.is_some() {
                        self.drop_domain(d, true)?;
                    }
                }
                Dependent::Function(f) => {
                    let id = f.id;
                    let functions = self.with_view(|v| list_functions(v))?;
                    if let Some(f) = functions.iter().find(|f| f.id == id) {
                        self.drop_function(f, true)?;
                    }
                }
                Dependent::View(v) => {
                    let name = (Some(v.schema.clone()), v.name.clone());
                    self.exec_drop_views(&[name], true, true)?;
                }
                Dependent::MatView(t) => {
                    let name = (Some(t.schema.clone()), t.name.clone());
                    self.exec_drop_materialized_views(&[name], true, true)?;
                }
            }
        }
        Ok(())
    }

    fn drop_table_part(&mut self, schema: &str, table: &str, part: &TablePart) -> SqlResult<()> {
        let (if_exists, cascade) = (true, true);
        let action = match part {
            TablePart::Index(name) => {
                self.exec_drop_index(Some(schema), name, if_exists, false)?;
                return Ok(());
            }
            TablePart::Default(name) => AlterTableAction::AlterColumnDropDefault(name.clone()),
            TablePart::Constraint(name) => AlterTableAction::DropConstraint {
                name: name.clone(),
                if_exists,
                cascade,
            },
            TablePart::Column(name) => AlterTableAction::DropColumn {
                name: name.clone(),
                if_exists,
                cascade,
            },
        };
        let Some(found) = self.with_view(|v| load_table_in_schema(v, schema, table))? else {
            return Ok(());
        };
        if let TablePart::Default(name) = part
            && found.col_index(name).is_none()
        {
            return Ok(());
        }
        self.exec_alter_table(Some(schema), table, false, &[action], &[])?;
        Ok(())
    }
}
