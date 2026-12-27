//! Views depend on what they read: it can't go or change its type without them, and they follow its
//! new names.

use super::ddl::ObjectName;
use super::view_binding::Rename;
use super::*;
use crate::eval::pg_quote_ident;

/// Something that views may need.
#[derive(Clone)]
pub(super) struct Needed<'a> {
    /// The schema and name of a table, view or sequence.
    pub(super) relation: (Cow<'a, str>, Cow<'a, str>),
    /// Only those views that use this column.
    pub(super) column: Option<&'a str>,
    /// As in error messages.
    pub(super) what: String,
}

impl Needed<'_> {
    pub(super) fn is(&self, schema: &str, name: &str) -> bool {
        self.relation.0.eq_ignore_ascii_case(schema) && self.relation.1.eq_ignore_ascii_case(name)
    }

    fn is_read_by(&self, sources: &[ViewSource]) -> bool {
        sources.iter().any(|s| {
            s.is(&self.relation.0, &self.relation.1) && self.column.is_none_or(|c| s.has_column(c))
        })
    }
}

impl Effects {
    /// Nobody else may have made a view that reads one of `needed`.
    pub(super) fn leave_unread(&mut self, needed: &[Needed<'_>]) {
        let names = |n: &Needed<'_>| (n.relation.0.to_string(), n.relation.1.to_string());
        self.unread.extend(needed.iter().map(names));
    }
}

fn save_view(wb: &mut WriteBatch, view: &ViewSchema) -> SqlResult<()> {
    let key = view_catalog_key_in_schema(&view.schema, &view.name);
    wb.put(key, to_json(view)?);
    Ok(())
}

impl Session {
    /// The name of a table or view as in error messages, with a schema only if it takes one.
    pub(super) fn shown_name(&self, schema: &str, name: &str) -> String {
        let is_in_path = (self.search_path().iter()).any(|s| s.eq_ignore_ascii_case(schema));
        match is_in_path {
            true => pg_quote_ident(name),
            false => format!("{}.{}", pg_quote_ident(schema), pg_quote_ident(name)),
        }
    }

    pub(super) fn needed_relation<'a>(
        &self,
        kind: &str,
        schema: &'a str,
        name: &'a str,
    ) -> Needed<'a> {
        Needed {
            relation: (schema.into(), name.into()),
            column: None,
            what: format!("{kind} {}", self.shown_name(schema, name)),
        }
    }

    pub(super) fn needed_column<'a>(&self, table: &'a TableSchema, column: &'a str) -> Needed<'a> {
        Needed {
            relation: (table.schema.as_str().into(), table.name.as_str().into()),
            column: Some(column),
            what: format!(
                "column {column} of table {}",
                self.shown_name(&table.schema, &table.name)
            ),
        }
    }

    /// All views with what they read.
    fn views_with_sources(&self) -> SqlResult<Vec<(ViewSchema, Vec<ViewSource>)>> {
        (self.with_view(|v| list_views(v))?.into_iter())
            .map(|mut view| {
                let sources = match view.reads.take() {
                    Some(sources) => {
                        view.reads = Some(sources.clone());
                        sources
                    }
                    None => self.bind_view(&view.query, None)?.reads,
                };
                Ok((view, sources))
            })
            .collect()
    }

    /// The views that use `needed` themselves.
    pub(super) fn readers_of(&self, needed: &Needed<'_>) -> SqlResult<Vec<ViewSchema>> {
        let views = self.views_with_sources()?.into_iter();
        let readers = views.filter(|(_, sources)| needed.is_read_by(sources));
        Ok(readers.map(|(view, _)| view).collect())
    }

    /// The views that need one of `needed`, and those that need them in turn. Each comes with what
    /// it depends on, and before those that need it.
    pub(super) fn views_on(&self, needed: Vec<Needed<'_>>) -> SqlResult<Vec<(ViewSchema, String)>> {
        let mut views: Vec<Option<_>> = self.views_with_sources()?.into_iter().map(Some).collect();
        // One that reads itself is no reason to keep it.
        for view in &mut views {
            let is_dropped = |(v, _): &(ViewSchema, _)| {
                (needed.iter()).any(|n| n.column.is_none() && n.is(&v.schema, &v.name))
            };
            view.take_if(|v| is_dropped(v));
        }
        let mut found: Vec<(ViewSchema, String)> = Vec::new();
        let mut open: Vec<(Needed<'_>, usize)> = needed.into_iter().rev().map(|n| (n, 0)).collect();
        while let Some((needed, from)) = open.pop() {
            let next = (from..views.len()).find(|&i| {
                (views[i].as_ref()).is_some_and(|(_, sources)| needed.is_read_by(sources))
            });
            let Some(i) = next else { continue };
            if let Some((view, _)) = views[i].take() {
                let what = format!("view {}", self.shown_name(&view.schema, &view.name));
                let on = Needed {
                    relation: (view.schema.clone().into(), view.name.clone().into()),
                    column: None,
                    what: what.clone(),
                };
                found.push((view, format!("{what} depends on {}", needed.what)));
                open.push((needed, i + 1));
                open.push((on, 0));
            }
        }
        Ok(found)
    }

    /// Drop the views that depend on `needed`. Without `cascade`, those make the `DROP` of `objects`
    /// fail, and so do the other reasons in `detail`, and functions on the rows of what goes. With
    /// it, the caller has to drop [`Self::functions_on`] `needed` after that.
    pub(super) fn drop_views_on(
        &self,
        wb: &mut WriteBatch,
        effects: &mut Effects,
        needed: Vec<Needed<'_>>,
        objects: &[String],
        mut detail: Vec<String>,
        cascade: bool,
    ) -> SqlResult<()> {
        effects.leave_unread(&needed);
        if !cascade {
            let mut known = HashSet::new();
            for n in needed.iter().filter(|n| n.column.is_none()) {
                let (schema, name) = &n.relation;
                if let Some(t) = self.with_view(|v| load_table_in_schema(v, schema, name))? {
                    known.extend(self.describe_parts_of(&t));
                }
            }
            let functions = self.functions_on(&needed)?;
            let functions = self.explain_dependents(functions, &mut known)?;
            detail.extend(functions);
            for (view, on) in self.views_on(needed)? {
                if known.insert(format!(
                    "view {}",
                    self.shown_name(&view.schema, &view.name)
                )) {
                    detail.push(on);
                }
            }
            return match detail.is_empty() {
                true => Ok(()),
                false => Err(SqlError::all_still_needed(objects, detail.join("\n"))),
            };
        }
        for (view, _) in self.views_on(needed)? {
            wb.delete(view_catalog_key_in_schema(&view.schema, &view.name));
            effects.unread.push((view.schema, view.name));
        }
        Ok(())
    }

    /// Fails if a view shows or uses a column whose type is going to change. One of an older version
    /// gets along with it: those columns may need another type to be stored like new ones.
    pub(super) fn check_no_view_uses(
        &self,
        effects: &mut Effects,
        table: &TableSchema,
        column: &str,
    ) -> SqlResult<()> {
        effects
            .unread
            .push((table.schema.clone(), table.name.clone()));
        let needed = self.needed_column(table, column);
        let views = self.with_view(|v| list_views(v))?;
        let is_reader = |v: &&ViewSchema| v.reads.as_ref().is_some_and(|r| needed.is_read_by(r));
        let Some(view) = views.iter().find(is_reader) else {
            return Ok(());
        };
        Err(
            SqlError::feature_not_supported("cannot alter type of a column used by a view or rule")
                .with_detail(format!(
                    "rule _RETURN on view {} depends on column \"{column}\"",
                    self.shown_name(&view.schema, &view.name)
                )),
        )
    }

    /// Give a table, a sequence or a column its new name in all views. The change itself must not
    /// have happened yet.
    pub(super) fn rename_in_views(
        &self,
        wb: &mut WriteBatch,
        effects: &mut Effects,
        rename: Rename<'_>,
    ) -> SqlResult<()> {
        let (relation, column) = match rename {
            Rename::Column { of, old, .. } => (of, Some(old)),
            Rename::Relation { old, .. } => (old, None),
        };
        effects.unread.push((relation.0.into(), relation.1.into()));
        let needed = Needed {
            relation: (relation.0.into(), relation.1.into()),
            column,
            what: String::new(),
        };
        for (mut view, sources) in self.views_with_sources()? {
            if needed.is_read_by(&sources) {
                let bound = self.bind_view(&view.query, Some(rename))?;
                view.query = bound.query;
                // Some name in a view of an older version may be gone already.
                view.reads = bound.problem.is_none().then_some(bound.reads);
                save_view(wb, &view)?;
            }
        }
        Ok(())
    }

    pub(super) fn exec_create_view(
        &mut self,
        schema: Option<&str>,
        name: &str,
        or_replace: bool,
        query: &Query,
    ) -> SqlResult<QueryResult> {
        let mut effects = Effects::default();
        let schema = self.schema_for_new(schema, &mut effects)?;
        let old = self.with_view(|v| load_view_in_schema(v, &schema, name))?;
        if !(old.is_some() && or_replace) && self.relation_exists(&schema, name)? {
            return Err(SqlError::duplicate_table(name));
        }
        self.check_query(query)?;
        self.check_view_cycle(&schema, name, query)?;
        let mut bound = self.bind_view(query, None)?;
        if let Some(problem) = bound.problem {
            return Err(problem);
        }
        if let Some(old) = &old {
            self.check_replacement(old, &bound.query)?;
        }
        self.pin_times_in_query(&mut bound.query)?;
        // They must not change in the meantime.
        effects.catalog.extend(bound.types);
        for source in &bound.reads {
            let (schema, name) = (&source.schema, &source.name);
            effects.catalog.extend([
                table_catalog_key_in_schema(schema, name),
                view_catalog_key_in_schema(schema, name),
                sequence_catalog_key(schema, name),
            ]);
        }
        let mut wb = WriteBatch::new(&self.branch).with_message(format!("CREATE VIEW {name}"));
        let view = ViewSchema {
            schema,
            name: name.to_string(),
            query: bound.query,
            triggers: old.map(|v| v.triggers).unwrap_or_default(),
            reads: Some(bound.reads),
            has_offsets: true,
        };
        save_view(&mut wb, &view)?;
        self.commit_or_stage(wb, effects)?;
        Ok(QueryResult::empty("CREATE VIEW"))
    }

    /// `CREATE OR REPLACE VIEW` can only add columns, as others may use those that are there.
    fn check_replacement(&self, old: &ViewSchema, new: &Query) -> SqlResult<()> {
        if self.check_query(&old.query).is_err() {
            // It is of an older version, and does not work any more.
            return Ok(());
        }
        let invalid = |message: String| SqlError::Pg {
            code: "42P16",
            message,
        };
        let (old, new) = (self.output_of_view(&old.query), self.output_of_view(new));
        if new.len() < old.len() {
            return Err(invalid("cannot drop columns from view".into()));
        }
        for ((name, old_type), (new_name, new_type)) in old.iter().zip(&new) {
            if name != new_name {
                let message =
                    format!("cannot change name of view column \"{name}\" to \"{new_name}\"");
                return Err(invalid(message).with_hint(
                    "Use ALTER VIEW ... RENAME COLUMN ... to change name of view column instead.",
                ));
            }
            if let (Some(old), Some(new)) = (old_type, new_type)
                && old != new
            {
                return Err(invalid(format!(
                    "cannot change data type of view column \"{name}\" from {} to {}",
                    old.pg_display_name(),
                    new.pg_display_name()
                )));
            }
        }
        Ok(())
    }

    pub(super) fn exec_drop_views(
        &mut self,
        names: &[ObjectName],
        if_exists: bool,
        cascade: bool,
    ) -> SqlResult<QueryResult> {
        let mut dropped: Vec<ViewSchema> = Vec::new();
        for (schema, name) in names {
            match self.find_view(schema.as_deref(), name)? {
                Some(v)
                    if dropped
                        .iter()
                        .any(|d| (&d.schema, &d.name) == (&v.schema, &v.name)) => {}
                Some(v) => dropped.push(v),
                None => self.missing_relation("view", schema.as_deref(), name, if_exists)?,
            }
        }
        let list: Vec<&str> = dropped.iter().map(|v| v.name.as_str()).collect();
        let mut wb =
            WriteBatch::new(&self.branch).with_message(format!("DROP VIEW {}", list.join(", ")));
        let mut effects = Effects::default();
        let needed: Vec<Needed<'_>> = (dropped.iter())
            .map(|v| self.needed_relation("view", &v.schema, &v.name))
            .collect();
        let objects: Vec<String> = needed.iter().map(|n| n.what.clone()).collect();
        let functions = match cascade {
            true => self.functions_on(&needed)?,
            false => Vec::new(),
        };
        self.drop_views_on(&mut wb, &mut effects, needed, &objects, Vec::new(), cascade)?;
        for v in &dropped {
            wb.delete(view_catalog_key_in_schema(&v.schema, &v.name));
        }
        self.commit_and_drop(wb, effects, functions)?;
        Ok(QueryResult::empty("DROP VIEW"))
    }
}
