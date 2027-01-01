//! COMMENT updates the object itself so renames, drops and branches carry its metadata.
use super::*;
use crate::entry_search::table_with_id;

impl Session {
    pub(super) fn exec_comment(
        &mut self,
        target: &CommentTarget,
        comment: Option<String>,
    ) -> SqlResult<QueryResult> {
        let mut wb = WriteBatch::new(&self.branch).with_message("COMMENT");
        let mut effects = Effects::default();
        match target {
            CommentTarget::Schema(name) => {
                let mut schema =
                    self.with_view(|v| load_schema(v, name))?
                        .ok_or_else(|| SqlError::Pg {
                            code: "3F000",
                            message: format!("schema \"{name}\" does not exist"),
                        })?;
                schema.comment = comment;
                wb.put(schema_catalog_key(name), to_json(&schema)?);
            }
            CommentTarget::Function(kind, reference) => {
                let mut f = self
                    .named_routine(*kind, reference, false)?
                    .ok_or_else(|| SqlError::internal("missing routine for COMMENT"))?;
                f.comment = comment;
                wb.put(f.key(), to_json(&f)?);
            }
            CommentTarget::Type {
                schema,
                name,
                domain,
            } => {
                self.with_view(|v| {
                    for s in self.schemas_of(schema.as_deref()) {
                        if let Some(mut ty) = load_domain(v, &s, name)? {
                            ty.comment = comment;
                            wb.put(domain_catalog_key(&s, name), to_json(&ty)?);
                            return Ok(());
                        }
                        if !domain {
                            if let Some(mut ty) = load_enum_in_schema(v, &s, name)? {
                                ty.comment = comment;
                                wb.put(enum_catalog_key_in_schema(&s, name), to_json(&ty)?);
                                return Ok(());
                            }
                            if let Some(mut ty) = load_composite(v, &s, name)? {
                                ty.comment = comment;
                                wb.put(composite_catalog_key(&s, name), to_json(&ty)?);
                                return Ok(());
                            }
                        }
                    }
                    Err(SqlError::Pg {
                        code: "42704",
                        message: format!("type \"{name}\" does not exist"),
                    })
                })?;
            }
            CommentTarget::Relation {
                kind,
                schema,
                name,
                column,
            } => {
                let missing = || SqlError::undefined_table(name);
                let schemas = self.schemas_of(schema.as_deref());
                let s = self.with_catalog(|c, v| {
                    let oid = c.relation_oid(v, &schemas, name)?.ok_or_else(missing)?;
                    let (schema, _) = c.relation(v, oid)?.ok_or_else(missing)?;
                    Ok(schema.to_owned())
                })?;
                let wrong = || SqlError::Pg {
                    code: "42809",
                    message: format!("\"{name}\" is not a {kind}"),
                };
                match kind.as_str() {
                    "index" => {
                        let tables = self.with_view(|v| tables_with_index_or_key(v, name))?;
                        let mut t = tables
                            .into_iter()
                            .find(|t| t.schema.eq_ignore_ascii_case(&s))
                            .ok_or_else(wrong)?;
                        if t.is_primary_key_named(name) {
                            t.pk_comment = comment;
                        } else {
                            let idx = t
                                .indexes
                                .iter_mut()
                                .find(|i| i.name.eq_ignore_ascii_case(name))
                                .ok_or_else(wrong)?;
                            idx.comment = comment;
                        }
                        save_table_to_batch(&mut wb, &t)?;
                    }
                    "sequence" => {
                        let mut seq = self.lookup_sequence(Some(&s), name)?.ok_or_else(wrong)?;
                        if seq.implicit.is_some() {
                            let owner = seq.owner.as_ref().map(|o| o.0);
                            if let Some(mut t) = owner
                                .map(|id| self.with_view(|v| table_with_id(v, id)))
                                .transpose()?
                                .flatten()
                            {
                                self.adopt_implicit_sequences(&mut wb, &mut t)?;
                                save_table_to_batch(&mut wb, &t)?;
                                effects = Effects::redefining(&t);
                            }
                            seq.implicit = None;
                        }
                        seq.comment = comment;
                        save_sequence(&mut wb, &seq)?;
                    }
                    _ => {
                        let bad_column = |col: &str| SqlError::undefined_column_of(name, col);
                        if let Some(mut t) =
                            self.with_view(|v| load_table_in_schema(v, &s, name))?
                        {
                            if let Some(col) = column {
                                let i = t.col_index(col).ok_or_else(|| bad_column(col))?;
                                t.columns[i].comment = comment;
                            } else {
                                let actual = if t.is_matview() {
                                    "materialized view"
                                } else {
                                    "table"
                                };
                                if kind != actual {
                                    return Err(wrong());
                                }
                                t.comment = comment;
                            }
                            save_table_to_batch(&mut wb, &t)?;
                        } else {
                            let mut view = self
                                .with_view(|v| load_view_in_schema(v, &s, name))?
                                .ok_or_else(wrong)?;
                            if let Some(col) = column {
                                let i = self
                                    .view_columns(&view.query)
                                    .iter()
                                    .position(|c| c.name.eq_ignore_ascii_case(col))
                                    .ok_or_else(|| bad_column(col))?;
                                if let Some(text) = comment {
                                    view.column_comments.insert(i, text);
                                } else {
                                    view.column_comments.remove(&i);
                                }
                            } else if kind == "view" {
                                view.comment = comment;
                            } else {
                                return Err(wrong());
                            }
                            wb.put(view_catalog_key_in_schema(&s, name), to_json(&view)?);
                        }
                    }
                }
            }
        }
        self.commit_or_stage(wb, effects)?;
        Ok(QueryResult::empty("COMMENT"))
    }

    pub(super) fn description(&self, name: &str, vals: &[Value]) -> SqlResult<Value> {
        if vals.iter().any(Value::is_null) {
            return Ok(Value::Null);
        }
        let (oid, class, sub) = match (name, vals) {
            ("col_description", [oid, n]) => {
                let Some(n @ 1..) = n.as_i64()? else {
                    return Ok(Value::Null);
                };
                (oid, Some(1259), n)
            }
            ("obj_description", [oid]) => (oid, None, 0),
            ("obj_description", [oid, Value::Text(class)]) => {
                let class = match class.as_str() {
                    "pg_class" => 1259,
                    "pg_type" => 1247,
                    "pg_proc" => 1255,
                    "pg_namespace" => 2615,
                    "pg_extension" => 3079,
                    _ => return Ok(Value::Null),
                };
                (oid, Some(class), 0)
            }
            _ => return Err(crate::extensions::undefined_function(name, vals)),
        };
        let Some(oid) = oid.as_i64()? else {
            return Ok(Value::Null);
        };
        self.with_catalog(|c, v| {
            let all = c.descriptions(v)?;
            let found = match class {
                Some(class) => all.get(&(oid, sub, class)),
                None => all
                    .range((oid, sub, 0)..=(oid, sub, i64::MAX))
                    .next()
                    .map(|(_, text)| text),
            };
            Ok(found.cloned().map_or(Value::Null, Value::Text))
        })
    }
}
