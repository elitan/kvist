//! Settles what `schema.table.column` refers to with the tables of the session.

use std::borrow::Cow;

use super::describe::Describer;
use super::*;
use crate::same_names::{Tables, own_exprs, settle, settle_expr, settle_own, without_marks};

/// Are the names in the expressions of `stmt` those of the table that it makes or changes?
pub(super) fn is_about_own(stmt: &Statement) -> bool {
    matches!(
        stmt,
        Statement::CreateTable(_) | Statement::CreateIndex(_) | Statement::AlterTable { .. }
    )
}

impl Tables for Session {
    fn database(&self) -> SqlResult<&str> {
        Ok(self.database())
    }

    fn schema_of(&self, table: &str) -> SqlResult<Option<String>> {
        let transitions = self.transitions.borrow();
        if transitions.keys().any(|t| t.eq_ignore_ascii_case(table)) {
            return Ok(None);
        }
        if self.catalog_columns(None, table)?.is_some() {
            return Ok(Some("pg_catalog".into()));
        }
        let path = self.search_path();
        let found = self.with_view(|v| find_relation_in(v, None, table, &path))?;
        Ok(found.map(|found| match found {
            Named::Table(table) => table.schema.clone(),
            Named::View(view) => view.schema,
        }))
    }

    fn columns(&self, of: &TableFactor, ctes: &[(Cte, bool)]) -> SqlResult<Option<Vec<String>>> {
        let mut describer = Describer::new(self, None);
        describer.check_catalog = true;
        describer.add_transitions();
        for (cte, recursive) in ctes {
            describer.add_cte(cte, *recursive, None);
        }
        let (names, _) = describer.factor(of, &Default::default(), None);
        if kvist_store::offload_triggered() {
            return Err(SqlError::needs_offload());
        }
        let names = names.into_iter().map(|(_, name)| name).collect();
        Ok((!describer.is_unsure()).then_some(names))
    }
}

impl Session {
    /// `stmt` with names that say which table they mean. See [`crate::same_names`].
    pub(super) fn settled<'s>(&self, stmt: &'s Statement) -> SqlResult<Cow<'s, Statement>> {
        let is_about_own = is_about_own(stmt);
        let use_info = statement_uses_ctid(stmt);
        let need_srf = use_info.has_from_func && self.stmt_may_need_scalar_srf_rewrite(stmt);
        if !is_about_own && !use_info.has_open_names && !need_srf {
            return Ok(Cow::Borrowed(stmt));
        }
        let mut settled = stmt.clone();
        let mut modified = false;
        if use_info.has_open_names || is_about_own {
            modified = true;
            if !is_about_own {
                settle(&mut settled, self)?;
            } else if let Some((schema, table, exprs)) = own_exprs(&mut settled) {
                let schema = match (schema, stmt) {
                    (Some(schema), _) => Some(schema),
                    (None, Statement::CreateTable(_)) => Some(self.default_create_schema()),
                    (None, _) => self.schema_of(&table)?,
                };
                // If there is no such table, the statement fails for that.
                if let Some(schema) = schema {
                    let db = self.database();
                    for e in exprs {
                        settle_own(e, Some(db), Some(&schema), &table)?;
                    }
                }
            }
        }
        if need_srf && self.resolve_scalar_srf_aliases(&mut settled) {
            modified = true;
        }
        match modified {
            true => Ok(Cow::Owned(settled)),
            false => Ok(Cow::Borrowed(stmt)),
        }
    }

    /// The same for an expression outside of a statement.
    pub(super) fn settled_expr<'e>(&self, expr: &'e Expr) -> SqlResult<Cow<'e, Expr>> {
        let use_info = expr_uses_ctid(expr);
        let need_srf = use_info.has_from_func && self.expr_may_need_scalar_srf_rewrite(expr);
        if !use_info.has_open_names && !need_srf {
            return Ok(Cow::Borrowed(expr));
        }
        let mut expr_copy = expr.clone();
        let mut modified = false;
        if use_info.has_open_names {
            settle_expr(&mut expr_copy, self)?;
            modified = true;
        }
        if need_srf && self.resolve_scalar_srf_aliases_in_expr(&mut expr_copy) {
            modified = true;
        }
        match modified {
            true => Ok(Cow::Owned(expr_copy)),
            false => Ok(Cow::Borrowed(expr)),
        }
    }
}

/// An error that names a table as it was written, not by the alias that it got.
pub(super) fn as_written<T>(result: SqlResult<T>) -> SqlResult<T> {
    result.map_err(|e| e.map_text(&without_marks))
}
