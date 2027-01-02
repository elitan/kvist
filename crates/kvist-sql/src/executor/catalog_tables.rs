//! Reading the tables of `pg_catalog` and `information_schema` with the conditions of the query.

use std::cell::OnceCell;

use super::joins::names_later_table;
use super::levels::for_each_column;
use super::select::{Bindings, column_of, for_each_child_mut};
use super::*;
use crate::catalog::{PREFIX_CAT_TABLE, list_tables, read_table};
use crate::catalog_lookup::Directory;
use crate::catalog_reader::{CatalogReader, Condition, Keys, Wanted};
use crate::parser::may_be_named;
use crate::pg_catalog::resolve_virtual_table;

/// Evaluates `pg_stats` table visibility for the current session, lazily consulting current
/// branch HEAD during time-travel (`AS OF` or `kvist.as_of_commit`) so historical snapshots cannot
/// leak statistics for tables whose RLS was enabled or tightened after the snapshot commit.
struct StatsVisibility<'a> {
    session: &'a Session,
    check_head: bool,
    head_tables: OnceCell<Vec<TableSchema>>,
}

impl<'a> StatsVisibility<'a> {
    fn new(session: &'a Session, is_old: bool) -> Self {
        Self {
            session,
            check_head: is_old || session.is_historical_read(),
            head_tables: OnceCell::new(),
        }
    }

    fn is_visible(&self, table: &TableSchema) -> SqlResult<bool> {
        if !self.session.table_stats_visible(table) {
            return Ok(false);
        }
        if self.check_head {
            let head_tables = match self.head_tables.get() {
                Some(tables) => tables,
                None => {
                    let snap = self.session.store.read_branch(&self.session.branch)?;
                    let view = DbScopedView {
                        inner: &snap,
                        prefix: &self.session.db_prefix,
                    };
                    let mut tables = list_tables(&view)?;
                    // Also inspect uncommitted table DDL staged in the current transaction's
                    // overlay without recording a ReadSet scan.
                    if let Some(tx) = &self.session.tx {
                        let start = [self.session.db_prefix.as_slice(), PREFIX_CAT_TABLE].concat();
                        let end = next_prefix(&start);
                        for (_, raw) in tx.overlay.pending_puts_in(&start, end.as_deref()) {
                            tables.push(read_table(raw)?);
                        }
                    }
                    let _ = self.head_tables.set(tables);
                    self.head_tables.get().expect("just initialized")
                }
            };
            for head in head_tables {
                if (head.id == table.id
                    || (head.schema.eq_ignore_ascii_case(&table.schema)
                        && head.name.eq_ignore_ascii_case(&table.name)))
                    && !self.session.table_stats_visible(head)
                {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }
}

/// Look for at most this many values in another table. More are found faster by the join.
const MOST_KEYS: usize = 1000;

/// Whether a table in `FROM` can only be one of the system, unless a user table has the name.
pub(super) fn is_system_name(schema: Option<&str>, name: &str) -> bool {
    match schema {
        Some(s) => {
            s.eq_ignore_ascii_case("pg_catalog") || s.eq_ignore_ascii_case("information_schema")
        }
        None => (name.get(..3)).is_some_and(|p| p.eq_ignore_ascii_case("pg_")),
    }
}

/// Tables of a query that are read before the others, by their place in `FROM`.
#[derive(Default)]
pub(super) struct ReadBefore(HashMap<usize, Relation>);

impl ReadBefore {
    pub fn take(&mut self, place: usize) -> Option<Relation> {
        self.0.remove(&place)
    }

    pub fn insert(&mut self, place: usize, table: Relation) {
        self.0.insert(place, table);
    }

    pub fn extend(&mut self, other: ReadBefore) {
        self.0.extend(other.0);
    }
}

/// A catalog table in `FROM`.
struct Source<'a> {
    /// 0 for the first table, 1 for that of the first join
    place: usize,
    schema: Option<&'a str>,
    name: &'a str,
    qual: &'a str,
    names: Vec<(Option<String>, String)>,
    types: Vec<DataType>,
    /// The right side of a left join, which cannot leave out rows of the result.
    is_optional: bool,
}

/// How much a condition is likely to leave out.
#[derive(Clone, Copy, PartialEq, PartialOrd)]
enum Gain {
    Some,
    /// `contype = 'f'`
    Much,
    /// `relname = 't'` or `attrelid = 1`: about one object or its parts
    More,
    /// The column equals one of the values found in another table.
    Most,
}

impl Session {
    /// The decoded catalog for one statement.
    ///
    /// What is small stays for the next one and for other sessions, unless reads are tracked: that
    /// has to see each of them.
    pub(super) fn new_catalog(&self, version: Option<u64>) -> Arc<CatalogLookup> {
        let is_tracked = self.is_tracking_reads()
            || (self.tx.as_ref()).is_some_and(|tx| tx.isolation == IsolationLevel::Serializable);
        #[cfg(test)]
        let is_tracked = is_tracked || crate::catalog_reader::READ_EVERYTHING.get();
        let Some(version) = version.filter(|v| *v != NO_CATALOG_VERSION && !is_tracked) else {
            return Arc::default();
        };
        let mut kept = self.directory.borrow_mut();
        let directory = match &*kept {
            Some((v, directory)) if *v == version => Arc::clone(directory),
            _ => {
                let directory = Directory::shared(version, &self.db_prefix);
                if !kvist_store::offload_triggered() {
                    *kept = Some((version, Arc::clone(&directory)));
                }
                directory
            }
        };
        Arc::new(CatalogLookup::with_directory(directory))
    }

    /// The rows of a catalog table, if there is one with this name.
    pub(super) fn read_catalog_table(
        &self,
        reader: &CatalogReader<'_>,
        schema: Option<&str>,
        name: &str,
        qual: &str,
    ) -> SqlResult<Option<Relation>> {
        let Some(table) = resolve_virtual_table(reader, schema, name, &self.database)? else {
            return Ok(None);
        };
        let mut rows = table.rows;
        if name.eq_ignore_ascii_case("pg_sequences") {
            self.show_last_values(&mut rows)?;
        } else if name.eq_ignore_ascii_case("pg_prepared_statements") {
            self.fill_prepared_statements(&mut rows);
        }
        let (names, types) = bindings(&table.columns, qual);
        Ok(Some((names, types, rows)))
    }

    /// The rows of a catalog table outside a join, as seen by the views of its database and of all.
    ///
    /// Not a part of `scan_table_factor`, which needs a small stack frame for nested views.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn scan_one_catalog_table(
        &self,
        (view, root): (&dyn KvView, &dyn KvView),
        (schema, name, qual): (Option<&str>, &str, &str),
        is_old: bool,
        used: Option<&UsedNames<'_>>,
        where_clause: Option<&Expr>,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Option<Relation>> {
        let catalog = match is_old {
            false => self.catalog()?,
            true => Arc::default(),
        };
        let stats_vis = StatsVisibility::new(self, is_old);
        let reader = CatalogReader {
            view,
            root,
            branch_id: self
                .branch_id
                .or_else(|| self.store.branch_id(&self.branch))
                .unwrap_or(1),
            catalog: &catalog,
            view_columns: &|v| catalog.view_columns(v, || self.view_columns(&v.query)),
            stats_visible: &|t| stats_vis.is_visible(t),
            wanted: Some(Wanted {
                conditions: &|c| self.own_conditions(where_clause, qual, c, params, ctes),
                uses: &|column| used.is_none_or(|u| u.uses(qual, column)),
            }),
        };
        self.read_catalog_table(&reader, schema, name, qual)
    }

    /// The conditions in the `WHERE` of a query with one catalog table.
    pub(super) fn own_conditions(
        &self,
        where_clause: Option<&Expr>,
        qual: &str,
        columns: &[ColumnInfo],
        params: &[Value],
        ctes: &CteMap,
    ) -> Vec<Condition> {
        let mut conjuncts = Vec::new();
        if let Some(c) = where_clause {
            split_and_conjuncts(c, &mut conjuncts);
        }
        let (names, types) = bindings(columns, qual);
        // That is an error, but only if the condition runs for any row.
        if (conjuncts.iter()).any(|c| self.has_unknown_name(c, &names, &types, ctes)) {
            return Vec::new();
        }
        let outer = self.outer();
        let use_outer = self.may_use_outer(&outer);
        (conjuncts.into_iter())
            .filter_map(|c| {
                let mut c = c.clone();
                let reads = OuterReads::default();
                if use_outer {
                    bind_outer_columns(&mut c, &names, &outer, &reads);
                }
                let condition = self.condition(&c, &names, &types, params, ctes);
                self.note_outer_reads(reads, condition.is_some());
                condition
            })
            .collect()
    }

    /// Remember that outer values are used to leave out rows, or that they are not.
    fn note_outer_reads(&self, reads: OuterReads<'_>, are_used: bool) {
        if reads.is_empty() || !are_used {
            return reads.not_used();
        }
        reads.chose_rows();
        let directory = self.directory.borrow();
        let known = directory.as_ref().map_or(0, |(_, d)| d.known_tables());
        self.count_catalog_lookup(known);
    }

    /// `None` if `condition` needs more than these columns, or is not simple enough. An invalid one
    /// is reported when `WHERE` runs.
    fn condition(
        &self,
        condition: &Expr,
        names: &Bindings,
        types: &[DataType],
        params: &[Value],
        ctes: &CteMap,
    ) -> Option<Condition> {
        let mut condition = condition.clone();
        if let Expr::Binary { left, right, .. } = &mut condition {
            for side in [left, right] {
                if is_constant_cast(side) {
                    let env = RowEnv::empty(params, &self.branch);
                    let value = self.eval_expr_full(side, &env, ctes).ok()?;
                    **side = Expr::Literal(value);
                }
            }
        }
        // Most conditions are on other tables.
        compile_expr(&condition, names, params)?;
        let c = (self.resolve_condition(&condition, "WHERE", names, types, ctes)).ok()?;
        compile_expr(&c, names, params).map(Condition::Expr)
    }

    /// The columns of a catalog table, if there is one with this name.
    pub(super) fn catalog_columns(
        &self,
        schema: Option<&str>,
        name: &str,
    ) -> SqlResult<Option<Vec<ColumnInfo>>> {
        if !is_system_name(schema, name) {
            return Ok(None);
        }
        let key = (
            schema.map(str::to_ascii_lowercase),
            name.to_ascii_lowercase(),
        );
        if let Some(columns) = self.virtual_columns.borrow().get(&key) {
            return Ok(Some(columns.clone()));
        }
        let table = self.with_root_view(|root| {
            let reader = CatalogReader {
                view: &DbScopedView {
                    inner: root,
                    prefix: &self.db_prefix,
                },
                root,
                branch_id: self
                    .branch_id
                    .or_else(|| self.store.branch_id(&self.branch))
                    .unwrap_or(1),
                catalog: &CatalogLookup::default(),
                view_columns: &|_| Vec::new(),
                stats_visible: &|_| Ok(false),
                wanted: None,
            };
            resolve_virtual_table(&reader, schema, name, &self.database)
        })?;
        let Some(table) = table else {
            return Ok(None);
        };
        if !kvist_store::offload_triggered() {
            let mut cache = self.virtual_columns.borrow_mut();
            cache.insert(key, table.columns.clone());
        }
        Ok(Some(table.columns))
    }

    /// Read catalog tables in an order in which each one leaves out rows of the next.
    ///
    /// In `pg_attribute a JOIN pg_class c ON a.attrelid = c.oid WHERE c.relname = 't'` this first
    /// finds the oid in `pg_class`, and then only the columns of that table. The joins and `WHERE`
    /// still run as if all rows had been read.
    pub(super) fn read_catalog_tables(
        &self,
        early: &EarlyWhere<'_>,
        used: Option<&UsedNames<'_>>,
        ctes: &CteMap,
    ) -> SqlResult<ReadBefore> {
        let sel = early.sel;
        let mut read = ReadBefore::default();
        #[cfg(test)]
        if crate::catalog_reader::READ_EVERYTHING.get() {
            return Ok(read);
        }
        let mut left = Vec::new();
        for (place, table) in (sel.from.first().into_iter())
            .chain(sel.joins.iter().map(|j| &j.right))
            .enumerate()
        {
            let TableFactor::Table {
                schema,
                name,
                as_of: None,
                alias,
            } = table
            else {
                continue;
            };
            let (schema, qual) = (schema.as_deref(), alias.as_deref().unwrap_or(name));
            if schema.is_none() && ctes.contains_key(&name.to_ascii_lowercase()) {
                continue;
            }
            // With two tables of one name, it is not clear which of them a condition is on.
            let tables = (sel.from.iter()).chain(sel.joins.iter().map(|j| &j.right));
            if tables.filter(|t| may_be_named(t, qual)).count() > 1 {
                continue;
            }
            let Some(columns) = self.catalog_columns(schema, name)? else {
                continue;
            };
            let (names, types) = bindings(&columns, qual);
            left.push(Source {
                place,
                schema,
                name,
                qual,
                names,
                types,
                is_optional: place > 0 && sel.joins[place - 1].join_type == JoinType::Left,
            });
        }
        if left.is_empty() {
            return Ok(read);
        }
        // The condition of an inner join holds for every row of the result, like `WHERE`. That of a
        // left join only leaves out rows of its right side.
        let mut conjuncts: Vec<(Option<usize>, Expr)> = (early.conjuncts.iter())
            .map(|c| (None, c.clone().into_owned()))
            .collect();
        for (i, join) in sel.joins.iter().enumerate() {
            let mut on = Vec::new();
            if let Some(c) = &join.on {
                split_and_conjuncts(c, &mut on);
            }
            // The same for a column that only a later table has.
            let has_later_column = |c: &Expr| {
                let later = || {
                    left.iter()
                        .filter(|s| s.place > i + 1)
                        .flat_map(|s| &s.names)
                };
                let mut found = false;
                for_each_column(c, &mut |table, name| {
                    found |= table.is_none() && later().any(|(_, n)| n.eq_ignore_ascii_case(name));
                });
                found
            };
            on.retain(|c| !names_later_table(c, sel, i + 1) && !has_later_column(c));
            let only_for = (join.join_type == JoinType::Left).then_some(i + 1);
            conjuncts.extend(on.into_iter().map(|c| (only_for, c.clone())));
        }
        let only_catalog = left.len() == 1 + sel.joins.len();
        if only_catalog {
            let names: Vec<_> = left.iter().flat_map(|s| s.names.clone()).collect();
            let types: Vec<_> = left.iter().flat_map(|s| s.types.clone()).collect();
            let is_unknown = |c: &Expr| self.has_unknown_name(c, &names, &types, ctes);
            if conjuncts.iter().any(|(_, c)| is_unknown(c)) {
                return Ok(read);
            }
        }
        conjuncts.retain_mut(|(_, c)| add_table_names(c, only_catalog.then_some(&left)));
        // `a LEFT JOIN b ... WHERE b.x = 1` leaves out the rows without a `b`, like an inner join. So
        // the condition of that join holds for every row, too, and may do the same for other joins.
        let is_needed = |s: &Source<'_>, conjuncts: &[(Option<usize>, Expr)]| {
            let mut of_all = conjuncts.iter().filter(|(only_for, _)| only_for.is_none());
            s.is_optional && of_all.any(|(_, c)| is_false_without(c, &s.names))
        };
        while let Some(source) = left.iter_mut().find(|s| is_needed(s, &conjuncts)) {
            source.is_optional = false;
            for (only_for, _) in &mut conjuncts {
                if *only_for == Some(source.place) {
                    *only_for = None;
                }
            }
        }
        let use_outer = early.outer.is_empty() || self.may_use_outer(&early.outer);
        let mut done: Vec<Source<'_>> = Vec::new();
        if let Some(alias) = subquery_with_keys(sel, &left, &conjuncts) {
            let (names, types, rows) = self.scan_table_factor(
                &sel.from[0],
                used,
                None,
                &[],
                None,
                early.params,
                ctes,
                None,
                &[],
            )?;
            done.push(Source {
                place: 0,
                schema: None,
                name: alias,
                qual: alias,
                names: names.clone(),
                types: types.clone(),
                is_optional: false,
            });
            read.0.insert(0, (names, types, rows));
        }
        while !left.is_empty() {
            let mut best: Option<(Gain, usize, Vec<Condition>, OuterReads<'_>)> = None;
            for (i, source) in left.iter().enumerate() {
                let holds = |only_for: Option<usize>| match source.is_optional {
                    true => only_for == Some(source.place),
                    false => only_for.is_none(),
                };
                let mut gain = Gain::Some;
                let mut conditions = Vec::new();
                let reads = OuterReads::default();
                for (_, c) in conjuncts.iter().filter(|(only_for, _)| holds(*only_for)) {
                    if let Some(keys) = keys_for(source, c, &done, &read) {
                        conditions.push(keys);
                        gain = Gain::Most;
                        continue;
                    }
                    let own_reads = OuterReads::default();
                    let bound = early.bind(c, &source.names, &own_reads);
                    let condition = (bound.as_ref())
                        .filter(|_| use_outer || own_reads.is_empty())
                        .and_then(|c| {
                            self.condition(c, &source.names, &source.types, early.params, ctes)
                        });
                    let Some(condition) = condition else {
                        own_reads.not_used();
                        continue;
                    };
                    if let Some(own) = bound.and_then(|c| gain_of_equality(&c, &source.names))
                        && gain < own
                    {
                        gain = own;
                    }
                    reads.add(own_reads);
                    conditions.push(condition);
                }
                let is_better = best.as_ref().is_none_or(|(most, ..)| gain > *most);
                let worse = match !conditions.is_empty() && is_better {
                    true => best.replace((gain, i, conditions, reads)).map(|b| b.3),
                    false => Some(reads),
                };
                if let Some(reads) = worse {
                    reads.not_used();
                }
            }
            let Some((_, i, conditions, reads)) = best else {
                break;
            };
            let source = left.remove(i);
            let (names, types, mut rows) = self.scan_catalog_table(&source, used, &conditions)?;
            rows.retain(|row| conditions.iter().all(|c| c.may_pass(row)));
            self.note_outer_reads(reads, true);
            read.0.insert(source.place, (names, types, rows));
            done.push(source);
        }
        Ok(read)
    }

    fn scan_catalog_table(
        &self,
        source: &Source<'_>,
        used: Option<&UsedNames<'_>>,
        conditions: &[Condition],
    ) -> SqlResult<Relation> {
        let catalog = self.catalog()?;
        let stats_vis = StatsVisibility::new(self, false);
        let table = self.with_root_view(|root| {
            let reader = CatalogReader {
                view: &DbScopedView {
                    inner: root,
                    prefix: &self.db_prefix,
                },
                root,
                branch_id: self
                    .branch_id
                    .or_else(|| self.store.branch_id(&self.branch))
                    .unwrap_or(1),
                catalog: &catalog,
                view_columns: &|v| catalog.view_columns(v, || self.view_columns(&v.query)),
                stats_visible: &|t| stats_vis.is_visible(t),
                wanted: Some(Wanted {
                    conditions: &|_| conditions.to_vec(),
                    uses: &|column| used.is_none_or(|u| u.uses(source.qual, column)),
                }),
            };
            self.read_catalog_table(&reader, source.schema, source.name, source.qual)
        })?;
        table.ok_or_else(|| SqlError::undefined_table(source.name))
    }
}

/// The names and types of these columns of a table in `FROM`.
fn bindings(columns: &[ColumnInfo], qual: &str) -> (Vec<(Option<String>, String)>, Vec<DataType>) {
    (columns.iter())
        .map(|c| {
            (
                (Some(qual.to_string()), c.name.clone()),
                c.data_type.clone(),
            )
        })
        .unzip()
}

/// Replace columns of enclosing queries by their values. Other names are left alone.
fn bind_outer_columns<'a>(
    expr: &mut Expr,
    names: &Bindings,
    outer: &'a [OuterRow],
    reads: &OuterReads<'a>,
) {
    if outer.is_empty() || column_of(expr, names).is_some() {
        return;
    }
    let value = match expr {
        Expr::Identifier(name) => reads.value(outer, None, name),
        Expr::CompoundIdent(parts) if parts.len() == 2 => {
            reads.value(outer, Some(&parts[0]), &parts[1])
        }
        _ => {
            for_each_child_mut(expr, &mut |e| bind_outer_columns(e, names, outer, reads));
            return;
        }
    };
    if let Some(value) = value {
        *expr = Expr::Literal(value);
    }
}

/// Write `relname` as `c.relname`. `false` if it is not clear which of `sources` has the column, or
/// if those are not all tables of the query.
fn add_table_names(expr: &mut Expr, sources: Option<&Vec<Source<'_>>>) -> bool {
    let Expr::Identifier(name) = expr else {
        let mut is_clear = true;
        for_each_child_mut(expr, &mut |e| is_clear &= add_table_names(e, sources));
        return is_clear;
    };
    let has_column = |s: &&Source<'_>| s.names.iter().any(|(_, n)| n.eq_ignore_ascii_case(name));
    let mut found = sources.into_iter().flatten().filter(has_column);
    let (Some(source), None) = (found.next(), found.next()) else {
        return false;
    };
    *expr = Expr::CompoundIdent(vec![source.qual.to_string(), std::mem::take(name)]);
    true
}

/// Whether `condition` is never true if all columns in `names` are NULL. If unsure, `false`.
fn is_false_without(condition: &Expr, names: &Bindings) -> bool {
    use BinaryOp::{Eq, Gt, Gte, Lt, Lte, Neq};
    let is_column = |e: &Expr| column_of(e, names).is_some();
    match condition {
        Expr::Binary {
            left,
            op: Eq | Neq | Lt | Lte | Gt | Gte,
            right,
        } => is_column(left) || is_column(right),
        Expr::IsNull {
            expr,
            negated: true,
        }
        | Expr::Between { expr, .. }
        | Expr::AnyAll {
            expr, all: false, ..
        } => is_column(expr),
        // `NULL NOT IN ()` is true.
        Expr::InList { expr, list, .. } => !list.is_empty() && is_column(expr),
        // `WHERE i.indisprimary`
        condition => is_column(condition),
    }
}

/// What `column = value` is likely to leave out.
fn gain_of_equality(expr: &Expr, names: &Bindings) -> Option<Gain> {
    let Expr::Binary {
        left,
        op: BinaryOp::Eq,
        right,
    } = expr
    else {
        return None;
    };
    let is_value = |e: &Expr| matches!(e, Expr::Literal(_) | Expr::Param(_)) || is_constant_cast(e);
    let column = match (is_value(left), is_value(right)) {
        (false, true) => left,
        (true, _) => right,
        _ => return None,
    };
    let is_of_object = |i: usize| {
        let name = names[i].1.as_str();
        // Not `attname`: many tables have an `id`.
        let known = [
            "oid",
            "relname",
            "conname",
            "typname",
            "proname",
            "tablename",
            "viewname",
            "indexname",
            "table_name",
            "constraint_name",
        ];
        known.contains(&name) || name.ends_with("relid")
    };
    Some(match column_of(column, names).is_some_and(is_of_object) {
        true => Gain::More,
        false => Gain::Much,
    })
}

/// The name of the subquery that comes first in `FROM`, if a catalog table is joined to it like in
/// `(SELECT ...) i JOIN pg_attribute a ON a.attrelid = i.indrelid`. It runs before the joins anyway,
/// and its rows say which ones of the catalog table are wanted.
fn subquery_with_keys<'a>(
    sel: &'a SelectStmt,
    sources: &[Source<'_>],
    conjuncts: &[(Option<usize>, Expr)],
) -> Option<&'a str> {
    let TableFactor::Subquery {
        alias: Some(alias),
        lateral: false,
        ..
    } = &sel.from[0]
    else {
        return None;
    };
    if sel.joins.iter().any(|j| may_be_named(&j.right, alias)) {
        return None;
    }
    let is_own = |e: &Expr| {
        matches!(e, Expr::CompoundIdent(parts)
            if parts.len() == 2 && parts[0].eq_ignore_ascii_case(alias))
    };
    let is_key = |(only_for, c): &(Option<usize>, Expr)| {
        let Expr::Binary {
            left,
            op: BinaryOp::Eq,
            right,
        } = c
        else {
            return false;
        };
        let other = match (is_own(left), is_own(right)) {
            (true, false) => right,
            (false, true) => left,
            _ => return false,
        };
        let holds = |s: &&Source<'_>| match s.is_optional {
            true => *only_for == Some(s.place),
            false => only_for.is_none(),
        };
        (sources.iter().filter(holds)).any(|s| column_of(other, &s.names).is_some())
    };
    conjuncts.iter().any(is_key).then_some(alias)
}

/// If `condition` is `a.x = b.y` with a column of `source` and one of a table that was read, the
/// values to look for.
fn keys_for(
    source: &Source<'_>,
    condition: &Expr,
    done: &[Source<'_>],
    read: &ReadBefore,
) -> Option<Condition> {
    let Expr::Binary {
        left,
        op: BinaryOp::Eq,
        right,
    } = condition
    else {
        return None;
    };
    for (own, other) in [(left, right), (right, left)] {
        let Some(column) = column_of(own, &source.names) else {
            continue;
        };
        for table in done {
            let Some(from) = column_of(other, &table.names) else {
                continue;
            };
            let rows = &read.0.get(&table.place)?.2;
            if rows.len() > MOST_KEYS {
                return None;
            }
            let keys = Keys::of(rows.iter().map(|row| &row[from]))?;
            return Some(Condition::OneOf(column, Arc::new(keys)));
        }
    }
    None
}
