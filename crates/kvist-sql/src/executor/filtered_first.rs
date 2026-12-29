//! Reading the table that has a filter before those that `FROM` has before it.
//!
//! In `FROM orders o JOIN users u ON u.id = o.user_id WHERE u.email = '..'`, `orders` comes first, but
//! nothing tells which of its rows to leave out. So this finds the user first, and then only the
//! orders with that `user_id`. The joins and `WHERE` still run as they are written. They only get
//! tables that lack some rows which cannot be in the result.

use super::catalog_tables::ReadBefore;
use super::exists::is_volatile;
use super::first_table::max_lookup_cost;
use super::joined_table::{JoinedKeys, RightTable, equal_pairs};
use super::joins::names_later_table;
use super::parallel_filter::needs_table_check;
use super::select::{Bindings, column_of};
use super::*;
use crate::parser::may_be_named;

/// If the first table has a filter as well, that may leave so few rows that reading others before it was
/// for nothing. So this may only cost this part of the usual way. Without one, that reads all of the
/// first table, and most of the others.
const PART: u64 = 64;
/// Without an index for its filter, a table is only read first if it has at most this part of the rows of
/// the largest one, and at most this many. Keeping a row costs more than looking at it.
const SCANNED_PART: u64 = 8;
const MOST_SCANNED: u64 = 200_000;
/// If the first table has a filter, reading all of it keeps few rows. Finding rows by their key is then only
/// faster for this part of what it is otherwise.
const FILTERED_PART: u64 = 4;

/// A table in `FROM`.
struct Source<'a> {
    /// 0 for the first one, 1 for that of the first join
    place: usize,
    factor: &'a TableFactor,
    qual: &'a str,
    table: Arc<TableSchema>,
    names: Vec<(Option<String>, String)>,
    /// Roughly how many it has.
    rows: u64,
    /// The conditions on this table alone.
    own: Vec<&'a Expr>,
    /// Those on this table alone that are only checked while it is read.
    checked: Vec<&'a Expr>,
}

impl Source<'_> {
    /// The table with its own conditions, and without those that connect it to others.
    fn alone(&self) -> RightTable<'_> {
        RightTable {
            factor: self.factor,
            qual: self.qual,
            table: &self.table,
            names: &self.names,
            rows: Some(self.rows),
            conjuncts: self.own.clone(),
            pairs: Vec::new(),
            computed: Vec::new(),
            expr_conditions: Vec::new(),
        }
    }
}

/// Where to start reading.
enum Start<'a> {
    /// The first table has only a few rows, which these keys find.
    First(Box<(Source<'a>, JoinedKeys)>),
    Any(Sources<'a>),
}

/// What a query joins, without the right side of outer joins: rows that are missing there would show
/// up as NULL.
struct Sources<'a> {
    tables: Vec<Source<'a>>,
    /// Tables of `WITH` with a few rows, by their place.
    ctes: Vec<(usize, Relation)>,
    /// Conditions that every row of the result meets.
    conjuncts: Vec<&'a Expr>,
    /// Columns that are equal in the first two tables.
    using: &'a [String],
    /// What finding the rows of the first table by its own conditions costs, if that is fast.
    first_cost: Option<u64>,
}

/// The tables that were read, and their places.
#[derive(Default)]
struct Found<'a> {
    places: Vec<usize>,
    tables: Vec<Relation>,
    /// Conditions that hold for all rows of the tables.
    checked: Vec<&'a Expr>,
    /// Already-built table-0 `KeyFilter` from an unordered `LIMIT` bail-out, tagged with the
    /// single RHS `place` it was built from so `scan_filtered` can reuse it without rebuilding.
    first_key_filter: Option<(usize, crate::key_filter::KeyFilter)>,
}

impl Found<'_> {
    fn add(&mut self, place: usize, table: Relation) {
        self.places.push(place);
        self.tables.push(table);
    }
}

/// Whether following the filter leads to the first table.
enum Reached {
    /// It was read, or the result is empty.
    Yes,
    /// Finding its rows costs that much, as a number of rows found by their key.
    Costs(u64),
    No,
}

impl<'a> Sources<'a> {
    /// `source` as the right side of a join with the tables that were found.
    fn joined<'s>(&'s self, source: &'s Source<'_>, found: &Found<'_>) -> RightTable<'s> {
        let mut pairs = equal_pairs(&found.tables, &[], &self.conjuncts, &source.names);
        if source.place < 2
            && let Some(t) = found.places.iter().position(|p| *p == 1 - source.place)
        {
            let of_using = equal_pairs(&found.tables[t..=t], self.using, &[], &source.names);
            pairs.extend(of_using.into_iter().map(|(_, l, r)| (t, l, r)));
        }
        RightTable {
            pairs,
            ..source.alone()
        }
    }

    /// See [`PART`].
    fn part(&self) -> u64 {
        match self.tables[0].own.is_empty() {
            true => 1,
            false => PART,
        }
    }

    /// Roughly how many rows the usual way reads of the table of which it reads the most.
    fn most_rows(&self) -> u64 {
        // For each row of the other tables, it finds one row of these.
        let has_one_match = |s: &Source<'_>| {
            let is_unique = |e: &Expr| is_unique(e, &s.table, &s.names);
            self.conjuncts.iter().any(|c| {
                matches!(c, Expr::Binary { left, op: BinaryOp::Eq, right }
                    if is_column(left) && is_column(right) && (is_unique(left) || is_unique(right)))
            })
        };
        let tables = self.tables.iter();
        let read = tables.filter(|s| s.place == 0 || !has_one_match(s));
        read.map(|s| s.rows).max().unwrap_or(0)
    }

    /// What finding the rows of the first table that match one of `source` costs, if an index can find them
    /// and a unique column tells how many they are.
    fn cost_of_matches(&self, source: &Source<'_>) -> Option<u64> {
        let first = &self.tables[0];
        let column = |s: &Source<'_>, e: &Expr| column_of(e, &s.names);
        let mut equal: Vec<(usize, usize)> = Vec::new();
        for c in self.using.iter().filter(|_| source.place == 1) {
            let c = Expr::Identifier(c.clone());
            equal.extend(column(first, &c).zip(column(source, &c)));
        }
        for c in &self.conjuncts {
            if let Expr::Binary {
                left,
                op: BinaryOp::Eq,
                right,
            } = c
            {
                equal.extend(column(first, left).zip(column(source, right)));
                equal.extend(column(first, right).zip(column(source, left)));
            }
        }
        if (equal.iter()).any(|&(c, _)| first.table.primary_key == [c]) {
            return Some(1);
        }
        let has_index = |c: usize| {
            let mut indexes = first.table.indexes.iter();
            first.table.primary_key.first() == Some(&c)
                || indexes.any(|i| i.columns.first() == Some(&c) && i.where_clause.is_none())
        };
        let rows = (first.rows + source.rows / 2) / source.rows.max(1);
        let matches = equal.iter().filter_map(|&(c, of)| {
            if is_unique_column(&first.table, c) {
                return Some(1);
            }
            (has_index(c) && is_unique_column(&source.table, of)).then_some(rows.max(1))
        });
        // An index entry only leads to the row.
        Some(2 + matches.min()?)
    }

    /// With a filter on the first table as well: the most that finding rows of `source` and then their matches
    /// in the first table may cost, and what the matches of one row cost. With no more than this, the first
    /// table is not read as a whole afterwards.
    fn cost_with_matches(&self, source: &Source<'_>) -> Option<(u64, u64)> {
        let cost = (self.first_cost).unwrap_or(max_lookup_cost(self.tables[0].rows));
        Some((cost / FILTERED_PART, self.cost_of_matches(source)?))
    }
}

fn is_column(e: &Expr) -> bool {
    matches!(e, Expr::Identifier(_) | Expr::CompoundIdent(_))
}

/// Is `e` a column that is different in all rows of the table?
fn is_unique(e: &Expr, table: &TableSchema, names: &Bindings) -> bool {
    column_of(e, names).is_some_and(|c| is_unique_column(table, c))
}

/// How many rows a plan finds at most for the cost of one lookup.
fn rows_per_lookup(plan: &ScanPlan) -> u64 {
    match plan {
        // They are next to each other.
        ScanPlan::IndexRangeScan { index: None, .. } => SCANNED_ROWS_PER_LOOKUP,
        _ => 1,
    }
}

fn is_unique_column(table: &TableSchema, c: usize) -> bool {
    let mut indexes = table.indexes.iter();
    table.primary_key == [c]
        || indexes.any(|i| i.unique && i.columns == [c] && i.where_clause.is_none())
}

/// Can `condition` be one on a table after the first one alone? Only looks at the names of the tables.
fn may_be_on_later_table(condition: &Expr, sel: &SelectStmt, has_outer: bool) -> bool {
    let (mut first, mut later, mut unknown) = (false, None, false);
    let mut is_on_two = false;
    for_each_column(condition, &mut |table, _| {
        let Some(table) = table else {
            unknown = true;
            return;
        };
        if may_be_named(&sel.from[0], table) {
            first = true;
        } else if let Some(place) = sel.joins.iter().position(|j| may_be_named(&j.right, table)) {
            is_on_two |= later.is_some_and(|other| other != place);
            later = Some(place);
        }
    });
    let connects = matches!(condition, Expr::Binary { left, op: BinaryOp::Eq, right }
        if is_column(left) && is_column(right));
    match later {
        Some(_) => !first && !is_on_two && !(unknown && connects),
        None => unknown && !(connects && !has_outer),
    }
}

/// Result of probing a selective RHS table once after a 0-hit unordered `LIMIT` try.
pub(super) struct RhsProbe {
    /// Already-scanned RHS table(s) (never place 0), to reuse on fallback without re-scanning.
    pub read: ReadBefore,
    /// Indices in `early.conjuncts` already enforced on those RHS table(s).
    pub checked: Vec<usize>,
    /// `true` if the filtered RHS table had 0 rows (so the join result is empty).
    pub is_empty: bool,
    /// `Some(cost)` if `filtered_first` can look up place 0 by index within `max_few`.
    pub lookup_cost: Option<u64>,
    /// Bloom filter on place 0 built from the filtered RHS rows (when there are many keys), tagged
    /// with the RHS `place` so fallback can reuse it without rebuilding.
    pub key_filter: Option<(usize, crate::key_filter::KeyFilter)>,
}

impl Session {
    /// If a filter on a later table, or a table of `WITH`, leaves only a few rows of the first one,
    /// find those by key. All that was read goes to `read`. Conditions of `WHERE` that need no further
    /// check are marked in `used`.
    pub(super) fn read_filtered_first(
        &self,
        early: &EarlyWhere<'_>,
        columns: Option<&UsedNames<'_>>,
        used: &mut [bool],
        read: &mut ReadBefore,
        prefetched_key_filter: Option<(usize, crate::key_filter::KeyFilter)>,
        ctes: &CteMap,
    ) -> SqlResult<()> {
        #[cfg(test)]
        if tests::OFF.get() {
            return Ok(());
        }
        let mut found = Found::default();
        let res = (self.sources(early, columns, ctes)).and_then(|sources| match sources {
            // Then nothing is read at all.
            Some(_) if self.is_always_false(early, ctes)? => Ok(Reached::No),
            Some(Start::First(first)) => {
                // It is not planned again.
                let (source, keys) = *first;
                if let Some(rel) =
                    self.scan_joined_keys(&source.alone(), keys, early, columns, ctes)?
                {
                    found.add(0, rel);
                }
                Ok(Reached::Yes)
            }
            Some(Start::Any(s)) => {
                for source in &s.tables {
                    if source.place > 0
                        && let Some(rel) = read.take(source.place)
                    {
                        found.add(source.place, rel);
                    }
                }
                found.first_key_filter = prefetched_key_filter;
                self.follow_filter(s, early, columns, None, &mut found, ctes)
            }
            None => Ok(Reached::No),
        });
        // It may be an error of a row that has no match in the tables before.
        res.map(|_| ()).or_else(|e| self.if_retry_may_help(e))?;
        #[cfg(test)]
        if found.places.contains(&0) && found.places.len() > 1 {
            tests::FOUND.set(tests::FOUND.get() + 1);
        }
        for (c, used) in early.conjuncts.iter().zip(used) {
            *used |= found.checked.iter().any(|f| std::ptr::eq(*f, &**c));
        }
        for (place, table) in found.places.into_iter().zip(found.tables) {
            read.insert(place, table);
        }
        Ok(())
    }

    /// Run the filter on the most selective RHS inner-joined table once without reading table 0,
    /// returning its rows (for reuse in `ReadBefore` on fallback) plus either an index lookup cost
    /// on table 0 (few keys) or a `KeyFilter` on table 0 (many keys).
    pub(super) fn probe_filtered_rhs(
        &self,
        early: &EarlyWhere<'_>,
        columns: Option<&UsedNames<'_>>,
        max_few: u64,
        ctes: &CteMap,
    ) -> SqlResult<Option<RhsProbe>> {
        #[cfg(test)]
        if tests::OFF.get() {
            return Ok(None);
        }
        let Some(Start::Any(sources)) = self.sources(early, columns, ctes)? else {
            return Ok(None);
        };
        if sources.first_cost.is_some() || !sources.ctes.is_empty() {
            return Ok(None);
        }
        let most_rows = sources.most_rows();
        let has_filter = |s: &Source<'_>| {
            !s.checked.is_empty()
                || (s.own.iter()).any(|c| compile_expr(c, &s.names, early.params).is_some())
        };
        let mut best_cand: Option<((u64, u64), &Source<'_>)> = None;
        for s in &sources.tables {
            if s.place > 0 && s.rows <= most_rows / 2 && s.rows <= MOST_SCANNED && has_filter(s) {
                let est = self.estimate_source_rows(s, early.params)?;
                let key = (est, s.rows);
                if best_cand.is_none_or(|(best_key, _)| key < best_key) {
                    best_cand = Some((key, s));
                }
            }
        }
        let Some((_, source)) = best_cand else {
            return Ok(None);
        };
        let mut checked_ptrs: Vec<&Expr> = Vec::new();
        let rel = if !source.own.is_empty()
            && let Some((_, keys)) = self.find_alone(source, early)?
            && let Some(rel) = self.scan_joined_keys(&source.alone(), keys, early, columns, ctes)?
        {
            rel
        } else {
            let conditions = [&source.own[..], &source.checked].concat();
            let mut flags = vec![false; conditions.len()];
            let Some(rel) = self.try_streaming_filtered_scan(
                (source.qual, &source.table),
                columns,
                &conditions,
                &mut flags,
                &[],
                early.params,
                ctes,
            )?
            else {
                return Ok(None);
            };
            for (c, done) in conditions.into_iter().zip(flags) {
                if done {
                    checked_ptrs.push(c);
                }
            }
            rel
        };
        let checked: Vec<usize> = early
            .conjuncts
            .iter()
            .enumerate()
            .filter_map(|(i, c)| {
                checked_ptrs
                    .iter()
                    .any(|f| std::ptr::eq(*f, &**c))
                    .then_some(i)
            })
            .collect();
        let is_empty = rel.2.is_empty();
        let rhs_rows = rel.2.len();
        let mut found = Found::default();
        found.add(source.place, rel);
        let mut lookup_cost = None;
        let mut key_filter = None;
        if !is_empty {
            let first = &sources.tables[0];
            let first_table = sources.joined(first, &found);
            if !first_table.pairs.is_empty() {
                // Only plan an `IN`-list lookup on table 0 when the RHS produced few keys; with
                // thousands of keys, building & probing `lookup_cost` costs ~100ms+ and never beats
                // streaming table 0 against a `KeyFilter`.
                if (rhs_rows as u64) <= max_few
                    && let Some(keys) =
                        self.plan_joined_keys(&found.tables, &first_table, early, max_few)?
                {
                    let cost = self.lookup_cost(&first.table, &keys.plan, early.params)?;
                    if cost <= max_few {
                        lookup_cost = Some(cost);
                    }
                }
                if lookup_cost.is_none() {
                    let mut filters = self.key_filters(&found.tables, &first_table)?;
                    if !filters.is_empty() {
                        key_filter = Some((source.place, filters.swap_remove(0)));
                    }
                }
            }
        }
        let mut read = ReadBefore::default();
        for (place, table) in found.places.into_iter().zip(found.tables) {
            read.insert(place, table);
        }
        Ok(Some(RhsProbe {
            read,
            checked,
            is_empty,
            lookup_cost,
            key_filter,
        }))
    }

    /// What finding the rows of the first table as [`Self::read_filtered_first`] does would cost, as a
    /// number of rows found by their key. `None` if it does not do that, or if it is not known after
    /// finding `max` rows of each other table.
    pub(super) fn cost_of_filtered_first(
        &self,
        early: &EarlyWhere<'_>,
        max: u64,
        ctes: &CteMap,
    ) -> SqlResult<Option<u64>> {
        #[cfg(test)]
        if tests::OFF.get() {
            return Ok(None);
        }
        let mut found = Found::default();
        let res = (self.sources(early, None, ctes)).and_then(|sources| match sources {
            Some(Start::Any(s)) => self.follow_filter(s, early, None, Some(max), &mut found, ctes),
            Some(Start::First(_)) | None => Ok(Reached::No),
        });
        match res {
            Ok(Reached::Yes) => Ok(Some(0)),
            Ok(Reached::Costs(cost)) => Ok(Some(cost)),
            Ok(Reached::No) => Ok(None),
            Err(e) => self.if_retry_may_help(e).map(|()| None),
        }
    }

    /// `None` if there is nothing to start with, or if two tables have the same name.
    ///
    /// Not for queries with a `RIGHT` or `FULL JOIN`, for which there is no `early` in `exec_select`: in
    /// `a RIGHT JOIN b ON .. JOIN c ON a.x IS NULL`, that condition also holds for the rows of `b`
    /// without an `a`, so it must not leave out rows of `a`.
    fn sources<'a>(
        &self,
        early: &'a EarlyWhere<'_>,
        columns: Option<&UsedNames<'_>>,
        ctes: &CteMap,
    ) -> SqlResult<Option<Start<'a>>> {
        let (sel, params) = (early.sel, early.params);
        if sel.joins.iter().any(|j| j.natural) {
            return Ok(None);
        }
        let is_inner = |j: &Join| matches!(j.join_type, JoinType::Inner | JoinType::Cross);
        // With the last table that they see. `WHERE` sees all.
        let mut conditions: Vec<(usize, &Expr)> = (early.conjuncts.iter())
            .map(|c| (sel.joins.len(), &**c))
            .collect();
        for (i, join) in sel.joins.iter().enumerate().filter(|(_, j)| is_inner(j)) {
            let mut on = Vec::new();
            if let Some(condition) = &join.on {
                split_and_conjuncts(condition, &mut on);
            }
            on.retain(|c| !names_later_table(c, sel, i + 1));
            conditions.extend(on.into_iter().map(|c| (i + 1, c)));
        }
        // Most joins without such a filter end here.
        let has_outer = !early.outer.is_empty();
        if !sel.joins.iter().any(is_inner)
            || ctes.is_empty()
                && !(conditions.iter()).any(|(_, c)| may_be_on_later_table(c, sel, has_outer))
        {
            return Ok(None);
        }

        let factors = || (sel.from.iter()).chain(sel.joins.iter().map(|j| &j.right));
        let is_only = |qual: &str| factors().filter(|f| may_be_named(f, qual)).count() == 1;
        let (mut tables, mut few) = (Vec::new(), Vec::new());
        // The columns of the tables that are not in `tables`, by their place, if they are known.
        let mut other_names = Vec::new();
        let mut knows_all = true;
        // The conditions that name the first table, and what finding its rows by those costs.
        let mut planned: (Vec<&Expr>, Option<u64>) = (Vec::new(), None);
        for (place, factor) in factors().enumerate() {
            let is_inner = place == 0 || is_inner(&sel.joins[place - 1]);
            if let Some((qual, table)) = self.plain_table(factor, ctes)? {
                // Otherwise it is not clear which of them a condition is on.
                if !is_only(qual) {
                    return Ok(None);
                }
                let own_names = column_bindings(&table, qual);
                // Nothing is faster than finding one row of the first table.
                let is_value = |e: &Expr| match e {
                    Expr::Literal(_) | Expr::Param(_) => true,
                    // One of an enclosing query.
                    Expr::CompoundIdent(parts) if parts.len() == 2 => {
                        !factors().any(|f| may_be_named(f, &parts[0]))
                    }
                    _ => false,
                };
                let is_one_row = |(_, c): &(usize, &Expr)| {
                    let has_table = |e: &Expr| matches!(e, Expr::CompoundIdent(_));
                    matches!(c, Expr::Binary { left, op: BinaryOp::Eq, right }
                        if has_table(left) && is_unique(left, &table, &own_names)
                            && is_value(right))
                };
                if place == 0 && conditions.iter().any(is_one_row) {
                    return Ok(None);
                }
                if !is_inner {
                    other_names.push((place, own_names));
                    continue;
                }
                let mut source = Source {
                    place,
                    factor,
                    qual,
                    table,
                    names: own_names,
                    rows: 0,
                    own: Vec::new(),
                    checked: Vec::new(),
                };
                // Before any work for the other tables, as most of these queries are fast.
                if place == 0 && ctes.is_empty() {
                    source.rows = self.rough_rows(&source.table)?;
                    let is_on_first = |c: &&Expr| {
                        let (mut has_first, mut is_clear) = (false, true);
                        for_each_column(c, &mut |table, _| match table {
                            Some(t) if t.eq_ignore_ascii_case(qual) => has_first = true,
                            // Otherwise it is one of an enclosing query.
                            Some(t) => is_clear &= !factors().any(|f| may_be_named(f, t)),
                            None => is_clear = false,
                        });
                        let reads = OuterReads::default();
                        let is_own = has_first
                            && is_clear
                            && early.compile(c, &source.names, &reads).is_some();
                        // This only looks at the names.
                        reads.not_used();
                        is_own
                    };
                    let on_first = conditions.iter().map(|(_, c)| *c).filter(is_on_first);
                    source.own = on_first.collect();
                    let found = self.find_alone(&source, early)?;
                    planned = (source.own.clone(), found.as_ref().map(|(cost, _)| *cost));
                    if let Some((cost, keys)) = found
                        && cost < PART
                    {
                        return Ok(Some(Start::First(Box::new((source, keys)))));
                    }
                }
                tables.push(source);
            } else if place == 0 {
                return Ok(None);
            } else if let TableFactor::Table {
                schema: None,
                name,
                as_of: None,
                alias,
            } = factor
                && let Some(cte) = ctes.get(&name.to_ascii_lowercase())
                && is_inner
                && is_only(alias.as_ref().unwrap_or(name))
                && cte.rows.len() as u64 <= max_lookup_cost(self.rough_rows(&tables[0].table)?)
            {
                let cte = self.scan_table_factor(
                    factor,
                    columns,
                    None,
                    &[],
                    None,
                    params,
                    ctes,
                    None,
                    &[],
                )?;
                other_names.push((place, cte.0.clone()));
                few.push((place, cte));
            } else {
                knows_all = false;
            }
        }

        // A name without a table can be a column of any of them, or of an enclosing query if `ON` does
        // not see the one that has it.
        conditions.retain(|(last, c)| {
            let mut is_clear = true;
            for_each_column(c, &mut |table, name| {
                if table.is_none() {
                    let places = (tables.iter().map(|s| (s.place, &s.names)))
                        .chain(other_names.iter().map(|(place, names)| (*place, names)));
                    let mut with_name = places.flat_map(|(place, names)| {
                        let is_it = |(_, n): &&(_, String)| n.eq_ignore_ascii_case(name);
                        names.iter().filter(is_it).map(move |_| place)
                    });
                    let first = with_name.next().filter(|place| place <= last);
                    is_clear &= knows_all && first.is_some() && with_name.next().is_none();
                }
            });
            is_clear
        });
        let conjuncts: Vec<&Expr> = conditions.into_iter().map(|(_, c)| c).collect();
        for source in &mut tables {
            let is_own = |c: &&&Expr| {
                let mut has_column = false;
                for_each_column(c, &mut |table, name| {
                    has_column |= match table {
                        Some(t) => t.eq_ignore_ascii_case(source.qual),
                        None => (source.names.iter()).any(|(_, n)| n.eq_ignore_ascii_case(name)),
                    }
                });
                let reads = OuterReads::default();
                let is_own = has_column && early.compile(c, &source.names, &reads).is_some();
                // This only looks at the names.
                reads.not_used();
                is_own
            };
            source.own = conjuncts.iter().filter(is_own).copied().collect();
            source.checked = (conjuncts.iter().copied())
                .filter(|c| needs_table_check(c, &source.names, params))
                .collect();
        }
        let has_none = |s: &Source<'_>| s.own.is_empty() && s.checked.is_empty();
        if few.is_empty() && tables.iter().all(|s| s.place == 0 || has_none(s)) {
            return Ok(None);
        }
        tables[0].rows = self.rough_rows(&tables[0].table)?;
        let mut sources = Sources {
            tables,
            ctes: few,
            conjuncts,
            using: &sel.joins[0].using,
            first_cost: None,
        };
        if sources.ctes.is_empty() {
            let first = &sources.tables[0];
            let is_planned = first.own.len() == planned.0.len()
                && (first.own.iter().zip(&planned.0)).all(|(a, b)| std::ptr::eq(*a, *b));
            sources.first_cost = if is_planned {
                planned.1
            } else if let Some((cost, keys)) = self.find_alone(first, early)? {
                if cost < PART {
                    let first = sources.tables.swap_remove(0);
                    return Ok(Some(Start::First(Box::new((first, keys)))));
                }
                Some(cost)
            } else {
                None
            };
            if self.has_effects(sel)? {
                return Ok(None);
            }
        }
        for source in &mut sources.tables[1..] {
            source.rows = self.rough_rows(&source.table)?;
        }
        Ok(Some(Start::Any(sources)))
    }

    /// Estimate post-filter row count for `source` using O(1) cached `TableStats` when available,
    /// falling back to `source.rows` when unanalyzed.
    fn estimate_source_rows(&self, source: &Source<'_>, params: &[Value]) -> SqlResult<u64> {
        let Some(stats) = self.load_table_stats_cached(source.table.id)? else {
            return Ok(source.rows);
        };
        if stats.row_count == 0 {
            return Ok(source.rows);
        }
        let env = RowEnv::empty(params, &self.branch);
        let sel = stats.estimate_conjuncts_selectivity(
            &source.table,
            Some(source.qual),
            &source.own,
            &env,
        );
        Ok(stats.estimate_rows(sel).round() as u64)
    }

    /// How to find the rows of the table by its own conditions, and what that costs, if it is fast.
    fn find_alone(
        &self,
        source: &Source<'_>,
        early: &EarlyWhere<'_>,
    ) -> SqlResult<Option<(u64, JoinedKeys)>> {
        if source.own.is_empty() {
            return Ok(None);
        }
        let most = max_lookup_cost(source.rows);
        let Some(keys) = self.plan_joined_keys(&[], &source.alone(), early, most)? else {
            return Ok(None);
        };
        let cost = self.lookup_cost(&source.table, &keys.plan, early.params)?;
        Ok(Some((cost, keys)))
    }

    /// May the joins call a function that has an effect for each row? With fewer rows, it would run less
    /// often.
    fn has_effects(&self, sel: &SelectStmt) -> SqlResult<bool> {
        for join in &sel.joins {
            if is_lateral(&join.right) && !self.is_repeatable(&join.right)? {
                return Ok(true);
            }
        }
        let conditions = sel.joins.iter().filter_map(|j| j.on.as_ref());
        for c in conditions.chain(&sel.where_clause) {
            if is_volatile(c) || contains_subquery(c) && !self.is_repeatable(c)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Start with the table whose own conditions find the fewest rows, and go on from table to table
    /// by the columns that have to be equal until the first one. With `max`, only find out what that
    /// one costs, and no more than `max` rows of others.
    fn follow_filter<'a>(
        &self,
        mut sources: Sources<'a>,
        early: &EarlyWhere<'_>,
        columns: Option<&UsedNames<'_>>,
        max: Option<u64>,
        found: &mut Found<'a>,
        ctes: &CteMap,
    ) -> SqlResult<Reached> {
        let had_seeded = !found.tables.is_empty();
        for (place, cte) in std::mem::take(&mut sources.ctes) {
            found.add(place, cte);
        }
        // The tables of `WITH` are in memory already.
        let is_filter = found.tables.is_empty() || had_seeded;
        let sources = &sources;
        let max_cost = max_lookup_cost(sources.most_rows()) / sources.part();
        let mut max_cost = max_cost.max(FEW_LOOKUPS).min(max.unwrap_or(u64::MAX));
        if let Some(cost) = sources.first_cost {
            max_cost = max_cost.min(cost / PART);
        }
        let may_scan = max.is_none() && sources.first_cost.is_none();
        let has_two_filters = is_filter && !sources.tables[0].own.is_empty();
        let scans_with_filter = has_two_filters && sources.first_cost.is_none();

        let mut started = had_seeded;
        loop {
            if found.tables.iter().any(|(_, _, rows)| rows.is_empty()) {
                for source in &sources.tables {
                    if !found.places.contains(&source.place) {
                        let types = column_types(&source.table);
                        found.add(source.place, (source.names.clone(), types, Vec::new()));
                    }
                }
                return Ok(Reached::Yes);
            }
            let left: Vec<_> = (sources.tables.iter())
                .filter(|s| !found.places.contains(&s.place))
                .map(|s| (s, sources.joined(s, found)))
                .collect();
            let mut best: Option<(u64, _)> = None;
            for (source, table) in left.iter().filter(|(_, table)| !table.pairs.is_empty()) {
                let most = max_lookup_cost(source.rows);
                let most = match source.place {
                    0 if scans_with_filter => (most / FILTERED_PART).max(FEW_LOOKUPS),
                    0 => most,
                    _ => most.min(max_cost),
                };
                if let Some(keys) = self.plan_joined_keys(&found.tables, table, early, most)? {
                    let cost = match max {
                        Some(_) => self.lookup_cost(&source.table, &keys.plan, early.params)?,
                        None => 0,
                    };
                    best = Some((cost, (source, table, keys)));
                    break;
                }
            }
            if best.is_none() && !std::mem::replace(&mut started, true) {
                for (source, table) in left.iter().filter(|(s, _)| s.place > 0) {
                    let with_matches = (has_two_filters && max.is_none())
                        .then(|| sources.cost_with_matches(source))
                        .flatten();
                    let most = with_matches.map_or(0, |(both, each)| both / (1 + each));
                    let most = max_lookup_cost(source.rows).min(max_cost.max(most));
                    if !source.own.is_empty()
                        && let Some(keys) =
                            self.plan_joined_keys(&found.tables, table, early, most)?
                    {
                        let cost = self.lookup_cost(&source.table, &keys.plan, early.params)?;
                        let rows = cost * rows_per_lookup(&keys.plan);
                        if cost > max_cost
                            && with_matches.is_none_or(|(both, each)| cost + rows * each > both)
                        {
                            continue;
                        }
                        if best.as_ref().is_none_or(|(least, _)| cost < *least) {
                            best = Some((cost, (source, table, keys)));
                        }
                    }
                }
            }
            let (place, rel) = match best {
                Some((cost, (source, ..))) if source.place == 0 && max.is_some() => {
                    return Ok(Reached::Costs(cost));
                }
                Some((_, (source, table, keys))) => {
                    let rel = self.scan_joined_keys(table, keys, early, columns, ctes)?;
                    (source.place, rel)
                }
                None if may_scan => {
                    self.scan_filtered(sources, &left, early, columns, found, ctes)?
                }
                None => return Ok(Reached::No),
            };
            let Some(rel) = rel else {
                return Ok(Reached::No);
            };
            found.add(place, rel);
            if place == 0 {
                return Ok(Reached::Yes);
            }
        }
    }

    /// Without an index: read one of the tables that are `left`, but keep only the rows that can be in
    /// the result. `None` if that may take longer than the usual way. Returns its place as well.
    fn scan_filtered<'a>(
        &self,
        sources: &Sources<'a>,
        left: &[(&Source<'a>, RightTable<'_>)],
        early: &EarlyWhere<'_>,
        columns: Option<&UsedNames<'_>>,
        found: &mut Found<'a>,
        ctes: &CteMap,
    ) -> SqlResult<(usize, Option<Relation>)> {
        let most_rows = sources.most_rows();
        let is_small = |s: &Source<'_>| s.rows <= most_rows / SCANNED_PART / sources.part();
        let mut next = None;
        if found.tables.is_empty() {
            let has_filter = |s: &Source<'_>| {
                !s.checked.is_empty()
                    || (s.own.iter()).any(|c| compile_expr(c, &s.names, early.params).is_some())
            };
            let mut best_cand: Option<((u64, u64), &Source<'a>)> = None;
            for &(s, _) in left {
                if s.place > 0 && is_small(s) && s.rows <= MOST_SCANNED && has_filter(s) {
                    let est = self.estimate_source_rows(s, early.params)?;
                    let key = (est, s.rows);
                    if best_cand.is_none_or(|(best_key, _)| key < best_key) {
                        best_cand = Some((key, s));
                    }
                }
            }
            next = best_cand.map(|(_, s)| (s, Vec::new()));
        }
        // The usual way reads most of these as well, unless the first table has a filter.
        let is_read_anyway = |s: &Source<'_>| {
            s.place == 0 || is_small(s) || s.rows <= most_rows && sources.tables[0].own.is_empty()
        };
        for (source, table) in left {
            if next.is_none() && is_read_anyway(source) {
                let keys = if source.place == 0
                    && found.places.len() == 1
                    && found
                        .first_key_filter
                        .as_ref()
                        .is_some_and(|(p, _)| *p == found.places[0])
                {
                    vec![found.first_key_filter.take().unwrap().1]
                } else {
                    self.key_filters(&found.tables, table)?
                };
                next = (!keys.is_empty()).then_some((*source, keys));
            }
        }
        let Some((source, keys)) = next else {
            return Ok((0, None));
        };
        let conditions = [&source.own[..], &source.checked].concat();
        let mut checked = vec![false; conditions.len()];
        let rel = self.try_streaming_filtered_scan(
            (source.qual, &source.table),
            columns,
            &conditions,
            &mut checked,
            &keys,
            early.params,
            ctes,
        )?;
        if rel.is_some() {
            let checked = conditions.into_iter().zip(checked).filter(|(_, c)| *c);
            found.checked.extend(checked.map(|(c, _)| c));
        }
        Ok((source.place, rel))
    }
}

#[cfg(test)]
mod tests {
    use super::super::first_table::EARLY_PLANS;
    use super::*;
    use kvist_store::{SimIo, StoreConfig, SystemClock};

    thread_local! {
        /// Read all tables in the usual order.
        pub(super) static OFF: Cell<bool> = const { Cell::new(false) };
        /// How often the first table was found by another one.
        pub(super) static FOUND: Cell<usize> = const { Cell::new(0) };
    }

    fn store() -> KvistStore {
        let io = || Arc::new(SimIo::new());
        KvistStore::open_with_io(io(), io(), Arc::new(SystemClock), StoreConfig::default()).unwrap()
    }

    fn session(store: &KvistStore) -> Session {
        let mut s = Session::new(store.clone(), "main");
        s.execute_sql("SET statement_timeout = '20s'").unwrap();
        s
    }

    fn rows(s: &mut Session, sql: &str) -> Result<Vec<String>, String> {
        let res = s.execute_sql(sql);
        res.map_err(|e| e.sqlstate().to_string()).map(|r| {
            (r.last().unwrap().rows.iter())
                .map(|r| format!("{r:?}"))
                .collect()
        })
    }

    fn rows_of(n: i64) -> Vec<String> {
        vec![format!("{:?}", [Value::Int64(n)])]
    }

    /// Looking for a filter on other tables does not plan the first one once more.
    #[test]
    fn a_filter_on_the_first_table_is_planned_once() {
        let mut s = session(&store());
        s.execute_sql(
            "CREATE TABLE users (id INT PRIMARY KEY, kind TEXT);
             INSERT INTO users SELECT i, CASE WHEN i % 2 = 0 THEN 'b' ELSE 'a' END
                 FROM generate_series(1, 1000) i;
             CREATE TABLE orders (id INT PRIMARY KEY, user_id INT);
             INSERT INTO orders SELECT i, i % 1000 FROM generate_series(1, 5000) i;
             CREATE INDEX ON orders (user_id)",
        )
        .unwrap();
        let from = "SELECT o.id, u.kind FROM orders o JOIN users u ON u.id = o.user_id";
        for (rest, found) in [
            ("WHERE u.kind = 'b' AND o.user_id = 8", 5),
            ("AND u.kind = 'b' AND o.user_id = 8", 5),
            // Without a table, it is only known later that this is a column of `orders`.
            ("WHERE u.kind = 'b' AND user_id = 8", 5),
            ("WHERE o.user_id = 8", 5),
            ("WHERE u.kind = 'a' AND o.user_id = 8", 0),
            ("WHERE o.user_id = 8 AND o.id + random() > 0", 5),
        ] {
            EARLY_PLANS.set(0);
            let rows = rows(&mut s, &format!("{from} {rest}")).unwrap();
            assert_eq!(rows.len(), found, "{rest}");
            assert_eq!(EARLY_PLANS.get(), 2, "one for each table: {rest}");
        }
        // For each row of the query around it
        EARLY_PLANS.set(0);
        let sql = "SELECT (SELECT count(*) FROM orders o JOIN users u ON u.id = o.user_id
                       WHERE o.id = g.id AND u.kind = 'b') FROM users g WHERE g.id = 8";
        assert_eq!(rows(&mut s, sql).unwrap(), rows_of(1));
        assert_eq!(EARLY_PLANS.get(), 2);
        // It runs for the rows that the key finds, and only once for each.
        s.execute_sql("CREATE SEQUENCE calls").unwrap();
        let counted = format!("{from} WHERE o.user_id = 8 AND o.id + nextval('calls') > 0");
        assert_eq!(rows(&mut s, &counted).unwrap().len(), 5);
        let next = rows(&mut s, "SELECT nextval('calls')").unwrap();
        assert_eq!(next, rows_of(6));
    }

    fn sorted(s: &mut Session, sql: &str) -> Result<Vec<String>, String> {
        rows(s, sql).map(|mut rows| {
            rows.sort();
            rows
        })
    }

    /// The same without this module.
    fn usual(s: &mut Session, sql: &str) -> Result<Vec<String>, String> {
        OFF.set(true);
        let res = sorted(s, sql);
        OFF.set(false);
        res
    }

    /// How many rows were found by key, and which tables were read as a whole.
    fn reads(s: &mut Session, sql: &str) -> (usize, Vec<String>) {
        subquery::READS.take();
        s.execute_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        let (found, scanned) = subquery::READS.take();
        let names = scanned.into_iter().map(|id| {
            let names = [
                "users", "orders", "items", "members", "projects", "plans", "notes",
            ];
            let is_it = |n: &&&str| {
                s.resolve_table_cached(None, n)
                    .unwrap()
                    .is_some_and(|t| t.id == id)
            };
            names.iter().find(is_it).unwrap().to_string()
        });
        (found, names.collect())
    }

    /// 500 users with 40 orders each, which have two items each. `plans` and `notes` have no index
    /// besides the primary key.
    fn shop(store: &KvistStore) -> Session {
        let mut s = session(store);
        s.execute_sql(
            "CREATE TABLE users (id INT PRIMARY KEY, email TEXT UNIQUE, status TEXT, plan_id INT);
             CREATE TABLE orders (id INT PRIMARY KEY, user_id INT, at INT, total INT);
             CREATE TABLE items (id INT PRIMARY KEY, order_id INT, sku INT);
             CREATE TABLE projects (id INT PRIMARY KEY, slug TEXT);
             CREATE TABLE members (project_id INT, user_id INT, PRIMARY KEY (project_id, user_id));
             CREATE TABLE plans (id INT PRIMARY KEY, name TEXT);
             CREATE TABLE notes (id INT PRIMARY KEY, order_id INT);
             INSERT INTO users SELECT i, 'u' || i, CASE WHEN i % 5 < 2 THEN 'active' ELSE 'x' || i END,
                 i % 50 FROM generate_series(1, 500) i;
             INSERT INTO orders SELECT i, 1 + i % 500, i / 100, i % 7 FROM generate_series(1, 20000) i;
             INSERT INTO items SELECT i, 1 + i % 20000, i % 1000 FROM generate_series(1, 40000) i;
             INSERT INTO projects SELECT i, 'p' || i FROM generate_series(1, 5000) i;
             INSERT INTO members SELECT i, 1 + (i + k) % 500 FROM generate_series(1, 5000) i,
                 generate_series(1, 3) k;
             INSERT INTO plans SELECT i, 'plan ' || i FROM generate_series(0, 49) i;
             INSERT INTO notes SELECT i, i FROM generate_series(1, 20000) i;
             CREATE INDEX ON orders (user_id); CREATE INDEX ON items (order_id);
             CREATE INDEX ON items (sku); CREATE INDEX ON members (user_id);
             CREATE INDEX ON users (status); CREATE INDEX ON users (plan_id)",
        )
        .unwrap();
        s
    }

    #[test]
    fn a_filter_on_a_later_table_leaves_few_rows_to_read() {
        let mut s = shop(&store());
        // This is what it saves.
        OFF.set(true);
        let sql = "SELECT * FROM orders o JOIN users u ON u.id = o.user_id WHERE u.email = 'u5'";
        assert_eq!(reads(&mut s, sql).1[0], "orders");
        OFF.set(false);
        for (from, most, scanned) in [
            (
                "orders o JOIN users u ON u.id = o.user_id WHERE u.id = 5",
                50,
                &[][..],
            ),
            (
                "orders o JOIN users u ON u.id = o.user_id WHERE u.email = 'u5'",
                50,
                &[],
            ),
            (
                "orders o JOIN users u ON u.id = o.user_id AND u.email = 'u5'",
                50,
                &[],
            ),
            (
                "orders JOIN users ON users.id = user_id WHERE email = 'u5'",
                50,
                &[],
            ),
            (
                "orders o, users u WHERE u.id = o.user_id AND u.email = 'u5'",
                50,
                &[],
            ),
            (
                "orders o JOIN users u ON u.id = o.user_id LEFT JOIN notes n ON n.id = o.id
                 WHERE u.email = 'u5'",
                100,
                &[],
            ),
            (
                "items i JOIN orders o ON o.id = i.order_id JOIN users u ON u.id = o.user_id
                 WHERE u.email = 'u5'",
                130,
                &[],
            ),
            (
                "items i, orders o, users u
                 WHERE o.id = i.order_id AND u.id = o.user_id AND u.email = 'u5'",
                130,
                &[],
            ),
            // One user has several rows in the next table.
            (
                "projects p JOIN members m ON m.project_id = p.id JOIN users u ON u.id = m.user_id
                 WHERE u.email = 'u5'",
                70,
                &[],
            ),
            // The same table twice
            (
                "orders a JOIN orders b ON b.user_id = a.user_id WHERE b.id = 7",
                50,
                &[],
            ),
            (
                "users a JOIN users b ON b.plan_id = a.plan_id AND b.email = 'u7'",
                20,
                &[],
            ),
            // The first table has no index on the column.
            (
                "notes n JOIN orders o ON o.id = n.order_id WHERE o.id = 7",
                2,
                &["notes"],
            ),
            // The filter has no index.
            (
                "users u JOIN plans p ON p.id = u.plan_id WHERE p.name = 'plan 7'",
                20,
                &["plans"],
            ),
            (
                "orders o JOIN users u ON u.id = o.user_id WHERE lower(u.email) = 'u5'",
                50,
                &["users"],
            ),
            (
                "orders o, users u WHERE u.id = o.user_id AND u.email ILIKE '%U55'",
                50,
                &["users"],
            ),
            // A key of the first table finds few rows, so the filter does not have to.
            (
                "orders o JOIN users u ON u.id = o.user_id WHERE o.user_id = 4 AND lower(u.email) = 'u4'",
                50,
                &[],
            ),
            (
                "orders o JOIN users u ON u.id = o.user_id WHERE o.user_id = 4 AND o.id::text ILIKE '%3'",
                50,
                &[],
            ),
            // Nothing is found, so nothing else is read.
            (
                "orders o JOIN users u ON u.id = o.user_id WHERE u.email = 'none'",
                0,
                &[],
            ),
            (
                "notes n JOIN users u ON u.id = n.id JOIN plans p ON p.id = u.plan_id
                 JOIN items i ON i.sku = n.id LEFT JOIN orders o ON o.id = n.id WHERE i.sku = -1",
                0,
                &[],
            ),
            // The first table has a filter as well.
            (
                "orders o JOIN users u ON u.id = o.user_id WHERE u.status = 'active' AND o.id = 7",
                2,
                &[],
            ),
            // The filter of the first table leaves so few rows that the others are not worth a scan.
            (
                "orders o JOIN users u ON u.id = o.user_id WHERE u.status = 'active' AND o.total = 9",
                0,
                &["orders"],
            ),
            // Too many rows have it. No table is read twice.
            (
                "orders o JOIN users u ON u.id = o.user_id WHERE u.status = 'active'",
                0,
                &["users", "orders"],
            ),
            // The table with the filter is about as large as the first one.
            (
                "orders o JOIN notes n ON n.id = o.id WHERE n.order_id = 7",
                0,
                &["orders", "notes"],
            ),
        ] {
            let sql = format!("SELECT * FROM {from}");
            let (found, tables) = reads(&mut s, &sql);
            assert!(found <= most, "found {found} rows: {sql}");
            assert_eq!(tables, scanned, "{sql}");
            assert_eq!(sorted(&mut s, &sql), usual(&mut s, &sql), "{sql}");
        }
    }

    /// How many rows another table may have to be read first if the first one has a filter that leaves
    /// more.
    #[test]
    fn the_narrower_of_two_filters_is_first() {
        let mut s = session(&store());
        // 800 orders have the same `at`, 20 the same `code`, and 40 items the same `sku`.
        s.execute_sql(
            "CREATE TABLE orders (id INT PRIMARY KEY, at INT, code INT, total INT);
             CREATE TABLE items (id INT PRIMARY KEY, order_id INT, sku INT, qty INT);
             CREATE TABLE notes (id INT PRIMARY KEY, sku INT);
             CREATE TABLE codes (id INT PRIMARY KEY, kind INT);
             INSERT INTO orders SELECT i, i / 800, i / 20, i % 7 FROM generate_series(1, 60000) i;
             INSERT INTO items SELECT i, 1 + i * 7919 % 60000, i / 40, i % 7
                 FROM generate_series(1, 60000) i;
             INSERT INTO notes SELECT i, i / 40 FROM generate_series(1, 5000) i;
             INSERT INTO codes SELECT i, i / 20 FROM generate_series(1, 3000) i;
             CREATE INDEX ON codes (kind); CREATE INDEX ON orders (at); CREATE INDEX ON orders (code);
             CREATE INDEX ON items (order_id); CREATE INDEX ON items (sku);
             CREATE INDEX ON notes (sku)",
        )
        .unwrap();
        let orders = "orders o JOIN items i ON i.order_id = o.id WHERE";
        let items = "items i JOIN orders o ON o.id = i.order_id WHERE";
        let notes = "orders o JOIN notes n USING (id) WHERE";
        let codes = "orders o JOIN codes k ON k.id = o.code WHERE";
        for (from, filter, found, scanned) in [
            // An item has one order. Without this, all orders are read.
            (orders, "o.total > 1 AND i.sku = 5", 80, &[][..]),
            (orders, "o.at > 5 AND i.sku = 5", 80, &[]),
            (orders, "o.at > 5 AND o.total > 1 AND i.sku = 5", 80, &[]),
            (orders, "o.total = -1 AND i.sku = 5", 80, &[]),
            (orders, "o.total = -1 AND i.id <= 120", 240, &[]),
            (notes, "o.total > 1 AND n.sku = 5", 80, &[]),
            // Finding 160 items and their orders would cost more than 234.
            (orders, "o.total = -1 AND i.sku < 4", 0, &["orders"]),
            (orders, "o.total = -1 AND i.id <= 220", 0, &["orders"]),
            // An index finds 800 orders.
            (orders, "o.at = 5 AND i.sku = 5", 80, &[]),
            (orders, "o.at = 5 AND o.total = -1 AND i.sku < 4", 800, &[]),
            // There are about as many items as orders.
            (items, "i.qty > 1 AND o.code IN (5, 6)", 80, &[]),
            (items, "i.qty = -1 AND o.code < 5", 0, &["items"]),
            // A code has 20 orders.
            (codes, "o.total = -1 AND k.kind = 5", 0, &["orders"]),
        ] {
            let sql = format!("SELECT * FROM {from} {filter}");
            let (by_key, tables) = reads(&mut s, &sql);
            assert_eq!(by_key, found, "{sql}");
            assert_eq!(tables, scanned, "{sql}");
            assert_eq!(sorted(&mut s, &sql), usual(&mut s, &sql), "{sql}");
        }
    }

    #[test]
    fn outer_joins_keep_their_rows() {
        let mut s = shop(&store());
        for from in [
            "orders o LEFT JOIN users u ON u.id = o.user_id AND u.email = 'u5'",
            "orders o LEFT JOIN users u ON u.id = o.user_id AND u.email = 'none' JOIN notes n ON n.id = o.id",
            "orders o RIGHT JOIN users u ON u.id = o.user_id AND o.id < 9 WHERE u.id < 9",
            "orders o FULL JOIN users u ON u.id = o.user_id AND u.email = 'u5'",
            "orders o JOIN users u ON u.id = o.user_id AND u.id = 5 RIGHT JOIN plans p ON p.id = o.id",
            "orders o LEFT JOIN users u ON u.id = o.user_id JOIN plans p ON p.id = u.plan_id AND p.id = 3",
            "orders o RIGHT JOIN users u ON u.id = o.id AND o.id < 9
             JOIN plans p ON p.id = u.plan_id AND p.id = 3 AND o.total IS NULL",
            "orders o RIGHT JOIN users u ON u.id = o.id AND o.id < 9 WHERE o.total IS NULL AND u.email = 'u5'",
            "users u LEFT JOIN orders o ON o.id = u.id AND o.id < 9
             JOIN plans p ON p.id = u.plan_id AND p.id = 3 AND o.total IS NULL",
            "users u LEFT JOIN orders o ON o.id = u.id AND o.id < 9 JOIN plans p ON p.id = u.plan_id
             WHERE o.total IS NULL AND p.id = 3",
        ] {
            let sql = format!("SELECT * FROM {from}");
            assert_eq!(sorted(&mut s, &sql), usual(&mut s, &sql), "{sql}");
        }
    }

    /// Pages with rows that tie fit together, also if only some of them stop early.
    #[test]
    fn pages_fit_together() {
        let mut s = shop(&store());
        s.execute_sql("CREATE INDEX ON orders (at)").unwrap();
        for (from, found) in [
            (
                "orders o JOIN users u ON u.id = o.user_id WHERE u.email = 'u5'",
                40,
            ),
            (
                "orders o JOIN users u ON u.id = o.user_id WHERE u.id < 4",
                120,
            ),
            (
                "orders o JOIN users u ON u.id = o.user_id WHERE u.id < 12",
                440,
            ),
            (
                "orders o JOIN users u ON u.id = o.user_id WHERE u.status = 'active'",
                8_000,
            ),
            (
                "orders o JOIN users u ON u.id = o.user_id JOIN plans p ON p.id = u.plan_id
                 WHERE p.name = 'plan 7'",
                400,
            ),
            (
                "orders o, users u WHERE u.id = o.user_id AND u.email = 'u5'",
                40,
            ),
            (
                "orders o JOIN items i ON i.order_id = o.id JOIN users u ON u.id = o.user_id
                 WHERE u.plan_id = 7",
                800,
            ),
        ] {
            for order in ["o.at DESC", "o.at", "o.total"] {
                let sql = format!("SELECT * FROM {from} ORDER BY {order} LIMIT");
                OFF.set(true);
                let all = rows(&mut s, &format!("{sql} 100000"));
                OFF.set(false);
                let all = all.unwrap();
                assert_eq!(all.len(), found, "{sql}");
                for (limit, offset) in [(20, 0), (20, 20), (20, 40), (7, 100), (300, 100)] {
                    let page = rows(&mut s, &format!("{sql} {limit} OFFSET {offset}")).unwrap();
                    let from = offset.min(found);
                    assert_eq!(page, all[from..found.min(from + limit)], "{sql} {offset}");
                }
            }
        }
    }

    #[test]
    fn rows_that_are_left_out_cause_no_errors() {
        let mut s = shop(&store());
        s.execute_sql(
            "UPDATE orders SET total = 0 WHERE user_id = 6;
             UPDATE users SET plan_id = 0 WHERE id = 6;
             INSERT INTO users VALUES (900, 'no orders', 'x900', 0)",
        )
        .unwrap();
        let from = "SELECT * FROM orders o JOIN users u ON u.id = o.user_id";
        for (filter, error) in [
            ("u.email = 'u5' AND 1 / (o.user_id - 6) < 9", None),
            ("u.email = 'u6' AND 1 / o.total < 9", Some("22012")),
            ("u.email = 'u6' AND 1 / u.plan_id < 9", Some("22012")),
            // This user is not in the result.
            ("u.email = 'no orders' AND 1 / u.plan_id < 9", None),
            ("u.email = 'u5' AND nothing = 1", Some("42703")),
            ("u.email = 'none' AND nothing = 1", Some("42703")),
            ("u.email = 'none' AND id = 1", Some("42702")),
            ("u.email = 'none' AND o.id = 'x'::text", Some("42883")),
        ] {
            let sql = format!("{from} WHERE {filter}");
            assert_eq!(sorted(&mut s, &sql).err().as_deref(), error, "{sql}");
        }
    }

    /// What was found has to be found again at the end of the transaction, also if that is nothing.
    #[test]
    fn changes_of_what_was_read_are_conflicts() {
        let store = store();
        let mut other = shop(&store);
        let from = "SELECT * FROM orders o JOIN users u ON u.id = o.user_id";
        for (filter, change, is_conflict) in [
            (
                "u.email = 'u5'",
                "UPDATE orders SET total = 100 WHERE id = 504",
                true,
            ),
            (
                "u.email = 'u5'",
                "INSERT INTO orders VALUES (90001, 5, 1, 1)",
                true,
            ),
            (
                "u.email = 'u5'",
                "UPDATE orders SET total = 100 WHERE id = 505",
                false,
            ),
            (
                "u.email = 'u5'",
                "UPDATE users SET plan_id = 9 WHERE id = 5",
                true,
            ),
            (
                "u.email = 'later'",
                "INSERT INTO users VALUES (901, 'later', '', 1)",
                true,
            ),
            (
                "u.email = 'never'",
                "INSERT INTO orders VALUES (90002, 6, 1, 1)",
                false,
            ),
        ] {
            let mut s = session(&store);
            s.execute_sql("BEGIN ISOLATION LEVEL SERIALIZABLE").unwrap();
            s.execute_sql(&format!("{from} WHERE {filter}")).unwrap();
            s.execute_sql("INSERT INTO plans SELECT max(id) + 1, '' FROM plans")
                .unwrap();
            other.execute_sql(change).unwrap();
            let res = s
                .execute_sql("COMMIT")
                .map_err(|e| e.sqlstate().to_string());
            assert_eq!(
                res.err().as_deref(),
                is_conflict.then_some("40001"),
                "{filter}: {change}"
            );
        }
    }

    /// `ON` only sees the tables up to its own. Other names in it are those of the query around it.
    #[test]
    fn conditions_in_on_do_not_mean_later_tables() {
        let mut s = session(&store());
        s.execute_sql(
            "CREATE TABLE a (id INT PRIMARY KEY, x INT); CREATE INDEX ON a (x);
             CREATE TABLE b (id INT PRIMARY KEY, y INT);
             CREATE TABLE c (id INT PRIMARY KEY, z INT);
             CREATE TABLE d (id INT PRIMARY KEY, x INT); CREATE INDEX ON d (x);
             INSERT INTO a VALUES (1, 1), (2, 2), (3, 3); INSERT INTO b VALUES (1, 1), (2, 2);
             INSERT INTO c VALUES (1, 1), (2, 2), (3, 3); INSERT INTO d VALUES (1, 7), (2, 8), (3, 9)",
        )
        .unwrap();
        // For the rows 1, 2 and 3 of `a o`, how many rows PostgreSQL 18 finds.
        for (from, counts) in [
            (
                "b JOIN c ON c.id = b.id AND o.x = 2 JOIN a o ON o.id = 1",
                [0, 2, 0],
            ),
            (
                "b JOIN c ON c.id = b.id AND c.id = o.x JOIN a o ON o.id = 1",
                [1, 1, 0],
            ),
            (
                "b JOIN c ON c.id = b.id AND b.id = o.x JOIN a o ON o.id < 3",
                [2, 2, 0],
            ),
            (
                "b JOIN c ON c.id = b.id AND x = 2 JOIN a i ON i.id = 1",
                [0, 2, 0],
            ),
            (
                "b JOIN c ON c.id = b.id AND x = 2 JOIN d ON d.id = 1",
                [0, 2, 0],
            ),
            (
                "b JOIN c ON b.id = x JOIN a i ON i.id = c.id AND i.id = 1",
                [1, 1, 0],
            ),
            (
                "b JOIN d USING (id) JOIN c ON c.id = b.id AND o.x = 2 JOIN a o ON o.id = 1",
                [0, 2, 0],
            ),
            (
                "b JOIN c ON c.id = b.id AND o.x = 2 JOIN w o ON o.id = 1",
                [0, 2, 0],
            ),
            (
                "b JOIN c ON c.id = b.id JOIN a o ON o.id = 1 WHERE o.x = 1",
                [2, 2, 2],
            ),
        ] {
            let with = "WITH w AS MATERIALIZED (SELECT * FROM a WHERE id < 3)";
            let count = format!("SELECT count(*) AS n FROM {from}");
            for sql in [
                format!("{with} SELECT o.id, ({count}) FROM a o"),
                format!("{with} SELECT o.id, l.n FROM a o CROSS JOIN LATERAL ({count}) l"),
            ] {
                let res = s.execute_sql(&format!("{sql} ORDER BY 1")).unwrap();
                let found = (res.last().unwrap().rows.iter()).map(|r| r[1].to_string());
                assert_eq!(
                    found.collect::<Vec<_>>(),
                    counts.map(|n| n.to_string()),
                    "{sql}"
                );
            }
            let sql = format!("{with} SELECT o.id FROM a o WHERE EXISTS (SELECT 1 FROM {from})");
            let found = counts.iter().filter(|n| **n > 0).count();
            assert_eq!(rows(&mut s, &sql).unwrap().len(), found, "{sql}");
        }
    }

    /// Calls give numbers below their argument.
    fn random() -> impl FnMut(usize) -> usize {
        let mut seed = 0x9E37_79B9_7F4A_7C15_u64;
        move |n| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed >> 20) as usize % n
        }
    }

    /// `ON` has names of a later table that the query around it has as well.
    #[test]
    fn random_names_in_on_mean_the_same() {
        let mut below = random();
        let mut with_rows = 0;
        for _ in 0..10 {
            let mut s = session(&store());
            for table in ["a", "b", "c", "d"] {
                let mut sql =
                    format!("CREATE TABLE {table} (id INT PRIMARY KEY, i INT, only_{table} INT);");
                if below(2) == 0 {
                    sql += &format!("CREATE INDEX ON {table} (i);");
                }
                for id in 0..12 {
                    let (i, only) = (below(12), below(4));
                    sql += &format!("INSERT INTO {table} VALUES ({id}, {i}, {only});");
                }
                s.execute_sql(&sql).unwrap();
            }
            for _ in 0..50 {
                let names = ["x", "y", "z", "w"];
                let tables = [0; 4].map(|_| ["a", "b", "c", "d"][below(4)]);
                let count = 3 + below(2);
                let same = 2 + below(count - 2);
                let (table, outer) = (tables[same], names[same]);
                let mut from = format!("{} x", tables[0]);
                for i in 1..count {
                    let (name, left) = (names[i], names[below(i)]);
                    from += &match below(8) {
                        0 if i == 1 => format!(" JOIN {} {name} USING (id)", tables[i]),
                        n => format!(
                            " {} {} {name} ON {name}.id = {left}.{}",
                            ["JOIN", "LEFT JOIN"][usize::from(n == 1)],
                            tables[i],
                            ["id", "i"][below(2)]
                        ),
                    };
                    if i < same && !from.ends_with(')') {
                        from += &match below(5) {
                            0 => format!(" AND {outer}.i < {}", below(12)),
                            1 => format!(" AND {outer}.id IN ({}, {})", below(12), below(12)),
                            2 => format!(" AND {outer}.i = {left}.id"),
                            3 => format!(" AND only_{table} = {}", below(4)),
                            _ => format!(" AND {outer}.id = {}", below(12)),
                        };
                    }
                }
                let filter = match below(3) {
                    0 => format!(" WHERE {outer}.id < {}", below(12)),
                    _ => String::new(),
                };
                let sql = match below(3) {
                    0 => format!(
                        "SELECT {outer}.id, (SELECT count(*) FROM {from}{filter}) FROM {table} {outer}"
                    ),
                    1 => format!(
                        "SELECT {outer}.id FROM {table} {outer}
                         WHERE EXISTS (SELECT 1 FROM {from}{filter})"
                    ),
                    _ => format!(
                        "SELECT {outer}.id, l.id FROM {table} {outer}
                         CROSS JOIN LATERAL (SELECT x.id FROM {from}{filter}) l"
                    ),
                };
                let found = sorted(&mut s, &sql);
                assert_eq!(found, usual(&mut s, &sql), "{sql}");
                with_rows += usize::from(found.is_ok_and(|rows| !rows.is_empty()));
            }
        }
        assert!(with_rows > 250, "only {with_rows} queries had rows");
    }

    #[test]
    fn random_joins_have_the_same_rows() {
        let mut below = random();
        // Many rows have equal values, some of them of another type.
        let columns: [(&str, &str, &[&str]); 4] = [
            ("i", "INT", &["0", "1", "2", "3", "4", "5", "6"]),
            ("n", "NUMERIC", &["0", "1.0", "1.5", "2.00", "3", "'NaN'"]),
            ("f", "FLOAT8", &["0", "'-0'", "1", "1.5", "2", "'NaN'"]),
            ("t", "TEXT", &["'a'", "'b'", "'c'", "'d'"]),
        ];
        FOUND.set(0);
        for _ in 0..25 {
            let mut s = session(&store());
            for table in ["a", "b", "c", "d"] {
                let types = columns.map(|(name, ty, _)| format!("{name} {ty}"));
                let mut sql = format!(
                    "CREATE TABLE {table} (id INT PRIMARY KEY, {});",
                    types.join(", ")
                );
                for (name, ..) in columns {
                    if below(2) == 0 {
                        sql += &format!("CREATE INDEX ON {table} ({name});");
                    }
                }
                for id in 0..[8, 50, 150][below(3)] {
                    let row = columns.map(|(_, _, values)| match below(8) {
                        0 => "NULL",
                        _ => values[below(values.len())],
                    });
                    sql += &format!("INSERT INTO {table} VALUES ({id}, {});", row.join(", "));
                }
                s.execute_sql(&sql).unwrap();
            }
            for _ in 0..60 {
                // The columns of the joins have few values, so most conditions are on `id` as well.
                let names = ["x", "y", "z", "w"];
                let tables = [0; 4].map(|_| ["a", "b", "c", "d"][below(4)]);
                let count = 2 + below(3);
                // Later tables are joined by `id`, so that there are never too many rows.
                let equal = |l: usize, r: usize, below: &mut dyn FnMut(usize) -> usize| {
                    let (a, b) = match below(5) {
                        0 if r == 1 => ("t", "t"),
                        1 if r == 1 => (["i", "n", "f"][below(3)], ["i", "n", "f"][below(3)]),
                        2 => ("id", ["i", "n", "f"][below(3)]),
                        3 => ("id", "id"),
                        _ => (["i", "n", "f"][below(3)], "id"),
                    };
                    let (l, r) = (names[l], names[r]);
                    match below(2) {
                        0 => format!("{l}.{a} = {r}.{b}"),
                        _ => format!("{r}.{b} = {l}.{a}"),
                    }
                };
                let filter = |t: &str, below: &mut dyn FnMut(usize) -> usize| match below(10) {
                    0 => format!("{t}.id = {}", below(70)),
                    1 => format!("{t}.id IN ({}, {})", below(70), below(70)),
                    2 => format!("{t}.t = 'b'"),
                    3 => format!("{t}.i = {}", below(8)),
                    4 => format!("{t}.n > 1.5"),
                    6 => format!("{t}.f IS NULL"),
                    7 => format!("coalesce({t}.i, 3) = 3"),
                    8 => format!("({t}.id IS NULL OR {t}.id < 9)"),
                    5 => format!("{t}.i + {t}.id = {}", below(20)),
                    _ => format!("{t}.id < {} AND {t}.f IS NOT NULL", below(30)),
                };
                let commas = below(4) == 0;
                let mut from = format!("{} x", tables[0]);
                let mut conditions = Vec::new();
                for i in 1..count {
                    let on = equal(below(i), i, &mut below);
                    let table = format!("{} {}", tables[i], names[i]);
                    if commas {
                        from += &format!(", {table}");
                        conditions.push(on);
                        continue;
                    }
                    let join =
                        ["JOIN", "JOIN", "JOIN", "JOIN", "LEFT JOIN", "RIGHT JOIN"][below(6)];
                    from += &match below(8) {
                        0 if i == 1 => format!(" {join} {table} USING (id)"),
                        1 => {
                            let more = filter(names[below(i + 1)], &mut below);
                            format!(" {join} {table} ON {on} AND {more}")
                        }
                        _ => format!(" {join} {table} ON {on}"),
                    };
                }
                for _ in 0..1 + below(2) {
                    conditions.push(filter(names[below(count)], &mut below));
                }
                let filters = conditions.join(" AND ");
                let sql = match below(8) {
                    0 => format!(
                        "SELECT o.id, (SELECT count(*) FROM {from} WHERE {filters} AND y.i = o.i)
                         FROM a o WHERE o.id < 20"
                    ),
                    1 => format!(
                        "WITH q AS (SELECT * FROM b WHERE id < {})
                         SELECT x.*, q.* FROM {from} JOIN q ON q.id = x.id WHERE {filters}",
                        below(20)
                    ),
                    _ => format!(
                        "SELECT {}.*, x.* FROM {from} WHERE {filters}",
                        names[count - 1]
                    ),
                };
                assert_eq!(sorted(&mut s, &sql), usual(&mut s, &sql), "{sql}");
                // The whole order, as rows can tie.
                let sql = format!(
                    "SELECT x.id, y.id FROM {from} WHERE {filters} ORDER BY x.id, y.id LIMIT 5"
                );
                if count == 2 {
                    assert_eq!(sorted(&mut s, &sql), usual(&mut s, &sql), "{sql}");
                }
            }
        }
        let found = FOUND.get();
        assert!(
            found > 300,
            "only {found} queries found the first table by another one"
        );
    }
}
