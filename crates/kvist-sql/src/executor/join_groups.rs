//! Aggregates and `GROUP BY` over a large join, without making the joined rows.
//!
//! The usual way joins all rows first and groups them after that, on one core. Here, the threads that
//! read the largest table look up its matches in hash tables of the others, and add them to the groups
//! right away. Each part of the table has its own groups, which are put together at the end in the order
//! of the table. So the result does not depend on which thread was faster.
//!
//! The usual way takes over whenever something is uncertain or fails, or takes too much memory.

use std::sync::atomic::Ordering::Relaxed;

use super::first_table::{and, max_lookup_cost};
use super::hashed_rows::{COUNTED_BYTES, Held, JOIN_MEMORY, NONE, allocated, key_size};
use super::parallel_filter::{ROW_COST, is_row_condition};
use super::select::{
    check_unambiguous, contains_srf, contains_window, has_grouping_funcs, resolve_group_by,
};
use super::stream::{Check, all_hold, mark_columns, only_needs_row, scan_error};
use super::stream_join::{
    JoinPlan, JoinTable, Matches, ROWS_PER_RESULT, Step, Steps, may_stream_join,
};
use super::*;

/// With fewer rows in the largest table, planning takes longer than what it saves.
const LEAST_ROWS: u64 = 2_000;

/// Into how many parts a long scan is cut, about.
const PARTS: usize = 8;

/// The threads look at how fast the groups grow for the first time after one in this many rows.
const FIRST_LOOK: usize = 32;

/// A part with fewer rows does not look at it.
const LEAST_ROWS_TO_LOOK: usize = 8_000;

/// How many rows of each part to look at before the scan.
const SAMPLED_ROWS: usize = 250;

/// The same to see whether a filter leaves almost none. The usual way is often fast then.
const FEW_SAMPLED_ROWS: usize = 64;

/// With fewer rows in the largest table, [`Session::has_many_groups`] is not worth it.
const ROWS_TO_SAMPLE: u64 = 100_000;

/// What to compute for each group.
struct Aggregate {
    /// `None` for `count(*)`.
    arg: Option<Check>,
    what: What,
}

enum What {
    /// `count`
    Rows,
    /// `sum` or `avg` of a column that only has whole numbers.
    Ints,
    Any(AggState),
}

/// One aggregate for all groups.
enum Totals {
    Rows(Vec<i64>),
    /// How many there are, and their sum.
    Ints(Vec<(i64, i128)>),
    Any(Vec<AggState>),
}

impl Totals {
    fn new(of: &Aggregate) -> Self {
        match of.what {
            What::Rows => Self::Rows(Vec::new()),
            What::Ints => Self::Ints(Vec::new()),
            What::Any(_) => Self::Any(Vec::new()),
        }
    }

    fn add_group(&mut self, of: &Aggregate) {
        match (self, &of.what) {
            (Self::Rows(all), _) => all.push(0),
            (Self::Ints(all), _) => all.push((0, 0)),
            (Self::Any(all), What::Any(state)) => all.push(state.clone()),
            (Self::Any(_), _) => {}
        }
    }

    /// What the groups take, without what [`held_by`] counts.
    fn size(&self) -> usize {
        match self {
            Self::Rows(all) => all.capacity() * size_of::<i64>(),
            Self::Ints(all) => all.capacity() * size_of::<(i64, i128)>(),
            Self::Any(all) => all.capacity() * size_of::<AggState>(),
        }
    }

    /// Add `row` to a group. Returns by how much more memory that takes, and by how much less.
    fn add(
        &mut self,
        group: usize,
        of: &Aggregate,
        row: &[Value],
        env: &RowEnv<'_>,
    ) -> SqlResult<(usize, usize)> {
        match self {
            Self::Rows(all) => {
                all[group] += match &of.arg {
                    None => 1,
                    Some((Some(CompiledExpr::Col(c)), _)) => {
                        i64::from(!row[*c].loaded()?.is_null())
                    }
                    Some(arg) => i64::from(!value_of(arg, row, env)?.is_null()),
                };
            }
            Self::Ints(all) => {
                let Some((Some(CompiledExpr::Col(c)), _)) = &of.arg else {
                    return Err(SqlError::internal("this is not a column"));
                };
                let (count, sum) = &mut all[group];
                match row[*c].loaded()? {
                    Value::Null => {}
                    Value::Int64(n) => (*count, *sum) = (*count + 1, *sum + i128::from(*n)),
                    _ => return Err(SqlError::internal("this is not a whole number")),
                }
            }
            Self::Any(all) => {
                let state = &mut all[group];
                let before = held_by(state)?;
                match &of.arg {
                    None => state.update(&Value::Int64(1))?,
                    Some((Some(CompiledExpr::Col(c)), _)) => state.update(row[*c].loaded()?)?,
                    Some(arg) => match arg.0.as_ref().and_then(|a| a.eval_i64(row)) {
                        Some(n) => state.update(&Value::Int64(n))?,
                        None => state.update(&value_of(arg, row, env)?)?,
                    },
                }
                return Ok((held_by(state)?, before));
            }
        }
        Ok((0, 0))
    }

    /// Add group `from` of `other`, which comes later in the table. Returns how much memory both had
    /// allocated that is free now.
    fn merge(&mut self, group: usize, other: &mut Self, from: usize) -> SqlResult<usize> {
        match (self, other) {
            (Self::Rows(all), Self::Rows(other)) => all[group] += other[from],
            (Self::Ints(all), Self::Ints(other)) => {
                all[group].0 += other[from].0;
                all[group].1 += other[from].1;
            }
            (Self::Any(all), Self::Any(other)) => {
                let other = std::mem::replace(&mut other[from], AggState::CountStar(0));
                let before = held_by(&all[group])? + held_by(&other)?;
                all[group].merge(other)?;
                return Ok(before.saturating_sub(held_by(&all[group])?));
            }
            _ => return Err(SqlError::internal("these are not the same aggregates")),
        }
        Ok(0)
    }

    /// The state of `call` for a group.
    fn take(&mut self, group: usize, call: &Expr) -> AggState {
        match self {
            Self::Rows(all) => AggState::CountStar(all[group]),
            Self::Ints(all) => AggState::of_ints(is_call(call, "avg"), all[group].0, all[group].1),
            Self::Any(all) => std::mem::replace(&mut all[group], AggState::CountStar(0)),
        }
    }
}

/// What the state of an aggregate has allocated. Only `min` and `max` keep a value that may be large.
fn held_by(state: &AggState) -> SqlResult<usize> {
    match state {
        AggState::Min(Some(v)) | AggState::Max(Some(v)) => {
            allocated(v).ok_or_else(|| SqlError::internal("the size of this value is not known"))
        }
        _ => Ok(0),
    }
}

fn is_call(expr: &Expr, of: &str) -> bool {
    matches!(expr, Expr::Function { name, .. } if name.eq_ignore_ascii_case(of))
}

/// An expression that the threads of a scan can compute. `None` for all others.
fn row_expr(e: &Expr, names: &[(Option<String>, String)], params: &[Value]) -> Option<Check> {
    let compiled = compile_expr(e, names, params).filter(|_| only_needs_row(e));
    (compiled.is_some() || is_row_condition(e, names)).then(|| (compiled, e.clone()))
}

fn value_of((compiled, expr): &Check, row: &[Value], env: &RowEnv<'_>) -> SqlResult<Value> {
    match compiled {
        Some(compiled) => compiled.eval_val(row),
        None => {
            let values = row;
            eval_expr(expr, &RowEnv { values, ..*env })
        }
    }
}

/// How to find the group of a joined row.
enum GroupBy {
    /// There is only one.
    All,
    /// It follows from the row of one joined table: the number of the group for each of its rows, and
    /// at the end for the NULLs of a `LEFT JOIN`.
    Row {
        step: usize,
        numbers: Vec<u32>,
        count: usize,
        /// Where the values for the select list are in a hashed row.
        kept: Vec<usize>,
    },
    /// The columns that the select list needs are those of the first row.
    Values { exprs: Vec<Check>, kept: Vec<usize> },
}

/// Finds a group.
enum Index {
    All,
    /// For each number, where the group is, and the reverse.
    Numbers(Vec<u32>, Vec<u32>),
    Keys(HashMap<HashableValue, u32>),
}

/// The groups of one part of the table, in the order of their first rows.
struct Groups {
    index: Index,
    len: usize,
    /// The first row of each group: the values that the select list needs, or the row of the joined
    /// table that has them.
    values: Vec<Value>,
    rows: Vec<u32>,
    totals: Vec<Totals>,
    /// What keys and values have allocated.
    allocated: usize,
}

impl Groups {
    fn new(by: &GroupBy, aggregates: &[Aggregate]) -> Self {
        Self {
            index: match by {
                GroupBy::All => Index::All,
                GroupBy::Row { count, .. } => Index::Numbers(vec![NONE; *count], Vec::new()),
                GroupBy::Values { .. } => Index::Keys(HashMap::new()),
            },
            len: 0,
            values: Vec::new(),
            rows: Vec::new(),
            totals: aggregates.iter().map(Totals::new).collect(),
            allocated: 0,
        }
    }

    fn size(&self) -> usize {
        let index = match &self.index {
            Index::All => 0,
            Index::Numbers(of, numbers) => (of.capacity() + numbers.capacity()) * size_of::<u32>(),
            // It has 1/8 more places than it says, and a byte for each.
            Index::Keys(keys) => {
                (keys.capacity() + keys.capacity() / 7) * (size_of::<(HashableValue, u32)>() + 1)
            }
        };
        index
            + self.values.capacity() * size_of::<Value>()
            + self.rows.capacity() * size_of::<u32>()
            + self.totals.iter().map(Totals::size).sum::<usize>()
            + self.allocated
    }

    /// What it takes for any number of groups.
    fn fixed_size(&self) -> usize {
        match &self.index {
            Index::Numbers(of, _) => of.capacity() * size_of::<u32>(),
            _ => 0,
        }
    }

    fn add_group(&mut self, aggregates: &[Aggregate]) -> usize {
        for (totals, of) in self.totals.iter_mut().zip(aggregates) {
            totals.add_group(of);
        }
        self.len += 1;
        self.len - 1
    }

    /// The group of the current match, whose row is in `row`.
    fn find(
        &mut self,
        by: &GroupBy,
        aggregates: &[Aggregate],
        matches: &Matches,
        row: &[Value],
        env: &RowEnv<'_>,
    ) -> SqlResult<usize> {
        match (by, &mut self.index) {
            (GroupBy::Row { step, numbers, .. }, Index::Numbers(places, known)) => {
                let found = matches.row_of(*step);
                let number = match found {
                    NONE => numbers[numbers.len() - 1],
                    row => numbers[row as usize],
                };
                let place = &mut places[number as usize];
                if *place != NONE {
                    return Ok(*place as usize);
                }
                *place = self.len as u32;
                known.push(number);
                self.rows.push(found);
            }
            (GroupBy::Values { exprs, kept }, Index::Keys(keys)) => {
                let key = group_key(exprs, row, env)?;
                if let Some(group) = keys.get(&key) {
                    return Ok(*group as usize);
                }
                self.allocated += key_size(&key);
                keys.insert(key, self.len as u32);
                for c in kept {
                    let value = row[*c].loaded()?;
                    self.allocated += allocated(value)
                        .ok_or_else(|| SqlError::internal("the size of this value is not known"))?;
                    self.values.push(value.clone());
                }
            }
            _ if self.len > 0 => return Ok(0),
            _ => {}
        }
        Ok(self.add_group(aggregates))
    }

    fn add(
        &mut self,
        group: usize,
        aggregates: &[Aggregate],
        row: &[Value],
        env: &RowEnv<'_>,
    ) -> SqlResult<()> {
        for (totals, of) in self.totals.iter_mut().zip(aggregates) {
            let (more, less) = totals.add(group, of, row, env)?;
            self.allocated = self.allocated + more - less;
        }
        Ok(())
    }

    /// Add the groups of the next part of the table.
    fn merge(
        &mut self,
        mut other: Self,
        aggregates: &[Aggregate],
        interrupt: &Interrupt,
    ) -> SqlResult<()> {
        // Its keys in the order of its groups.
        let mut keys: Vec<Option<HashableValue>> = Vec::new();
        if let Index::Keys(of) = &mut other.index {
            keys.resize_with(other.len, || None);
            for (key, group) in of.drain() {
                keys[group as usize] = Some(key);
            }
        }
        self.allocated += other.allocated;
        let kept = other.values.len().checked_div(other.len).unwrap_or(0);
        let mut values = other.values.into_iter();
        for from in 0..other.len {
            interrupt.tick()?;
            let first = values.by_ref().take(kept);
            let known = match (&mut self.index, &other.index) {
                (Index::Numbers(places, known), Index::Numbers(_, numbers)) => {
                    let place = &mut places[numbers[from] as usize];
                    let is_known = (*place != NONE).then_some(*place);
                    if is_known.is_none() {
                        *place = self.len as u32;
                        known.push(numbers[from]);
                        self.rows.push(other.rows[from]);
                    }
                    is_known
                }
                (Index::Keys(all), Index::Keys(_)) => {
                    let key = keys[from].take().unwrap_or(HashableValue::Null);
                    let size = key_size(&key);
                    match all.entry(key) {
                        Entry::Occupied(group) => {
                            // This part has them as well.
                            self.allocated -=
                                size + first.filter_map(|v| allocated(&v)).sum::<usize>();
                            Some(*group.get())
                        }
                        Entry::Vacant(new) => {
                            new.insert(self.len as u32);
                            self.values.extend(first);
                            None
                        }
                    }
                }
                _ => (self.len > 0).then_some(0),
            };
            let group = match known {
                Some(group) => group as usize,
                None => self.add_group(aggregates),
            };
            for (totals, other) in self.totals.iter_mut().zip(&mut other.totals) {
                self.allocated -= totals.merge(group, other, from)?;
            }
        }
        Ok(())
    }
}

fn group_key(exprs: &[Check], row: &[Value], env: &RowEnv<'_>) -> SqlResult<HashableValue> {
    let key = |expr: &Check| match expr {
        (Some(CompiledExpr::Col(c)), _) => Ok(HashableValue::from_value(row[*c].loaded()?)),
        expr => Ok(HashableValue::from_value(&value_of(expr, row, env)?)),
    };
    match exprs {
        [expr] => key(expr),
        exprs => (exprs.iter().map(key).collect::<SqlResult<_>>()).map(HashableValue::List),
    }
}

/// How many groups there will be after `all` rows, if there were `half` after half of the first `read`
/// rows and `now` after them.
fn expected_groups(read: usize, half: usize, now: usize, all: usize) -> f64 {
    let [read, half, now, all] = [read, half, now, all].map(|n| n as f64);
    // If each row has one of `of` groups by chance.
    let after = |rows: f64, of: f64| of * (1.0 - (-rows / of).exp());
    let (mut low, mut high) = (now.max(1.0), 1e12);
    for _ in 0..60 {
        let middle = (low * high).sqrt();
        match after(read, middle) < now {
            true => low = middle,
            false => high = middle,
        }
    }
    // Rows of the same group may come one after the other. Then there are always new ones.
    let by_chance = now - after(read / 2.0, low);
    let new = now - half;
    match new > 2.0 * by_chance {
        true => now + new / (read / 2.0) * (all - read),
        false => after(all, low),
    }
}

/// What one part of the scan has.
struct Part {
    /// The joined row, only with the columns that something needs.
    row: Vec<Value>,
    matches: Matches,
    groups: Groups,
    /// What of the groups was counted in [`Held`].
    counted: usize,
    read: usize,
    /// When to look at how the groups grow, and how many there were the last time.
    look_at: usize,
    before: usize,
}

/// The columns and rows of a result.
type Rows = (Vec<ColumnInfo>, Vec<Vec<Value>>);

impl Session {
    /// The result of `sel` if it groups the rows of a large join. `None` if it has to run as usual.
    #[inline(never)]
    pub(super) fn try_join_groups(
        &self,
        sel: &SelectStmt,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Option<Rows>> {
        #[cfg(test)]
        if tests::IS_OFF.get() {
            return Ok(None);
        }
        // This is before all other work, which a join of a few rows would notice.
        if self.needs_ctid.get()
            || self.is_tracking_reads()
            || !self.outer().is_empty()
            || !may_stream_join(&sel.from, &sel.joins)
            || !sel.is_plain_group_by()
            || has_grouping_funcs(sel)
            || self.finds_few_rows(sel, params)?
        {
            return Ok(None);
        }
        let run = || match self.join_groups(sel, params, ctes) {
            // The usual way tells what is wrong, if anything is.
            Err(e) => self.if_retry_may_help(e).map(|()| None),
            found => found,
        };
        // The select list may have effects, such as `nextval`. So it does not run again if it fails.
        self.try_plan(run)?
            .map(|found| self.rows_of_joined(found, params, ctes))
            .transpose()
    }

    fn rows_of_joined(
        &self,
        found: JoinGroups<'_>,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Rows> {
        let JoinGroups {
            sel,
            names,
            types,
            calls,
            kept,
            by,
            steps,
            mut groups,
            held: _held,
        } = found;
        let mut values = std::mem::take(&mut groups.values).into_iter();
        let width = kept.len();
        let rows = (0..groups.len).map(|group| {
            let row: Vec<Value> = match &by {
                GroupBy::Row { step, kept, .. } => match groups.rows[group] {
                    NONE => vec![Value::Null; width],
                    row => {
                        let row = steps.steps[*step].rows.row(row);
                        kept.iter().map(|c| row[*c].clone()).collect()
                    }
                },
                _ => values.by_ref().take(width).collect(),
            };
            let states = (groups.totals.iter_mut().zip(&calls))
                .map(|(totals, call)| totals.take(group, call))
                .collect();
            Ok((row, states))
        });
        let calls = (&calls[..], calls.len());
        let from = (&names[..], &types[..]);
        let (columns, rows) =
            self.rows_of_groups(&sel, calls, from, Some(&kept), rows, params, ctes)?;
        Ok((columns, apply_distinct(&sel, rows)))
    }

    fn join_groups<'s>(
        &self,
        sel: &'s SelectStmt,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Option<JoinGroups<'s>>> {
        let Some(tables) = self.tables_of_join(sel, ctes)? else {
            return Ok(None);
        };
        let Some(driving) = largest_table(&tables) else {
            return Ok(None);
        };
        // What the select list needs of a group.
        let mut own_exprs: Vec<&Expr> = Vec::new();
        for item in &sel.projection {
            match item {
                SelectItem::Expr { expr, .. } => own_exprs.push(expr),
                _ => return Ok(None),
            }
        }
        own_exprs.extend(&sel.having);
        let is_other = |e: &&Expr| contains_window(e) || contains_srf(e) || contains_subquery(e);
        if own_exprs.iter().any(is_other) {
            return Ok(None);
        }

        let Some(mut plan) = self.plan_join(sel, tables, driving, params, ctes)? else {
            return Ok(None);
        };
        plan.is_grouped = true;
        let table = &plan.tables[driving];
        let own = table.columns.clone();
        let (names, types) = (&plan.names[..], &plan.types[..]);
        sel.for_each_group_expr(&mut |e| own_exprs.push(e));
        for e in own_exprs {
            check_unambiguous(e, names)?;
        }
        let is_serializable =
            (self.tx.as_ref()).is_some_and(|tx| tx.isolation == IsolationLevel::Serializable);
        if is_serializable && !self.reads_all_rows(&plan, params)? {
            return Ok(None);
        }
        // With a `LEFT JOIN`, the plan does not know that `ON` alone may leave a few rows of a table.
        let on = plan.left_of_on();
        for (t, table) in plan.tables.iter().enumerate() {
            let of_table = on.iter().filter(|(of, _)| *of == t);
            let Some(condition) = of_table.map(|(_, c)| c.clone()).fold(None, and) else {
                continue;
            };
            match self.few_rows(table, Some(condition), params)? {
                Some((ScanPlan::SeqScan { .. }, _)) => {}
                Some(_) if !is_serializable => {}
                _ => return Ok(None),
            }
        }

        let resolved = self.resolve_select(sel, names, types, ctes)?;
        let sel = &*resolved;
        let group_by = resolve_group_by(sel, names)?;
        self.check_grouping(sel, &group_by, &group_by, &[], names, ctes)?;
        let mut calls: Vec<Expr> = Vec::new();
        for item in &sel.projection {
            if let SelectItem::Expr { expr, .. } = item {
                collect_aggregates(expr, &mut calls);
            }
        }
        if let Some(h) = &sel.having {
            collect_aggregates(h, &mut calls);
        }
        let env = RowEnv::empty(params, &self.branch);
        let mut aggregates = Vec::with_capacity(calls.len());
        for call in &calls {
            let Some(aggregate) = aggregate_of(call, (names, types), params, &env) else {
                return Ok(None);
            };
            aggregates.push(aggregate);
        }
        let mut exprs = Vec::with_capacity(group_by.len());
        for e in &group_by {
            match row_expr(e, names, params) {
                Some(expr) => exprs.push(expr),
                None => return Ok(None),
            }
        }
        // The conditions of the scan run on its threads.
        let own_names = &names[own.clone()];
        let conditions: Vec<Check> = (table.own.iter())
            .map(|c| (compile_expr(c, own_names, params), c.clone()))
            .collect();
        let may_run = |(compiled, c): &Check| compiled.is_some() || is_row_condition(c, names);
        if !plan.checks().chain(&conditions).all(may_run) {
            return Ok(None);
        }

        // The columns of the first row of a group that the select list uses.
        let mut with_calls = names.to_vec();
        with_calls.extend((0..calls.len()).map(|i| (None, placeholder("agg", i))));
        let mut kept = vec![false; with_calls.len()];
        let items = sel.projection.iter().filter_map(|item| match item {
            SelectItem::Expr { expr, .. } => Some(expr),
            _ => None,
        });
        for e in items.chain(&sel.having) {
            mark_columns(&rewrite_aggregates(e, &calls), &with_calls, &mut kept);
        }
        let kept: Vec<usize> = (0..names.len()).filter(|c| kept[*c]).collect();
        let mut grouped = vec![false; names.len()];
        (exprs.iter()).for_each(|(_, e)| mark_columns(e, names, &mut grouped));

        // Can the group be known from the row of one joined table?
        let is_of = |(at, columns): (usize, std::ops::Range<usize>)| {
            let twins = plan.twins(at);
            let is_in = |c: usize| columns.contains(&c) || twins.iter().any(|(l, _)| *l == c);
            let is_it =
                (0..names.len()).all(|c| !grouped[c] || is_in(c)) && kept.iter().all(|c| is_in(*c));
            is_it.then_some((at, twins))
        };
        let of_row = (grouped.contains(&true))
            .then(|| plan.columns_of_steps().enumerate().find_map(is_of))
            .flatten();

        let mut needed = plan.needed();
        for arg in aggregates.iter().filter_map(|a| a.arg.as_ref()) {
            mark_columns(&arg.1, names, &mut needed);
        }
        if of_row.is_none() {
            (exprs.iter()).for_each(|(_, e)| mark_columns(e, names, &mut needed));
            kept.iter().for_each(|c| needed[*c] = true);
        }
        if self.read_all_columns.get() {
            needed.fill(true);
        }
        let mut wanted = plan.wanted(&needed);
        (wanted.iter_mut().zip(&grouped)).for_each(|(w, used)| *w |= used);
        kept.iter().for_each(|c| wanted[*c] = true);
        #[cfg(test)]
        if let Some(name) = (self.forget_column.as_ref()).filter(|_| !self.read_all_columns.get()) {
            (wanted.iter_mut().zip(names)).for_each(|(w, (_, n))| *w &= n != name);
        }

        let condition = table.own.iter().cloned().fold(None, and);
        let range =
            self.primary_key_range((table.qual, &table.table), condition.as_ref(), params)?;
        let driving = Driving {
            table: table.table.clone(),
            range,
            rows: table.rows,
            own: own.clone(),
            wanted: wanted[own].to_vec(),
            condition,
            conditions,
        };
        // For a few rows, it is faster to look up those of the other tables.
        if !driving.conditions.is_empty() && !self.keeps_many(&driving, (names, types), params)? {
            return Ok(None);
        }
        for (t, rows) in plan.filtered_first() {
            if self.finds_few(t, rows, params)? {
                return Ok(None);
            }
        }
        if of_row.is_none() && self.has_many_groups(&driving, &exprs, (&kept, &aggregates))? {
            return Ok(None);
        }
        let held = Held::default();
        let (names, types) = (plan.names.clone(), plan.types.clone());
        let scratch: Vec<Value> = (plan.tables.iter())
            .flat_map(|t| row_not_loaded(t.table.id, t.table.columns.len()))
            .collect();
        for t in &plan.tables {
            self.with_view(|view| self.count_read(view, t.table.id, None))?;
        }
        let hashed = self.hash_tables(plan, (&mut needed, &wanted), params, &held)?;
        let Some(steps) = hashed else {
            return Ok(None);
        };
        let env = RowEnv {
            col_names: &names,
            types: &types,
            ..env
        };
        let by = match of_row {
            _ if exprs.is_empty() => GroupBy::All,
            None => GroupBy::Values {
                exprs,
                kept: kept.clone(),
            },
            Some((at, twins)) => {
                let (step, by) = (&steps.steps[at], (&exprs[..], &twins[..]));
                let Some((numbers, count)) = self.number_rows(step, by, &scratch, &env, &held)?
                else {
                    return Ok(None);
                };
                GroupBy::Row {
                    step: at,
                    numbers,
                    count,
                    kept: (kept.iter())
                        .map(|c| twins.iter().find(|(l, _)| l == c).map_or(c, |(_, r)| r))
                        .filter_map(|c| step.columns.iter().position(|s| s == c))
                        .collect(),
                }
            }
        };
        let what = (&by, &aggregates[..]);
        let groups = match steps.have_no_match() {
            true => Some(Groups::new(&by, &aggregates)),
            false => self.fold_groups(driving, &steps, what, &scratch, &env, &held)?,
        };
        let Some(mut groups) = groups else {
            return Ok(None);
        };
        // Without `GROUP BY`, there is one group even if there are no rows.
        if matches!(by, GroupBy::All) && groups.len == 0 {
            groups.add_group(&aggregates);
        }
        #[cfg(test)]
        tests::GROUPED.set(tests::GROUPED.get() + 1);

        Ok(Some(JoinGroups {
            sel: resolved,
            names,
            types,
            calls,
            kept,
            by,
            steps,
            groups,
            held,
        }))
    }

    /// Do the conditions on the largest table leave more than a few of its rows?
    fn keeps_many(
        &self,
        driving: &Driving,
        (names, types): (&[(Option<String>, String)], &[DataType]),
        params: &[Value],
    ) -> SqlResult<bool> {
        let of = driving.own.clone();
        let of = (&*driving.table, &names[of.clone()], &types[of]);
        let range = &driving.range;
        let parts = self.sample_filter(of, range, &driving.conditions, params, SAMPLED_ROWS)?;
        let read: usize = parts.iter().map(|p| p.0).sum();
        let kept: usize = parts.iter().map(|p| p.1).sum();
        // If they are all in one part, there may be only a few.
        let found_in = parts.iter().filter(|p| p.1 > 0).count();
        Ok(kept >= read / ROWS_PER_RESULT && found_in >= parts.len().min(2))
    }

    /// Does the filter of a joined table leave so few rows that the usual way looks up those of another
    /// one, which has `rows`?
    fn finds_few(&self, table: &JoinTable<'_>, rows: u64, params: &[Value]) -> SqlResult<bool> {
        // To read all of it does not take long, and then it is known.
        if table.rows < LEAST_ROWS_TO_LOOK as u64 {
            return Ok(false);
        }
        let names = column_bindings(&table.table, table.qual);
        let types = column_types(&table.table);
        let conditions: Vec<Check> = (table.own.iter())
            .map(|c| (compile_expr(c, &names, params), c.clone()))
            .collect();
        let condition = table.own.iter().cloned().fold(None, and);
        let range =
            self.primary_key_range((table.qual, &table.table), condition.as_ref(), params)?;
        let parts = self.sample_filter(
            (&table.table, &names, &types),
            &range,
            &conditions,
            params,
            FEW_SAMPLED_ROWS,
        )?;
        let read: usize = parts.iter().map(|p| p.0).sum();
        let kept: usize = parts.iter().map(|p| p.1).sum();
        let left = table.rows as f64 * (kept + 1) as f64 / (read + 1) as f64;
        let each = (rows as f64 / table.rows as f64).max(1.0);
        Ok(left * each <= max_lookup_cost(rows) as f64)
    }

    /// How many rows of each part were read, and how many of them meet the conditions.
    #[allow(clippy::type_complexity)]
    fn sample_filter(
        &self,
        (table, names, types): (&TableSchema, &[(Option<String>, String)], &[DataType]),
        range: &EncodedRange,
        conditions: &[Check],
        params: &[Value],
        rows: usize,
    ) -> SqlResult<Vec<(usize, usize)>> {
        let mut used = vec![false; names.len()];
        for (_, c) in conditions {
            mark_columns(c, names, &mut used);
        }
        let env = RowEnv {
            col_names: names,
            types,
            ..RowEnv::empty(params, &self.branch)
        };
        let interrupt = &*self.interrupt;
        self.sample(table, range, used, rows, |kept, row| {
            *kept += usize::from(match all_hold(conditions, row, &env) {
                Ok(is_kept) => is_kept,
                Err(e @ (SqlError::ColumnNotRead { .. } | SqlError::Store(_))) => return Err(e),
                // Maybe there is no match for it.
                Err(_) => {
                    interrupt.check()?;
                    true
                }
            });
            Ok(())
        })
    }

    /// Does nearly every row of the largest table have a group of its own, and are these too many? Then
    /// the scan would be in vain. Only known if the groups follow from that table alone.
    fn has_many_groups(
        &self,
        driving: &Driving,
        exprs: &[Check],
        (kept, aggregates): (&[usize], &[Aggregate]),
    ) -> SqlResult<bool> {
        let own = driving.own.clone();
        let mut used = vec![false; own.end];
        (exprs.iter()).for_each(|(c, _)| {
            if let Some(c) = c {
                c.mark_cols(&mut used)
            }
        });
        let is_known = |(c, _): &Check| matches!(c, Some(CompiledExpr::Col(c)) if own.contains(c));
        if exprs.is_empty()
            || !exprs.iter().all(is_known)
            || !kept.iter().all(|c| own.contains(c))
            || !driving.conditions.is_empty()
            || driving.rows < ROWS_TO_SAMPLE
        {
            return Ok(false);
        }
        let look = |keys: &mut Vec<HashableValue>, row: &[Value]| {
            let key = |(c, _): &Check| match c {
                Some(CompiledExpr::Col(c)) => {
                    Ok(HashableValue::from_value(row[*c - own.start].loaded()?))
                }
                _ => Err(SqlError::internal("this is not a column")),
            };
            keys.push(match exprs {
                [expr] => key(expr)?,
                exprs => HashableValue::List(exprs.iter().map(key).collect::<SqlResult<_>>()?),
            });
            Ok(())
        };
        let used = used.split_off(own.start);
        let parts = self.sample(&driving.table, &driving.range, used, SAMPLED_ROWS, look)?;
        let read: usize = parts.iter().map(|p| p.1.len()).sum();
        let bytes: usize = parts.iter().flat_map(|p| &p.1).map(key_size).sum();
        let found: HashSet<&HashableValue> = parts.iter().flat_map(|p| &p.1).collect();
        // If rows have one of `n` groups by chance, about `read * read / 2n` have one that was there.
        let again = (read - found.len()).max(1) as f64;
        let groups = (read as f64 * read as f64 / 2.0 / again).min(driving.rows as f64);
        let each = size_of::<(HashableValue, u32)>()
            + bytes / read.max(1)
            + kept.len() * size_of::<Value>()
            + aggregates.len() * size_of::<i64>();
        // They need more than this, as a hash table is never full.
        Ok(groups * each as f64 > JOIN_MEMORY.per_query.load(Relaxed) as f64)
    }

    /// Look at the first `rows` of each part of a table, as similar ones may be next to each other. Returns
    /// how many were read. Of a row, only the `used` columns are there.
    fn sample<T: Default + Send>(
        &self,
        table: &TableSchema,
        range: &EncodedRange,
        used: Vec<bool>,
        rows: usize,
        look: impl Fn(&mut T, &[Value]) -> SqlResult<()> + Sync,
    ) -> SqlResult<Vec<(usize, T)>> {
        let width = used.len();
        let columns = Columns::new(table.id, used);
        let shorten = |row: &mut ValueReader<'_>| columns.shorten(row);
        let decoder = RowDecoder::new(table);
        let [start, end] =
            [&range.0, &range.1].map(|k| k.as_ref().map(|k| self.scope_physical_key(k)));
        let share_state = thread_state::share();
        let new_part = || {
            share_state();
            (row_not_loaded(table.id, width), 0, T::default())
        };
        let read = |(row, read, found): &mut (Vec<Value>, usize, T), _: &[u8], raw: &[u8]| {
            decoder.decode_into_mask(raw, &columns.wanted, columns.end, row)?;
            *read += 1;
            look(found, row)?;
            Ok::<_, SqlError>(*read < rows)
        };
        // What a transaction has not committed does not matter here.
        let committed;
        let snapshot = match &self.tx {
            Some(tx) => &*tx.snapshot,
            None => {
                committed = self.statement_snapshot()?.0;
                &*committed
            }
        };
        let range = (start.as_deref(), end.as_deref());
        let parts =
            (snapshot.parallel_for_each_in_range(range, Some(&shorten), ROW_COST, new_part, read))
                .map_err(scan_error)?;
        Ok(parts.into_iter().map(|p| (p.1, p.2)).collect())
    }

    /// Would the usual way read all rows of each table, or a range of its primary key? For
    /// `SERIALIZABLE`, it matters what was read, as another transaction may write the rest.
    fn reads_all_rows(&self, plan: &JoinPlan<'_>, params: &[Value]) -> SqlResult<bool> {
        if plan.has_lookup_key() {
            return Ok(false);
        }
        for t in plan.tables.iter().filter(|t| !t.own.is_empty()) {
            let reads_all = match self.few_rows(t, None, params)? {
                Some((ScanPlan::SeqScan { .. }, _)) => true,
                Some((ScanPlan::IndexRangeScan { index, .. }, _)) => index.is_none(),
                _ => false,
            };
            if !reads_all {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// The number of the group for each row of `step` and for its NULLs, and how many groups there are.
    /// `None` if that takes too much memory.
    fn number_rows(
        &self,
        step: &Step,
        (exprs, twins): (&[Check], &[(usize, usize)]),
        scratch: &[Value],
        env: &RowEnv<'_>,
        held: &Held,
    ) -> SqlResult<Option<(Vec<u32>, usize)>> {
        let count = step.rows.len();
        if !held.add((count + 1) * size_of::<u32>()) {
            return Ok(None);
        }
        let mut groups: HashMap<HashableValue, u32> = HashMap::new();
        let mut numbers = Vec::with_capacity(count + 1);
        let mut row = scratch.to_vec();
        let (mut bytes, mut all_bytes) = (0, 0);
        for i in 0..count + usize::from(step.keeps_all) {
            self.interrupt.tick()?;
            for (place, &c) in step.columns.iter().enumerate() {
                match i < count {
                    true => row[c].clone_from(&step.rows.row(i as u32)[place]),
                    false => row[c] = Value::Null,
                }
            }
            for &(l, r) in twins {
                row[l] = row[r].clone();
            }
            let key = group_key(exprs, &row, env)?;
            let next = groups.len() as u32;
            let number = *groups.entry(key).or_insert_with_key(|key| {
                bytes += key_size(key) + 2 * size_of::<(HashableValue, u32)>();
                next
            });
            numbers.push(number);
            if bytes >= COUNTED_BYTES {
                all_bytes += bytes;
                if !held.add(std::mem::take(&mut bytes)) {
                    return Ok(None);
                }
            }
        }
        held.free(all_bytes);
        Ok(Some((numbers, groups.len())))
    }

    /// Read the largest table and put its rows with their matches in groups. `None` if that takes too much
    /// memory.
    fn fold_groups(
        &self,
        driving: Driving,
        steps: &Steps,
        (by, aggregates): (&GroupBy, &[Aggregate]),
        scratch: &[Value],
        env: &RowEnv<'_>,
        held: &Held,
    ) -> SqlResult<Option<Groups>> {
        let own = driving.own.clone();
        let own_env = RowEnv {
            col_names: &env.col_names[own.clone()],
            types: &env.types[own.clone()],
            ..*env
        };
        let mut columns = Columns::new(driving.table.id, driving.wanted.clone());
        if let Some(where_clause) = &driving.condition {
            columns = columns.with_filter(LazyFilter {
                where_clause,
                table: &driving.table,
                names: own_env.col_names,
                params: env.params,
                made: OnceLock::new(),
            });
        }
        let decoder = RowDecoder::new(&driving.table);
        let interrupt = &*self.interrupt;
        let too_large = || SqlError::internal("these groups take too much memory");
        // About how many rows a part has.
        let rows = match &driving.condition {
            None => driving.rows,
            Some(_) => {
                let (start, end) = (driving.range.0.as_deref(), driving.range.1.as_deref());
                self.with_view(|v| rough_size(v, start, end, FEW_PENDING_WRITES))?
            }
        };
        let rows = usize::try_from(rows).unwrap_or(usize::MAX) / PARTS;
        let most = JOIN_MEMORY.per_query.load(Relaxed) as f64;
        let tables = held.now();
        let new_part = || Part {
            row: scratch.to_vec(),
            matches: Matches::default(),
            groups: Groups::new(by, aggregates),
            counted: 0,
            read: 0,
            look_at: match rows >= LEAST_ROWS_TO_LOOK {
                true => rows / FIRST_LOOK,
                false => usize::MAX,
            },
            before: 0,
        };
        let read = |part: &mut Part, raw: &[u8]| {
            if part.read == part.look_at {
                let now = part.groups.len;
                if part.before > 0 && part.read < rows {
                    let groups = expected_groups(part.read, part.before, now, rows);
                    let fixed = part.groups.fixed_size() as f64;
                    let each = (part.groups.size() as f64 - fixed) / now as f64;
                    // The number of rows is an estimate, so this has to be clear.
                    if tables as f64 + (fixed + groups * each) * PARTS as f64 > most * 1.25 {
                        return Err(too_large());
                    }
                }
                (part.before, part.look_at) = (now, 2 * part.read);
            }
            part.read += 1;
            let own_row = &mut part.row[own.clone()];
            decoder.decode_into_mask(raw, &columns.wanted, columns.end, own_row)?;
            let failed = match all_hold(&driving.conditions, own_row, &own_env) {
                Ok(true) => false,
                Ok(false) => return Ok(()),
                Err(e @ (SqlError::ColumnNotRead { .. } | SqlError::Store(_))) => return Err(e),
                // Maybe there is no match for it.
                Err(_) => {
                    interrupt.check()?;
                    true
                }
            };
            part.matches.begin(failed);
            while part.matches.next(steps, &mut part.row, env, interrupt)? {
                let (groups, row) = (&mut part.groups, &part.row[..]);
                let (count, bytes) = (groups.len, groups.allocated);
                let group = groups.find(by, aggregates, &part.matches, row, env)?;
                groups.add(group, aggregates, row, env)?;
                if (count, bytes) != (groups.len, groups.allocated) {
                    let size = groups.size();
                    if size > part.counted + COUNTED_BYTES {
                        if !held.add(size - part.counted) {
                            return Err(too_large());
                        }
                        part.counted = size;
                    }
                }
            }
            Ok(())
        };
        // If one part fails, the others are of no use.
        let failure = OnceLock::new();
        let read = |part: &mut Part, raw: &[u8]| {
            if failure.get().is_some() {
                return Err(SqlError::internal("another thread has failed"));
            }
            read(part, raw).map_err(|e| {
                let _ = failure.set(e);
                SqlError::internal("this thread has failed")
            })
        };
        let parts = self.fold_keyed_range(
            driving.range,
            None,
            Some(&columns),
            ROW_COST,
            new_part,
            |part, _, raw| read(part, raw),
        );
        if let Some(e) = failure.into_inner() {
            return Err(e);
        }
        let mut parts = parts?.into_iter();
        let Some(first) = parts.next() else {
            return Ok(Some(Groups::new(by, aggregates)));
        };
        let (mut groups, mut counted) = (first.groups, first.counted);
        for part in parts {
            groups.merge(part.groups, aggregates, interrupt)?;
            // Only what is left of both parts counts.
            counted += part.counted;
            let size = groups.size();
            if size > counted && !held.add(size - counted) {
                return Ok(None);
            }
            held.free(counted.saturating_sub(size));
            counted = size;
        }
        Ok(Some(groups))
    }
}

/// The groups of a join, and what is needed to make rows of them.
struct JoinGroups<'s> {
    sel: Cow<'s, SelectStmt>,
    /// The columns of a joined row, and which of them `groups` have.
    names: Vec<(Option<String>, String)>,
    types: Vec<DataType>,
    kept: Vec<usize>,
    /// The aggregates.
    calls: Vec<Expr>,
    by: GroupBy,
    steps: Steps,
    groups: Groups,
    held: Held,
}

/// How to read the largest table.
struct Driving {
    table: Arc<TableSchema>,
    range: EncodedRange,
    /// Roughly how many it has.
    rows: u64,
    /// Where its columns are in a joined row, and which of them to read.
    own: std::ops::Range<usize>,
    wanted: Vec<bool>,
    condition: Option<Expr>,
    conditions: Vec<Check>,
}

/// The table to read: the largest one, or with a `LEFT JOIN` the first one if that is the largest.
fn largest_table(tables: &[JoinTable<'_>]) -> Option<usize> {
    // The first one of the same size.
    let largest = (0..tables.len()).max_by_key(|&t| (tables[t].rows, std::cmp::Reverse(t)))?;
    let has_left = tables.iter().any(|t| t.keeps_all);
    (tables[largest].rows >= LEAST_ROWS && (largest == 0 || !has_left)).then_some(largest)
}

/// `None` for those that the usual way has to compute.
fn aggregate_of(
    call: &Expr,
    (names, types): (&[(Option<String>, String)], &[DataType]),
    params: &[Value],
    env: &RowEnv<'_>,
) -> Option<Aggregate> {
    let Expr::Function {
        name,
        args,
        distinct: false,
        over: None,
        filter: None,
        order_by,
        function_id: None,
    } = call
    else {
        return None;
    };
    let is_known = ["count", "sum", "avg", "min", "max"].contains(&&*name.to_ascii_lowercase());
    if !is_known || !order_by.is_empty() || args.len() > 1 {
        return None;
    }
    let is_count = is_call(call, "count");
    let arg = match args.first() {
        None | Some(Expr::Wildcard) if is_count => None,
        None => return None,
        Some(arg) => Some(row_expr(arg, names, params)?),
    };
    let is_int = |c: &usize| {
        use DataType::{Int2, Int4, Int8};
        matches!(types[*c], Int2 | Int4 | Int8)
    };
    let what = match &arg {
        _ if is_count => What::Rows,
        Some((Some(CompiledExpr::Col(c)), _))
            if is_int(c) && !is_call(call, "min") && !is_call(call, "max") =>
        {
            What::Ints
        }
        _ => What::Any(make_agg_state(call, env)),
    };
    Some(Aggregate { arg, what })
}

#[cfg(test)]
#[path = "join_groups_tests.rs"]
mod tests;
