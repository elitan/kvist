//! Subqueries in expressions: what they need from around them, and their results.

use super::describe::Needs;
use super::exists::Exists;
use super::hashed_rows::{FastSet, PER_ALLOCATION, new_fast_set, set_bytes};
use super::in_lookup::InAsExists;
use super::known_sets::{Found, FoundKinds};
use super::outer_joins::Joins;
use super::*;
use crate::eval::{any_all_items, eval_any_all, eval_binary, volatile_calls};
use crate::numeric::PgNumeric;
use crate::vectorized::{ARRAY, INT, TEXT, UUID, kinds};

/// A subquery of the running statement.
pub(super) struct Subquery {
    /// `None` if only running it can tell.
    needs: Option<Needs>,
    /// It read the row it was run for. Then it does so for every row: up to there, all runs are
    /// the same.
    reads_row: bool,
    /// A value of that row chose what to read from an index.
    chooses_rows: bool,
    /// What the runs so far have read, if none of them needed an outer value to reject all rows.
    wasted: u64,
    /// This is so many that the next run should scan. If that needs no outer value, its result is
    /// the same for every row.
    scan_next: bool,
    /// Kept if it is the same for every row.
    result: Option<Arc<QueryResult>>,
    /// For `= ANY (ARRAY(...)::type)`: one row for each item of the array, or `None` for NULL. This is
    /// used in place of `result` then.
    items: Option<Option<Arc<QueryResult>>>,
    /// The `kinds` of all values in the first column of `result`.
    kinds: Option<u32>,
    /// `result` as the list of `IN`, with keys that are floats or not.
    lists: [Option<Arc<InList>>; 2],
    /// `result` as the list of `(a, b) IN`.
    row_lists: RowLists,
    /// Why it failed when it ran before a row needed it. The first one that does gets this.
    early_error: Option<SqlError>,
    /// Only for the subquery of an `EXISTS`.
    exists: Exists,
    /// Cached `EXISTS` rewrite for `x IN (SELECT ...)` in `WHERE`.
    in_exists: Option<Option<InAsExists>>,
    /// `EXISTS` runs this instead, which ends at the first row.
    first_row: Option<Arc<Query>>,
    joins: Joins,
    /// See `subquery_is_read_only`.
    is_read_only: Option<bool>,
}

/// How to run a subquery that has no result to reuse.
struct State {
    ignores_row: bool,
    reads_row: bool,
    chooses_rows: bool,
    /// Without using outer values to find rows in indexes.
    scans: bool,
    wasted: u64,
    /// See [`Exists::Runs`].
    counts_runs: bool,
    joins: Joins,
}

impl Subquery {
    fn state(&self) -> (State, Option<Arc<QueryResult>>) {
        let state = State {
            ignores_row: self.needs.as_ref().is_some_and(|n| !n.outer_row),
            reads_row: self.reads_row,
            chooses_rows: self.chooses_rows,
            scans: self.scan_next,
            wasted: self.wasted,
            counts_runs: matches!(self.exists, Exists::Runs { .. }),
            joins: self.joins.clone(),
        };
        (state, self.result.clone())
    }
}

/// Scanning fewer rows than this for nothing does not matter.
const FEW_ROWS: u64 = 1_000;
/// Reading a row from an index costs about as much as scanning this many.
const SCANNED_PER_INDEX_ROW: u64 = 10;

/// Decoding a table of the catalog takes about as long as looking at the names of this many.
const LOOKUPS_PER_DECODED_TABLE: u64 = 500;

/// How a subquery finds rows by outer values, and what that costs.
#[derive(Clone, Copy, Default)]
pub(super) struct IndexUse {
    /// It does not, for tables inside of this many outer rows.
    off_at: Option<usize>,
    /// Is it of interest what is read?
    counts: bool,
    /// What was read in the runs that needed no outer value, and in this one. The unit is a row of
    /// a scan.
    work: u64,
    /// How many rows the tables have that this run has read from.
    table_rows: u64,
    /// The rows for each of which an `EXISTS` runs, and at which of them it is. 0 if nobody knows.
    rows: u64,
    row: u64,
}

/// Outer rows whose values were filled into conditions. Whoever checks these does not know that the
/// values are from outside. So the result depends on the rows, unless one of the methods is called
/// that take `self`. It also does if that is skipped because of an error.
#[derive(Default)]
pub(super) struct OuterReads<'a>(RefCell<Vec<&'a OuterRow>>);

impl<'a> OuterReads<'a> {
    /// The value of a column of an enclosing query, from the innermost one that has it.
    pub(super) fn value(
        &self,
        outer: &'a [OuterRow],
        qual: Option<&str>,
        col: &str,
    ) -> Option<Value> {
        let matches = |(q, c): &(Option<String>, String)| {
            c.eq_ignore_ascii_case(col)
                && qual
                    .is_none_or(|qual| q.as_deref().is_some_and(|q| q.eq_ignore_ascii_case(qual)))
        };
        for row in outer.iter().rev() {
            let mut found = (row.names.iter().zip(&row.values)).filter(|(name, _)| matches(name));
            if let Some((_, value)) = found.next() {
                // An ambiguous name is not resolved here, and a column that was not read is not
                // NULL.
                if found.next().is_some() || value.loaded().is_err() {
                    return None;
                }
                self.0.borrow_mut().push(row);
                return Some(value.clone());
            }
        }
        None
    }

    pub(super) fn is_empty(&self) -> bool {
        self.0.borrow().is_empty()
    }

    /// Is there a row that the result is not yet known to depend on?
    pub(super) fn are_news(&self) -> bool {
        let is_new = |row: &&OuterRow| !row.was_read.get() && !row.chose_rows.get();
        self.0.borrow().iter().any(is_new)
    }

    pub(super) fn add(&self, other: Self) {
        self.0.borrow_mut().append(&mut other.0.take());
    }

    /// The values had no influence on the result, or it is noted elsewhere if they have.
    pub(super) fn not_used(self) {
        self.0.take();
    }

    /// The values decided which rows are left. A run that does not do this may still show that they
    /// are not needed.
    pub(super) fn chose_rows(self) {
        for row in self.0.take() {
            row.chose_rows.set();
        }
    }
}

impl Drop for OuterReads<'_> {
    fn drop(&mut self) {
        for row in self.0.take() {
            row.was_read.set();
        }
    }
}

#[inline]
fn norm_f64_bits(f: f64) -> u64 {
    let norm = match f {
        0.0 => 0.0,
        f if f.is_nan() => f64::NAN,
        f => f,
    };
    norm.to_bits()
}

/// Compact typed hash set for single-column `IN (SELECT ...)` and `EXISTS` probes.
pub(super) enum TypedSet {
    Empty,
    Int32s(FastSet<i32>),
    Int64s(FastSet<i64>),
    Floats(FastSet<u64>),
    Texts(FastSet<String>),
    Uuids(FastSet<[u8; 16]>),
    Any(JoinKeys, FastSet<HashableValue>),
}

impl TypedSet {
    /// Build a typed set from column 0 of `rows`, skipping NULLs. Returns `(set, has_null, mem)`.
    pub(super) fn build(
        rows: &[Vec<Value>],
        keys: JoinKeys,
        in_list_kinds: u32,
        interrupt: &Interrupt,
    ) -> SqlResult<(Self, bool, crate::memory::MemoryReservation)> {
        let mut mem = crate::memory::MemoryReservation::new();
        let tracking = crate::memory::is_tracking_active();
        let mut has_null = false;
        let init_cap = if tracking {
            rows.len().min(256)
        } else {
            rows.len()
        };
        if !keys.as_float() && in_list_kinds == 0 {
            has_null = rows.iter().any(|r| r[0].is_null());
            return Ok((Self::Empty, has_null, mem));
        }

        macro_rules! track_cap {
            ($set:expr, $last_cap:expr, $reserved:expr) => {
                if tracking {
                    let cap = $set.capacity();
                    if cap != $last_cap {
                        $last_cap = cap;
                        let bytes = set_bytes(&$set);
                        if bytes > $reserved {
                            mem.try_grow(bytes - $reserved)?;
                            $reserved = bytes;
                        }
                    }
                }
            };
        }

        if keys.as_float() {
            let mut set: FastSet<u64> = new_fast_set(init_cap);
            let (mut last_cap, mut reserved) = (0usize, 0usize);
            track_cap!(set, last_cap, reserved);
            let mut fallback = false;
            for r in rows {
                interrupt.tick()?;
                match &r[0] {
                    Value::Null => has_null = true,
                    Value::Float64(f) => {
                        set.insert(norm_f64_bits(*f));
                        track_cap!(set, last_cap, reserved);
                    }
                    Value::Int64(i) => {
                        set.insert(norm_f64_bits(*i as f64));
                        track_cap!(set, last_cap, reserved);
                    }
                    Value::Numeric(n) => {
                        set.insert(norm_f64_bits(n.to_f64()));
                        track_cap!(set, last_cap, reserved);
                    }
                    _ => {
                        fallback = true;
                        break;
                    }
                }
            }
            if !fallback {
                return Ok((Self::Floats(set), has_null, mem));
            }
            mem.clear();
            has_null = false;
        } else if in_list_kinds == INT {
            let all_i32 = rows.iter().all(|r| match &r[0] {
                Value::Int64(n) => i32::try_from(*n).is_ok(),
                _ => true,
            });
            if all_i32 {
                let mut set: FastSet<i32> = new_fast_set(init_cap);
                let (mut last_cap, mut reserved) = (0usize, 0usize);
                track_cap!(set, last_cap, reserved);
                for r in rows {
                    interrupt.tick()?;
                    match &r[0] {
                        Value::Null => has_null = true,
                        Value::Int64(n) => {
                            set.insert(*n as i32);
                            track_cap!(set, last_cap, reserved);
                        }
                        _ => {}
                    }
                }
                return Ok((Self::Int32s(set), has_null, mem));
            }
            let mut set: FastSet<i64> = new_fast_set(init_cap);
            let (mut last_cap, mut reserved) = (0usize, 0usize);
            track_cap!(set, last_cap, reserved);
            for r in rows {
                interrupt.tick()?;
                match &r[0] {
                    Value::Null => has_null = true,
                    Value::Int64(n) => {
                        set.insert(*n);
                        track_cap!(set, last_cap, reserved);
                    }
                    _ => {}
                }
            }
            return Ok((Self::Int64s(set), has_null, mem));
        } else if in_list_kinds == TEXT {
            let mut set: FastSet<String> = new_fast_set(init_cap);
            let (mut last_cap, mut reserved) = (0usize, 0usize);
            track_cap!(set, last_cap, reserved);
            for r in rows {
                interrupt.tick()?;
                match &r[0] {
                    Value::Null => has_null = true,
                    Value::Text(s) if !set.contains(s.as_str()) => {
                        let owned = s.clone();
                        let heap = if tracking {
                            owned.capacity() + PER_ALLOCATION
                        } else {
                            0
                        };
                        set.insert(owned);
                        track_cap!(set, last_cap, reserved);
                        if tracking {
                            mem.try_grow(heap)?;
                        }
                    }
                    _ => {}
                }
            }
            return Ok((Self::Texts(set), has_null, mem));
        } else if in_list_kinds == UUID {
            let mut set: FastSet<[u8; 16]> = new_fast_set(init_cap);
            let (mut last_cap, mut reserved) = (0usize, 0usize);
            track_cap!(set, last_cap, reserved);
            for r in rows {
                interrupt.tick()?;
                match &r[0] {
                    Value::Null => has_null = true,
                    Value::Uuid(u) => {
                        set.insert(*u.as_bytes());
                        track_cap!(set, last_cap, reserved);
                    }
                    _ => {}
                }
            }
            return Ok((Self::Uuids(set), has_null, mem));
        }

        let mut set: FastSet<HashableValue> = new_fast_set(init_cap);
        let (mut last_cap, mut reserved) = (0usize, 0usize);
        track_cap!(set, last_cap, reserved);
        for r in rows {
            interrupt.tick()?;
            match &r[0] {
                Value::Null => has_null = true,
                v => {
                    let k = keys.key(v);
                    let heap = if tracking {
                        crate::memory::estimate_hashable_bytes(&k)
                            .saturating_sub(size_of::<HashableValue>())
                    } else {
                        0
                    };
                    if set.insert(k) {
                        track_cap!(set, last_cap, reserved);
                        if tracking {
                            mem.try_grow(heap)?;
                        }
                    }
                }
            }
        }
        Ok((Self::Any(keys, set), has_null, mem))
    }

    /// Whether non-NULL value `v` is in this set.
    #[inline]
    pub(super) fn contains(&self, v: &Value) -> bool {
        match self {
            Self::Empty => false,
            Self::Int32s(set) => match v {
                Value::Int64(n) => i32::try_from(*n).is_ok_and(|k| set.contains(&k)),
                Value::Numeric(num) => num
                    .to_i64()
                    .ok()
                    .filter(|&i| PgNumeric::from_i64(i) == *num)
                    .and_then(|i| i32::try_from(i).ok())
                    .is_some_and(|k| set.contains(&k)),
                _ => false,
            },
            Self::Int64s(set) => match v {
                Value::Int64(n) => set.contains(n),
                Value::Numeric(num) => num
                    .to_i64()
                    .ok()
                    .filter(|&i| PgNumeric::from_i64(i) == *num)
                    .is_some_and(|i| set.contains(&i)),
                _ => false,
            },
            Self::Floats(set) => match v {
                Value::Float64(f) => set.contains(&norm_f64_bits(*f)),
                Value::Int64(i) => set.contains(&norm_f64_bits(*i as f64)),
                Value::Numeric(n) => set.contains(&norm_f64_bits(n.to_f64())),
                _ => false,
            },
            Self::Texts(set) => match v {
                Value::Text(s) => set.contains(s.as_str()),
                _ => false,
            },
            Self::Uuids(set) => match v {
                Value::Uuid(u) => set.contains(u.as_bytes()),
                _ => false,
            },
            Self::Any(keys, set) => set.contains(&keys.key(v)),
        }
    }
}

/// The hashed list of `x IN (SELECT ...)`.
pub(super) struct InList {
    values: TypedSet,
    has_null: bool,
    _mem: crate::memory::MemoryReservation,
}

impl InList {
    fn new(
        qr: &QueryResult,
        keys: JoinKeys,
        in_list_kinds: u32,
        interrupt: &Interrupt,
    ) -> SqlResult<Self> {
        let (values, has_null, _mem) = TypedSet::build(&qr.rows, keys, in_list_kinds, interrupt)?;
        Ok(Self {
            values,
            has_null,
            _mem,
        })
    }

    /// Whether `v`, which is not NULL, is in the list.
    #[inline]
    pub fn find(&self, v: &Value) -> Option<bool> {
        let found = self.values.contains(v);
        (found || !self.has_null).then_some(found)
    }
}

/// The hashed lists of `(a, b) IN (SELECT ...)`.
#[derive(Default)]
struct RowLists {
    /// The `kinds` of all values in each column.
    kinds: Vec<u32>,
    /// With the columns whose keys are floats.
    lists: Vec<(Vec<bool>, Arc<RowList>)>,
}

pub(super) struct RowList {
    keys: Vec<JoinKeys>,
    /// Those without NULL.
    rows: FastSet<Vec<HashableValue>>,
    with_null: FastSet<Vec<HashableValue>>,
    _mem: crate::memory::MemoryReservation,
}

impl RowList {
    fn new(qr: &QueryResult, keys: Vec<JoinKeys>, interrupt: &Interrupt) -> SqlResult<Self> {
        let tracking = crate::memory::is_tracking_active();
        let init_cap = if tracking {
            qr.rows.len().min(256)
        } else {
            qr.rows.len()
        };
        let mut new = Self {
            keys,
            rows: new_fast_set(init_cap),
            with_null: new_fast_set(0),
            _mem: crate::memory::MemoryReservation::new(),
        };
        for row in &qr.rows {
            interrupt.tick()?;
            let key = new.key(row);
            let bytes = if tracking {
                crate::memory::estimate_group_key_bytes(&key) + 8
            } else {
                0
            };
            let inserted = match row.iter().any(Value::is_null) {
                true => new.with_null.insert(key),
                false => new.rows.insert(key),
            };
            if inserted && tracking {
                new._mem.try_grow(bytes)?;
            }
        }
        Ok(new)
    }

    fn key(&self, row: &[Value]) -> Vec<HashableValue> {
        let values = row.iter().zip(&self.keys);
        values.map(|(v, keys)| keys.key(v)).collect()
    }

    /// Whether `wanted` is in the list. `None` if that depends on what a NULL stands for.
    pub fn find(&self, wanted: &[Value], interrupt: &Interrupt) -> SqlResult<Option<bool>> {
        let key = self.key(wanted);
        let has_null = wanted.iter().any(Value::is_null);
        if !has_null && self.rows.contains(&key) {
            return Ok(Some(true));
        }
        let rows = self.rows.iter().filter(|_| has_null);
        for row in self.with_null.iter().chain(rows) {
            interrupt.tick()?;
            let may_be_equal = |(a, b): (&HashableValue, &HashableValue)| {
                a == b || matches!((a, b), (HashableValue::Null, _) | (_, HashableValue::Null))
            };
            if key.iter().zip(row).all(may_be_equal) {
                return Ok(None);
            }
        }
        Ok(Some(false))
    }
}

impl Session {
    /// May outer values be used to leave out rows early?
    pub(super) fn may_use_outer(&self, outer: &[OuterRow]) -> bool {
        !outer.is_empty() && self.index_use.get().off_at != Some(outer.len())
    }

    /// Remember for the running subquery that it reads a table: all of it, or `index_rows`.
    pub(super) fn count_read(
        &self,
        view: &dyn KvView,
        table: u32,
        index_rows: Option<usize>,
    ) -> SqlResult<()> {
        #[cfg(test)]
        READS.with_borrow_mut(|reads| match index_rows {
            Some(n) => reads.0 += n,
            None => reads.1.push(table),
        });
        let mut index_use = self.index_use.get();
        if !index_use.counts {
            return Ok(());
        }
        let start = row_prefix(table);
        let size = view.kv_rough_size(Some(&start), next_prefix(&start).as_deref())?;
        // The lookup itself costs something too.
        index_use.work += index_rows.map_or(size, |n| (n as u64 + 1) * SCANNED_PER_INDEX_ROW);
        index_use.table_rows += size;
        self.index_use.set(index_use);
        Ok(())
    }

    /// The same for a catalog table of which outer values left out rows. That looks at the names of
    /// all `tables`. Without the values, each of them has to be decoded.
    pub(super) fn count_catalog_lookup(&self, tables: usize) {
        let mut index_use = self.index_use.get();
        index_use.work += tables as u64;
        index_use.table_rows += tables as u64 * LOOKUPS_PER_DECODED_TABLE;
        self.index_use.set(index_use);
    }

    /// `EXISTS` runs for each of these `rows`, and is at this one. What runs for the row does not see
    /// this.
    pub(super) fn set_current_row(&self, row: u64, rows: u64) {
        self.index_use.set(IndexUse {
            row,
            rows,
            ..self.index_use.get()
        });
    }

    /// For how many rows does `EXISTS` still run, if that is known?
    pub(super) fn rows_to_come(&self) -> u64 {
        let index_use = self.index_use.get();
        index_use.rows.saturating_sub(index_use.row)
    }

    /// Rows of the surrounding queries.
    pub(super) fn outer(&self) -> Arc<Vec<OuterRow>> {
        Arc::clone(&self.outer_scope.borrow())
    }

    /// Run `f` with one more surrounding row, inside the rows in `outer`. Also returns all these
    /// rows, which tell if `f` read them.
    pub(super) fn with_outer_row<T>(
        &self,
        outer: &[OuterRow],
        row: OuterRow,
        f: impl FnOnce() -> T,
    ) -> (T, Arc<Vec<OuterRow>>) {
        let mut stack = outer.to_vec();
        stack.push(row);
        let stack = Arc::new(stack);
        let before = self.outer_scope.replace(Arc::clone(&stack));
        let res = f();
        self.outer_scope.replace(before);
        for (row, copy) in outer.iter().zip(&*stack) {
            if copy.was_read.get() {
                row.was_read.set();
            }
            if copy.chose_rows.get() {
                row.chose_rows.set();
            }
        }
        (res, stack)
    }

    /// What earlier runs of a subquery told, or without any, its names.
    fn subquery_state(
        &self,
        sq: &Query,
        ctes: &CteMap,
    ) -> SqlResult<(State, Option<Arc<QueryResult>>)> {
        if let Some(known) = self.subqueries.borrow().get(&sq.id) {
            return Ok(known.state());
        }
        let new = Subquery {
            needs: self.query_needs(sq, ctes)?,
            reads_row: false,
            chooses_rows: false,
            wasted: 0,
            scan_next: false,
            result: None,
            items: None,
            kinds: None,
            lists: Default::default(),
            row_lists: Default::default(),
            early_error: None,
            exists: Exists::default(),
            in_exists: None,
            first_row: None,
            is_read_only: None,
            joins: Joins::default(),
        };
        let state = new.state();
        self.subqueries.borrow_mut().insert(sq.id, new);
        Ok(state)
    }

    /// Run a subquery used in an expression, once per statement if it ignores the outer row.
    pub(super) fn exec_subquery(
        &self,
        sq: &Query,
        env: &RowEnv<'_>,
        ctes: &CteMap,
    ) -> SqlResult<Arc<QueryResult>> {
        let state = match self.subquery_state(sq, ctes)? {
            (_, Some(qr)) => return Ok(qr),
            (state, None) => state,
        };
        if state.ignores_row {
            let mut subqueries = self.subqueries.borrow_mut();
            if let Some(e) = (subqueries.get_mut(&sq.id)).and_then(|s| s.early_error.take()) {
                return Err(e);
            }
            drop(subqueries);
            // Some fast scans only run without outer rows.
            let outer = self.outer_scope.take();
            let res = self.for_a_set(|| self.run_with_joins(sq, state.joins, env.params, ctes));
            self.outer_scope.replace(outer);
            let qr = Arc::new(res?);
            if let Some(entry) = self.subqueries.borrow_mut().get_mut(&sq.id) {
                entry.result = Some(Arc::clone(&qr));
            }
            return Ok(qr);
        }
        let row = OuterRow {
            names: env.col_names.to_vec(),
            values: env.values.to_vec(),
            types: env.types.to_vec(),
            was_read: WasRead::default(),
            chose_rows: WasRead::default(),
        };
        if state.reads_row {
            row.was_read.set();
        }
        if state.chooses_rows && !state.scans {
            row.chose_rows.set();
        }
        let calls = volatile_calls();
        let before = self.index_use.replace(IndexUse {
            off_at: state.scans.then_some(env.outer.len() + 1),
            counts: !state.reads_row && !state.scans || state.counts_runs,
            work: state.wasted,
            ..IndexUse::default()
        });
        let (res, rows) = self.with_outer_row(env.outer, row, || {
            self.run_with_joins(sq, state.joins, env.params, ctes)
        });
        let index_use = self.index_use.replace(before);
        // It may never get to where it needs an outer row, for example because WHERE left out all
        // rows before. Then the next run is the same.
        let is_pure = calls == volatile_calls();
        let was_read = rows.iter().any(|r| r.was_read.get());
        let chose_rows = rows.iter().any(|r| r.chose_rows.get());
        let mut subqueries = self.subqueries.borrow_mut();
        let entry = subqueries.get_mut(&sq.id);
        if state.scans && res.is_err() {
            // The index may leave out the rows that this fails for.
            if let Some(entry) = entry {
                entry.scan_next = false;
                entry.reads_row = true;
            }
            drop(subqueries);
            return self.exec_subquery(sq, env, ctes);
        }
        let qr = Arc::new(res?);
        if let Some(entry) = entry {
            let innermost = rows.last();
            let read = index_use.work.saturating_sub(state.wasted);
            entry.exists.add_run(is_pure, read, index_use.table_rows);
            // Do not scan twice.
            entry.reads_row = state.scans || innermost.is_some_and(|r| r.was_read.get());
            entry.chooses_rows = innermost.is_some_and(|r| r.chose_rows.get());
            entry.result = (is_pure && !was_read && !chose_rows).then(|| Arc::clone(&qr));
            if is_pure && !was_read {
                entry.wasted = index_use.work;
            }
            entry.scan_next = !entry.reads_row
                && is_pure
                && !was_read
                && entry.wasted >= index_use.table_rows.max(FEW_ROWS);
        }
        Ok(qr)
    }

    /// The result of a subquery that is the same for all rows, before it is known if a row needs it.
    /// `None` if it is not the same, or if running it for nothing could be noticed.
    pub(super) fn run_subquery_early(
        &self,
        sq: &Query,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Option<Arc<QueryResult>>> {
        let (state, known) = self.subquery_state(sq, ctes)?;
        if known.is_some() || !state.ignores_row {
            return Ok(known);
        }
        let has_failed = |s: &Subquery| s.early_error.is_some();
        if self.subqueries.borrow().get(&sq.id).is_some_and(has_failed)
            || !self.subquery_is_read_only(sq)?
        {
            return Ok(None);
        }
        let e = match self.exec_subquery(sq, &RowEnv::empty(params, &self.branch), ctes) {
            Ok(result) => return Ok(Some(result)),
            Err(e) => e,
        };
        if matches!(
            e,
            SqlError::ColumnNotRead { .. } | SqlError::Store(_) | SqlError::OutOfMemory(_)
        ) || matches!(e.sqlstate(), "40001" | "40P01")
        {
            return Err(e);
        }
        self.interrupt.check()?;
        if let Some(entry) = self.subqueries.borrow_mut().get_mut(&sq.id) {
            entry.early_error = Some(e);
        }
        Ok(None)
    }

    /// Let the next row that needs the subquery run it again.
    pub(super) fn forget_early_error(&self, sq: &Query) {
        if let Some(entry) = self.subqueries.borrow_mut().get_mut(&sq.id) {
            entry.early_error = None;
        }
    }

    /// The result of a subquery that has run, if it is the same for all rows.
    pub(super) fn known_result(&self, sq: &Query) -> Option<Arc<QueryResult>> {
        self.subqueries.borrow().get(&sq.id)?.result.clone()
    }

    /// [`Statement::is_read_only`] for a query and the views that it reads.
    pub(super) fn is_read_only_with_views(&self, query: &Query) -> SqlResult<bool> {
        let mut seen = HashSet::new();
        let mut queries = vec![query.clone()];
        while let Some(query) = queries.pop() {
            for (schema, name, as_of) in query.table_names() {
                // It could have been a view then.
                if as_of {
                    return Ok(false);
                }
                if let Some(view) = self.find_view(schema.as_deref(), &name)?
                    && seen.insert((view.schema, view.name))
                {
                    queries.push(view.query);
                }
            }
            if !Statement::Query(query).is_read_only() {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// May a condition that has subqueries be checked after others that leave out rows? Not if it does
    /// something for each row. The names in the subqueries have to be known.
    pub(super) fn subqueries_can_wait(
        &self,
        e: &Expr,
        names: &[(Option<String>, String)],
        ctes: &CteMap,
    ) -> SqlResult<bool> {
        if only_needs_row(e) {
            return Ok(has_names(e, names));
        }
        let all = |exprs: &[&Expr]| -> SqlResult<bool> {
            for e in exprs {
                if !self.subqueries_can_wait(e, names, ctes)? {
                    return Ok(false);
                }
            }
            Ok(true)
        };
        match e {
            Expr::Binary { left, right, .. } => all(&[left, right]),
            Expr::Unary { expr, .. } | Expr::IsNull { expr, .. } => all(&[expr]),
            Expr::Function { name, args, .. }
                if matches!(
                    name.as_str(),
                    crate::parser::COMPARE_ROWS | crate::parser::ROW | "__kvist_enum_rank"
                ) =>
            {
                for a in args {
                    if !self.subqueries_can_wait(a, names, ctes)? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            Expr::InSubquery { expr, subquery, .. } => {
                Ok(all(&[expr])? && self.subquery_can_wait(subquery, ctes)?)
            }
            Expr::Subquery(subquery) => self.subquery_can_wait(subquery, ctes),
            Expr::Exists { subquery, .. } => {
                self.exists_state(subquery, ctes)?;
                self.subquery_can_wait(subquery, ctes)
            }
            _ => Ok(false),
        }
    }

    fn subquery_can_wait(&self, sq: &Query, ctes: &CteMap) -> SqlResult<bool> {
        self.subquery_state(sq, ctes)?;
        self.subquery_is_read_only(sq)
    }

    /// [`Self::is_read_only_with_views`], which takes longer than some queries, once per statement.
    pub(super) fn subquery_is_read_only(&self, sq: &Query) -> SqlResult<bool> {
        let known = self.subqueries.borrow().get(&sq.id).map(|s| s.is_read_only);
        if let Some(Some(known)) = known {
            return Ok(known);
        }
        let is_read_only = self.is_read_only_with_views(sq)?;
        if let Some(entry) = self.subqueries.borrow_mut().get_mut(&sq.id) {
            entry.is_read_only = Some(is_read_only);
        }
        Ok(is_read_only)
    }

    /// True iff `query` and all views it reads are repeatable: read-only, no row locks, and no
    /// volatile or side-effecting calls (`pg_notify`, `pg_sleep`, `random`, UDFs, etc.).
    fn is_repeatable_with_views(&self, query: &Query) -> SqlResult<bool> {
        let mut seen = HashSet::new();
        let mut queries = vec![query.clone()];
        while let Some(query) = queries.pop() {
            if !query
                .with
                .iter()
                .all(|c| matches!(c.body, CteBody::Query(_)))
            {
                return Ok(false);
            }
            let Some(reads) = crate::ast::reads_if_repeatable(&query) else {
                return Ok(false);
            };
            for (schema, name, as_of) in reads {
                if as_of {
                    return Ok(false);
                }
                if let Some(view) = self.find_view(schema.as_deref(), &name)?
                    && seen.insert((view.schema, view.name))
                {
                    queries.push(view.query);
                }
            }
        }
        Ok(true)
    }

    /// True iff `expr` has no volatile/side-effecting calls, no non-`EXISTS` subqueries, and every
    /// `EXISTS` subquery (including views it reads) is repeatable without side effects.
    pub(super) fn all_exists_read_only(&self, expr: &Expr) -> SqlResult<bool> {
        match expr {
            Expr::Exists { subquery, .. } => self.is_repeatable_with_views(subquery),
            Expr::Subquery(_) | Expr::InSubquery { .. } => Ok(false),
            Expr::Function { name, .. } => {
                let bare = name.rsplit('.').next().unwrap_or(name);
                if crate::builtins::is_volatile_builtin(bare) || !crate::builtins::is_builtin(name)
                {
                    return Ok(false);
                }
                let mut ok = true;
                let mut err = None;
                select::for_each_child(expr, &mut |child| {
                    if ok && err.is_none() {
                        match self.all_exists_read_only(child) {
                            Ok(v) => ok = v,
                            Err(e) => err = Some(e),
                        }
                    }
                });
                if let Some(e) = err {
                    return Err(e);
                }
                Ok(ok)
            }
            _ => {
                let mut ok = true;
                let mut err = None;
                select::for_each_child(expr, &mut |child| {
                    if ok && err.is_none() {
                        match self.all_exists_read_only(child) {
                            Ok(v) => ok = v,
                            Err(e) => err = Some(e),
                        }
                    }
                });
                if let Some(e) = err {
                    return Err(e);
                }
                Ok(ok)
            }
        }
    }

    /// What is known about the subquery of an `EXISTS`. `None` if its result is known, or if it is
    /// the same for every row.
    pub(super) fn exists_state(&self, sq: &Query, ctes: &CteMap) -> SqlResult<Option<Exists>> {
        let is_new = !self.subqueries.borrow().contains_key(&sq.id);
        let (state, result) = self.subquery_state(sq, ctes)?;
        if state.ignores_row || result.is_some() {
            return Ok(None);
        }
        let mut subqueries = self.subqueries.borrow_mut();
        let Some(entry) = subqueries.get_mut(&sq.id) else {
            return Ok(None);
        };
        // Without the names, there is nothing to take apart.
        if is_new && entry.needs.is_some() {
            entry.exists = Exists::first();
        }
        Ok(Some(entry.exists.clone()))
    }

    /// The subquery of an `EXISTS` with a `LIMIT`, unless it has one.
    pub(super) fn first_row_of(&self, sq: &Query) -> Option<Arc<Query>> {
        // With `FOR UPDATE`, all rows are locked.
        if sq.limit.is_some() || sq.locking.is_some() {
            return None;
        }
        let names_exist = self.names_exist.get();
        let mut subqueries = self.subqueries.borrow_mut();
        let first_row = &mut subqueries.get_mut(&sq.id)?.first_row;
        let query = first_row.get_or_insert_with(|| {
            let mut q = sq.clone();
            q.limit = Some(Expr::Literal(Value::Int64(1)));
            // Replace trivially infallible projections (e.g. `SELECT *` or `SELECT col`) with
            // `SELECT 1` so index-only `EXISTS` does not fetch table rows just for projection.
            if q.order_by.is_empty()
                && q.offset.is_none()
                && let SetExpr::Select(sel) = &mut q.body
                && !sel.from.is_empty()
                && !sel.distinct
                && sel.distinct_on.is_empty()
                && sel.group_by.is_empty()
                && sel.having.is_none()
                && sel.joins.is_empty()
                && !has_aggregates(sel)
                && sel.projection.iter().all(|item| match item {
                    SelectItem::Wildcard => true,
                    SelectItem::QualifiedWildcard(_) => names_exist,
                    SelectItem::Expr { expr, .. } => match expr {
                        Expr::Literal(_) => true,
                        Expr::Identifier(_) => names_exist,
                        Expr::CompoundIdent(parts) => names_exist && parts.len() <= 2,
                        _ => false,
                    },
                })
            {
                sel.projection = vec![SelectItem::Expr {
                    expr: Expr::Literal(Value::Int64(1)),
                    alias: None,
                }];
            }
            Arc::new(q)
        });
        Some(Arc::clone(query))
    }

    pub(super) fn set_joins(&self, sq: &Query, joins: Joins) {
        if let Some(entry) = self.subqueries.borrow_mut().get_mut(&sq.id) {
            entry.joins = joins;
        }
    }

    pub(super) fn set_exists_state(&self, sq: &Query, state: Exists) {
        if let Some(entry) = self.subqueries.borrow_mut().get_mut(&sq.id) {
            entry.exists = state;
        }
    }

    pub(super) fn in_exists_plan(&self, sq: &Query) -> Option<Option<InAsExists>> {
        self.subqueries.borrow().get(&sq.id)?.in_exists.clone()
    }

    pub(super) fn set_in_exists_plan(&self, sq: &Query, plan: Option<InAsExists>) {
        if let Some(entry) = self.subqueries.borrow_mut().get_mut(&sq.id) {
            entry.in_exists = Some(plan);
        }
    }

    pub(super) fn has_subquery_entry(&self, sq: &Query) -> bool {
        self.subqueries.borrow().contains_key(&sq.id)
    }

    /// Whether `sq` already has a cached result, and whether it ignores the outer row (populates
    /// its entry if missing).
    pub(super) fn subquery_row_usage(&self, sq: &Query, ctes: &CteMap) -> SqlResult<(bool, bool)> {
        let (state, known) = self.subquery_state(sq, ctes)?;
        Ok((known.is_some(), state.ignores_row))
    }

    /// First column of a subquery's rows.
    pub(super) fn exec_array_subquery(
        &self,
        sq: &Query,
        env: &RowEnv<'_>,
        ctes: &CteMap,
    ) -> SqlResult<Value> {
        // This copies the whole list for every row.
        self.interrupt.check()?;
        let qr = self.exec_subquery(sq, env, ctes)?;
        check_columns(&qr, 1)?;
        let first = |r: &Vec<Value>| r.first().cloned().unwrap_or(Value::Null);
        Value::array(qr.rows.iter().map(first).collect())
    }

    /// `v = ANY (ARRAY(sq))`, or `v <> ALL (ARRAY(sq))` if `negated`.
    #[inline(never)]
    pub(super) fn eval_in_array(
        &self,
        v: Value,
        negated: bool,
        sq: &Query,
        env: &RowEnv<'_>,
        ctes: &CteMap,
    ) -> SqlResult<Value> {
        let qr = self.exec_subquery(sq, env, ctes)?;
        check_columns(&qr, 1)?;
        if self.kinds_of(sq, &qr) & ARRAY == 0 {
            // The same as `IN` and `NOT IN`.
            let found = self.find_in(&[v], sq, &qr)?;
            return Ok(found.map_or(Value::Null, |found| Value::Bool(found != negated)));
        }
        // This compares with the items of these arrays, and copies them all.
        self.interrupt.check()?;
        let op = match negated {
            true => BinaryOp::Neq,
            false => BinaryOp::Eq,
        };
        let items = qr.rows.iter().map(|r| r[0].clone()).collect();
        eval_any_all(op, negated, v, Value::array(items)?)
    }

    /// The same for an array that is made from the result of `sq` by casts, `right`.
    #[inline(never)]
    pub(super) fn eval_in_cast_array(
        &self,
        v: Value,
        negated: bool,
        (right, sq): (&Expr, &Query),
        env: &RowEnv<'_>,
        ctes: &CteMap,
    ) -> SqlResult<Value> {
        let known = |s: &Self| s.subqueries.borrow().get(&sq.id)?.items.clone();
        let items = match known(self) {
            Some(items) => items,
            None => {
                let list = self.eval_expr_full(right, env, ctes)?;
                let op = match negated {
                    true => BinaryOp::Neq,
                    false => BinaryOp::Eq,
                };
                let mut subqueries = self.subqueries.borrow_mut();
                let entry = (subqueries.get_mut(&sq.id)).filter(|s| s.result.is_some());
                let (Some(entry), Value::Array(_) | Value::Null) = (entry, &list) else {
                    drop(subqueries);
                    return eval_any_all(op, negated, v, list);
                };
                let items = any_all_items(list, v.data_type())?.map(|items| {
                    Arc::new(QueryResult {
                        rows: items.into_iter().map(|item| vec![item]).collect(),
                        ..QueryResult::empty("")
                    })
                });
                entry.items.insert(items).clone()
            }
        };
        let Some(items) = items else {
            return Ok(Value::Null);
        };
        let found = self.find_in(&[v], sq, &items)?;
        Ok(found.map_or(Value::Null, |found| Value::Bool(found != negated)))
    }

    /// The `kinds` of all values in the first column of `qr`, the result of `sq`.
    fn kinds_of(&self, sq: &Query, qr: &QueryResult) -> u32 {
        let all = || qr.rows.iter().fold(0, |all, r| all | kinds(&r[0]));
        match self.subqueries.borrow_mut().get_mut(&sq.id) {
            Some(entry) if entry.result.is_some() => *entry.kinds.get_or_insert_with(all),
            _ => all(),
        }
    }

    /// `(a, b) IN (sq)`, with the values of `a` and `b` in `wanted`. `None` is SQL's NULL.
    pub(super) fn is_in_subquery(
        &self,
        wanted: &[Value],
        sq: &Query,
        env: &RowEnv<'_>,
        ctes: &CteMap,
    ) -> SqlResult<Option<bool>> {
        let qr = self.exec_subquery(sq, env, ctes)?;
        check_columns(&qr, wanted.len())?;
        self.find_in(wanted, sq, &qr)
    }

    /// `is_in_subquery` for the result `qr` of `sq`.
    fn find_in(&self, wanted: &[Value], sq: &Query, qr: &QueryResult) -> SqlResult<Option<bool>> {
        if qr.rows.is_empty() {
            return Ok(Some(false));
        }
        if let [v] = wanted {
            if v.is_null() {
                return Ok(None);
            }
            if let Some(list) = self.in_list(sq, v)? {
                return Ok(list.find(v));
            }
        } else if let Some(list) = self.row_list(sq, wanted)? {
            return list.find(wanted, &self.interrupt);
        }
        self.interrupt.check()?;
        let mut unknown = false;
        for r in &qr.rows {
            self.interrupt.tick()?;
            let mut equal = Some(true);
            for (v, item) in wanted.iter().zip(r) {
                match eval_binary(BinaryOp::Eq, v.clone(), item.clone())?.as_bool()? {
                    Some(true) => {}
                    Some(false) => {
                        equal = Some(false);
                        break;
                    }
                    None => equal = None,
                }
            }
            match equal {
                Some(true) => return Ok(Some(true)),
                Some(false) => {}
                None => unknown = true,
            }
        }
        Ok((!unknown).then_some(false))
    }

    /// The list of a subquery that has run, for `wanted` and other values of the same kinds, which are
    /// not NULL.
    pub(super) fn list_for(
        &self,
        sq: &Query,
        wanted: &[Value],
    ) -> SqlResult<Option<(Vec<FoundKinds>, Found)>> {
        let found = match wanted {
            [v] => self.in_list(sq, v)?.map(Found::List),
            _ => self.row_list(sq, wanted)?.map(Found::Rows),
        };
        let subqueries = self.subqueries.borrow();
        let (Some(found), Some(entry)) = (found, subqueries.get(&sq.id)) else {
            return Ok(None);
        };
        let all = match wanted {
            [_] => entry.kinds.as_slice(),
            _ => &entry.row_lists.kinds[..],
        };
        let columns = (wanted.iter().zip(all))
            .map(|(v, all)| Some((*all, JoinKeys::for_kinds(kinds(v), *all).are_enough()?)))
            .collect::<Option<Vec<_>>>();
        Ok(columns.map(|columns| (columns, found)))
    }

    /// The hashed list of a subquery that is the same for every row. `None` means that `v` has to
    /// be compared one by one.
    fn in_list(&self, sq: &Query, v: &Value) -> SqlResult<Option<Arc<InList>>> {
        let mut subqueries = self.subqueries.borrow_mut();
        let Some(entry) = subqueries.get_mut(&sq.id) else {
            return Ok(None);
        };
        let items = entry.items.as_ref().and_then(Option::as_ref);
        let Some(qr) = items.or(entry.result.as_ref()) else {
            return Ok(None);
        };
        let in_list = *(entry.kinds)
            .get_or_insert_with(|| qr.rows.iter().fold(0, |all, r| all | kinds(&r[0])));
        let keys = JoinKeys::for_kinds(kinds(v), in_list);
        let Some(as_float) = keys.are_enough() else {
            return Ok(None);
        };
        let list = &mut entry.lists[usize::from(as_float)];
        if list.is_none() {
            *list = Some(Arc::new(InList::new(qr, keys, in_list, &self.interrupt)?));
        }
        Ok(list.clone())
    }

    /// Like `in_list`, for several columns.
    fn row_list(&self, sq: &Query, wanted: &[Value]) -> SqlResult<Option<Arc<RowList>>> {
        let mut subqueries = self.subqueries.borrow_mut();
        let Some(entry) = subqueries.get_mut(&sq.id) else {
            return Ok(None);
        };
        let Some(qr) = &entry.result else {
            return Ok(None);
        };
        let RowLists { kinds: all, lists } = &mut entry.row_lists;
        if all.is_empty() {
            all.resize(wanted.len(), 0);
            for row in &qr.rows {
                self.interrupt.tick()?;
                all.iter_mut()
                    .zip(row)
                    .for_each(|(all, v)| *all |= kinds(v));
            }
        }
        let keys = wanted.iter().zip(all.iter());
        let keys: Vec<JoinKeys> = keys
            .map(|(v, all)| JoinKeys::for_kinds(kinds(v), *all))
            .collect();
        let Some(as_float) = keys.iter().map(JoinKeys::are_enough).collect() else {
            return Ok(None);
        };
        if let Some((_, list)) = lists.iter().find(|(floats, _)| *floats == as_float) {
            return Ok(Some(list.clone()));
        }
        let list = Arc::new(RowList::new(qr, keys, &self.interrupt)?);
        lists.push((as_float, list.clone()));
        Ok(Some(list))
    }

    /// The `WITH` query `name` has new rows. Drop the results that were made with the old ones.
    pub(super) fn forget_subqueries_of_cte(&self, name: &str) {
        let name = name.to_ascii_lowercase();
        for s in self.subqueries.borrow_mut().values_mut() {
            if s.needs.as_ref().is_none_or(|n| n.ctes.contains(&name)) {
                s.result = None;
                s.items = None;
                s.early_error = None;
                s.kinds = None;
                s.lists = Default::default();
                s.row_lists = Default::default();
                s.in_exists = None;
                if let Exists::Hashed(_) = s.exists {
                    s.exists = Exists::first();
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::{Barrier, RwLock};

    use kvist_store::{SimIo, StoreConfig, SystemClock};

    use super::*;
    use crate::catalog::VIEW_LOADS;
    use crate::interrupt::ticks;
    use crate::parser::parse_one;

    fn session() -> Session {
        let io = || Arc::new(SimIo::new());
        let config = StoreConfig::default();
        let store = KvistStore::open_with_io(io(), io(), Arc::new(SystemClock), config).unwrap();
        Session::new(store, "main")
    }

    /// Comparing one by one would look at 9 million rows for each query.
    #[test]
    fn large_lists_are_hashed() {
        let mut s = session();
        s.execute_sql(
            "CREATE TABLE a (id INT PRIMARY KEY, n NUMERIC, f FLOAT8);
             INSERT INTO a SELECT g, g, g FROM generate_series(1, 3000) g",
        )
        .unwrap();
        for (condition, want) in [
            ("id IN (SELECT id + 1000 FROM a)", 2000),
            ("id NOT IN (SELECT id + 1000 FROM a)", 1000),
            ("id = ANY (SELECT id + 1000 FROM a)", 2000),
            ("id <> ALL (SELECT id + 1000 FROM a)", 1000),
            ("id IN (SELECT n + 1000 FROM a)", 2000),
            ("f IN (SELECT id + 1000 FROM a)", 2000),
            ("n NOT IN (SELECT f + 1000 FROM a)", 1000),
            ("id = ANY (ARRAY(SELECT id + 1000 FROM a))", 2000),
            ("id <> ALL (ARRAY(SELECT id + 1000 FROM a))", 1000),
            ("id = ANY (ARRAY(SELECT id + 1000 FROM a)::INT[])", 2000),
            (
                "id <> ALL ((SELECT array_agg(id + 1000) FROM a)::INT[])",
                1000,
            ),
            // No index has these.
            ("EXISTS (SELECT 1 FROM a b WHERE b.n = a.n + 1000)", 2000),
            (
                "NOT EXISTS (SELECT 1 FROM a b WHERE b.n = a.n + 1000)",
                1000,
            ),
            (
                "a.id > 5 AND EXISTS (SELECT 1 FROM a b WHERE b.n = a.n + 1000 AND b.f = a.f + 1000)",
                1995,
            ),
            // The first row is enough.
            ("EXISTS (SELECT 1 FROM a b WHERE b.n <> a.n)", 3000),
            ("(id, n) IN (SELECT id + 1000, n + 1000 FROM a)", 2000),
            ("(id, n) NOT IN (SELECT id + 1000, n + 1000 FROM a)", 1000),
            ("(f, id) IN (SELECT id + 1000, n + 1000 FROM a)", 2000),
            // Each row can only be equal to one that has a NULL.
            ("(id, n) NOT IN (SELECT id, NULLIF(n, 5) + 1 FROM a)", 2999),
            // Only the rows of the list tell whether the NULL matters, so the counter works.
            ("(id, NULLIF(id, id)) NOT IN (SELECT -id, id FROM a)", 3000),
        ] {
            let before = ticks();
            let sql = format!("SELECT count(*) FROM a WHERE {condition}");
            let res = s.execute_sql(&sql).unwrap();
            assert_eq!(res[0].rows[0][0], Value::Int64(want), "{sql}");
            let rows = ticks().wrapping_sub(before);
            assert_eq!(
                rows > 100_000,
                condition.contains("NULLIF(id"),
                "{sql}: {rows} rows"
            );
        }
    }

    /// Without the outer row, these joins find millions of rows.
    #[test]
    fn exists_does_not_join_everything() {
        let mut s = session();
        s.execute_sql(
            "CREATE TABLE a (id INT PRIMARY KEY);
             INSERT INTO a SELECT generate_series(1, 20);
             CREATE TABLE b (own INT, tag INT);
             INSERT INTO b SELECT g, g % 2 FROM generate_series(1, 3000) g",
        )
        .unwrap();
        for inner in [
            "FROM b x, b y WHERE x.own = a.id AND y.own = a.id",
            "FROM b x JOIN b y ON x.tag = y.tag WHERE x.own = a.id",
            "FROM b x, b y WHERE x.own = a.id AND x.own + y.own > 0",
            "FROM b x, LATERAL (SELECT 1 FROM b y WHERE y.tag = x.tag) z WHERE x.own = a.id",
        ] {
            let before = ticks();
            let sql = format!("SELECT count(*) FROM a WHERE EXISTS (SELECT 1 {inner})");
            let res = s.execute_sql(&sql).unwrap();
            assert_eq!(res[0].rows[0][0], Value::Int64(20), "{sql}");
            let rows = ticks().wrapping_sub(before);
            assert!(rows < 700_000, "{sql}: {rows} rows");
        }
    }

    /// Run `f` while so many scans of other threads are under way that no core is free.
    fn without_free_cores<T>(f: impl FnOnce() -> T) -> T {
        const SCANS: usize = 400;
        let other = session();
        other.store.put("main", "k", "v").unwrap();
        let (ready, done) = (Barrier::new(SCANS + 1), RwLock::new(()));
        std::thread::scope(|s| {
            let running = done.write().unwrap();
            for _ in 0..SCANS {
                s.spawn(|| {
                    let wait = |_: &mut (), _: &[u8], _: &[u8]| {
                        ready.wait();
                        drop(done.read());
                        Ok::<_, ()>(false)
                    };
                    let snapshot = other.store.read_branch("main").unwrap();
                    snapshot
                        .parallel_for_each_prefix(b"k", || (), wait)
                        .unwrap();
                });
            }
            ready.wait();
            let res = catch_unwind(AssertUnwindSafe(f));
            drop(running);
            res.unwrap()
        })
    }

    /// Without the outer row, a join may have to read a large table. That is not tried for a few rows.
    #[test]
    fn exists_does_not_scan_a_large_table_for_a_few_rows() {
        let mut s = session();
        s.execute_sql(
            "CREATE TABLE few (id INT PRIMARY KEY);
             INSERT INTO few SELECT i FROM generate_series(1, 500) i;
             CREATE TABLE kinds (id INT PRIMARY KEY, name TEXT);
             INSERT INTO kinds SELECT i, 'k' || i FROM generate_series(1, 10) i;
             CREATE TABLE large (id INT PRIMARY KEY, few_id INT, kind INT);
             INSERT INTO large SELECT i, i, 1 + i % 10 FROM generate_series(1, 60000) i;
             CREATE INDEX ON large (few_id)",
        )
        .unwrap();
        let sql = "SELECT count(*) FROM few f WHERE EXISTS (SELECT 1 FROM large l
                   JOIN kinds k ON k.id = l.kind WHERE l.few_id = f.id AND k.name LIKE 'k%')";
        FOLDED.take();
        let res = s.execute_sql(sql).unwrap();
        assert_eq!(res[0].rows[0][0].to_string(), "500");
        let folded = FOLDED.take();
        assert!(folded < 10_000, "went through {folded} rows");
    }

    /// The tags of all orders are read once, on several cores, to find the few orders with this tag.
    #[test]
    fn exists_with_a_join_finds_the_few_rows_that_match() {
        let mut s = session();
        s.execute_sql(
            "CREATE TABLE orders (id INT PRIMARY KEY);
             INSERT INTO orders SELECT i FROM generate_series(1, 100000) i;
             CREATE TABLE tags (id INT PRIMARY KEY, name TEXT);
             INSERT INTO tags SELECT i, 'tag-' || i FROM generate_series(1, 50) i;
             CREATE TABLE order_tags (order_id INT, tag_id INT);
             INSERT INTO order_tags SELECT i, 1 + i % 50 FROM generate_series(1, 100000) i;
             CREATE INDEX ON order_tags (tag_id)",
        )
        .unwrap();
        let sql = "SELECT count(*) FROM orders o WHERE EXISTS (SELECT 1 FROM order_tags ot
                   JOIN tags t ON t.id = ot.tag_id WHERE ot.order_id = o.id AND t.name = 'tag-7')";
        let mut run = || {
            let before = crate::interrupt::ticks();
            FOLDED.take();
            let res = s.execute_sql(sql).unwrap();
            assert_eq!(res[0].rows[0][0].to_string(), "2000");
            (crate::interrupt::ticks() - before, FOLDED.take())
        };
        let (steps, scanned) = run();
        assert!(steps < 50_000, "{steps} steps");
        // It also gives up as late, or not at all, if this thread does everything.
        assert_eq!(without_free_cores(run), (steps, scanned));
    }

    /// A search that may not pay off gives up after as many rows, however many threads there are.
    #[test]
    fn a_search_gives_up_as_early_with_one_thread() {
        let mut s = session();
        s.execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, a INT);
             INSERT INTO t SELECT i, i FROM generate_series(1, 20000) i",
        )
        .unwrap();
        let mut run = || {
            // How many scans of the table fit into the budget?
            [30_000, 70_000, 130_000].map(|scanned| {
                let mut scans = 0;
                let res = crate::interrupt::with_budget(5_000, scanned, || {
                    loop {
                        s.execute_sql("SELECT count(*) FROM t WHERE a > 5")?;
                        scans += 1;
                    }
                });
                let res: SqlResult<()> = res;
                assert!(res.unwrap_err().to_string().contains("too long"));
                scans
            })
        };
        let scans = run();
        assert!(
            scans[0] > 0 && scans[0] < scans[1] && scans[1] < scans[2],
            "{scans:?}"
        );
        assert_eq!(without_free_cores(run), scans);
    }

    /// An index finds 500 jobs, and no other condition holds for any of them. The subquery would go
    /// through far more rows, and nobody needs it.
    #[test]
    fn a_long_subquery_waits_for_a_row_that_an_index_finds() {
        let mut s = session();
        s.execute_sql(
            "CREATE TABLE jobs (id INT PRIMARY KEY, state INT, n INT);
             INSERT INTO jobs SELECT i, i % 40, 1 FROM generate_series(1, 20000) i;
             CREATE INDEX ON jobs (state);
             CREATE TABLE picks (id INT PRIMARY KEY, job INT, v INT);
             INSERT INTO picks SELECT i, i, 0 FROM generate_series(1, 20000) i",
        )
        .unwrap();
        for subquery in [
            "id IN (SELECT job FROM picks)",
            "id IN (SELECT p.job FROM picks p JOIN picks q ON q.id = p.job)",
            "id IN (SELECT p.job FROM picks p JOIN picks q ON q.id = p.job WHERE p.v + q.v = 0)",
            "EXISTS (SELECT 1 FROM picks p WHERE p.job = jobs.id)",
            "EXISTS (SELECT 1 FROM picks p JOIN picks q ON q.id = p.job WHERE p.job = jobs.id)",
        ] {
            let mut run = |n: u32| {
                let sql =
                    format!("SELECT count(*) FROM jobs WHERE state = 1 AND n = {n} AND {subquery}");
                let before = crate::interrupt::ticks();
                FOLDED.take();
                let res = s.execute_sql(&sql).unwrap();
                let steps = crate::interrupt::ticks() - before;
                (res[0].rows[0][0].clone(), steps, FOLDED.take())
            };
            let (count, steps, scanned) = run(2);
            assert_eq!(count, Value::Int64(0), "{subquery}");
            assert!(
                steps < 3_000 && scanned < 5_000,
                "{subquery}: {steps} steps, {scanned} rows scanned"
            );
            assert_eq!(run(1).0, Value::Int64(500), "{subquery}");
        }
    }

    /// No row of `a` asks for the rows of `b` that fail, whatever the error is.
    #[test]
    fn exists_does_not_fail_for_other_rows() {
        let mut s = session();
        s.execute_sql(
            "CREATE TABLE a (id INT PRIMARY KEY);
             INSERT INTO a SELECT generate_series(1, 40);
             CREATE TABLE b (own INT);
             INSERT INTO b SELECT generate_series(1, 60)",
        )
        .unwrap();
        for (inner, want) in [
            ("FROM b WHERE own = a.id AND 1 / (own - 50) < 1", 40),
            (
                "FROM b, generate_series(1, (own - 40) * 1000000000::BIGINT) g WHERE own = a.id",
                0,
            ),
        ] {
            let sql = format!("SELECT count(*) FROM a WHERE EXISTS (SELECT 1 {inner})");
            let res = s.execute_sql(&sql).unwrap();
            assert_eq!(res[0].rows[0][0], Value::Int64(want), "{sql}");
        }
    }

    /// Reading all rows of a frame for each row would look at 4 million rows or more.
    #[test]
    fn frames_that_move_read_each_row_a_few_times() {
        let mut s = session();
        s.execute_sql(
            "CREATE TABLE a (id INT PRIMARY KEY, n NUMERIC);
             INSERT INTO a SELECT g, g / 4.0 FROM generate_series(1, 20000) g",
        )
        .unwrap();
        for frame in [
            "ROWS BETWEEN 200 PRECEDING AND CURRENT ROW",
            "ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING",
            "ROWS BETWEEN 200 FOLLOWING AND UNBOUNDED FOLLOWING",
            "RANGE BETWEEN 200 PRECEDING AND 200 FOLLOWING",
            "GROUPS BETWEEN 5000 PRECEDING AND 5000 FOLLOWING",
        ] {
            for call in ["count(*)", "sum(id)", "avg(n)", "min(n)", "max(id)"] {
                let before = ticks();
                let sql = format!(
                    "SELECT count(x) FROM (SELECT {call} OVER (ORDER BY id {frame}) x FROM a) t"
                );
                s.execute_sql(&sql).unwrap();
                let rows = ticks().wrapping_sub(before);
                assert!(rows < 200_000, "{sql}: {rows} rows");
            }
        }
    }

    /// Looking for names, types and enums must not expand a view again for each time it is named.
    #[test]
    fn views_that_name_views_several_times_are_looked_up_once() {
        let mut s = session();
        s.execute_sql(
            "CREATE TYPE mood AS ENUM ('sad', 'ok');
             CREATE TABLE t (id INT PRIMARY KEY, m mood);
             CREATE VIEW v0 AS SELECT id, m FROM t;",
        )
        .unwrap();
        // One that reads itself, which only older versions let be made.
        let w = parse_one("SELECT x.id, x.m FROM w x, w y, w z").unwrap();
        let Statement::Query(query) = w else {
            panic!("not a query");
        };
        let w = ViewSchema {
            comment: None,
            column_comments: Default::default(),
            schema: "public".into(),
            name: "w".into(),
            query,
            triggers: Vec::new(),
            reads: None,
            has_offsets: false,
        };
        let key = view_catalog_key_in_schema("public", "w");
        s.store.put("main", key, to_json(&w).unwrap()).unwrap();
        for i in 1..=15 {
            let of = i - 1;
            let sql =
                format!("CREATE VIEW v{i} AS SELECT x.id, x.m FROM v{of} x, v{of} y, v{of} z");
            s.execute_sql(&sql).unwrap();
        }
        for view in ["w", "v15"] {
            let sql = format!("SELECT x.id, x.m FROM {view} x, {view} y ORDER BY x.m");
            let stmt = parse_one(&sql).unwrap();
            let Statement::Query(query) = &stmt else {
                panic!("{sql}");
            };
            let SetExpr::Select(sel) = &query.body else {
                panic!("{sql}");
            };
            let ctes = CteMap::new();
            let loads = |what: &str, f: &mut dyn FnMut()| {
                VIEW_LOADS.set(0);
                f();
                let n = VIEW_LOADS.get();
                // There are a few passes over up to 16 levels, not 3^15 views.
                assert!((1..=200).contains(&n), "{what} of {view}: {n} views loaded");
            };
            loads("columns", &mut || drop(s.describe(&stmt, &[])));
            loads("sources", &mut || drop(s.view_columns(query)));
            loads("names", &mut || drop(s.query_needs(query, &ctes)));
            loads("check", &mut || drop(s.check_statement(&stmt)));
            loads("enums", &mut || drop(s.with_enum_order(sel, &[], &ctes)));
            assert!(s.enums_of_views.borrow().is_none());
            // Both can be stopped.
            s.interrupt.start(1, 0, 0, 0);
            std::thread::sleep(std::time::Duration::from_millis(5));
            let code = |e: SqlError| e.sqlstate().to_string();
            assert_eq!(
                s.query_needs(query, &ctes).err().map(code).as_deref(),
                Some("57014")
            );
            assert_eq!(
                s.check_statement(&stmt).err().map(code).as_deref(),
                Some("57014")
            );
            let enums = s.with_enum_order(sel, &[], &ctes);
            assert_eq!(enums.err().map(code).as_deref(), Some("57014"));
            s.interrupt.finish();
        }
        // Running it stops at the first view that is too deep.
        let err = s.execute_sql("SELECT id FROM w").unwrap_err();
        assert_eq!(err.sqlstate(), "42P17");
    }

    /// The subqueries of a view are new ones each time the view is read.
    #[test]
    fn views_leave_no_results_behind() {
        let mut s = session();
        s.execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY);
             INSERT INTO t SELECT g FROM generate_series(1, 200) g;
             CREATE VIEW v AS SELECT id FROM t WHERE id IN (SELECT id FROM t);
             CREATE VIEW w AS SELECT id FROM v WHERE EXISTS (SELECT 1 FROM v);",
        )
        .unwrap();
        for (sql, rows) in [
            (
                "WITH RECURSIVE r (id) AS (SELECT 1 UNION ALL SELECT w.id FROM r JOIN w ON w.id = r.id + 1)
                 SELECT id FROM r",
                200,
            ),
            ("SELECT (SELECT max(id) FROM w WHERE w.id = t.id) FROM t", 200),
            ("SELECT id FROM t WHERE id IN (SELECT id FROM w)", 200),
        ] {
            // Not as a statement, because that clears everything at its end.
            let Ok(Statement::Query(query)) = parse_one(sql) else {
                panic!("{sql}");
            };
            s.subqueries.get_mut().clear();
            let res = s.exec_query(&query, &[], None).unwrap();
            assert_eq!(res.rows.len(), rows, "{sql}");
            let kept = s.subqueries.borrow().len();
            assert!(kept <= 1, "{sql}: {kept} results kept");
        }
    }
    /// Correlated `IndexCount`, index-end `min`/`max`, and `NOT EXISTS` in `ordered::run` avoid
    /// full table scans and match the general path (`DISABLE_STREAMING_AGG`) on every query.
    #[test]
    fn correlated_index_count_ends_and_ordered_exists_reads_and_offload() {
        let mut s = session();
        s.execute_sql(
            "CREATE TABLE users (id INT PRIMARY KEY);
             INSERT INTO users SELECT g FROM generate_series(1, 500) g;
             CREATE TABLE orders (id INT PRIMARY KEY, user_id INT, created_at INT);
             INSERT INTO orders
               SELECT (u.id - 1) * 20 + n, u.id, 1000 + n
               FROM users u, generate_series(1, 20) n
               WHERE u.id % 10 <> 0;
             CREATE INDEX idx_orders_user ON orders (user_id);
             CREATE INDEX idx_orders_user_created ON orders (user_id, created_at);
             ANALYZE users; ANALYZE orders;",
        )
        .unwrap();

        // 1. Correlated `max(created_at)` via `Ends` reads ~1 row per user instead of 20, and
        // matches `DISABLE_STREAMING_AGG`.
        let max_sql = "SELECT u.id, (SELECT max(o.created_at) FROM orders o WHERE o.user_id = u.id)
                       FROM users u WHERE u.id <= 50 ORDER BY u.id";
        READS.take();
        let fast_max = s.execute_sql(max_sql).unwrap();
        let (max_rows_read, max_full_scans) = READS.take();
        assert!(
            max_full_scans.is_empty(),
            "unexpected full scan: {max_full_scans:?}"
        );
        // 50 users (PK range) + <= 1 row per user in `Ends` = ~100 total (without Ends: >950).
        assert!(
            max_rows_read < 200,
            "correlated max(created_at) read {max_rows_read} rows, expected Ends fast path"
        );
        streaming_agg_tests::DISABLE_STREAMING_AGG.set(true);
        let slow_max = s.execute_sql(max_sql).unwrap();
        streaming_agg_tests::DISABLE_STREAMING_AGG.set(false);
        assert_eq!(fast_max[0].rows, slow_max[0].rows);

        // 2. Correlated `count(*)` matches `DISABLE_STREAMING_AGG`.
        let count_sql = "SELECT u.id, (SELECT count(*) FROM orders o WHERE o.user_id = u.id)
                         FROM users u WHERE u.id <= 50 ORDER BY u.id";
        let fast_cnt = s.execute_sql(count_sql).unwrap();
        streaming_agg_tests::DISABLE_STREAMING_AGG.set(true);
        let slow_cnt = s.execute_sql(count_sql).unwrap();
        streaming_agg_tests::DISABLE_STREAMING_AGG.set(false);
        assert_eq!(fast_cnt[0].rows, slow_cnt[0].rows);

        // 3. `NOT EXISTS ... ORDER BY u.id LIMIT 10` stops early in `ordered::run` without full
        // scanning `users` or `orders` (without PR 1 it full-scans both).
        let not_exists_sql =
            "SELECT u.id FROM users u WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.user_id = u.id)
             ORDER BY u.id LIMIT 10";
        READS.take();
        let ne_res = s.execute_sql(not_exists_sql).unwrap();
        let (ne_rows, ne_full_scans) = READS.take();
        assert_eq!(ne_res[0].rows.len(), 10);
        assert_eq!(ne_res[0].rows[0][0], Value::Int64(10));
        assert_eq!(ne_res[0].rows[9][0], Value::Int64(100));
        assert!(
            ne_full_scans.is_empty(),
            "NOT EXISTS + ORDER BY LIMIT full-scanned tables: {ne_full_scans:?}"
        );
        assert!(
            ne_rows < 250,
            "NOT EXISTS + ORDER BY LIMIT read {ne_rows} rows (expected ~100 users + ~90 probes)"
        );

        // 3b. Zero-match `NOT EXISTS ... LIMIT 20` bails out early (64 misses, not 640) before
        // falling back so zero-match scans stay within the 5% bar.
        let zero_match_sql = "SELECT u.id FROM users u
             WHERE u.id % 10 <> 0
               AND NOT EXISTS (SELECT 1 FROM orders o WHERE o.user_id = u.id)
             ORDER BY u.id LIMIT 20";
        READS.take();
        let zm_res = s.execute_sql(zero_match_sql).unwrap();
        let (zm_rows, _) = READS.take();
        assert!(zm_res[0].rows.is_empty());
        // `ordered::run` tries 65 rows (~65 outer + ~65 single-row inner probes = ~130) then gives
        // up and falls back to hashed/full scan (~500 outer + 0 per-row probes). Without the
        // growing waste cap it probed 640+ rows.
        assert!(
            zm_rows < 300,
            "zero-match NOT EXISTS probed too many rows before giving up: {zm_rows}"
        );

        // 4. `NeedsOffload` propagates unchanged through correlated IndexCount, Ends, and
        // ordered EXISTS without poisoning session state.
        for sql in [count_sql, max_sql, not_exists_sql] {
            let stmt = parse_one(sql).unwrap();
            let baseline = s.execute_stmt(&stmt, &[]).unwrap();
            let mut bailed = false;
            for every in 1..=25u64 {
                let _fault = kvist_store::enter_thread_inline_fault_inject(every);
                let _guard = kvist_store::enter_inline_guard();
                let res = s.execute_stmt(&stmt, &[]);
                drop(_guard);
                drop(_fault);
                if res.as_ref().is_err_and(SqlError::is_needs_offload) {
                    bailed = true;
                } else {
                    assert_eq!(res.unwrap().rows, baseline.rows, "{sql} every={every}");
                }
            }
            assert!(bailed, "expected NeedsOffload bail on {sql}");
            // Session stays clean after bailout.
            assert_eq!(s.execute_stmt(&stmt, &[]).unwrap().rows, baseline.rows);
        }
    }
}

#[cfg(test)]
thread_local! {
    /// How many rows were found by a key or in an index, and the tables that were read as a whole.
    pub(super) static READS: RefCell<(usize, Vec<u32>)> = const { RefCell::new((0, Vec::new())) };
    /// About how many rows scans on several cores went through.
    pub(super) static FOLDED: Cell<u64> = const { Cell::new(0) };
}
