//! Checking the `WHERE` of a scan while the table is read, on several cores.
//!
//! The usual way reads all rows into memory on one core, and checks them after that. Here each row
//! is checked by the thread that reads it, by the same code: the compiled expression if there is
//! one, or else the general interpreter. The threads know of the session only what
//! [`thread_state`] has, so a condition may only use the row, the parameters and the functions in
//! [`ROW_FUNCTIONS`].
//!
//! The usual way decides what fails: if there is an error for any row, it reads the table again. For
//! the tables of a join, see [`TableCheck`].

use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};

use super::known_sets::Check;
use super::levels::for_each_column;
use super::select::{column_of, for_each_child};
use super::stream::{holds, mark_columns};
use super::*;

/// How deep a condition may be nested, where a function counts as several levels. The stack of the
/// threads is much smaller than that of the session.
pub(super) const MAX_DEPTH: usize = 128;
const DEPTH_OF_FUNCTION: usize = 8;

/// Built-in functions that only look at their arguments. All others need the session, the clock or
/// a random number, do something, or return several rows. A test knows those by name, and fails for a
/// new function until it is put on one of the two sides.
#[rustfmt::skip]
const ROW_FUNCTIONS: &[&str] = &[
    "__kvist_compare_rows", "__kvist_distinct_from", "__kvist_enum_label", "__kvist_enum_rank",
    "__kvist_jsonpath", "__kvist_jsonpath_array",
    "__kvist_like_escape", "__kvist_not_distinct_from", "__kvist_row", "__kvist_similar_to",
    "__kvist_slice", "__kvist_to_char_float4", "__kvist_to_hex_int8", "__kvist_variadic",
    "_pg_char_max_length", "_pg_truetypid", "_pg_truetypmod",
    "abbrev", "abs", "array_append", "array_cat", "array_fill", "array_length", "array_lower",
    "array_position", "array_prepend", "array_remove", "array_replace", "array_to_string",
    "array_upper", "ascii", "btrim", "cardinality", "ceil", "ceiling", "char_length",
    "character_length", "coalesce", "concat", "concat_ws", "convert_from", "convert_to", "crypt",
    "date", "date_part", "date_trunc", "decode", "digest", "div", "encode", "extract", "family",
    "floor",
    "format", "get_byte", "greatest", "hashtext", "hashtextextended", "host", "hostmask", "initcap",
    "int2shl", "int2shr", "int4shl", "int4shr", "int8shl", "int8shr", "isfinite",
    "json_array_length", "json_build_array", "json_build_object", "json_extract_path",
    "json_extract_path_text", "json_strip_nulls", "json_typeof", "jsonb_array_length",
    "jsonb_build_array", "jsonb_build_object", "jsonb_extract_path", "jsonb_extract_path_text",
    "jsonb_path_exists", "jsonb_path_match", "jsonb_path_query_array", "jsonb_path_query_first",
    "jsonb_pretty",
    "jsonb_set", "jsonb_strip_nulls", "jsonb_typeof", "justify_days", "justify_hours",
    "justify_interval", "least", "left", "length", "ln", "log", "log10", "lower",
    "lpad", "ltrim", "make_date", "make_interval", "make_time", "make_timestamp",
    "make_timestamptz", "masklen", "md5", "mod", "netmask", "network", "normalize", "nullif",
    "num_nonnulls", "num_nulls", "numnode", "octet_length", "overlay", "pg_typeof", "position",
    "pow", "power", "quote_ident", "quote_literal", "quote_nullable", "regexp_match",
    "regexp_replace", "regexp_split_to_array", "repeat", "replace", "reverse", "right", "round",
    "rpad", "rtrim", "set_byte", "set_masklen", "setweight", "sha224", "sha256", "sha384",
    "sha512", "show_trgm", "sign", "similarity",
    "similarity_dist", "split_part", "sqrt", "st_asbinary", "st_asewkb", "st_asewkt",
    "st_asgeojson", "st_astext", "st_contains", "st_coveredby", "st_covers", "st_distance",
    "st_dwithin", "st_geogfromtext", "st_geographyfromtext", "st_geometryfromtext",
    "st_geomfromewkb", "st_geomfromewkt", "st_geomfromgeojson", "st_geomfromtext",
    "st_geomfromwkb", "st_intersects", "st_makepoint", "st_point", "st_setsrid", "st_srid",
    "st_within", "st_x", "st_y", "starts_with", "strict_word_similarity", "string_to_array",
    "strip", "strpos", "substr", "substring", "timezone", "to_char", "to_date", "to_hex", "to_json",
    "to_jsonb", "to_timestamp",
    "translate", "trim", "trunc", "ts_headline", "ts_rank", "ts_rank_cd", "tsquery_not",
    "tsquery_phrase",
    "tsvector_to_array", "upper", "word_similarity",
];

/// These do as well if they get two arguments (`age(x, y)` or text search with a configuration).
const SOMETIMES_ROW_FUNCTIONS: &[&str] = &[
    "age",
    "phraseto_tsquery",
    "plainto_tsquery",
    "to_tsquery",
    "to_tsvector",
    "websearch_to_tsquery",
];

#[cfg(test)]
thread_local! {
    /// How many rows the scans of this thread have found here, and whether all conditions were checked.
    pub(super) static FOUND: RefCell<Vec<(usize, bool)>> = const { RefCell::new(Vec::new()) };
}

/// A table, with the names and types of its columns.
type Source<'a> = (
    &'a TableSchema,
    &'a [(Option<String>, String)],
    &'a [DataType],
);

/// Checking a row takes about this many times as long as counting it.
pub(super) const ROW_COST: usize = 5;

/// How often a thread tells the others what it has found.
const ROWS_PER_CHECK: usize = 256;
/// If a scan is through more than half of the table, it may find this many times more: reading all of
/// it again would cost more than these rows.
const MORE_AT_THE_END: usize = 4;

/// In a table with fewer rows, reading all of them on one core is as fast, and finding out if one needs
/// a subquery takes longer than it saves.
#[cfg(not(test))]
pub(super) const MIN_ROWS: u64 = 2_000;
#[cfg(test)]
pub(super) const MIN_ROWS: u64 = 200;

/// The columns that a query selects.
pub(super) struct Selected {
    /// In the order of the query, each of them once.
    columns: Vec<usize>,
    /// The same for [`RowDecoder::decode_into_mask`].
    mask: Vec<bool>,
    end: usize,
}

impl Selected {
    /// `None` if `items` are not just different columns of the table with these `names`.
    pub fn new(items: &[SelectItem], names: &[(Option<String>, String)]) -> Option<Self> {
        let mut mask = vec![false; names.len()];
        let mut columns = Vec::with_capacity(items.len());
        for item in items {
            let SelectItem::Expr { expr, .. } = item else {
                return None;
            };
            let column = column_of(expr, names)?;
            if std::mem::replace(&mut mask[column], true) {
                return None;
            }
            columns.push(column);
        }
        let end = columns.iter().max()? + 1;
        Some(Self { columns, mask, end })
    }
}

/// What one thread has found.
struct Found {
    /// The columns of the last row that the conditions need.
    row: Vec<Value>,
    /// The [`Selected`] columns of the last row that matched.
    selected: Vec<Value>,
    rows: KeyedRows,
    /// Rows read, and bytes of those that match, since the last check.
    read: usize,
    bytes: usize,
    /// Memory held by `rows`; automatically released if the speculative scan aborts or falls back.
    mem: crate::memory::MemoryReservation,
}

/// How much the threads may find together.
struct Budget {
    max_bytes: usize,
    /// Roughly the rows of the table.
    all_rows: usize,
    /// `(read, bytes)` counted together so threads never see another thread's bytes without its rows.
    spent: Mutex<(usize, usize)>,
}

impl Budget {
    fn new(max_bytes: usize, all_rows: u64) -> Self {
        Self {
            max_bytes,
            all_rows: usize::try_from(all_rows).unwrap_or(usize::MAX),
            spent: Mutex::new((0, 0)),
        }
    }

    /// Fails if it is too much, or will be if the rest of the table is like what was read. So little
    /// is read for nothing.
    fn spend(&self, read: usize, bytes: &mut usize) -> SqlResult<()> {
        let added = std::mem::take(bytes);
        let (read, bytes) = {
            let mut spent = self.spent.lock().unwrap();
            spent.0 += read;
            spent.1 += added;
            *spent
        };
        let of_all = |bytes: usize| bytes as f64 / read.max(1) as f64 * self.all_rows as f64;
        let max = self.max_bytes as f64;
        let is_too_much = if read > self.all_rows / 2 {
            !self.may_keep(bytes)
        } else if read >= self.all_rows / 16 {
            of_all(bytes) > max
        } else if read >= self.all_rows / 64 {
            // The first rows say less about the others.
            of_all(bytes) > max * 4.0
        } else {
            bytes > self.max_bytes
        };
        match is_too_much {
            true => Err(SqlError::internal("too many rows for one part")),
            false => Ok(()),
        }
    }

    /// May a scan that is nearly done keep rows with this many bytes?
    fn may_keep(&self, bytes: usize) -> bool {
        bytes <= self.max_bytes.saturating_mul(MORE_AT_THE_END)
    }

    /// `rest` was found since the last check, and all rows are read.
    fn was_enough(&self, rest: usize) -> bool {
        let bytes = self.spent.lock().unwrap().1;
        self.may_keep(bytes + rest)
    }
}

/// Rows for which the first conditions of a `WHERE` are true.
pub(super) struct Matching {
    /// With their keys, in the order of these.
    pub rows: KeyedRows,
    /// Were these all conditions?
    pub is_checked: bool,
    /// The rows only have the [`Selected`] columns, and no keys.
    pub is_selected: bool,
}

/// Outcome of [`Session::scan_matching_limit`].
pub(super) enum LimitedMatch {
    /// Found up to `limit` matching rows (or reached the end of the table).
    Done(KeyedRows),
    /// Too sparse after probing the start of the table; parallel `scan_matching` should scan all.
    FallbackParallel,
    /// Not eligible (incomplete check, small table, or row evaluation error).
    None,
}

/// The first conditions of a `WHERE`, up to one that a thread without a session can't check.
struct RowCheck<'a> {
    conditions: Vec<Check<'a>>,
    is_complete: bool,
    /// The columns that they use, and one past the last.
    columns: Vec<bool>,
    end: usize,
    names: &'a [(Option<String>, String)],
    types: &'a [DataType],
    params: &'a [Value],
    branch: &'a str,
    interrupt: &'a Interrupt,
}

impl RowCheck<'_> {
    fn holds(&self, row: &[Value]) -> SqlResult<bool> {
        let env = RowEnv {
            col_names: self.names,
            types: self.types,
            ..RowEnv::empty(self.params, self.branch)
        };
        for c in &self.conditions {
            if !c.holds(row, &env, self.interrupt)? {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

impl Session {
    /// Read all of `table`, in `snapshot` or as the running statement sees it, and return the rows
    /// that can match `where_clause`, whose types are resolved. `None` if the usual way has to do it:
    /// it is no condition for this, it failed for a row, or the rows found have clearly more than
    /// `max_bytes`.
    ///
    /// If no other condition is left, the threads also take the columns in `select` out of the rows.
    #[inline(never)]
    #[allow(clippy::too_many_arguments)]
    pub(super) fn scan_matching(
        &self,
        (table, names, types): Source<'_>,
        where_clause: Option<&Expr>,
        select: Option<&Selected>,
        columns: Option<&Columns<'_>>,
        snapshot: Option<&Arc<ReadSnapshot>>,
        max_bytes: Option<usize>,
        params: &[Value],
        ctes: &CteMap,
        // Not if a few rows are enough: these may not be worth a set.
        may_have_sets: bool,
        barrier_prefix: usize,
    ) -> SqlResult<Option<Matching>> {
        // A live query notes each key that it reads.
        if self.is_tracking_reads() {
            return Ok(None);
        }
        let where_clause = where_clause.map(|w| self.fold_stable_session(w, params));
        let source = (table, names, types);
        let check = self.row_check(
            source,
            where_clause.as_deref(),
            params,
            ctes,
            may_have_sets,
            true,
            barrier_prefix,
        )?;
        let Some(check) = check else {
            return Ok(None);
        };
        let select = select.filter(|_| check.is_complete);
        let decoder = RowDecoder::new(table);
        let start = row_prefix(table.id);
        let end = next_prefix(&start);
        let prefix = self.db_prefix.len();
        let budget = match max_bytes {
            Some(max_bytes) => Some(Budget::new(max_bytes, self.rough_rows(table)?)),
            None => None,
        };
        // Precompute fixed per-row Vec<Value> overhead once so the hot loop charges `raw.len()`
        // directly instead of walking every `Value` in each row.
        let select_row_fixed = select.map_or(0, |s| {
            std::mem::size_of::<Vec<Value>>() + s.columns.len() * std::mem::size_of::<Value>() + 16
        });
        let full_row_fixed = std::mem::size_of::<Vec<Value>>()
            + table.columns.len() * std::mem::size_of::<Value>()
            + 16;
        // One thread is enough to know that this was for nothing.
        let has_failed = AtomicBool::new(false);
        let fatal_error: OnceLock<SqlError> = OnceLock::new();
        let read = |found: &mut Found, key: &[u8], raw: &[u8]| {
            if let Some(budget) = &budget {
                found.read += 1;
                if found.read == ROWS_PER_CHECK {
                    budget.spend(std::mem::take(&mut found.read), &mut found.bytes)?;
                }
            }
            decoder.decode_into_mask(raw, &check.columns, check.end, &mut found.row)?;
            if !check.holds(&found.row)? {
                return Ok(());
            }
            found.bytes += raw.len();
            if let Some(select) = select {
                decoder.decode_into_mask(raw, &select.mask, select.end, &mut found.selected)?;
                let mut row = Vec::with_capacity(select.columns.len());
                for column in &select.columns {
                    let value = &mut found.selected[*column];
                    value.loaded()?;
                    row.push(std::mem::replace(value, Value::Null));
                }
                found.mem.try_grow(raw.len() + select_row_fixed)?;
                found.rows.push((Vec::new(), row));
                return Ok(());
            }
            let row = match columns {
                Some(columns) => decoder.decode_columns(raw, columns)?,
                None => decoder.decode(raw)?,
            };
            found
                .mem
                .try_grow(raw.len() + key.len().saturating_sub(prefix) + full_row_fixed)?;
            found.rows.push((key[prefix..].to_vec(), row));
            Ok(())
        };
        let found = self.fold_keyed_range(
            (Some(start), end),
            snapshot.map(|s| &**s),
            columns,
            ROW_COST,
            || Found {
                row: row_not_loaded(table.id, table.columns.len()),
                selected: match select {
                    Some(_) => row_not_loaded(table.id, table.columns.len()),
                    None => Vec::new(),
                },
                rows: Vec::new(),
                read: 0,
                bytes: 0,
                mem: crate::memory::MemoryReservation::new(),
            },
            |found, key, raw| {
                if has_failed.load(Relaxed) {
                    return Err(SqlError::internal("another thread has failed"));
                }
                match read(found, key, raw) {
                    Ok(()) => Ok(()),
                    Err(e) => {
                        has_failed.store(true, Relaxed);
                        if matches!(
                            e,
                            SqlError::ColumnNotRead { .. }
                                | SqlError::Store(_)
                                | SqlError::OutOfMemory(_)
                        ) {
                            let _ = fatal_error.set(e);
                            return Err(SqlError::internal("another thread has failed"));
                        }
                        Err(e)
                    }
                }
            },
        );
        let parts = match found {
            Ok(parts) => {
                let rest = parts.iter().map(|p| p.bytes).sum();
                if budget.is_some_and(|b| !b.was_enough(rest)) {
                    // Dropping `parts` releases every worker's `MemoryReservation` cleanly!
                    return Ok(None);
                }
                parts
            }
            Err(e) => {
                let err = fatal_error.into_inner().unwrap_or(e);
                // On a speculative `max_bytes` check before `RowStream` streaming, exceeding
                // `work_mem` simply falls back to streaming (unless the query itself was shed).
                if max_bytes.is_some() && matches!(err, SqlError::OutOfMemory(_)) {
                    self.interrupt.check()?;
                    if let Some(b) = crate::memory::current_query() {
                        b.check_shed()?;
                    }
                    return Ok(None);
                }
                return self.if_retry_may_help(err).map(|()| None);
            }
        };
        // A thread with few rows did not look.
        self.interrupt.check()?;
        let mut rows = Vec::with_capacity(parts.iter().map(|p| p.rows.len()).sum());
        for part in parts {
            rows.extend(part.rows);
        }
        #[cfg(test)]
        FOUND.with_borrow_mut(|f| f.push((rows.len(), check.is_complete)));
        Ok(Some(Matching {
            rows,
            is_checked: check.is_complete,
            is_selected: select.is_some(),
        }))
    }

    /// Sequentially scan `table` in key order, stopping as soon as `limit` rows pass `where_clause`
    /// (with resolved `IN (SELECT ...)` sets). If the first `SPARSE_PROBE_ROWS` rows produce zero
    /// matches, returns [`LimitedMatch::FallbackParallel`] so a multi-core scan can finish quickly.
    #[inline(never)]
    #[allow(clippy::too_many_arguments)]
    pub(super) fn scan_matching_limit(
        &self,
        (table, names, types): Source<'_>,
        where_clause: &Expr,
        columns: Option<&Columns<'_>>,
        view: &dyn KvView,
        snapshot: Option<&Arc<ReadSnapshot>>,
        limit: usize,
        backwards: bool,
        params: &[Value],
        ctes: &CteMap,
        barrier_prefix: usize,
    ) -> SqlResult<LimitedMatch> {
        const SPARSE_PROBE_ROWS: usize = 8_192;
        if self.is_tracking_reads() || limit == 0 {
            return Ok(LimitedMatch::None);
        }
        let where_clause = self.fold_stable_session(where_clause, params);
        let Some(check) = self.row_check(
            (table, names, types),
            Some(&where_clause),
            params,
            ctes,
            true,
            false,
            barrier_prefix,
        )?
        else {
            return Ok(LimitedMatch::None);
        };
        if !check.is_complete {
            return Ok(LimitedMatch::None);
        }
        let decoder = RowDecoder::new(table);
        let start = row_prefix(table.id);
        let end = next_prefix(&start);
        let full_row_fixed = std::mem::size_of::<Vec<Value>>()
            + table.columns.len() * std::mem::size_of::<Value>()
            + 16;
        let mut scratch = row_not_loaded(table.id, table.columns.len());
        let mut rows: KeyedRows = Vec::with_capacity(limit.min(1024));
        let mut mem = crate::memory::MemoryReservation::new();
        let mut seen = 0usize;
        let mut sparse = false;

        let mut step = |key: Vec<u8>, raw: &[u8]| -> SqlResult<bool> {
            self.interrupt.tick()?;
            seen += 1;
            decoder.decode_into_mask(raw, &check.columns, check.end, &mut scratch)?;
            if check.holds(&scratch)? {
                let row = match columns {
                    Some(cols) => decoder.decode_columns(raw, cols)?,
                    None => decoder.decode(raw)?,
                };
                mem.try_grow(raw.len() + key.len() + full_row_fixed)?;
                rows.push((key, row));
                if rows.len() >= limit {
                    return Ok(false);
                }
            } else if seen >= SPARSE_PROBE_ROWS && rows.is_empty() {
                sparse = true;
                return Ok(false);
            }
            Ok(true)
        };

        let res: SqlResult<()> = if let Some(snap) = snapshot {
            let prefix = self.db_prefix.len();
            let scoped_start = [&self.db_prefix[..], &start].concat();
            let scoped_end = end.as_ref().map(|e| [&self.db_prefix[..], e].concat());
            let shorten = |row: &mut ValueReader<'_>| match columns {
                Some(cols) => cols.shorten(row),
                None => Ok(None),
            };
            snap.for_each_in_range(
                (Some(&scoped_start[..]), scoped_end.as_deref()),
                backwards,
                Some(&shorten),
                |key, raw| step(key[prefix..].to_vec(), raw),
            )
            .map_err(super::stream::scan_error)
        } else {
            let mut cur_start = start;
            let mut cur_end = end;
            let batch = limit.saturating_mul(4).clamp(64, 1024);
            let mut err = Ok(());
            loop {
                let chunk = match backwards {
                    false => view.kv_range_limit(Some(&cur_start), cur_end.as_deref(), Some(batch)),
                    true => view.kv_range_rev_limit(Some(&cur_start), cur_end.as_deref(), batch),
                };
                let chunk = match chunk {
                    Ok(c) => c,
                    Err(e) => {
                        err = Err(e);
                        break;
                    }
                };
                let full_chunk = chunk.len() == batch;
                let mut last_key = None;
                let mut keep_going = true;
                for (key, raw) in chunk {
                    last_key = Some(key.clone());
                    match step(key, &raw) {
                        Ok(true) => {}
                        Ok(false) => {
                            keep_going = false;
                            break;
                        }
                        Err(e) => {
                            err = Err(e);
                            keep_going = false;
                            break;
                        }
                    }
                }
                if !keep_going || !full_chunk {
                    break;
                }
                let Some(last) = last_key else {
                    break;
                };
                if backwards {
                    cur_end = Some(last);
                } else {
                    cur_start = last;
                    cur_start.push(0);
                }
            }
            err
        };

        if let Err(e) = res {
            if matches!(
                e,
                SqlError::ColumnNotRead { .. } | SqlError::Store(_) | SqlError::OutOfMemory(_)
            ) {
                return Err(e);
            }
            return self.if_retry_may_help(e).map(|()| LimitedMatch::None);
        }
        if sparse {
            Ok(LimitedMatch::FallbackParallel)
        } else {
            Ok(LimitedMatch::Done(rows))
        }
    }

    /// `None` if the first condition already needs more than a thread has.
    #[allow(clippy::too_many_arguments)]
    fn row_check<'a>(
        &'a self,
        (table, names, types): Source<'a>,
        where_clause: Option<&'a Expr>,
        params: &'a [Value],
        ctes: &CteMap,
        may_have_sets: bool,
        allow_exists: bool,
        barrier_prefix: usize,
    ) -> SqlResult<Option<RowCheck<'a>>> {
        let mut conjuncts = Vec::new();
        if let Some(where_clause) = where_clause {
            split_and_conjuncts(where_clause, &mut conjuncts);
        } else if self.rough_rows(table)? < MIN_ROWS {
            return Ok(None);
        }
        let all = conjuncts.len();
        // With an outer row, this would run for each of them.
        let may_have_sets = may_have_sets && self.outer().is_empty();
        // Those after it may have effects, or fail, for a row that it leaves out.
        let conditions: Vec<Check> = (self.try_compile_conditions_guarded(
            conjuncts,
            names,
            params,
            ctes,
            barrier_prefix,
        )?)
        .into_iter()
        .map_while(|(_, c)| Check::new(c, names, params, may_have_sets))
        .collect();
        // Keep `EXISTS ... LIMIT` on its lazy per-row probe instead of materializing all of `EXISTS`.
        if !allow_exists && (conditions.len() < all || conditions.iter().any(Check::has_exists)) {
            return Ok(None);
        }
        let conditions = self.with_known_sets(table, conditions, (names, types), params, ctes)?;
        if conditions.is_empty() && all > 0 {
            return Ok(None);
        }
        let mut columns = vec![false; names.len()];
        for c in &conditions {
            c.mark_columns(names, &mut columns);
        }
        Ok(Some(RowCheck {
            is_complete: conditions.len() == all,
            conditions,
            end: columns.iter().rposition(|&c| c).map_or(0, |i| i + 1),
            columns,
            names,
            types,
            params,
            branch: &self.branch,
            interrupt: &self.interrupt,
        }))
    }
}

/// If a condition fails for this many rows of a table, the others are not checked before the join.
const MOST_FAILURES: usize = 100;

/// Conditions on one table of a join that [`compile_expr`] does not know, in their order.
///
/// Not every row of the table is one of the join, so one that fails here must not fail the query. It
/// is kept, and the condition is checked again after the join.
pub(super) struct TableCheck<'a> {
    conditions: Vec<TableCondition<'a>>,
    names: &'a [(Option<String>, String)],
    types: &'a [DataType],
    params: &'a [Value],
    branch: &'a str,
    interrupt: &'a Interrupt,
}

struct TableCondition<'a> {
    /// In the list that they come from.
    place: usize,
    compiled: Option<CompiledExpr>,
    condition: Cow<'a, Expr>,
    /// For how many rows it failed.
    failures: AtomicUsize,
}

impl TableCheck<'_> {
    pub(super) fn is_empty(&self) -> bool {
        self.conditions.is_empty()
    }

    /// Mark the columns that they use.
    pub(super) fn mark_columns(&self, columns: &mut [bool]) {
        for c in &self.conditions {
            mark_columns(&c.condition, self.names, columns);
        }
    }

    /// `false` if a condition is sure to leave out `row`.
    pub(super) fn may_match(&self, row: &[Value]) -> SqlResult<bool> {
        let env = RowEnv {
            col_names: self.names,
            types: self.types,
            ..RowEnv::empty(self.params, self.branch)
        };
        for c in &self.conditions {
            if c.failures.load(Relaxed) >= MOST_FAILURES {
                return Ok(true);
            }
            match holds(c.compiled.as_ref(), &c.condition, row, &env) {
                Ok(true) => {}
                Ok(false) => return Ok(false),
                Err(
                    e @ (SqlError::ColumnNotRead { .. }
                    | SqlError::Store(_)
                    | SqlError::OutOfMemory(_)),
                ) => return Err(e),
                Err(_) => {
                    // It may have been stopped.
                    self.interrupt.check()?;
                    c.failures.fetch_add(1, Relaxed);
                    // The next ones could leave out the row, and with it the error.
                    return Ok(true);
                }
            }
        }
        Ok(true)
    }

    /// The places of the conditions that hold for all rows that were kept.
    pub(super) fn checked(&self) -> impl Iterator<Item = usize> {
        (self.conditions.iter())
            .take_while(|c| c.failures.load(Relaxed) == 0)
            .map(|c| c.place)
    }
}

/// Is `condition` one on a table with these columns that only [`TableCheck`] can check while it is read?
pub(super) fn needs_table_check(
    condition: &Expr,
    names: &[(Option<String>, String)],
    params: &[Value],
) -> bool {
    let mut has_column = false;
    for_each_column(condition, &mut |_, _| has_column = true);
    has_column
        && (is_row_expr(condition, names, MAX_DEPTH) || uses_stable_session(condition))
        && compile_expr(condition, names, params).is_none()
}

impl Session {
    /// Those of `conditions` that `skip` does not have, and that need only this table.
    pub(super) fn table_check<'a>(
        &'a self,
        conditions: &[&'a Expr],
        skip: &[bool],
        (names, types): (&'a [(Option<String>, String)], &'a [DataType]),
        params: &'a [Value],
        ctes: &CteMap,
    ) -> TableCheck<'a> {
        let conditions = (conditions.iter().zip(skip).enumerate())
            .filter(|(_, (c, skip))| !**skip && needs_table_check(c, names, params))
            .filter_map(|(place, (c, _))| {
                // If its types are wrong, that is reported after the join.
                let condition = self
                    .resolve_condition(c, "WHERE", names, types, ctes)
                    .ok()?;
                let condition = match self.fold_stable_session(&condition, params) {
                    Cow::Borrowed(_) => condition,
                    Cow::Owned(folded) => Cow::Owned(folded),
                };
                is_row_expr(&condition, names, MAX_DEPTH).then(|| TableCondition {
                    place,
                    compiled: compile_expr(&condition, names, params),
                    condition,
                    failures: AtomicUsize::new(0),
                })
            });
        TableCheck {
            conditions: conditions.collect(),
            names,
            types,
            params,
            branch: &self.branch,
            interrupt: &self.interrupt,
        }
    }
}

/// Can a thread that reads a table check `condition` on its columns?
pub(super) fn is_row_condition(condition: &Expr, names: &[(Option<String>, String)]) -> bool {
    is_row_expr(condition, names, MAX_DEPTH)
}

/// Can a thread that knows no more of the session than [`thread_state`] compute this, with the result
/// that the usual way has? `depth` is how many levels may follow.
pub(super) fn is_row_expr(e: &Expr, names: &[(Option<String>, String)], depth: usize) -> bool {
    let is_column = |table: Option<&String>, name: &str| {
        names.iter().any(|(q, n)| {
            let of_table = |t: &String| q.as_ref().is_some_and(|q| q.eq_ignore_ascii_case(t));
            n.eq_ignore_ascii_case(name) && table.is_none_or(of_table)
        })
    };
    let levels = match e {
        Expr::Literal(_) | Expr::Param(_) => return true,
        // Not one of an enclosing query, and not the whole row.
        Expr::Identifier(name) => return is_column(None, name),
        Expr::CompoundIdent(parts) => {
            return matches!(&parts[..], [table, name] if is_column(Some(table), name));
        }
        Expr::Cast { type_name, .. } if type_name.is_some() => return false,
        Expr::Binary { .. }
        | Expr::Unary { .. }
        | Expr::IsNull { .. }
        | Expr::Between { .. }
        | Expr::InList { .. }
        | Expr::AnyAll { .. }
        | Expr::Subscript { .. }
        | Expr::Field { .. }
        | Expr::Cast { .. }
        | Expr::Case { .. }
        | Expr::ArrayLiteral(_) => 1,
        Expr::Function {
            name,
            args,
            distinct: false,
            over: None,
            filter: None,
            order_by,
            function_id: None,
        } if order_by.is_empty() && is_row_function(name, args.len()) => DEPTH_OF_FUNCTION,
        Expr::Function { .. }
        | Expr::Grouping(_)
        | Expr::InSubquery { .. }
        | Expr::Exists { .. }
        | Expr::Subquery(_)
        | Expr::Wildcard
        | Expr::Default => return false,
    };
    let Some(depth) = depth.checked_sub(levels) else {
        return false;
    };
    let mut is_fine = true;
    for_each_child(e, &mut |e| {
        is_fine = is_fine && is_row_expr(e, names, depth)
    });
    is_fine
}

fn is_row_function(name: &str, args: usize) -> bool {
    let name = name.to_ascii_lowercase();
    ROW_FUNCTIONS.contains(&&*name) || args == 2 && SOMETIMES_ROW_FUNCTIONS.contains(&&*name)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::path::Path;

    use super::*;

    /// What a thread without the session must not call.
    #[rustfmt::skip]
    const OTHER_FUNCTIONS: &[&str] = &[
        // The session, its settings, and the catalog.
        "__kvist_array_subquery", "__kvist_from", "__kvist_named", "__kvist_rec_tmp",
        "__kvist_regclass", "__kvist_regclass_array", "__kvist_regclass_oid",
        "__kvist_regclass_text", "__kvist_regcollation", "__kvist_regcollation_array",
        "__kvist_regconfig", "__kvist_regconfig_array", "__kvist_regdictionary",
        "__kvist_regdictionary_array", "__kvist_regnamespace", "__kvist_regnamespace_array",
        "__kvist_regoper", "__kvist_regoper_array", "__kvist_regoperator",
        "__kvist_regoperator_array", "__kvist_regproc", "__kvist_regproc_array",
        "__kvist_regproc_oid", "__kvist_regproc_text", "__kvist_regprocedure",
        "__kvist_regprocedure_array", "__kvist_regprocedure_oid", "__kvist_regprocedure_text",
        "__kvist_regrole", "__kvist_regrole_array", "__kvist_regtype", "__kvist_regtype_array",
        "acldefault", "col_description", "current_branch",
        "current_database", "current_role", "current_schema", "current_schemas", "current_setting",
        "current_user", "currval", "format_type", "has_any_column_privilege",
        "has_database_privilege", "has_function_privilege",
        "has_schema_privilege", "has_sequence_privilege", "has_table_privilege", "kvist_branch",
        "kvist_current_commit", "kvist_last_commit", "lastval", "merge_action", "obj_description",
        "to_regclass", "__kvist_to_regclass_text", "__kvist_to_regclass_oid",
        "to_regtype", "to_regnamespace", "to_regproc", "to_regprocedure", "to_regrole",
        "has_parameter_privilege", "pg_control_system", "pg_blocking_pids",
        "pg_backend_pid", "pg_basetype", "pg_collation_is_visible", "pg_current_wal_lsn",
        "pg_current_xact_id",
        "pg_database_size", "pg_encoding_to_char", "pg_function_is_visible",
        "pg_get_constraintdef", "pg_get_expr", "pg_get_function_arguments",
        "pg_get_function_identity_arguments", "pg_get_function_result", "pg_get_functiondef",
        "pg_get_indexdef", "pg_get_partkeydef", "pg_get_ruledef", "pg_get_serial_sequence",
        "pg_get_statisticsobjdef_columns", "pg_get_triggerdef", "pg_get_userbyid",
        "pg_get_viewdef", "pg_has_role", "pg_is_in_recovery", "pg_last_wal_replay_lsn",
        "pg_partition_ancestors", "pg_partition_root", "__kvist_pg_partition_root_text",
        "__kvist_pg_partition_root_oid", "pg_partition_tree", "pg_relation_is_publishable",
        "pg_relation_is_updatable", "pg_relation_size",
        "pg_sequence_last_value", "pg_size_pretty", "pg_table_is_visible", "pg_table_size",
        "pg_tablespace_location", "pg_total_relation_size", "pg_trigger_depth",
        "pg_type_is_visible", "session_user", "shobj_description", "show_limit", "txid_current",
        "version",
        // The clock and random numbers.
        "clock_timestamp", "current_date", "current_time", "gen_random_bytes", "gen_random_uuid",
        "gen_salt", "gen_uuid_v7", "localtime", "localtimestamp",
        "now", "pg_postmaster_start_time", "random", "statement_timestamp",
        "transaction_timestamp", "uuid_generate_v4", "uuidv7",
        // Effects.
        "kvist_register_read_set", "kvist_unregister_read_set",
        "kvist_unregister_read_sets_by_prefix", "nextval", "pg_advisory_lock",
        "pg_advisory_unlock", "pg_advisory_unlock_all", "pg_advisory_xact_lock", "pg_notify",
        "pg_sleep",
        "pg_try_advisory_lock", "pg_try_advisory_xact_lock", "set_config", "set_limit", "setval",
        // More than one row, or made of several.
        "aclexplode", "array_agg", "avg", "bit_and", "bit_or", "bit_xor", "bool_and", "bool_or",
        "count", "cume_dist", "dense_rank", "every", "first_value", "generate_series",
        "generate_subscripts", "json_agg", "json_array_elements", "json_array_elements_text",
        "json_object_agg", "json_object_keys", "json_populate_record", "json_populate_recordset",
        "json_to_record", "json_to_recordset", "jsonb_agg", "jsonb_array_elements",
        "jsonb_array_elements_text", "json_each", "json_each_text", "jsonb_each", "jsonb_each_text",
        "jsonb_object_agg", "jsonb_object_keys", "jsonb_path_query", "jsonb_populate_record",
        "jsonb_populate_recordset", "jsonb_to_record", "jsonb_to_recordset", "lag", "last_value", "lead", "max", "min", "mode",
        "nth_value", "ntile", "percent_rank", "percentile_cont", "percentile_disc", "rank",
        "regexp_matches", "regexp_split_to_table", "row_number", "string_agg", "string_to_table",
        "sum", "unnest",
        // The whole row, or a search index.
        "bm25_score", "fts_match", "row", "row_to_json", "rrf_score",
    ];

    /// What `sql` returns, and what the scans of it found here.
    fn run(s: &mut Session, sql: &str) -> (usize, Vec<(usize, bool)>) {
        FOUND.take();
        let res = s.execute_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        (res.last().unwrap().rows.len(), FOUND.take())
    }

    fn with_table() -> Session {
        let io = || Arc::new(kvist_store::SimIo::new());
        let clock = Arc::new(kvist_store::SystemClock);
        let config = kvist_store::StoreConfig::default();
        let store = KvistStore::open_with_io(io(), io(), clock, config).unwrap();
        let mut s = Session::new(store, "main");
        s.execute_sql(
            "SET statement_timeout = '60s';
             SET pg_trgm.similarity_threshold = 1;
             CREATE TABLE t (id INT PRIMARY KEY, n INT, name TEXT, at TIMESTAMPTZ, tod TIME);
             CREATE INDEX ON t (lower(name));
             INSERT INTO t SELECT i, i % 10, 'Name ' || i, '2024-01-01', '10:00'
             FROM generate_series(1, 2000) i",
        )
        .unwrap();
        s
    }

    /// With one value, an index is used. With both, the planner sees that reading the table is better,
    /// and all of the condition is checked here.
    #[test]
    fn two_known_values_are_checked_here() {
        let mut s = with_table();
        s.execute_sql(
            "CREATE TABLE u (id INT PRIMARY KEY, org INT, v INT); CREATE INDEX ON u (org);
             INSERT INTO u SELECT i, i % 2, i % 100 FROM generate_series(1, 2000) i",
        )
        .unwrap();
        let condition = "org = (SELECT 1) AND v > (SELECT avg(v) FROM u)";
        // What a statement found here, and the rows that match after it.
        let mut check = |sql: &str| {
            s.execute_sql("BEGIN").unwrap();
            let found = run(&mut s, sql);
            let left = "SELECT count(*), sum(id) FROM u WHERE org = 1 AND v > 49.5";
            let changed = "SELECT count(*), sum(id) FROM u WHERE v = -1";
            let [left, changed] = [left, changed].map(|sql| {
                let row = &s.execute_sql(sql).unwrap()[0].rows[0];
                (row[0].to_pg_text(), row[1].to_pg_text())
            });
            s.execute_sql("ROLLBACK").unwrap();
            (found, left, changed)
        };
        let (all, none) = (("500", "512500"), ("0", ""));
        let mut got = Vec::new();
        let mut want = Vec::new();
        for (sql, left, changed) in [
            (format!("SELECT * FROM u WHERE {condition}"), all, none),
            (
                format!("UPDATE u SET v = -1 WHERE {condition} RETURNING id"),
                none,
                all,
            ),
            (
                format!("DELETE FROM u WHERE {condition} RETURNING id"),
                none,
                none,
            ),
        ] {
            got.push((check(&sql), sql.clone()));
            let text = |(count, sum): (&str, &str)| (count.to_string(), sum.to_string());
            let found = (500, vec![(500, true)]);
            want.push(((found, text(left), text(changed)), sql));
        }
        assert_eq!(got, want);
    }

    /// The value of a subquery is a constant here once it is known.
    #[test]
    fn a_known_value_is_checked_here() {
        let mut s = with_table();
        for (condition, want, found) in [
            ("n = (SELECT 3)", 200, (200, true)),
            ("n > (SELECT avg(n) FROM t)", 1000, (1000, true)),
            (
                "id % 2 = 0 AND n > (SELECT avg(n) FROM t)",
                400,
                (400, true),
            ),
            // None of the first and the last rows needs it, so it runs later.
            (
                "id + 0 BETWEEN 501 AND 1500 AND n > (SELECT avg(n) FROM t)",
                500,
                (1000, false),
            ),
            ("id + 0 < 0 AND n > (SELECT 1 / 0)", 0, (0, false)),
        ] {
            for sql in [
                format!("SELECT * FROM t WHERE {condition}"),
                format!("UPDATE t SET n = n WHERE {condition} RETURNING id"),
            ] {
                assert_eq!(run(&mut s, &sql), (want, vec![found]), "{sql}");
            }
        }
    }

    /// A scan ends as soon as it is known that the rows will not fit.
    #[test]
    fn a_scan_that_finds_too_much_ends_early() {
        let rows_read = |bytes_per_row: &dyn Fn(usize) -> usize| {
            let budget = Budget::new(1_000_000, 100_000);
            (1..=100)
                .find(|i| budget.spend(1000, &mut bytes_per_row(i * 1000)).is_err())
                .map(|i| i * 1000)
        };
        // All rows together have 900 KB, 1.1 MB, 10 MB and 100 MB.
        assert_eq!(rows_read(&|_| 9_000), None);
        assert_eq!(rows_read(&|_| 11_000), Some(7_000));
        assert_eq!(rows_read(&|_| 100_000), Some(2_000));
        assert_eq!(rows_read(&|_| 1_000_000), Some(2_000));
        // Nearly all is read before the last rows match: 3 MB and 10 MB of them.
        let at_the_end = |bytes| move |row| if row > 90_000 { bytes } else { 0 };
        assert_eq!(rows_read(&at_the_end(300_000)), None);
        assert_eq!(rows_read(&at_the_end(1_000_000)), Some(95_000));
        let budget = Budget::new(1000, 100);
        assert!(budget.was_enough(4000) && !budget.was_enough(4001));
    }

    #[test]
    fn only_rows_that_match_are_kept() {
        let mut s = with_table();
        for (condition, want) in [
            ("name ILIKE '%99'", (20, true)),
            ("n = 3", (200, true)),
            ("name ILIKE '%99' AND name LIKE '%1%'", (11, true)),
            (
                "date_trunc('day', at AT TIME ZONE 'UTC') = '2024-01-01' AND id = n",
                (9, true),
            ),
            // With the limit of the session.
            ("name % 'Name 99'", (1, true)),
            ("name % ANY (ARRAY['Name 98', 'Name 99'])", (2, true)),
            // With the clock of the statement.
            ("tod AT TIME ZONE 'Europe/Stockholm' IS NULL", (0, true)),
            // The clock is folded into a constant before.
            (
                "name ILIKE '%99' AND at < now() - interval '1 day'",
                (20, true),
            ),
            // A subquery has run before. Up to a condition that needs the session.
            ("name ILIKE '%99' AND id IN (SELECT id FROM t)", (20, true)),
            ("name ILIKE '%99' AND random() >= 0 AND n = 5", (20, false)),
        ] {
            let sql = format!("SELECT name FROM t WHERE {condition}");
            let (_, found) = run(&mut s, &sql);
            assert_eq!(found.last(), Some(&want), "{sql}");
        }
        for condition in [
            "random() >= 0 AND name ILIKE '%99'",
            "id IN (SELECT 5 + n FROM t LIMIT 1) AND name ILIKE '%'",
            "t IS NOT NULL",
            // These have a faster way.
            "lower(name) = 'name 99'",
            "id = 7 AND name ILIKE '%7'",
        ] {
            let sql = format!("SELECT name FROM t WHERE {condition}");
            assert_eq!(run(&mut s, &sql).1, [], "{sql}");
        }
        // It runs once for each row of an enclosing query, but only if it needs that row.
        for (name, want) in [("%9", vec![(200, false); 9]), ("none", vec![(0, false)])] {
            let sql = format!(
                "SELECT (SELECT count(*) FROM t WHERE name ILIKE '{name}' AND n + 0 = g)
                 FROM generate_series(1, 9) g"
            );
            assert_eq!(run(&mut s, &sql), (9, want));
        }
        for (sql, want) in [
            ("UPDATE t SET n = n WHERE name ILIKE '%99'", (20, true)),
            ("DELETE FROM t WHERE name ILIKE '%77'", (20, true)),
            ("SELECT json_agg(id) FROM t WHERE name ~* '99$'", (20, true)),
            (
                "SELECT id FROM t WHERE name ILIKE '%9' ORDER BY name LIMIT 5",
                (200, true),
            ),
        ] {
            assert_eq!(run(&mut s, sql).1, [want], "{sql}");
        }
        // It stops at the limit.
        let sql = "SELECT id FROM t WHERE name ILIKE '%9' LIMIT 5";
        assert_eq!(run(&mut s, sql), (5, Vec::new()));
        // One that fails is left to the usual way.
        let sql = "SELECT id FROM t WHERE 1 / (id - 1500) = 5 AND n = 0";
        assert_eq!(s.execute_sql(sql).unwrap_err().sqlstate(), "22012");
        assert_eq!(FOUND.take(), []);
    }

    /// The deepest condition that is allowed fits on the stack of a thread. Deeper ones are left to
    /// the usual way.
    #[test]
    fn nested_conditions_do_not_overflow_the_stack() {
        let mut s = with_table();
        let calls = |n| format!("{}name{} = ''", "lower(".repeat(n), ")".repeat(n));
        let ors = |n: usize| vec!["name ILIKE 'x%'"; n].join(" OR ");
        let is_used = |s: &mut Session, condition: String| {
            let sql = format!("SELECT id FROM t WHERE {condition}");
            !run(s, &sql).1.is_empty()
        };
        assert!(is_used(&mut s, calls(MAX_DEPTH / DEPTH_OF_FUNCTION - 1)));
        assert!(!is_used(&mut s, calls(MAX_DEPTH / DEPTH_OF_FUNCTION + 1)));
        assert!(is_used(&mut s, ors(MAX_DEPTH - 2)));
        assert!(!is_used(&mut s, ors(MAX_DEPTH + 2)));
    }

    /// Every name in the source that is one of a built-in function.
    fn builtin_names(dir: &Path, found: &mut BTreeSet<String>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                builtin_names(&path, found);
            } else if path.extension().is_some_and(|e| e == "rs") {
                let source = std::fs::read_to_string(&path).unwrap();
                // Also the names in the long string of `builtins.rs`.
                let words = source.split(|c: char| !c.is_ascii_alphanumeric() && c != '_');
                let is_name = |w: &&str| !w.is_empty() && *w != "__kvist_" && is_builtin(w);
                found.extend(words.filter(is_name).map(str::to_ascii_lowercase));
            }
        }
    }

    /// A new function has to be put into one of the lists.
    #[test]
    fn every_function_is_sorted_by_what_it_needs() {
        let mut names = BTreeSet::new();
        let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        builtin_names(&source, &mut names);
        assert!(names.len() > 250, "found only {}", names.len());
        let lists = [ROW_FUNCTIONS, SOMETIMES_ROW_FUNCTIONS, OTHER_FUNCTIONS];
        let wrong: Vec<_> = (names.iter())
            .filter(|n| lists.iter().filter(|l| l.contains(&n.as_str())).count() != 1)
            .collect();
        assert!(
            wrong.is_empty(),
            "Does the result only depend on the arguments? Then add them to ROW_FUNCTIONS, or else \
             to OTHER_FUNCTIONS: {wrong:?}"
        );
        // Those that other lists know to be volatile, to change, or to need the session.
        for name in ROW_FUNCTIONS {
            let call = Expr::Function {
                name: name.to_string(),
                function_id: None,
                args: Vec::new(),
                distinct: false,
                over: None,
                filter: None,
                order_by: Vec::new(),
            };
            assert!(is_builtin(name), "{name}");
            assert!(!contains_volatile(&call), "{name}");
            assert!(!is_session_function(name) && !is_agg_name(name), "{name}");
        }
    }

    /// Threads spending the same per-row bytes whose total stays just under `max_bytes` must never
    /// spuriously exceed the budget by observing another thread's bytes before its row count.
    #[test]
    fn budget_counts_rows_and_bytes_together() {
        let threads = 8;
        let rounds = 50;
        let mut failures = 0usize;
        for _ in 0..rounds {
            // 1,048,576 rows at 1,000 bytes/row = 1,048,576,000 bytes total (< 1,049,000,000 max).
            // Across 2,048 chunks (half the table), even a 1-chunk skew between `read` and `bytes`
            // projects > 1,049,000,000 and spuriously fails if the two counters are updated separately.
            let budget = Budget::new(1_049_000_000, 1_048_576);
            let barrier = std::sync::Barrier::new(threads);
            let failed = AtomicBool::new(false);
            std::thread::scope(|s| {
                for _ in 0..threads {
                    s.spawn(|| {
                        barrier.wait();
                        for _ in 0..256 {
                            let mut bytes = 256_000;
                            if budget.spend(256, &mut bytes).is_err() {
                                failed.store(true, Relaxed);
                            }
                        }
                    });
                }
            });
            if failed.load(Relaxed) || !budget.was_enough(0) {
                failures += 1;
            }
        }
        assert_eq!(failures, 0, "failed in {failures} of {rounds} rounds");
    }
}
