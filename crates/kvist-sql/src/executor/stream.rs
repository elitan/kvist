//! Reading the rows of a large result in parts, while the first ones are already on their way to
//! the client.
//!
//! A statement always starts as any other. If its only scan does not end within one part, and
//! [`Session::can_stream`] allows it, the scan stops there and a [`RowStream`] takes over from the
//! start of the range. It has its own snapshot and needs nothing else of the session, so other
//! statements may run between two parts.

use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use kvist_store::PAGE_SIZE;

use super::describe::{columns_of, settle_types};
use super::known_values::only_needs_row_and_values;
use super::ordered::{
    IndexWalk, has_odd_keys, is_float, is_sortable_column, plan_index_walk, tag_with_odd_keys,
};
use super::select::star_columns;
use super::stream_cores::{MOST_PARTS, Reader};
use super::stream_join::{FIRST_ROWS, Joined, ROWS_PER_RESULT, allocated, may_stream_join};
use super::*;
use crate::eval::effective_now_us;
use crate::typing::TypeEnv;

/// About how many bytes of stored rows make up one part. Only tests change it.
#[doc(hidden)]
pub static PART_BYTES: AtomicUsize = AtomicUsize::new(256 * 1024);

/// A `WHERE` with a limit below this stops soon enough, and may use a better index.
pub(super) const FEW_ROWS: usize = 1_000;

/// How many bytes to expect in a row that was not read. An index range with fewer entries than this
/// makes for one part is read as usual.
pub(super) const BYTES_PER_ROW: usize = 256;

/// A result up to this size is not sent in parts if finding its rows takes reading the whole table:
/// several cores are then done sooner.
pub(super) fn few_bytes() -> usize {
    PART_BYTES.load(Relaxed).saturating_mul(16)
}

/// Can the rows be sent in this order while they are read?
pub(super) fn is_key_order(
    table: &TableSchema,
    alias: Option<&str>,
    order_by: &[OrderByExpr],
) -> bool {
    key_order(table, alias, order_by).is_some()
}

/// Allows one scan to end after one part, if its rows go on. It is handed down from the statement to
/// the scan of the table in its `FROM`, and to nothing else, so no other scan can use it.
#[derive(Default)]
pub(super) struct Offer {
    /// What has to take over. The statement has failed then.
    taken: OnceCell<Box<RowStream>>,
    /// What is left of a join, if the result of the statement is its first part.
    pub(super) rest_of_join: OnceCell<RowStream>,
}

/// The rows of a large result that were not read yet.
pub struct RowStream {
    snapshot: Arc<ReadSnapshot>,
    /// Where the rows that are left come from. `None` after the last part.
    source: Option<Source>,
    table: TableSchema,
    decoder: RowDecoder,
    /// The columns of `table`, or of all tables of a join.
    pub(super) names: Vec<(Option<String>, String)>,
    pub(super) types: Vec<DataType>,
    /// Columns of `table` to read.
    pub(super) wanted: Vec<bool>,
    /// The condition on `table`.
    where_clause: Option<Expr>,
    /// The parts of `where_clause`.
    pub(super) conditions: Vec<Check>,
    pub(super) outputs: Vec<Output>,
    pub(super) columns: Vec<ColumnInfo>,
    /// What is left of `OFFSET` and `LIMIT`.
    pub(super) skip: usize,
    pub(super) limit: Option<usize>,
    pub(super) joined: Option<Box<Joined>>,
    /// Did most rows of the last part meet the conditions?
    keeps_most: bool,
    /// May other threads read rows?
    may_share: bool,
    /// How many parts to read next. 0 before the first one, which this thread reads.
    parts: usize,
    /// About how many rows one part has.
    rows_per_part: usize,
    /// How many rows the client still wants for now, if it does not take all.
    needed: Option<usize>,
    /// What failed after the last rows that were given.
    failed: Option<SqlError>,
    params: Vec<Value>,
    branch: String,
    now_us: i64,
    zone: Option<Arc<time_zone::SessionZone>>,
    trgm_limits: trgm::Limits,
}

pub(super) enum Source {
    /// The rows in a range of keys, and whether to begin with the last one.
    Table(EncodedRange, bool),
    Index(Box<IndexWalk>),
}

/// A condition, compiled if possible.
pub(super) type Check = (Option<CompiledExpr>, Expr);

/// Where the value of an output column comes from.
pub(super) enum Output {
    /// A column of the table that no later output needs.
    Take(usize),
    Copy(usize),
    /// A joined table, and the place of the value in its hashed rows.
    Joined(usize, usize),
    Expr(Box<Check>),
}

impl RowStream {
    /// Was the last row read?
    pub fn is_done(&self) -> bool {
        let is_open = self.joined.as_ref().is_some_and(|j| j.is_open);
        self.source.is_none() && !is_open && self.failed.is_none()
    }

    /// The client only wants this many rows for now. So the next part is not much larger.
    pub fn needs_only(&mut self, rows: usize) {
        self.needed = Some(rows);
    }

    /// The next rows. There may be none even if [`Self::is_done`] was false.
    pub(super) fn next_part(&mut self, interrupt: &Interrupt) -> SqlResult<Vec<Vec<Value>>> {
        interrupt.check()?;
        if let Some(e) = self.failed.take() {
            return Err(e);
        }
        let mut out = Vec::new();
        // Where the columns of `table` are in a row.
        let start = self.joined.as_ref().map_or(0, |j| j.start);
        let own = start..start + self.wanted.len();
        let mut columns = Columns::new(self.table.id, self.wanted.clone());
        if let Some(where_clause) = &self.where_clause {
            columns = columns.with_filter(LazyFilter {
                where_clause,
                table: &self.table,
                names: &self.names[own.clone()],
                params: &self.params,
                made: OnceLock::new(),
            });
        }
        let env = RowEnv {
            col_names: &self.names,
            types: &self.types,
            ..RowEnv::empty(&self.params, &self.branch)
        };
        let own_env = RowEnv {
            col_names: &self.names[own.clone()],
            types: &self.types[own.clone()],
            ..env
        };
        let mut checked = vec![false; self.wanted.len()];
        for (_, condition) in &self.conditions {
            mark_columns(condition, own_env.col_names, &mut checked);
        }
        let decode = Decode::new(&self.decoder, &self.wanted, checked, self.keeps_most);
        // With a limit, it is only known after all rows before it whether a row is needed.
        let takes_all = self.skip == 0 && self.limit.is_none();
        let parts = match self.needed.take() {
            Some(rows) => (self.parts).min(rows.div_ceil(self.rows_per_part.max(1))),
            None => self.parts,
        };
        if parts > 0
            && takes_all
            && self.may_share
            && let Some(Source::Table((start, end), false)) = &self.source
        {
            let reader = Reader {
                snapshot: &self.snapshot,
                decode: &decode,
                conditions: &self.conditions,
                outputs: &self.outputs,
                types: &self.columns,
                columns: &columns,
                env: &env,
                interrupt,
            };
            let range = (start.as_deref(), end.as_deref());
            let round = reader.round(range, parts)?;
            self.rows_per_part = round.rows.len() / round.parts;
            self.parts = match round.has_large_rows {
                true => 1,
                false => (2 * parts).min(MOST_PARTS),
            };
            self.keeps_most = decode.is_better_at_once(round.seen, round.kept);
            (self.source, self.failed) = (round.rest, round.failed);
            return Ok(round.rows);
        }
        let max_bytes = PART_BYTES.load(Relaxed);
        let mut bytes = 0;
        // Of one table: rows read, and those that meet the conditions.
        let (mut seen, mut kept) = (0_usize, 0_usize);
        let mut row = match &mut self.joined {
            Some(joined) => std::mem::take(&mut joined.row),
            None => vec![Value::Null; self.names.len()],
        };
        let mut give = Give {
            outputs: &self.outputs,
            env: &env,
            skip: &mut self.skip,
            limit: &mut self.limit,
            out: &mut out,
        };
        // Give the matches of the row that was read last. False if the part is full before the end.
        let give_joined =
            |joined: &mut Joined, row: &mut [Value], give: &mut Give<'_>, bytes: &mut usize| {
                while joined.is_open {
                    if *give.limit == Some(0) {
                        joined.is_open = false;
                    } else if *bytes >= max_bytes {
                        return Ok::<_, SqlError>(false);
                    } else if joined.next_match(row, &env, interrupt)? {
                        *bytes += give.row(row, Some(joined))?;
                    }
                }
                Ok(true)
            };
        let mut goes_on = true;
        if let Some(joined) = &mut self.joined {
            goes_on = give_joined(joined, &mut row, &mut give, &mut bytes)?;
        }
        let shorten = |row: &mut ValueReader<'_>| columns.shorten(row);
        // False if this was the last row of the part.
        let mut read = |raw: &[u8]| -> SqlResult<bool> {
            interrupt.tick()?;
            if *give.limit == Some(0) {
                return Ok(false);
            }
            let own_row = &mut row[own.clone()];
            let has_all = decode.start(raw, own_row)?;
            let Some(joined) = &mut self.joined else {
                seen += 1;
                if !all_hold(&self.conditions, &row, &env)? {
                    return Ok(true);
                }
                kept += 1;
                if !has_all {
                    decode.others(raw, &mut row)?;
                }
                if give.row(&mut row, None)? > 0 {
                    bytes += raw.len();
                }
                return Ok(bytes < max_bytes && *give.limit != Some(0));
            };
            joined.seen.0 += 1;
            bytes += raw.len();
            let failed = match all_hold(&self.conditions, own_row, &own_env) {
                Ok(true) => false,
                Ok(false) => return Ok(bytes < max_bytes),
                // Maybe there is no match for it.
                Err(_) => {
                    interrupt.check()?;
                    true
                }
            };
            if !has_all {
                decode.others(raw, own_row)?;
            }
            joined.begin(failed);
            Ok(give_joined(joined, &mut row, &mut give, &mut bytes)?
                && bytes < max_bytes
                && *give.limit != Some(0))
        };
        let rest = match self.source.take() {
            source if !goes_on => source,
            None => None,
            Some(Source::Table((start, end), backwards)) => {
                let mut last = None;
                (self.snapshot)
                    .for_each_in_range(
                        (start.as_deref(), end.as_deref()),
                        backwards,
                        Some(&shorten),
                        |key, raw| {
                            let goes_on = read(raw)?;
                            if !goes_on {
                                last = Some(key.to_vec());
                            }
                            Ok(goes_on)
                        },
                    )
                    .map_err(scan_error)?;
                last.map(|key| Source::Table(rest_of(start, end, key, backwards), backwards))
            }
            Some(Source::Index(mut walk)) => loop {
                let Some(key) = walk.next_row(&self.snapshot, interrupt)? else {
                    break None;
                };
                if let Some(raw) = self.snapshot.get_shortened(&key, &shorten)?
                    && !read(&raw)?
                {
                    break (!walk.is_done()).then_some(Source::Index(walk));
                }
            },
        };
        self.source = rest.filter(|_| self.limit != Some(0));
        self.keeps_most = decode.is_better_at_once(seen, kept);
        if let Some(joined) = &mut self.joined {
            joined.row = row;
        }
        // The first parts are small, so that little is read for nothing if the client wants no more.
        self.parts = match bytes > out.len().saturating_mul(PAGE_SIZE) {
            true => 1,
            false => 2,
        };
        self.rows_per_part = out.len();
        settle(&self.columns, &mut out)?;
        Ok(out)
    }

    /// Do many of the first rows meet the conditions on them? An index only has such rows.
    pub(super) fn keeps_many(
        &self,
        own: std::ops::Range<usize>,
        interrupt: &Interrupt,
    ) -> SqlResult<bool> {
        let Some(Source::Table((start, end), backwards)) = &self.source else {
            return Ok(true);
        };
        if self.conditions.is_empty() {
            return Ok(true);
        }
        let mut used = vec![false; self.wanted.len()];
        for (_, expr) in &self.conditions {
            mark_columns(expr, &self.names[own.clone()], &mut used);
        }
        let columns = Columns::new(self.table.id, used);
        let shorten = |row: &mut ValueReader<'_>| columns.shorten(row);
        let env = RowEnv {
            col_names: &self.names[own.clone()],
            types: &self.types[own],
            ..RowEnv::empty(&self.params, &self.branch)
        };
        let mut row = vec![Value::Null; self.wanted.len()];
        let (mut read, mut kept) = (0, 0);
        (self.snapshot)
            .for_each_in_range(
                (start.as_deref(), end.as_deref()),
                *backwards,
                Some(&shorten),
                |_, raw| {
                    interrupt.tick()?;
                    (self.decoder).decode_into_mask(raw, &columns.wanted, columns.end, &mut row)?;
                    read += 1;
                    kept += usize::from(all_hold(&self.conditions, &row, &env)?);
                    Ok(read < FIRST_ROWS)
                },
            )
            .map_err(scan_error)?;
        Ok(kept >= read / ROWS_PER_RESULT)
    }
}

/// Decodes the wanted columns of a row, those of the conditions first. The others only matter if the row
/// meets these.
pub(super) struct Decode<'a> {
    decoder: &'a RowDecoder,
    /// Each with one past its last column.
    wanted: (&'a [bool], usize),
    checked: (Vec<bool>, usize),
    others: (Vec<bool>, usize),
    /// If most rows meet the conditions, it is faster to go through each row once.
    at_once: bool,
}

impl<'a> Decode<'a> {
    fn new(decoder: &'a RowDecoder, wanted: &'a [bool], checked: Vec<bool>, at_once: bool) -> Self {
        let others: Vec<bool> = (wanted.iter().zip(&checked))
            .map(|(wanted, checked)| *wanted && !checked)
            .collect();
        Self {
            decoder,
            wanted: (wanted, columns_end(wanted)),
            checked: {
                let end = columns_end(&checked);
                (checked, end)
            },
            others: {
                let end = columns_end(&others);
                (others, end)
            },
            at_once,
        }
    }

    /// Decode what the conditions need. True if the other columns are there as well.
    pub(super) fn start(&self, raw: &[u8], row: &mut [Value]) -> SqlResult<bool> {
        // If that fails, it may be for a value of a row that is left out.
        let (wanted, end) = self.wanted;
        if self.at_once && (self.decoder.decode_into_mask(raw, wanted, end, row)).is_ok() {
            return Ok(true);
        }
        if self.checked.1 > 0 {
            (self.decoder).decode_into_mask(raw, &self.checked.0, self.checked.1, row)?;
        }
        Ok(false)
    }

    pub(super) fn others(&self, raw: &[u8], row: &mut [Value]) -> SqlResult<()> {
        match self.others.1 {
            0 => Ok(()),
            end => (self.decoder).decode_into_mask(raw, &self.others.0, end, row),
        }
    }

    /// Is one step better for the next part, if `kept` of the `seen` rows met the conditions?
    fn is_better_at_once(&self, seen: usize, kept: usize) -> bool {
        self.checked.1 > 0 && self.others.1 > 0 && 4 * kept > 3 * seen
    }
}

/// Make sure that the values have the types that the client was told.
pub(super) fn settle(columns: &[ColumnInfo], rows: &mut [Vec<Value>]) -> SqlResult<()> {
    let has_right_types = |rows: &mut [Vec<Value>]| {
        let known = (columns.iter()).map(|c| (c.name.clone(), Some(c.data_type.clone())));
        settle_types(known.collect(), rows) == columns
    };
    if !has_right_types(rows) {
        cast_intervals(columns, rows)?;
        if !has_right_types(rows) {
            return Err(SqlError::internal(
                "a value does not have the type of its column",
            ));
        }
    }
    Ok(())
}

/// One past the last of `columns`.
fn columns_end(columns: &[bool]) -> usize {
    columns.iter().rposition(|&c| c).map_or(0, |i| i + 1)
}

/// Puts rows in the result.
pub(super) struct Give<'a> {
    pub(super) outputs: &'a [Output],
    pub(super) env: &'a RowEnv<'a>,
    pub(super) skip: &'a mut usize,
    pub(super) limit: &'a mut Option<usize>,
    pub(super) out: &'a mut Vec<Vec<Value>>,
}

impl Give<'_> {
    /// Returns about how large the values are, at least 1, or 0 if `OFFSET` skips the row.
    pub(super) fn row(&mut self, row: &mut [Value], joined: Option<&Joined>) -> SqlResult<usize> {
        if *self.skip > 0 {
            *self.skip -= 1;
            return Ok(0);
        }
        // The next match needs the row again.
        let is_last = joined.is_none_or(Joined::is_last);
        let values = (self.outputs.iter()).map(|output| match output {
            Output::Take(i) if is_last => {
                row[*i].loaded()?;
                Ok(std::mem::replace(&mut row[*i], Value::Null))
            }
            Output::Take(i) | Output::Copy(i) => row[*i].loaded().cloned(),
            Output::Joined(step, column) => match joined {
                Some(joined) => joined.value(*step, *column).loaded().cloned(),
                None => Err(SqlError::internal("there is no joined table")),
            },
            Output::Expr(output) => match &**output {
                (Some(compiled), _) => compiled.eval_val(row),
                (None, expr) => eval_expr(
                    expr,
                    &RowEnv {
                        values: row,
                        ..*self.env
                    },
                ),
            },
        });
        let values: Vec<Value> = values.collect::<SqlResult<_>>()?;
        // For one table, that of the stored row counts.
        let bytes = match joined {
            Some(_) => (values.iter())
                .map(|v| 32 + allocated(v).unwrap_or(256))
                .sum(),
            None => 0,
        };
        self.out.push(values);
        if let Some(limit) = self.limit {
            *limit -= 1;
        }
        Ok(bytes.max(1))
    }
}

/// A merge in an early version could leave texts in an `INTERVAL` column, or intervals in a `TEXT`
/// one. All rows are still sent, with the type of the column.
fn cast_intervals(columns: &[ColumnInfo], rows: &mut [Vec<Value>]) -> SqlResult<()> {
    for (value, column) in rows.iter_mut().flat_map(|row| row.iter_mut().zip(columns)) {
        if let (Value::Interval(_), dt @ DataType::Text)
        | (Value::Text(_), dt @ DataType::Interval) = (&*value, &column.data_type)
        {
            *value = value.cast_to(dt)?;
        }
    }
    Ok(())
}

/// What is left of a range after `key`.
pub(super) fn rest_of(
    start: Option<Vec<u8>>,
    end: Option<Vec<u8>>,
    mut key: Vec<u8>,
    backwards: bool,
) -> EncodedRange {
    if backwards {
        return (start, Some(key));
    }
    key.push(0);
    (Some(key), end)
}

/// Are all conditions true for `row`?
pub(super) fn all_hold<'c>(
    conditions: impl IntoIterator<Item = &'c Check>,
    row: &[Value],
    env: &RowEnv<'_>,
) -> SqlResult<bool> {
    for (compiled, expr) in conditions {
        if !holds(compiled.as_ref(), expr, row, env)? {
            return Ok(false);
        }
    }
    Ok(true)
}

pub(super) fn holds(
    compiled: Option<&CompiledExpr>,
    expr: &Expr,
    row: &[Value],
    env: &RowEnv<'_>,
) -> SqlResult<bool> {
    match compiled {
        Some(c) => c.eval_bool(row),
        None => {
            let env = RowEnv {
                values: row,
                ..*env
            };
            Ok(eval_expr(expr, &env)?.as_bool()? == Some(true))
        }
    }
}

pub(super) fn scan_error(e: Result<StoreError, SqlError>) -> SqlError {
    match e {
        Ok(e) => e.into(),
        Err(e) => e,
    }
}

/// Does the value of `expr` follow from the row alone, whenever that is read? This leaves out
/// subqueries, functions that write or give another result each time (`random`, `nextval`,
/// `setval`, `currval`), all functions made with `CREATE FUNCTION`, and those that look at the
/// session.
pub(crate) fn only_needs_row(expr: &Expr) -> bool {
    !contains_subquery(expr) && !contains_volatile(expr)
}

/// Is `expr` made only of parts whose value follows from the row alone, and always has the type that
/// is known before it runs? Everything else is left out, also what is not known here.
fn has_certain_type(expr: &Expr) -> bool {
    use BinaryOp::*;
    let all = |exprs: &[Expr]| exprs.iter().all(has_certain_type);
    match expr {
        Expr::Literal(_) | Expr::Param(_) | Expr::Identifier(_) | Expr::CompoundIdent(_) => true,
        Expr::Cast {
            expr,
            type_name: None,
            ..
        }
        | Expr::Unary { expr, .. }
        | Expr::IsNull { expr, .. } => has_certain_type(expr),
        Expr::Binary { left, op, right } => {
            let is_known = matches!(
                op,
                Add | Sub | Mul | Div | Mod | Concat | And | Or | Eq | Neq | Lt | Lte | Gt | Gte
            ) || matches!(
                op,
                Like | ILike | JsonGet | JsonGetText | JsonPath | JsonPathText
            );
            is_known && has_certain_type(left) && has_certain_type(right)
        }
        Expr::Between {
            expr, low, high, ..
        } => [expr, low, high].into_iter().all(|e| has_certain_type(e)),
        Expr::InList { expr, list, .. } => has_certain_type(expr) && all(list),
        Expr::Case {
            operand,
            when_then,
            else_expr,
        } => {
            (operand.iter().chain(else_expr)).all(|e| has_certain_type(e))
                && (when_then.iter()).all(|(w, t)| has_certain_type(w) && has_certain_type(t))
        }
        Expr::Function {
            name,
            args,
            distinct: false,
            over: None,
            filter: None,
            order_by,
            ..
        } => order_by.is_empty() && is_pure_function(name) && all(args),
        _ => false,
    }
}

/// Built-in functions that only look at their arguments, or at the time that is pinned for the
/// statement. A test runs each of them with all types of [`is_plain_type`].
pub fn is_pure_stream_function(name: &str) -> bool {
    is_pure_function(name)
}

fn is_pure_function(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "abs"
            | "btrim"
            | "ceil"
            | "ceiling"
            | "char_length"
            | "character_length"
            | "coalesce"
            | "concat"
            | "concat_ws"
            | "current_date"
            | "current_time"
            | "date_part"
            | "date_trunc"
            | "extract"
            | "floor"
            | "greatest"
            | "jsonb_array_length"
            | "jsonb_extract_path"
            | "jsonb_extract_path_text"
            | "jsonb_typeof"
            | "least"
            | "left"
            | "length"
            | "lower"
            | "ltrim"
            | "md5"
            | "localtime"
            | "localtimestamp"
            | "now"
            | "nullif"
            | "octet_length"
            | "position"
            | "regexp_replace"
            | "replace"
            | "right"
            | "round"
            | "rtrim"
            | "split_part"
            | "starts_with"
            | "strpos"
            | "substr"
            | "substring"
            | "timezone"
            | "trim"
            | "trunc"
            | "upper"
    )
}

/// Do all parts of `expr` have a type that is known now? Strings only get the type of what they stand
/// next to if they stand there alone, not inside of a `CASE` for example. That is fine if a text is
/// what comes out. Casts may only add types that a test runs with all functions, see [`is_plain_type`].
fn has_known_types(expr: &Expr, env: &TypeEnv<'_>) -> bool {
    let takes_text = matches!(expr, Expr::Cast { .. })
        || is_untyped_text(expr)
        || static_type(expr, env) == Some(DataType::Text);
    let is_known = |e: &Expr| match e {
        Expr::Literal(_) => true,
        Expr::Cast { data_type, .. } => {
            is_plain_type(data_type) || *data_type == DataType::Interval
        }
        e if is_untyped_text(e) => takes_text,
        e => static_type(e, env).is_some(),
    };
    let mut known = true;
    for_each_child(expr, &mut |e| {
        known = known && is_known(e) && has_known_types(e, env)
    });
    known
}

/// These also take arguments that they are not made for, and then return another type than told.
fn has_fitting_arguments(expr: &Expr, env: &TypeEnv<'_>) -> bool {
    use DataType::*;
    let mut fits = true;
    if let Expr::Binary {
        left,
        op: BinaryOp::Concat,
        right,
    } = expr
    {
        // With one JSON, that is the result only if the text happens to be JSON too.
        let is_json = |e: &Expr| static_type(e, env) == Some(Jsonb);
        fits = is_json(left) == is_json(right);
    } else if let Expr::Function { name, args, .. } = expr {
        let type_of = |i: usize| args.get(i).and_then(|arg| static_type(arg, env));
        fits = match name.to_ascii_lowercase().as_str() {
            "abs" => matches!(
                type_of(0),
                Some(Int2 | Int4 | Int8 | Float4 | Float8 | Numeric)
            ),
            "date_trunc" => matches!(
                type_of(1),
                Some(Date | Time | Timestamp | Timestamptz | Interval)
            ),
            _ => true,
        };
    }
    for_each_child(expr, &mut |e| fits = fits && has_fitting_arguments(e, env));
    fits
}

/// Is this made of strings and `NULL` only? They have no type of their own, and become texts.
fn is_untyped_text(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(value) => matches!(value, Value::Null | Value::Text(_)),
        Expr::Case {
            when_then,
            else_expr,
            ..
        } => (when_then.iter().map(|(_, then)| then))
            .chain(else_expr.as_deref())
            .all(is_untyped_text),
        Expr::Function { name, args, .. } => {
            name.eq_ignore_ascii_case("coalesce") && args.iter().all(is_untyped_text)
        }
        _ => false,
    }
}

/// The types of columns that an expression in a select list may use. `INTERVAL` is not one of them, see
/// [`cast_intervals`].
fn is_plain_type(data_type: &DataType) -> bool {
    use DataType::*;
    matches!(
        data_type,
        Bool | Int2 | Int4 | Int8 | Float4 | Float8 | Numeric | Text | Uuid | Jsonb
    ) || matches!(data_type, Date | Time | Timestamp | Timestamptz)
}

/// Does `expr` only use columns of plain types? A cast alone may be of any column.
fn has_plain_inputs(expr: &Expr, names: &[(Option<String>, String)], types: &[DataType]) -> bool {
    if let Expr::Cast { expr, .. } = expr
        && matches!(**expr, Expr::Identifier(_) | Expr::CompoundIdent(_))
    {
        return true;
    }
    let mut used = vec![false; names.len()];
    mark_columns(expr, names, &mut used);
    (used.iter().zip(types)).all(|(used, t)| !used || is_plain_type(t))
}

/// Mark the columns that `expr` uses.
pub(super) fn mark_columns(expr: &Expr, names: &[(Option<String>, String)], used: &mut [bool]) {
    super::levels::for_each_column(expr, &mut |table, name| {
        let is_it = |(q, n): &(Option<String>, String)| {
            let of_table = |t| q.as_deref().is_some_and(|q| q.eq_ignore_ascii_case(t));
            n.eq_ignore_ascii_case(name) && table.is_none_or(of_table)
        };
        match names.iter().position(is_it) {
            Some(i) => used[i] = true,
            // The name of the table stands for its whole row.
            None => used.fill(true),
        }
    });
}

/// A column, or the position of one in the select list. Sort keys after the primary key are not
/// computed, so others could not even fail.
fn is_plain_key(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::Identifier(_) | Expr::CompoundIdent(_) | Expr::Literal(Value::Int64(_))
    )
}

/// Does the order of row keys satisfy `ORDER BY`? If so, whether that is from the last one. Only
/// certain if the first column has no odd keys.
fn key_order(table: &TableSchema, alias: Option<&str>, order_by: &[OrderByExpr]) -> Option<bool> {
    let Some(first) = order_by.first() else {
        return Some(false);
    };
    // Of a deferrable primary key, two rows can have the same value for a while.
    let key = match table.has_pk_row_key() {
        true => &table.primary_key[..],
        false => &[],
    };
    for (i, ob) in order_by.iter().enumerate() {
        let name = extract_col_for_scan(&ob.expr, table, alias)?;
        let Some(&c) = key.get(i) else {
            // All rows differ in the columns before.
            continue;
        };
        let col = &table.columns[c];
        let data_type = &col.data_type;
        // Older versions wrote other keys for `-0.0` than for `0.0`.
        // Odd keys of a later column can be behind any value of those before it.
        let in_key_order = is_sortable_column(col)
            && !is_float(data_type)
            && (i == 0 || tag_with_odd_keys(data_type).is_none());
        if table.col_index(name) != Some(c) || ob.asc != first.asc || !in_key_order {
            return None;
        }
    }
    // Rows that tie come in the order of their keys, which is not that of going backwards.
    let is_unique = !key.is_empty() && order_by.len() >= key.len();
    (is_unique || !key.is_empty() && first.asc).then_some(!first.asc)
}

/// The scan of a statement that may stop after one part.
pub(super) struct FirstPart<'a> {
    pub(super) view: &'a dyn KvView,
    pub(super) table: &'a TableSchema,
    pub(super) alias: Option<&'a str>,
    pub(super) names: &'a [(Option<String>, String)],
    pub(super) types: &'a [DataType],
    pub(super) where_clause: Option<&'a Expr>,
    pub(super) order_by: &'a [OrderByExpr],
    pub(super) limit: Option<usize>,
    pub(super) params: &'a [Value],
    pub(super) columns: Option<&'a Columns<'a>>,
    /// What the statement reads, unless that is the transaction.
    pub(super) snapshot: Option<&'a Arc<ReadSnapshot>>,
}

/// Does this read an index, but return the rows in the order of the table?
pub(super) fn keeps_table_order(plan: &ScanPlan) -> bool {
    let ScanPlan::IndexRangeScan { in_table_order, .. } = plan else {
        return false;
    };
    *in_table_order
}

impl Session {
    /// May the rows of `stmt` be read while the first ones are sent?
    pub fn can_stream(&self, stmt: &Statement) -> bool {
        matches!(stmt, Statement::Query(q) if self.can_stream_query(q))
    }

    /// Once the first rows are sent nothing can run again, and other statements can run in between.
    pub(super) fn can_stream_query(&self, query: &Query) -> bool {
        // UNION and VALUES put their rows together first.
        let SetExpr::Select(sel) = &query.body else {
            return false;
        };
        // These note everything that was read, up to the end of the statement.
        let notes_reads = self.is_tracking_reads()
            || (self.tx.as_ref()).is_some_and(|tx| tx.isolation == IsolationLevel::Serializable);
        // Subqueries, functions and views are not followed.
        let only_tables = query.with.is_empty()
            && match sel.joins.is_empty() {
                true => matches!(&sel.from[..], [TableFactor::Table { .. }]),
                false => may_stream_join(&sel.from, &sel.joins),
            };
        // These need all rows before the first one comes out.
        let needs_all = sel.distinct
            || !sel.distinct_on.is_empty()
            || !sel.group_by.is_empty()
            || sel.having.is_some();
        // The types have to be known before the first row, see there. That also leaves out
        // aggregates, window functions, `unnest` and all functions that may write.
        let is_certain = |item: &SelectItem| match item {
            SelectItem::Wildcard | SelectItem::QualifiedWildcard(_) => true,
            SelectItem::Expr { expr, .. } => has_certain_type(expr),
        };
        let is_fixed = |e: &Option<Expr>| {
            (e.as_ref()).is_none_or(|e| matches!(e, Expr::Literal(_) | Expr::Param(_)))
        };
        !notes_reads
            && only_tables
            && !needs_all
            // FOR UPDATE locks all rows before it returns.
            && query.locking.is_none()
            && sel.projection.iter().all(is_certain)
            // The scan ends early only if all subqueries have become values, see `known_values`. So
            // none that writes or locks has run then, and it can run again as a whole.
            && sel.where_clause.as_ref().is_none_or(only_needs_row_and_values)
            // They are computed again when the stream begins.
            && query.order_by.iter().all(|ob| is_plain_key(&ob.expr))
            && is_fixed(&query.limit)
            && is_fixed(&query.offset)
    }

    /// `execute_checked` for a statement that [`Self::can_stream`] allows. A large result only has
    /// its first rows. The rest comes from [`Self::next_rows`], and the statement is running until
    /// the `ClientWait` is dropped.
    pub fn execute_in_parts(
        &mut self,
        stmt: &Statement,
        params: &[Value],
        types: Vec<Option<DataType>>,
        check: impl Fn(&Session) -> SqlResult<()>,
    ) -> SqlResult<(QueryResult, Option<(RowStream, ClientWait)>)> {
        let Statement::Query(query) = stmt else {
            return Err(SqlError::internal("only a query can be read in parts"));
        };
        self.check_not_aborted()?;
        // Before the statement, so that no cancel gets lost between two parts.
        let running = self.wait_for_client()?;
        *self.param_types.get_mut() = types;
        self.channel_actions.clear();
        let (first, rest) = self.run_statement(|s| {
            s.check_tables(&check)?;
            s.read_first_part(query, params, |s, offer| {
                s.execute_offering(stmt, params, offer)
            })
        })?;
        Ok((first, rest.map(|rest| (rest, running))))
    }

    /// `run`, which executes `query`, or only its first part. Requires `can_stream`.
    pub(super) fn read_first_part(
        &mut self,
        query: &Query,
        params: &[Value],
        run: impl Fn(&mut Self, Option<&Offer>) -> SqlResult<QueryResult>,
    ) -> SqlResult<(QueryResult, Option<RowStream>)> {
        let offer = Offer::default();
        let res = run(self, Some(&offer));
        let Some(stream) = offer.taken.into_inner() else {
            return Ok((res?, offer.rest_of_join.into_inner()));
        };
        match self.start_stream(*stream, query, params)? {
            Some(started) => Ok(started),
            None => Ok((run(self, None)?, None)),
        }
    }

    /// More rows of a result, after the first ones were sent.
    pub fn next_rows(&self, stream: &mut RowStream) -> SqlResult<Vec<Vec<Value>>> {
        let _now_guard = pin_now_us(Some(stream.now_us));
        let _zone_guard = time_zone::use_zone(stream.zone.clone());
        let _trgm_guard = trgm::use_session(stream.trgm_limits, self.interrupt());
        stream.next_part(&self.interrupt)
    }

    /// The snapshot that the running statement reads `[start, end)` from, if that is all it takes.
    pub(super) fn plain_snapshot(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
    ) -> SqlResult<Option<Arc<ReadSnapshot>>> {
        let Some(tx) = &self.tx else {
            return self.current_view_snapshot();
        };
        let notes_reads = tx.track_reads || tx.isolation == IsolationLevel::Serializable;
        // The rows that the transaction wrote itself are not in the snapshot.
        let has_changes = || overlay_range(&tx.overlay, start, end).next().is_some();
        Ok((!notes_reads && !has_changes()).then(|| Arc::clone(&tx.snapshot)))
    }

    /// The rows for a scan that may end within one part. If it does not, this fails and leaves the
    /// stream that has to take over. `None` if the scan has to run as usual.
    pub(super) fn scan_first_part(
        &self,
        offer: &Offer,
        base: &ScanPlan,
        scan: &FirstPart<'_>,
    ) -> SqlResult<Option<KeyedRows>> {
        let table = scan.table;
        // An enum has become a function that looks up its labels.
        if scan.where_clause.is_some_and(|w| !only_needs_row(w)) {
            return Ok(None);
        }
        let Some((source, snapshot)) = self.stream_source(base, scan)? else {
            return Ok(None);
        };
        let Source::Table((start, end), backwards) = source else {
            return self.take_offer(offer, scan, snapshot, source);
        };
        let range = (start.as_deref(), end.as_deref());

        let limit = scan.limit.filter(|_| scan.where_clause.is_none());
        let limit = limit.unwrap_or(usize::MAX);
        let max_bytes = PART_BYTES.load(Relaxed);
        let decoder = RowDecoder::new(table);
        let (mut rows, mut bytes) = (KeyedRows::new(), 0);
        let mut is_too_large = false;
        let columns = scan.columns;
        let shorten = |row: &mut ValueReader<'_>| match columns {
            Some(columns) => columns.shorten(row),
            None => Ok(None),
        };
        snapshot
            .for_each_in_range(range, backwards, Some(&shorten), |key, raw| {
                self.interrupt.tick()?;
                if rows.len() >= limit {
                    return Ok(false);
                }
                is_too_large = bytes >= max_bytes;
                if is_too_large {
                    return Ok(false);
                }
                bytes += raw.len();
                // `shorten` is only for values outside of the leaf.
                let row = match columns {
                    Some(columns) => decoder.decode_columns(raw, columns)?,
                    None => decoder.decode(raw)?,
                };
                rows.push((key[self.db_prefix.len()..].to_vec(), row));
                Ok(true)
            })
            .map_err(scan_error)?;
        if !is_too_large {
            return Ok(Some(rows));
        }
        self.take_offer(
            offer,
            scan,
            snapshot,
            Source::Table((start, end), backwards),
        )
    }

    /// Where to read the rows of a scan from in parts, in the right order. `None` if it has to run as
    /// usual.
    pub(super) fn stream_source(
        &self,
        base: &ScanPlan,
        scan: &FirstPart<'_>,
    ) -> SqlResult<Option<(Source, Arc<ReadSnapshot>)>> {
        let table = scan.table;
        if let Some((walk, snapshot)) = self.index_walk(base, scan)? {
            return Ok(Some((Source::Index(Box::new(walk)), snapshot)));
        }
        let env = RowEnv::empty(scan.params, &self.branch);
        let (start, end) = match base {
            ScanPlan::SeqScan { .. } => {
                let prefix = row_prefix(table.id);
                let end = next_prefix(&prefix);
                (Some(prefix), end)
            }
            ScanPlan::IndexRangeScan {
                index: None,
                eq,
                low,
                high,
                ..
            } if eq.is_empty() => index_range(table, None, eq, low, high, &env)?,
            _ => return Ok(None),
        };
        let stops_early = scan.where_clause.is_some() && scan.limit.is_some_and(|l| l < FEW_ROWS);
        let backwards = match key_order(table, scan.alias, scan.order_by) {
            Some(backwards) if !stops_early => backwards,
            _ => return Ok(None),
        };
        let needs_key_order =
            !scan.order_by.is_empty() || matches!(base, ScanPlan::IndexRangeScan { .. });
        if needs_key_order && self.has_odd_row_keys(scan)? {
            return Ok(None);
        }
        let scope = |key: Vec<u8>| [&self.db_prefix[..], &key].concat();
        let (start, end) = (start.map(scope), end.map(scope));
        let range = (start.as_deref(), end.as_deref());
        let snapshot = match scan.snapshot {
            Some(snapshot) => Arc::clone(snapshot),
            None => match self.plain_snapshot(range.0, range.1)? {
                Some(snapshot) => snapshot,
                None => return Ok(None),
            },
        };
        Ok(Some((Source::Table((start, end), backwards), snapshot)))
    }

    /// Did older versions write keys that are elsewhere in the order of the rows?
    fn has_odd_row_keys(&self, scan: &FirstPart<'_>) -> SqlResult<bool> {
        let Some(&first) = scan.table.primary_key.first() else {
            return Ok(false);
        };
        let data_type = &scan.table.columns[first].data_type;
        has_odd_keys(scan.view, &row_prefix(scan.table.id), data_type)
    }

    /// An index that has the rows in the right order, and what to read it from.
    fn index_walk(
        &self,
        base: &ScanPlan,
        scan: &FirstPart<'_>,
    ) -> SqlResult<Option<(IndexWalk, Arc<ReadSnapshot>)>> {
        let reads_index = matches!(
            base,
            ScanPlan::IndexScan { .. }
                | ScanPlan::KeyLookup(_)
                | ScanPlan::IndexRangeScan { index: Some(_), .. }
        );
        let sorts_all = matches!(base, ScanPlan::SeqScan { .. })
            && scan.where_clause.is_none()
            && key_order(scan.table, scan.alias, scan.order_by).is_none();
        if !reads_index && !sorts_all || scan.limit.is_some_and(|l| l < FEW_ROWS) {
            return Ok(None);
        }
        let planning = Planning {
            view: scan.view,
            env: &RowEnv::empty(scan.params, &self.branch),
            interrupt: &self.interrupt,
            max_lookup_cost: u64::MAX,
            known_rows: &[],
        };
        let min_entries = PART_BYTES.load(Relaxed) / BYTES_PER_ROW;
        let table_order = match keeps_table_order(base) {
            true => key_order(scan.table, scan.alias, scan.order_by),
            false => None,
        };
        if table_order.is_some() && !scan.order_by.is_empty() && self.has_odd_row_keys(scan)? {
            return Ok(None);
        }
        // The keys of the rows are sorted instead.
        let order_by = match table_order {
            Some(_) => &[],
            None => scan.order_by,
        };
        let query = &FirstPart { order_by, ..*scan };
        let walk = plan_index_walk(query, base, min_entries, (&planning, &self.db_prefix))?;
        let Some(mut walk) = walk else {
            return Ok(None);
        };
        let mut snapshot = scan.snapshot.map(Arc::clone);
        if snapshot.is_none() {
            // The transaction may have written rows, or the whole index.
            let rows = row_prefix(scan.table.id);
            let rows = (rows.clone(), next_prefix(&rows));
            for (start, end) in walk.ranges().chain([&rows]) {
                let scope = |key: &[u8]| [&self.db_prefix[..], key].concat();
                let (start, end) = (scope(start), end.as_deref().map(scope));
                snapshot = self.plain_snapshot(Some(&start), end.as_deref())?;
                if snapshot.is_none() {
                    return Ok(None);
                }
            }
        }
        if let (Some(backwards), Some(snapshot)) = (table_order, &snapshot) {
            walk.sort_by_table(snapshot, backwards, &self.interrupt)?;
            return Ok(Some((walk, Arc::clone(snapshot))));
        }
        match snapshot {
            Some(snapshot) if walk.is_worth_it(&snapshot, scan.table)? => {
                Ok(Some((walk, snapshot)))
            }
            _ => Ok(None),
        }
    }

    /// End the scan, and leave a stream that reads all rows of `source`.
    fn take_offer(
        &self,
        offer: &Offer,
        scan: &FirstPart<'_>,
        snapshot: Arc<ReadSnapshot>,
        source: Source,
    ) -> SqlResult<Option<KeyedRows>> {
        let mut stream = self.new_stream(
            scan.table,
            (source, snapshot),
            scan.where_clause.cloned(),
            scan.params,
        );
        (stream.names, stream.types) = (scan.names.to_vec(), scan.types.to_vec());
        if offer.taken.set(Box::new(stream)).is_err() {
            return Err(SqlError::internal("two scans got the same offer"));
        }
        Err(SqlError::internal("this result has to be read in parts"))
    }

    /// A stream that still needs its columns and conditions.
    pub(super) fn new_stream(
        &self,
        table: &TableSchema,
        (source, snapshot): (Source, Arc<ReadSnapshot>),
        where_clause: Option<Expr>,
        params: &[Value],
    ) -> RowStream {
        RowStream {
            snapshot,
            source: Some(source),
            table: table.clone(),
            decoder: RowDecoder::new(table),
            names: Vec::new(),
            types: Vec::new(),
            wanted: Vec::new(),
            where_clause,
            conditions: Vec::new(),
            outputs: Vec::new(),
            columns: Vec::new(),
            skip: 0,
            limit: None,
            joined: None,
            keeps_most: false,
            may_share: false,
            parts: 0,
            rows_per_part: 0,
            needed: None,
            failed: None,
            params: params.to_vec(),
            branch: self.branch.clone(),
            // The clock of the statement, also outside of a transaction.
            now_us: effective_now_us(),
            zone: time_zone::current(),
            trgm_limits: trgm::Limits::from_settings(|n| self.setting(n)),
        }
    }

    /// Read the first part. `None` if `query` cannot be read in parts after all.
    fn start_stream(
        &self,
        mut stream: RowStream,
        query: &Query,
        params: &[Value],
    ) -> SqlResult<Option<(QueryResult, Option<RowStream>)>> {
        let SetExpr::Select(sel) = &query.body else {
            return Ok(None);
        };
        let ctes = CteMap::new();
        (stream.limit, stream.skip) = self.limit_and_offset(query, params, &ctes)?;
        let (names, types) = (&stream.names, &stream.types);
        // As `exec_select` does it. This can add functions, like one that knows the order of an enum.
        let sel = self.with_enum_order(sel, params, &ctes)?;
        let sel = self.resolve_select(&sel, names, types, &ctes)?;

        let mut conjuncts = Vec::new();
        if let Some(w) = &stream.where_clause {
            split_and_conjuncts(w, &mut conjuncts);
        }
        stream.conditions = (self
            .compile_conditions(conjuncts, names, params, None)
            .into_iter())
        .map(|(compiled, e)| (compiled, e.clone()))
        .collect();
        let found = self.outputs_of(&sel.projection, (names, types), params, &ctes)?;
        let Some((outputs, columns)) = found else {
            return Ok(None);
        };
        (stream.outputs, stream.columns) = (outputs, columns);

        // Once rows were sent, it is too late to find out that a column is missing.
        let mut used = take_unused(&mut stream.outputs, names);
        for (_, expr) in &stream.conditions {
            mark_columns(expr, names, &mut used);
        }
        if self.read_all_columns.get() {
            used.fill(true);
        }
        stream.wanted = used;
        stream.may_share = stream.needs_only_rows();

        let first = match stream.next_part(&self.interrupt) {
            Ok(rows) => rows,
            Err(e) if e.sqlstate() == "XX000" => return Ok(None),
            Err(e) => return Err(e),
        };
        let first = QueryResult::rows(stream.columns.clone(), first);
        Ok(Some((first, (!stream.is_done()).then_some(stream))))
    }

    /// Where the values of a select list come from, and its columns. `None` if a type is not certain.
    /// All expressions have to be resolved.
    #[allow(clippy::type_complexity)]
    pub(super) fn outputs_of(
        &self,
        items: &[SelectItem],
        (names, types): (&select::Bindings, &[DataType]),
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Option<(Vec<Output>, Vec<ColumnInfo>)>> {
        let mut outputs = Vec::new();
        for item in items {
            match item {
                SelectItem::Wildcard => {
                    outputs.extend(star_columns(names).into_iter().map(Output::Copy));
                }
                SelectItem::QualifiedWildcard(q) => {
                    outputs.extend(columns_of(names, q).into_iter().map(Output::Copy));
                }
                SelectItem::Expr { expr, .. } => {
                    let output = match compile_expr(expr, names, params) {
                        Some(CompiledExpr::Col(i)) => Output::Copy(i),
                        compiled => {
                            let is_certain = has_certain_type(expr)
                                && has_plain_inputs(expr, names, types)
                                && self.with_types(names, types, ctes, |env| {
                                    has_known_types(expr, env) && has_fitting_arguments(expr, env)
                                });
                            if !is_certain {
                                return Ok(None);
                            }
                            Output::Expr(Box::new((compiled, expr.clone())))
                        }
                    };
                    outputs.push(output);
                }
            }
        }
        let columns = self.select_columns(items, names, types, ctes);
        if columns.len() != outputs.len() {
            return Ok(None);
        }
        let is_text = |output: &Output| matches!(output, Output::Expr(e) if is_untyped_text(&e.1));
        let Some(columns) = (columns.into_iter().zip(&outputs))
            .map(|((name, data_type), output)| {
                let data_type = data_type.or_else(|| is_text(output).then_some(DataType::Text))?;
                Some(ColumnInfo {
                    name,
                    data_type,
                    own_oid: None,
                })
            })
            .collect::<Option<Vec<_>>>()
            // The fields of a composite type have types of their own.
            .filter(|c| c.iter().all(|c| c.data_type.composite().is_none()))
        else {
            return Ok(None);
        };
        Ok(Some((outputs, columns)))
    }
}

/// Let the last output that uses a column take its value. Returns the columns that are used.
pub(super) fn take_unused(outputs: &mut [Output], names: &[(Option<String>, String)]) -> Vec<bool> {
    let mut used = vec![false; names.len()];
    for output in outputs.iter_mut().rev() {
        match output {
            Output::Take(i) | Output::Copy(i) => {
                if !std::mem::replace(&mut used[*i], true) {
                    *output = Output::Take(*i);
                }
            }
            Output::Joined(..) => {}
            Output::Expr(output) => mark_columns(&output.1, names, &mut used),
        }
    }
    used
}
