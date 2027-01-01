//! Making the entries of a new B-tree index (or primary key) on several cores.
//!
//! Each thread reads only the columns of the index, and puts the keys one after the other into
//! blocks, which it sorts when they are full. That needs no memory for the rows, and no allocation
//! per key. A loser tree merges the sorted blocks directly into the `WriteBatch` while freeing
//! finished blocks, checking interrupts, and catching duplicate keys in unique indexes.

use super::*;

/// Tables smaller than this are faster on the single-thread path (avoids parallel-scan setup).
const MIN_ROWS: u64 = 1_000;

/// How many keys a block has at most, and after how many bytes no other one is added.
const KEYS_PER_BLOCK: usize = if cfg!(debug_assertions) { 50 } else { 1 << 16 };
const BYTES_PER_BLOCK: usize = 8 << 20;

/// Sentinel for an exhausted block in the loser tree.
const DONE: usize = usize::MAX;

/// An entry, as a part of the bytes of its block.
#[derive(Clone, Copy)]
struct Entry {
    /// The first bytes of what differs between the keys. Mostly that is enough to compare them.
    head: u128,
    start: u32,
    /// For index entries: end of the unique prefix, or `start` if duplicates are allowed.
    /// For PK rekey entries (`Block::has_value == true`): end of the row key (payload follows).
    unique_end: u32,
    end: u32,
}

#[derive(Default)]
struct Block {
    bytes: Vec<u8>,
    entries: Vec<Entry>,
    has_value: bool,
    mem: crate::memory::MemoryReservation,
}

impl Block {
    fn for_values() -> Self {
        Self {
            bytes: Vec::new(),
            entries: Vec::new(),
            has_value: true,
            mem: crate::memory::MemoryReservation::new(),
        }
    }

    #[inline]
    fn key(&self, entry: &Entry) -> &[u8] {
        let end = if self.has_value {
            entry.unique_end
        } else {
            entry.end
        };
        &self.bytes[entry.start as usize..end as usize]
    }

    #[inline]
    fn value(&self, entry: &Entry) -> &[u8] {
        &self.bytes[entry.unique_end as usize..entry.end as usize]
    }

    /// Adds the entry that is at the end of `bytes`, from `start`.
    fn add(&mut self, start: usize, unique_end: usize, prefix_len: usize) -> SqlResult<()> {
        let entry_bytes = self.bytes.len() - start;
        self.mem
            .try_grow_with(|| entry_bytes + std::mem::size_of::<Entry>())?;
        let mut head = [0; 16];
        let key_end = if self.has_value {
            unique_end
        } else {
            self.bytes.len()
        };
        let key = &self.bytes[start + prefix_len..key_end];
        let len = key.len().min(head.len());
        head[..len].copy_from_slice(&key[..len]);
        self.entries.push(Entry {
            head: u128::from_be_bytes(head),
            start: start as u32,
            unique_end: unique_end as u32,
            end: self.bytes.len() as u32,
        });
        Ok(())
    }

    fn is_full(&self) -> bool {
        self.entries.len() >= KEYS_PER_BLOCK || self.bytes.len() >= BYTES_PER_BLOCK
    }

    fn sort(&mut self) {
        let mut entries = std::mem::take(&mut self.entries);
        entries.sort_unstable_by(|a, b| {
            (a.head.cmp(&b.head)).then_with(|| self.key(a).cmp(self.key(b)))
        });
        self.entries = entries;
    }

    fn take(&mut self) -> Self {
        let has_value = self.has_value;
        std::mem::replace(
            self,
            Self {
                bytes: Vec::new(),
                entries: Vec::new(),
                has_value,
                mem: crate::memory::MemoryReservation::new(),
            },
        )
    }
}

/// Cursor over a sorted [`Block`]. Frees the block's memory once exhausted.
struct Cursor {
    block: Block,
    pos: usize,
}

impl Cursor {
    fn new(block: Block) -> Self {
        Self { block, pos: 0 }
    }

    #[inline]
    fn current(&self) -> &Entry {
        &self.block.entries[self.pos]
    }

    #[inline]
    fn current_key(&self) -> &[u8] {
        self.block.key(&self.block.entries[self.pos])
    }

    #[inline]
    fn current_value(&self) -> &[u8] {
        self.block.value(&self.block.entries[self.pos])
    }

    /// Move to the next entry; returns `false` and drops the block's buffers when done.
    #[inline]
    fn advance(&mut self) -> bool {
        self.pos += 1;
        if self.pos < self.block.entries.len() {
            true
        } else {
            self.block = Block::default();
            false
        }
    }
}

/// Whether active cursor `a`'s current key is strictly less than active cursor `b`'s.
#[inline]
fn cursor_less(cursors: &[Cursor], a: usize, b: usize) -> bool {
    let ea = cursors[a].current();
    let eb = cursors[b].current();
    match ea.head.cmp(&eb.head) {
        std::cmp::Ordering::Less => true,
        std::cmp::Ordering::Greater => false,
        std::cmp::Ordering::Equal => cursors[a].current_key() < cursors[b].current_key(),
    }
}

/// Tournament (loser) tree merging `cursors` in ascending key order with one comparison per level.
struct LoserTree {
    cursors: Vec<Cursor>,
    losers: Vec<usize>,
    size: usize,
    winner: usize,
}

impl LoserTree {
    fn new(blocks: Vec<Block>) -> Self {
        let k = blocks.len();
        debug_assert!(k >= 2);
        let size = k.next_power_of_two();
        let cursors: Vec<Cursor> = blocks.into_iter().map(Cursor::new).collect();
        let mut winners = vec![DONE; 2 * size];
        for (i, slot) in winners[size..size + k].iter_mut().enumerate() {
            *slot = i;
        }
        let mut losers = vec![DONE; size];
        for p in (1..size).rev() {
            let left = winners[2 * p];
            let right = winners[2 * p + 1];
            let left_wins = match (left, right) {
                (_, DONE) => true,
                (DONE, _) => false,
                (l, r) => !cursor_less(&cursors, r, l),
            };
            if left_wins {
                winners[p] = left;
                losers[p] = right;
            } else {
                winners[p] = right;
                losers[p] = left;
            }
        }
        Self {
            cursors,
            losers,
            size,
            winner: winners[1],
        }
    }

    /// Advance the current winner and replay up to the root to find the next smallest cursor.
    #[inline]
    fn advance_winner(&mut self) {
        let mut p = (self.size + self.winner) >> 1;
        let mut champ = if self.cursors[self.winner].advance() {
            self.winner
        } else {
            DONE
        };
        while p > 0 {
            let challenger = self.losers[p];
            if challenger != DONE
                && (champ == DONE || cursor_less(&self.cursors, challenger, champ))
            {
                self.losers[p] = champ;
                champ = challenger;
            }
            p >>= 1;
        }
        self.winner = champ;
    }
}

/// A number of an older version may have another key than the same one of this version.
fn may_have_other_keys(schema: &TableSchema, col: usize) -> bool {
    matches!(
        schema.columns[col].data_type,
        DataType::Numeric | DataType::Float8
    )
}

/// Keeps the evaluation error from the earliest row in key order across parallel scan workers.
struct FirstError {
    found: std::sync::atomic::AtomicBool,
    first: std::sync::Mutex<Option<(Vec<u8>, SqlError)>>,
}

impl FirstError {
    fn new() -> Self {
        Self {
            found: std::sync::atomic::AtomicBool::new(false),
            first: std::sync::Mutex::new(None),
        }
    }

    #[inline]
    fn has_earlier(&self, key: &[u8]) -> bool {
        if !self.found.load(std::sync::atomic::Ordering::Relaxed) {
            return false;
        }
        let guard = self.first.lock().unwrap();
        guard.as_ref().is_some_and(|(k, _)| k.as_slice() < key)
    }

    fn record(&self, key: &[u8], err: SqlError) {
        let mut guard = self.first.lock().unwrap();
        if guard.as_ref().is_none_or(|(k, _)| key < k.as_slice()) {
            *guard = Some((key.to_vec(), err));
            self.found.store(true, std::sync::atomic::Ordering::Relaxed);
        }
    }

    fn into_entry(self) -> Option<(Vec<u8>, SqlError)> {
        self.first.into_inner().unwrap()
    }
}

/// Errors that must abort the scan immediately without being masked or reordered by `FirstError`.
#[inline]
fn is_fatal_scan_error(e: &SqlError) -> bool {
    matches!(e, SqlError::Store(_) | SqlError::OutOfMemory(_)) || e.sqlstate() == "57014"
}

/// Mark every column referenced by `idx`'s predicate and keys.
fn mark_index_columns(idx: &IndexSchema, names: &[(Option<String>, String)], used: &mut [bool]) {
    if let Some(pred) = &idx.where_clause {
        super::stream::mark_columns(pred, names, used);
    }
    if idx.is_expression_index() {
        for expr in &idx.expressions {
            super::stream::mark_columns(expr, names, used);
        }
    } else {
        for &c in &idx.columns {
            used[c] = true;
        }
    }
}

fn plain_col_index(expr: &Expr, names: &[(Option<String>, String)]) -> Option<usize> {
    match expr {
        Expr::Identifier(name) => names.iter().position(|(_, n)| n.eq_ignore_ascii_case(name)),
        Expr::CompoundIdent(parts) => {
            let [table, name] = &parts[..] else {
                return None;
            };
            names.iter().position(|(q, n)| {
                q.as_deref().is_some_and(|t| t.eq_ignore_ascii_case(table))
                    && n.eq_ignore_ascii_case(name)
            })
        }
        _ => None,
    }
}

/// True if `c` contains a searched `CASE WHEN` whose condition uses `AND`/`OR` (where
/// `CompiledExpr::Case` delegates to `eval_bool`, which short-circuits `NULL AND err`).
fn has_case_bool_op(c: &CompiledExpr) -> bool {
    fn has_and_or(c: &CompiledExpr) -> bool {
        match c {
            CompiledExpr::And(..) | CompiledExpr::Or(..) => true,
            CompiledExpr::Not(a)
            | CompiledExpr::Neg(a)
            | CompiledExpr::Cast(a, _)
            | CompiledExpr::IsNull { expr: a, .. }
            | CompiledExpr::InSet { expr: a, .. }
            | CompiledExpr::Like { expr: a, .. } => has_and_or(a),
            CompiledExpr::Add(a, b)
            | CompiledExpr::Sub(a, b)
            | CompiledExpr::Mul(a, b)
            | CompiledExpr::Div(a, b)
            | CompiledExpr::Eq(a, b)
            | CompiledExpr::NotEq(a, b)
            | CompiledExpr::Lt(a, b)
            | CompiledExpr::LtEq(a, b)
            | CompiledExpr::Gt(a, b)
            | CompiledExpr::GtEq(a, b)
            | CompiledExpr::LikeDynamic {
                expr: a,
                pattern: b,
                ..
            } => has_and_or(a) || has_and_or(b),
            CompiledExpr::Between {
                expr, low, high, ..
            } => has_and_or(expr) || has_and_or(low) || has_and_or(high),
            CompiledExpr::InList { expr, list, .. } => {
                has_and_or(expr) || list.iter().any(has_and_or)
            }
            CompiledExpr::Case {
                operand,
                when_then,
                else_result,
            } => {
                operand.as_deref().is_some_and(has_and_or)
                    || when_then
                        .iter()
                        .any(|(w, t)| has_and_or(w) || has_and_or(t))
                    || else_result.as_deref().is_some_and(has_and_or)
            }
            CompiledExpr::JsonBuildObject(pairs) => pairs.iter().any(|(k, v)| {
                matches!(k, crate::compiled::JsonObjectKey::Dynamic(ke) if has_and_or(ke))
                    || has_and_or(v)
            }),
            CompiledExpr::Col(_) | CompiledExpr::Lit(_) => false,
        }
    }
    match c {
        CompiledExpr::Case {
            operand,
            when_then,
            else_result,
        } => {
            if operand.is_none() && when_then.iter().any(|(w, _)| has_and_or(w)) {
                return true;
            }
            operand.as_deref().is_some_and(has_case_bool_op)
                || when_then
                    .iter()
                    .any(|(w, t)| has_case_bool_op(w) || has_case_bool_op(t))
                || else_result.as_deref().is_some_and(has_case_bool_op)
        }
        CompiledExpr::Add(a, b)
        | CompiledExpr::Sub(a, b)
        | CompiledExpr::Mul(a, b)
        | CompiledExpr::Div(a, b)
        | CompiledExpr::Eq(a, b)
        | CompiledExpr::NotEq(a, b)
        | CompiledExpr::Lt(a, b)
        | CompiledExpr::LtEq(a, b)
        | CompiledExpr::Gt(a, b)
        | CompiledExpr::GtEq(a, b)
        | CompiledExpr::And(a, b)
        | CompiledExpr::Or(a, b)
        | CompiledExpr::LikeDynamic {
            expr: a,
            pattern: b,
            ..
        } => has_case_bool_op(a) || has_case_bool_op(b),
        CompiledExpr::Not(a)
        | CompiledExpr::Neg(a)
        | CompiledExpr::Cast(a, _)
        | CompiledExpr::IsNull { expr: a, .. }
        | CompiledExpr::InSet { expr: a, .. }
        | CompiledExpr::Like { expr: a, .. } => has_case_bool_op(a),
        CompiledExpr::Between {
            expr, low, high, ..
        } => has_case_bool_op(expr) || has_case_bool_op(low) || has_case_bool_op(high),
        CompiledExpr::InList { expr, list, .. } => {
            has_case_bool_op(expr) || list.iter().any(has_case_bool_op)
        }
        CompiledExpr::JsonBuildObject(pairs) => pairs.iter().any(|(k, v)| {
            matches!(k, crate::compiled::JsonObjectKey::Dynamic(ke) if has_case_bool_op(ke))
                || has_case_bool_op(v)
        }),
        CompiledExpr::Col(_) | CompiledExpr::Lit(_) => false,
    }
}

/// Three-valued SQL boolean evaluation matching `eval_expr(expr, env)?.as_bool()` on every row,
/// including errors on `NULL AND (1/0 > 0)` and `NULL OR (1/0 > 0)`, with zero-allocation
/// `i64`/`&str` fast paths on comparisons.
#[inline]
fn eval_compiled_tri(c: &CompiledExpr, row: &[Value]) -> SqlResult<Option<bool>> {
    match c {
        CompiledExpr::And(a, b) => {
            let la = eval_compiled_tri(a, row)?;
            if la == Some(false) {
                return Ok(Some(false));
            }
            let rb = eval_compiled_tri(b, row)?;
            Ok(match (la, rb) {
                (Some(true), Some(true)) => Some(true),
                (_, Some(false)) => Some(false),
                _ => None,
            })
        }
        CompiledExpr::Or(a, b) => {
            let la = eval_compiled_tri(a, row)?;
            if la == Some(true) {
                return Ok(Some(true));
            }
            let rb = eval_compiled_tri(b, row)?;
            Ok(match (la, rb) {
                (_, Some(true)) => Some(true),
                (Some(false), Some(false)) => Some(false),
                _ => None,
            })
        }
        CompiledExpr::Not(a) => Ok(eval_compiled_tri(a, row)?.map(|b| !b)),
        CompiledExpr::Eq(a, b)
        | CompiledExpr::NotEq(a, b)
        | CompiledExpr::Lt(a, b)
        | CompiledExpr::LtEq(a, b)
        | CompiledExpr::Gt(a, b)
        | CompiledExpr::GtEq(a, b) => {
            if let (Some(x), Some(y)) = (a.eval_i64(row), b.eval_i64(row)) {
                return Ok(Some(match c {
                    CompiledExpr::Eq(..) => x == y,
                    CompiledExpr::NotEq(..) => x != y,
                    CompiledExpr::Lt(..) => x < y,
                    CompiledExpr::LtEq(..) => x <= y,
                    CompiledExpr::Gt(..) => x > y,
                    CompiledExpr::GtEq(..) => x >= y,
                    _ => unreachable!(),
                }));
            }
            if matches!(c, CompiledExpr::Eq(..) | CompiledExpr::NotEq(..))
                && let (Some(x), Some(y)) = (a.eval_str(row), b.eval_str(row))
            {
                return Ok(Some(if matches!(c, CompiledExpr::Eq(..)) {
                    x == y
                } else {
                    x != y
                }));
            }
            c.eval_val(row)?.as_bool()
        }
        CompiledExpr::Between {
            expr,
            low,
            high,
            negated,
        } => {
            if let (Some(v), Some(lo), Some(hi)) =
                (expr.eval_i64(row), low.eval_i64(row), high.eval_i64(row))
            {
                return Ok(Some((lo..=hi).contains(&v) != *negated));
            }
            c.eval_val(row)?.as_bool()
        }
        CompiledExpr::IsNull { expr, negated } => {
            if let CompiledExpr::Col(i) = expr.as_ref() {
                let v = row.get(*i).unwrap_or(&Value::Null).loaded()?;
                return Ok(Some(crate::eval::is_null_test(v, *negated)));
            }
            c.eval_val(row)?.as_bool()
        }
        CompiledExpr::Col(i) => match row.get(*i).unwrap_or(&Value::Null).loaded()? {
            Value::Bool(b) => Ok(Some(*b)),
            Value::Null => Ok(None),
            other => other.as_bool(),
        },
        CompiledExpr::Like {
            expr,
            pattern: Some(pat),
            negated,
        } => {
            if let Some(s) = expr.eval_str(row) {
                return Ok(Some(pat.is_match(s) != *negated));
            }
            c.eval_val(row)?.as_bool()
        }
        _ => c.eval_val(row)?.as_bool(),
    }
}

enum WhereEval<'a> {
    Compiled(CompiledExpr),
    General(&'a Expr),
}

impl<'a> WhereEval<'a> {
    fn new(expr: &'a Expr, names: &[(Option<String>, String)]) -> Self {
        match compile_expr(expr, names, &[]).filter(|c| !has_case_bool_op(c)) {
            Some(c) => Self::Compiled(c),
            None => Self::General(expr),
        }
    }

    #[inline]
    fn matches(&self, row: &[Value], env: &RowEnv<'_>) -> SqlResult<bool> {
        let b = match self {
            Self::Compiled(c) => eval_compiled_tri(c, row)?,
            Self::General(e) => eval_expr(e, env)?.as_bool()?,
        };
        Ok(b == Some(true))
    }
}

enum ExprEval<'a> {
    Col(usize),
    LowerCol(usize, &'a Expr),
    UpperCol(usize, &'a Expr),
    Compiled(CompiledExpr),
    General(&'a Expr),
}

impl<'a> ExprEval<'a> {
    fn new(expr: &'a Expr, names: &[(Option<String>, String)]) -> Self {
        if let Some(c) = plain_col_index(expr, names) {
            return Self::Col(c);
        }
        if let Expr::Function {
            name,
            args,
            distinct: false,
            over: None,
            filter: None,
            order_by,
            function_id: None,
        } = expr
            && order_by.is_empty()
            && args.len() == 1
            && let Some(c) = plain_col_index(&args[0], names)
        {
            if name.eq_ignore_ascii_case("lower") {
                return Self::LowerCol(c, expr);
            }
            if name.eq_ignore_ascii_case("upper") {
                return Self::UpperCol(c, expr);
            }
        }
        match compile_expr(expr, names, &[]).filter(|c| !has_case_bool_op(c)) {
            Some(c) => Self::Compiled(c),
            None => Self::General(expr),
        }
    }
}

#[inline]
fn apply_key_bound(val: Value, ty: Option<&DataType>) -> SqlResult<Value> {
    let Some(dt) = ty else {
        return Ok(val);
    };
    match (&val, dt) {
        (Value::Null, _)
        | (Value::Int64(_), DataType::Int2 | DataType::Int4 | DataType::Oid | DataType::Int8)
        | (Value::Text(_), DataType::Text)
        | (Value::Bool(_), DataType::Bool) => Ok(val),
        _ => Ok(key_bound(val, dt)?.0),
    }
}

/// Evaluate one expression key item and append its sort key to `out`, returning whether it is NULL.
/// Reuses `scratch` for `lower(col)` / `upper(col)` to avoid per-row heap allocations.
#[inline]
fn encode_expr_key(
    eval: &ExprEval<'_>,
    ty: Option<&DataType>,
    row: &[Value],
    env: &RowEnv<'_>,
    scratch: &mut String,
    out: &mut Vec<u8>,
) -> SqlResult<bool> {
    match eval {
        ExprEval::Col(c) => {
            let v = row[*c].loaded()?;
            if matches!(
                (v, ty),
                (_, None)
                    | (Value::Null, _)
                    | (
                        Value::Int64(_),
                        Some(DataType::Int2 | DataType::Int4 | DataType::Oid | DataType::Int8)
                    )
                    | (Value::Text(_), Some(DataType::Text))
                    | (Value::Bool(_), Some(DataType::Bool))
            ) {
                encode_sort_key(std::slice::from_ref(v), out);
                return Ok(v.is_null());
            }
            let bound = apply_key_bound(v.clone(), ty)?;
            let is_null = bound.is_null();
            encode_sort_key(std::slice::from_ref(&bound), out);
            Ok(is_null)
        }
        ExprEval::LowerCol(c, expr) | ExprEval::UpperCol(c, expr) => {
            let v = row[*c].loaded()?;
            let is_lower = matches!(eval, ExprEval::LowerCol(..));
            if let Value::Text(s) = v
                && matches!(ty, None | Some(DataType::Text))
            {
                if is_lower {
                    crate::eval::sql_lower_into(s, scratch);
                } else {
                    crate::eval::sql_upper_into(s, scratch);
                }
                let val = Value::Text(std::mem::take(scratch));
                encode_sort_key(std::slice::from_ref(&val), out);
                if let Value::Text(buf) = val
                    && buf.capacity() <= 4096
                {
                    *scratch = buf;
                }
                return Ok(false);
            }
            if v.is_null() {
                encode_sort_key(&[Value::Null], out);
                return Ok(true);
            }
            let val = apply_key_bound(eval_expr(expr, env)?, ty)?;
            let is_null = val.is_null();
            encode_sort_key(std::slice::from_ref(&val), out);
            Ok(is_null)
        }
        ExprEval::Compiled(c) => {
            let val = apply_key_bound(c.eval_val(row)?, ty)?;
            let is_null = val.is_null();
            encode_sort_key(std::slice::from_ref(&val), out);
            Ok(is_null)
        }
        ExprEval::General(e) => {
            let val = apply_key_bound(eval_expr(e, env)?, ty)?;
            let is_null = val.is_null();
            encode_sort_key(std::slice::from_ref(&val), out);
            Ok(is_null)
        }
    }
}

#[cfg(test)]
thread_local! {
    /// Test switch forcing B-tree index builds onto the legacy `table_rows` + `build_index` path.
    pub(super) static FORCE_OLD_INDEX_BUILD: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

/// Sync a parallel worker's decoded `row` and `scratch` buffers with `work_mem` when tracking is
/// active (single TLS bool check when inactive).
#[inline]
fn sync_worker_mem(
    mem: &mut crate::memory::MemoryReservation,
    row: &[Value],
    scratch_cap: usize,
) -> SqlResult<()> {
    if !crate::memory::is_tracking_active() {
        return Ok(());
    }
    let cur = crate::memory::estimate_row_bytes(row) + scratch_cap;
    let prev = mem.bytes();
    if cur > prev {
        mem.try_grow(cur - prev)?;
    } else if prev > cur {
        mem.shrink(prev - cur);
    }
    Ok(())
}

/// Whether [`Session::add_index_entries`] can make this index. All others need the session to
/// evaluate something, or make several entries for a row.
pub(super) fn is_simple(schema: &TableSchema, idx: &IndexSchema) -> bool {
    #[cfg(test)]
    if FORCE_OLD_INDEX_BUILD.get() {
        return false;
    }
    if idx.method != IndexMethod::BTree {
        return false;
    }
    if !idx.is_expression_index() && idx.where_clause.is_none() {
        return !(idx.unique && idx.columns.iter().any(|&c| may_have_other_keys(schema, c)));
    }
    let names = column_bindings(schema, &schema.name);
    if let Some(pred) = &idx.where_clause
        && !super::parallel_filter::is_row_condition(pred, &names)
    {
        return false;
    }
    if idx
        .expressions
        .iter()
        .any(|e| !super::parallel_filter::is_row_condition(e, &names))
    {
        return false;
    }
    if idx.unique {
        let mut used = vec![false; schema.columns.len()];
        mark_index_columns(idx, &names, &mut used);
        if used
            .iter()
            .enumerate()
            .any(|(c, &u)| u && may_have_other_keys(schema, c))
        {
            return false;
        }
    }
    true
}

/// Whether `pk` can be built via [`Session::rekey_primary_key`] or [`Session::add_index_entries_checked`].
pub(super) fn pk_is_simple(schema: &TableSchema, pk: &[usize]) -> bool {
    !pk.iter().any(|&c| may_have_other_keys(schema, c))
}

impl Session {
    /// Whether `schema` has enough rows to justify the parallel key builder over `table_rows`.
    pub(super) fn use_parallel_index(&self, schema: &TableSchema) -> SqlResult<bool> {
        if cfg!(debug_assertions) {
            return Ok(true);
        }
        Ok(self.rough_rows(schema)? >= MIN_ROWS)
    }

    /// Add an entry for each row of the table to `wb`, in key order. Only if [`is_simple`].
    pub(super) fn add_index_entries(
        &self,
        wb: &mut WriteBatch,
        schema: &TableSchema,
        idx: &IndexSchema,
    ) -> SqlResult<()> {
        self.add_index_entries_checked(wb, schema, idx, false)
    }

    /// Like [`Self::add_index_entries`], and when `reject_nulls` is true also rejects any NULL in
    /// `idx.columns` (for a `DEFERRABLE` primary key constraint).
    pub(super) fn add_index_entries_checked(
        &self,
        wb: &mut WriteBatch,
        schema: &TableSchema,
        idx: &IndexSchema,
        reject_nulls: bool,
    ) -> SqlResult<()> {
        if idx.is_expression_index() || idx.where_clause.is_some() {
            return self.add_eval_index_entries(wb, schema, idx);
        }
        let mut wanted = vec![false; schema.columns.len()];
        for &c in &idx.columns {
            wanted[c] = true;
        }
        let columns = Columns::new(schema.id, wanted);
        let decoder = RowDecoder::new(schema);
        let prefix = index_prefix(schema.id, idx.id);
        let start = row_prefix(schema.id);
        let end = next_prefix(&start);
        let db_prefix = self.db_prefix.len();
        let interrupt = &*self.interrupt;
        let parts = self.fold_keyed_range(
            (Some(start), end),
            None,
            Some(&columns),
            4,
            || {
                let row = row_not_loaded(schema.id, schema.columns.len());
                (
                    row,
                    Block::default(),
                    Vec::new(),
                    crate::memory::MemoryReservation::new(),
                )
            },
            |(row, block, full, worker_mem), key, raw| {
                decoder.decode_into_mask(raw, &columns.wanted, columns.end, row)?;
                sync_worker_mem(worker_mem, row, 0)?;
                let start = block.bytes.len();
                block.bytes.extend_from_slice(&prefix);
                let mut is_unique = idx.unique;
                for &c in &idx.columns {
                    if reject_nulls && row[c].is_null() {
                        return Err(SqlError::contains_nulls(schema, &schema.columns[c].name));
                    }
                    is_unique &= idx.nulls_not_distinct || !row[c].is_null();
                    encode_sort_key(std::slice::from_ref(&row[c]), &mut block.bytes);
                }
                let unique_end = if is_unique { block.bytes.len() } else { start };
                block.bytes.extend_from_slice(&key[db_prefix..]);
                block.add(start, unique_end, INDEX_PREFIX_LEN)?;
                if block.is_full() {
                    interrupt.check()?;
                    block.sort();
                    interrupt.check()?;
                    full.push(block.take());
                }
                Ok(())
            },
        )?;

        let mut blocks = Vec::new();
        for (row, mut last, full, worker_mem) in parts {
            drop((row, worker_mem));
            blocks.extend(full);
            if !last.entries.is_empty() {
                self.interrupt.check()?;
                last.sort();
                self.interrupt.check()?;
                blocks.push(last);
            }
        }
        self.merge_index_blocks(wb, schema, idx, blocks)
    }

    /// Parallel, column-projected builder for partial and/or expression B-tree indexes.
    fn add_eval_index_entries(
        &self,
        wb: &mut WriteBatch,
        schema: &TableSchema,
        idx: &IndexSchema,
    ) -> SqlResult<()> {
        let names = column_bindings(schema, &schema.name);
        let types = column_types(schema);
        let ncols = schema.columns.len();

        let mut where_used = vec![false; ncols];
        if let Some(pred) = &idx.where_clause {
            super::stream::mark_columns(pred, &names, &mut where_used);
        }
        let mut key_used = vec![false; ncols];
        if idx.is_expression_index() {
            for expr in &idx.expressions {
                super::stream::mark_columns(expr, &names, &mut key_used);
            }
        } else {
            for &c in &idx.columns {
                key_used[c] = true;
            }
        }

        let mut wanted = vec![false; ncols];
        let mut key_only = vec![false; ncols];
        for i in 0..ncols {
            wanted[i] = where_used[i] || key_used[i];
            key_only[i] = key_used[i] && !where_used[i];
        }
        let where_end = where_used.iter().rposition(|&u| u).map_or(0, |i| i + 1);
        let key_only_end = key_only.iter().rposition(|&u| u).map_or(0, |i| i + 1);
        let wanted_end = wanted.iter().rposition(|&u| u).map_or(0, |i| i + 1);
        let has_where = idx.where_clause.is_some();
        let has_key_only = key_only_end > 0;

        let need_columns = wanted.contains(&false) || (has_where && has_key_only);
        let columns = need_columns.then(|| {
            let mut cols = Columns::new(schema.id, wanted.clone());
            if let Some(pred) = &idx.where_clause
                && has_key_only
            {
                cols = cols.with_filter(crate::columns::LazyFilter {
                    where_clause: pred,
                    table: schema,
                    names: &names,
                    params: &[],
                    made: std::sync::OnceLock::new(),
                });
            }
            cols
        });

        let where_eval = idx.where_clause.as_ref().map(|p| WhereEval::new(p, &names));
        let expr_evals: Vec<(ExprEval<'_>, Option<&DataType>)> = if idx.is_expression_index() {
            idx.expressions
                .iter()
                .enumerate()
                .map(|(i, e)| {
                    let ty = idx.expression_types.get(i).and_then(Option::as_ref);
                    (ExprEval::new(e, &names), ty)
                })
                .collect()
        } else {
            Vec::new()
        };

        let decoder = RowDecoder::new(schema);
        let prefix = index_prefix(schema.id, idx.id);
        let start = row_prefix(schema.id);
        let end = next_prefix(&start);
        let db_prefix = self.db_prefix.len();
        let interrupt = &*self.interrupt;
        let first_err = FirstError::new();
        let row_cost = if idx.is_expression_index() { 6 } else { 4 };

        // Evaluate predicates, expressions, and `key_bound` in UTC so index entries never depend
        // on the session timezone, matching `eval_on_row` / `eval_index_values`.
        let parts = time_zone::in_utc(|| {
            self.fold_keyed_range_until(
                (Some(start), end),
                None,
                columns.as_ref(),
                row_cost,
                || {
                    let row = row_not_loaded(schema.id, ncols);
                    (
                        row,
                        Block::default(),
                        Vec::new(),
                        String::new(),
                        crate::memory::MemoryReservation::new(),
                    )
                },
                |(row, block, full, scratch, worker_mem), key, raw| {
                    if first_err.has_earlier(key) {
                        return Ok(false);
                    }
                    if let Some(pred) = &where_eval {
                        if where_end > 0 {
                            decoder.decode_into_mask(raw, &where_used, where_end, row)?;
                        }
                        let env = RowEnv {
                            col_names: &names,
                            values: row,
                            types: &types,
                            params: &[],
                            active_branch: "",
                            outer: &[],
                        };
                        match pred.matches(row, &env) {
                            Ok(true) => {}
                            Ok(false) => {
                                sync_worker_mem(worker_mem, row, scratch.capacity())?;
                                return Ok(true);
                            }
                            Err(e) if is_fatal_scan_error(&e) => return Err(e),
                            Err(e) => {
                                first_err.record(key, e);
                                return Ok(false);
                            }
                        }
                        if has_key_only {
                            decoder.decode_into_mask(raw, &key_only, key_only_end, row)?;
                        }
                    } else if wanted_end > 0 {
                        decoder.decode_into_mask(raw, &wanted, wanted_end, row)?;
                    }
                    sync_worker_mem(worker_mem, row, scratch.capacity())?;

                    let start = block.bytes.len();
                    block.bytes.extend_from_slice(&prefix);
                    let mut is_unique = idx.unique;
                    if idx.is_expression_index() {
                        let env = RowEnv {
                            col_names: &names,
                            values: row,
                            types: &types,
                            params: &[],
                            active_branch: "",
                            outer: &[],
                        };
                        for (eval, ty) in &expr_evals {
                            match encode_expr_key(eval, *ty, row, &env, scratch, &mut block.bytes) {
                                Ok(is_null) => {
                                    is_unique &= idx.nulls_not_distinct || !is_null;
                                }
                                Err(e) => {
                                    block.bytes.truncate(start);
                                    if is_fatal_scan_error(&e) {
                                        return Err(e);
                                    }
                                    first_err.record(key, e);
                                    return Ok(false);
                                }
                            }
                        }
                    } else {
                        for &c in &idx.columns {
                            is_unique &= idx.nulls_not_distinct || !row[c].is_null();
                            encode_sort_key(std::slice::from_ref(&row[c]), &mut block.bytes);
                        }
                    }
                    sync_worker_mem(worker_mem, row, scratch.capacity())?;
                    let unique_end = if is_unique { block.bytes.len() } else { start };
                    block.bytes.extend_from_slice(&key[db_prefix..]);
                    block.add(start, unique_end, INDEX_PREFIX_LEN)?;
                    if block.is_full() {
                        interrupt.check()?;
                        block.sort();
                        interrupt.check()?;
                        full.push(block.take());
                    }
                    Ok(true)
                },
            )
        })?;
        self.interrupt.check()?;

        if let Some((err_phys_key, err)) = first_err.into_entry() {
            if !idx.unique {
                return Err(err);
            }
            // In sequential `build_index`, a duplicate key occurring strictly before `err_phys_key`
            // in row-key order is reported before the later evaluation error.
            let err_rk = &err_phys_key[db_prefix..];
            let mut blocks = Vec::new();
            for (row, mut last, full, scratch, worker_mem) in parts {
                drop((row, scratch, worker_mem));
                blocks.extend(full);
                if !last.entries.is_empty() {
                    self.interrupt.check()?;
                    last.sort();
                    self.interrupt.check()?;
                    blocks.push(last);
                }
            }
            if let Some(dup_rk) = self.earliest_duplicate_before(blocks, err_rk)? {
                let raw = self.with_view(|v| v.kv_get(&dup_rk))?;
                let raw = raw.ok_or_else(|| SqlError::internal("a row is gone"))?;
                return Err(self.duplicate_key(schema, idx, &schema.decode_row(&raw)?)?);
            }
            return Err(err);
        }

        let mut blocks = Vec::new();
        for (row, mut last, full, scratch, worker_mem) in parts {
            drop((row, scratch, worker_mem));
            blocks.extend(full);
            if !last.entries.is_empty() {
                self.interrupt.check()?;
                last.sort();
                self.interrupt.check()?;
                blocks.push(last);
            }
        }
        self.merge_index_blocks(wb, schema, idx, blocks)
    }

    /// Among sorted index `blocks`, find the duplicate entry (with `row_key < limit_rk`) whose
    /// second occurrence has the smallest `row_key`, matching sequential `build_index` order.
    fn earliest_duplicate_before(
        &self,
        blocks: Vec<Block>,
        limit_rk: &[u8],
    ) -> SqlResult<Option<Vec<u8>>> {
        let mut best: Option<Vec<u8>> = None;
        let mut prev_unique: Vec<u8> = Vec::new();
        let mut visit = |key: &[u8], unique_len: usize| -> SqlResult<()> {
            self.interrupt.tick()?;
            if unique_len == 0 {
                return Ok(());
            }
            let rk = &key[unique_len..];
            if rk >= limit_rk {
                return Ok(());
            }
            let ukey = &key[..unique_len];
            if !prev_unique.is_empty() && prev_unique.as_slice() == ukey {
                if best.as_deref().is_none_or(|b| rk < b) {
                    best = Some(rk.to_vec());
                }
            } else {
                prev_unique.clear();
                prev_unique.extend_from_slice(ukey);
            }
            Ok(())
        };

        if blocks.is_empty() {
            return Ok(None);
        }
        if blocks.len() == 1 {
            let block = &blocks[0];
            for entry in &block.entries {
                visit(block.key(entry), (entry.unique_end - entry.start) as usize)?;
            }
            return Ok(best);
        }
        let mut tree = LoserTree::new(blocks);
        while tree.winner != DONE {
            let cursor = &tree.cursors[tree.winner];
            let entry = cursor.current();
            visit(
                cursor.current_key(),
                (entry.unique_end - entry.start) as usize,
            )?;
            tree.advance_winner();
        }
        Ok(best)
    }

    /// Re-key all rows of a table (without secondary indexes) under `schema.primary_key` on free
    /// cores, checking NOT NULL and duplicate keys without decoding non-PK columns.
    /// Returns `true` when `{old_rk}` and `{new_rk}` are provably disjoint.
    pub(super) fn rekey_primary_key(
        &self,
        wb: &mut WriteBatch,
        schema: &TableSchema,
    ) -> SqlResult<bool> {
        debug_assert!(schema.has_pk_row_key() && schema.indexes.is_empty());
        debug_assert!(!wb.has_lookup_index());
        let mut wanted = vec![false; schema.columns.len()];
        for &c in &schema.primary_key {
            wanted[c] = true;
        }
        let columns = Columns::new(schema.id, wanted);
        let decoder = RowDecoder::new(schema);
        let prefix = row_prefix(schema.id);
        let end = next_prefix(&prefix);
        let use_delete_range = !force_per_key_delete_range() && end.is_some();
        let db_prefix = self.db_prefix.len();
        let interrupt = &*self.interrupt;
        let parts = self.fold_keyed_range(
            (Some(prefix.clone()), end.clone()),
            None,
            None,
            4,
            || {
                let row = row_not_loaded(schema.id, schema.columns.len());
                (
                    row,
                    Block::for_values(),
                    Vec::new(),
                    Vec::new(),
                    None::<Vec<u8>>,
                    None::<Vec<u8>>,
                )
            },
            |(row, block, full, old_keys, min_old, max_old), key, raw| {
                decoder.decode_into_mask(raw, &columns.wanted, columns.end, row)?;
                let start = block.bytes.len();
                block.bytes.extend_from_slice(&prefix);
                for &c in &schema.primary_key {
                    if row[c].is_null() {
                        return Err(SqlError::contains_nulls(schema, &schema.columns[c].name));
                    }
                    encode_sort_key(std::slice::from_ref(&row[c]), &mut block.bytes);
                }
                let key_end = block.bytes.len();
                block.bytes.extend_from_slice(raw);
                block.add(start, key_end, ROW_PREFIX_LEN)?;
                if !use_delete_range {
                    let old_rk = &key[db_prefix..];
                    if min_old.as_deref().is_none_or(|m| old_rk < m) {
                        *min_old = Some(old_rk.to_vec());
                    }
                    if max_old.as_deref().is_none_or(|m| old_rk > m) {
                        *max_old = Some(old_rk.to_vec());
                    }
                    old_keys.push(old_rk.to_vec());
                }
                if block.is_full() {
                    interrupt.check()?;
                    block.sort();
                    interrupt.check()?;
                    full.push(block.take());
                }
                Ok(())
            },
        )?;

        let mut blocks = Vec::new();
        let mut all_old_keys = Vec::new();
        let mut min_old: Option<Vec<u8>> = None;
        let mut max_old: Option<Vec<u8>> = None;
        for (_, mut last, full, old_keys, lo, hi) in parts {
            if !use_delete_range {
                if let Some(lo) = lo
                    && min_old.as_ref().is_none_or(|m| lo < *m)
                {
                    min_old = Some(lo);
                }
                if let Some(hi) = hi
                    && max_old.as_ref().is_none_or(|m| hi > *m)
                {
                    max_old = Some(hi);
                }
                all_old_keys.push(old_keys);
            }
            blocks.extend(full);
            if !last.entries.is_empty() {
                self.interrupt.check()?;
                last.sort();
                self.interrupt.check()?;
                blocks.push(last);
            }
        }
        let total: usize = blocks.iter().map(|b| b.entries.len()).sum();
        if total == 0 {
            return Ok(true);
        }
        let disjoint = if use_delete_range {
            wb.reserve(total + 2);
            wb.delete_range(prefix, end.unwrap());
            true
        } else {
            let min_new = blocks
                .iter()
                .filter_map(|b| b.entries.first().map(|e| b.key(e)))
                .min();
            let max_new = blocks
                .iter()
                .filter_map(|b| b.entries.last().map(|e| b.key(e)))
                .max();
            let disjoint = match (min_old.as_deref(), max_old.as_deref(), min_new, max_new) {
                (Some(o_min), Some(o_max), Some(n_min), Some(n_max)) => {
                    n_max < o_min || o_max < n_min
                }
                _ => true,
            };
            // Delete all old row keys before putting new ones so `new_rk == old_rk` keeps the Put.
            wb.reserve(total * 2 + 1);
            for chunk in all_old_keys {
                for old_rk in chunk {
                    self.interrupt.tick()?;
                    wb.delete(old_rk);
                }
            }
            disjoint
        };

        let mut has_prev = false;
        let mut emit = |new_rk: &[u8], raw: &[u8]| -> SqlResult<()> {
            self.interrupt.tick()?;
            if has_prev
                && let Some(prev) = wb.ops().last()
                && prev.key() == new_rk
            {
                let row = schema.decode_row(raw)?;
                let name = schema.primary_key_constraint_name();
                let key = describe_key(schema, &schema.primary_key, &row, true);
                return Err(SqlError::Pg {
                    code: "23505",
                    message: format!("could not create unique index \"{name}\""),
                }
                .with_detail(format!("Key {key} is duplicated."))
                .on_constraint(schema, &name));
            }
            wb.put(new_rk, raw);
            has_prev = true;
            Ok(())
        };

        if blocks.len() == 1 {
            let block = &blocks[0];
            for entry in &block.entries {
                emit(block.key(entry), block.value(entry))?;
            }
            return Ok(disjoint);
        }

        let mut tree = LoserTree::new(blocks);
        while tree.winner != DONE {
            let cursor = &tree.cursors[tree.winner];
            emit(cursor.current_key(), cursor.current_value())?;
            tree.advance_winner();
        }
        Ok(disjoint)
    }

    /// Merge already-sorted `blocks` into `wb`, checking interrupts and uniqueness along the way.
    fn merge_index_blocks(
        &self,
        wb: &mut WriteBatch,
        schema: &TableSchema,
        idx: &IndexSchema,
        blocks: Vec<Block>,
    ) -> SqlResult<()> {
        debug_assert!(!wb.has_lookup_index());
        let total: usize = blocks.iter().map(|b| b.entries.len()).sum();
        if total == 0 {
            return Ok(());
        }
        // +1 for the catalog update that `exec_create_index` appends right after.
        wb.reserve(total + 1);

        let mut last_unique_len = 0usize;
        let mut emit = |key: &[u8], unique_len: usize| -> SqlResult<()> {
            self.interrupt.tick()?;
            if unique_len > 0
                && unique_len == last_unique_len
                && let Some(prev) = wb.ops().last()
                && prev.key()[..unique_len] == key[..unique_len]
            {
                let row = self.with_view(|v| v.kv_get(&key[unique_len..]))?;
                let row = row.ok_or_else(|| SqlError::internal("a row is gone"))?;
                return Err(self.duplicate_key(schema, idx, &schema.decode_row(&row)?)?);
            }
            wb.put(key, Vec::new());
            last_unique_len = unique_len;
            Ok(())
        };

        if blocks.len() == 1 {
            let block = &blocks[0];
            for entry in &block.entries {
                let unique_len = (entry.unique_end - entry.start) as usize;
                emit(block.key(entry), unique_len)?;
            }
            return Ok(());
        }

        let mut tree = LoserTree::new(blocks);
        while tree.winner != DONE {
            let cursor = &tree.cursors[tree.winner];
            let entry = cursor.current();
            let unique_len = (entry.unique_end - entry.start) as usize;
            emit(cursor.current_key(), unique_len)?;
            tree.advance_winner();
        }
        Ok(())
    }

    /// The error if `row` has the same key in a new unique index as another one.
    pub(super) fn duplicate_key(
        &self,
        schema: &TableSchema,
        idx: &IndexSchema,
        row: &[Value],
    ) -> SqlResult<SqlError> {
        let key = describe_index_key(self, schema, idx, row)?;
        Ok(SqlError::Pg {
            code: "23505",
            message: format!("could not create unique index \"{}\"", idx.name),
        }
        .with_detail(format!("Key {key} is duplicated."))
        .on_constraint(schema, &idx.name))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kvist_store::{KvistStore, SimIo, StoreConfig, SystemClock};

    fn make_block(keys: &[Vec<u8>]) -> Block {
        let mut block = Block::default();
        for key in keys {
            let start = block.bytes.len();
            block.bytes.extend_from_slice(key);
            block.add(start, start, INDEX_PREFIX_LEN).unwrap();
        }
        block.sort();
        block
    }

    #[test]
    fn loser_tree_merges_various_block_counts() {
        let prefix = index_prefix(1, 1);
        for num_blocks in [2, 3, 4, 5, 7, 16, 17] {
            let mut expected = Vec::new();
            let mut blocks = Vec::new();
            for b in 0..num_blocks {
                let len = (b * 7 + 1) % 23 + 1;
                let mut keys = Vec::with_capacity(len);
                for i in 0..len {
                    let mut k = prefix.clone();
                    match (b + i) % 3 {
                        // Short key (< 16 bytes after prefix).
                        0 => k.extend_from_slice(&[0x01, (i & 1) as u8, b as u8]),
                        // Shared >16-byte prefix, differing only in the tail.
                        1 => {
                            k.extend_from_slice(b"0123456789abcdef_same_");
                            k.extend_from_slice(&((i * 31 + b * 13) as u32).to_be_bytes());
                        }
                        // Plain integer-like keys.
                        _ => k.extend_from_slice(&((i * 19 + b * 5) as u64).to_be_bytes()),
                    }
                    expected.push(k.clone());
                    keys.push(k);
                }
                blocks.push(make_block(&keys));
            }
            expected.sort();

            let mut tree = LoserTree::new(blocks);
            let mut got = Vec::new();
            while tree.winner != DONE {
                got.push(tree.cursors[tree.winner].current_key().to_vec());
                tree.advance_winner();
            }
            assert_eq!(got, expected, "num_blocks={num_blocks}");
        }
    }

    #[test]
    fn merge_stops_on_cancel_and_timeout() {
        let store = KvistStore::open_with_io(
            Arc::new(SimIo::new()),
            Arc::new(SimIo::new()),
            Arc::new(SystemClock),
            StoreConfig::default(),
        )
        .unwrap();
        let mut session = Session::new(store, "main");
        session
            .execute_sql("CREATE TABLE t (id INT PRIMARY KEY, a INT)")
            .unwrap();
        let schema = session.require_table(None, "t").unwrap();
        let idx = IndexSchema {
            comment: None,
            id: 1,
            name: "t_a".into(),
            columns: vec![1],
            unique: false,
            method: IndexMethod::BTree,
            expressions: Vec::new(),
            expression_types: Vec::new(),
            where_clause: None,
            finds_rows: false,
            metric: VectorMetric::default(),
            text_expression: false,
            access_method: None,
            operator_classes: Vec::new(),
            trigram_keys: Vec::new(),
            include_columns: Vec::new(),
            nulls_not_distinct: false,
            deferrable: false,
            initially_deferred: false,
        };

        let make_blocks = || {
            let prefix = index_prefix(schema.id, idx.id);
            (0..4)
                .map(|b| {
                    let keys: Vec<Vec<u8>> = (0..1000u64)
                        .map(|i| {
                            let mut k = prefix.clone();
                            k.extend_from_slice(&(i * 4 + b).to_be_bytes());
                            k
                        })
                        .collect();
                    make_block(&keys)
                })
                .collect::<Vec<_>>()
        };

        // Cancel during merge.
        let mut wb = WriteBatch::new("main");
        session.interrupt.start(0, 0, 0, 0);
        assert!(session.interrupt.cancel());
        let err = session
            .merge_index_blocks(&mut wb, &schema, &idx, make_blocks())
            .unwrap_err();
        session.interrupt.finish();
        assert_eq!(err.sqlstate(), "57014");
        assert!(wb.len() < 4000, "stopped early: {}", wb.len());

        // Statement timeout during merge.
        let mut wb = WriteBatch::new("main");
        session.interrupt.start(1, 0, 0, 0);
        std::thread::sleep(std::time::Duration::from_millis(5));
        let err = session
            .merge_index_blocks(&mut wb, &schema, &idx, make_blocks())
            .unwrap_err();
        session.interrupt.finish();
        assert_eq!(err.sqlstate(), "57014");
        assert!(wb.len() < 4000, "stopped early: {}", wb.len());
    }
}
