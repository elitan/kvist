//! Bounded top-K sorting for `ORDER BY ... LIMIT k [OFFSET o]` when no index supplies the order.
//!
//! Two layers share the same [`TopK`] binary max-heap:
//! 1. [`Session::sort_query_rows`]: bounds in-memory sorting in `exec_query_body` (joins,
//!    aggregates, `DISTINCT`, subqueries, CTEs, set operations, expressions, enums).
//! 2. [`Session::scan_top_k`]: streams directly from a single-table scan in O(K) memory without
//!    materializing the table or decoding wide columns of rejected rows. For a range of an index
//!    it also keeps the keys of the rows that it finds.
//!
//! Ties in `ORDER BY` are broken by arrival sequence (`seq`), matching the exact stability of
//! `slice::sort_by` over a full scan.

use super::select::{contains_srf, for_each_child, is_aggregate_call};
use super::*;

/// Upper bound on `limit + offset` for bounded top-K; larger bounds fall back to a full sort.
pub(crate) const MAX_TOPK_CAP: usize = 100_000;

/// Initial heap allocation cap so a large `LIMIT` on a small table does not over-allocate.
const INITIAL_HEAP_CAP: usize = 1_024;

/// Compare two sort-key tuples with the exact comparator used by full sorting.
#[inline]
pub(super) fn compare_order_keys(a: &[Value], b: &[Value], order_by: &[OrderByExpr]) -> Ordering {
    for (i, ob) in order_by.iter().enumerate() {
        let ord = compare_order_values(&a[i], &b[i], ob.asc, ob.nulls_first);
        if ord.is_ne() {
            return ord;
        }
    }
    Ordering::Equal
}

struct Entry<T> {
    keys: Vec<Value>,
    seq: usize,
    item: T,
}

/// Bounded binary max-heap keeping the smallest `cap` items in `(order_by, seq)` order.
///
/// The root (`heap[0]`) holds the worst kept item so incoming items strictly worse than (or tied
/// with, since `seq` strictly increases) the root are rejected in O(1).
pub(super) struct TopK<'a, T> {
    cap: usize,
    order_by: &'a [OrderByExpr],
    heap: Vec<Entry<T>>,
    heapified: bool,
    next_seq: usize,
}

impl<'a, T> TopK<'a, T> {
    pub(super) fn new(cap: usize, order_by: &'a [OrderByExpr]) -> Self {
        Self {
            cap,
            order_by,
            heap: Vec::with_capacity(cap.min(INITIAL_HEAP_CAP)),
            heapified: false,
            next_seq: 0,
        }
    }

    #[inline]
    fn is_worse(&self, a: &Entry<T>, b: &Entry<T>) -> bool {
        compare_order_keys(&a.keys, &b.keys, self.order_by).then_with(|| a.seq.cmp(&b.seq))
            == Ordering::Greater
    }

    #[inline]
    fn ensure_heapified(&mut self) {
        if self.heapified {
            return;
        }
        for i in (0..self.heap.len() / 2).rev() {
            self.sift_down(i);
        }
        self.heapified = true;
    }

    fn sift_down(&mut self, mut idx: usize) {
        let len = self.heap.len();
        loop {
            let left = 2 * idx + 1;
            if left >= len {
                break;
            }
            let right = left + 1;
            let mut worst = idx;
            if self.is_worse(&self.heap[left], &self.heap[worst]) {
                worst = left;
            }
            if right < len && self.is_worse(&self.heap[right], &self.heap[worst]) {
                worst = right;
            }
            if worst == idx {
                break;
            }
            self.heap.swap(idx, worst);
            idx = worst;
        }
    }

    /// True if a candidate with `keys` would enter the top `cap` (ignoring ties, since every new
    /// item has a strictly larger `seq` than all items already in the heap).
    #[inline]
    pub(super) fn would_accept(&mut self, keys: &[Value]) -> bool {
        if self.cap == 0 {
            return false;
        }
        if self.heap.len() < self.cap {
            return true;
        }
        self.ensure_heapified();
        compare_order_keys(keys, &self.heap[0].keys, self.order_by) == Ordering::Less
    }

    /// Zero-copy [`Self::would_accept`] when sort keys come straight from `row` columns.
    #[inline]
    pub(super) fn would_accept_cols(&mut self, row: &[Value], key_cols: &[usize]) -> bool {
        if self.cap == 0 {
            return false;
        }
        if self.heap.len() < self.cap {
            return true;
        }
        self.ensure_heapified();
        let worst = &self.heap[0].keys;
        for (i, (&col, ob)) in key_cols.iter().zip(self.order_by).enumerate() {
            let val = row.get(col).unwrap_or(&Value::Null);
            let ord = compare_order_values(val, &worst[i], ob.asc, ob.nulls_first);
            if ord.is_ne() {
                return ord == Ordering::Less;
            }
        }
        false
    }

    pub(super) fn push(&mut self, keys: Vec<Value>, item: T) {
        if self.cap == 0 {
            return;
        }
        let seq = self.next_seq;
        self.next_seq += 1;
        if self.heap.len() < self.cap {
            self.heap.push(Entry { keys, seq, item });
            return;
        }
        self.ensure_heapified();
        if compare_order_keys(&keys, &self.heap[0].keys, self.order_by) == Ordering::Less {
            self.heap[0] = Entry { keys, seq, item };
            self.sift_down(0);
        }
    }

    pub(super) fn into_sorted(mut self) -> Vec<T> {
        let order_by = self.order_by;
        self.heap.sort_unstable_by(|a, b| {
            compare_order_keys(&a.keys, &b.keys, order_by).then_with(|| a.seq.cmp(&b.seq))
        });
        self.heap.into_iter().map(|e| e.item).collect()
    }
}

/// Inputs for [`Session::scan_top_k`].
pub(super) struct TopKScanParams<'a> {
    pub(super) view: &'a dyn KvView,
    /// `view`, but it leaves out what is not in `columns`.
    pub(super) row_view: &'a dyn KvView,
    pub(super) snapshot: Option<&'a Arc<ReadSnapshot>>,
    pub(super) track_standalone: bool,
    pub(super) is_as_of: bool,
    pub(super) table: &'a TableSchema,
    pub(super) alias: Option<&'a str>,
    pub(super) names: &'a [(Option<String>, String)],
    pub(super) types: &'a [DataType],
    pub(super) columns: Option<&'a Columns<'a>>,
    pub(super) base: &'a ScanPlan,
    pub(super) where_clause: Option<&'a Expr>,
    pub(super) order_by: &'a [OrderByExpr],
    pub(super) limit: usize,
    /// Do rows that tie stay in the order of the table, whatever `base` is?
    pub(super) in_table_order: bool,
    pub(super) params: &'a [Value],
    pub(super) ctes: &'a CteMap,
}

/// The rows that [`Session::scan_top_k`] looks at. The keys have the prefix of the database.
enum RowSource<'a> {
    /// A part of the table in this snapshot, or in the transaction. Does the scan note what it reads?
    Range(
        Option<&'a Arc<ReadSnapshot>>,
        bool,
        (Option<&'a [u8]>, Option<&'a [u8]>),
    ),
    /// What an index has found.
    Keys(&'a dyn KvView, Vec<Vec<u8>>),
}

/// Output of [`Session::scan_top_k`].
pub(super) struct TopKScan {
    pub(super) rows: KeyedRows,
    pub(super) seen: usize,
    pub(super) full_scan: bool,
}

/// Pure expression over the columns of one table alone (no subqueries, volatile/UDF/session calls,
/// aggregates, window functions, SRFs, or `ctid`).
fn is_pure_row_expr(expr: &Expr, schema: &TableSchema, alias: Option<&str>) -> bool {
    match expr {
        Expr::Literal(_) | Expr::Param(_) => true,
        Expr::Identifier(_) | Expr::CompoundIdent(_) => {
            extract_col_for_scan(expr, schema, alias).is_some()
        }
        Expr::Wildcard
        | Expr::Default
        | Expr::Grouping(_)
        | Expr::Subquery(_)
        | Expr::InSubquery { .. }
        | Expr::Exists { .. } => false,
        Expr::Function {
            name,
            distinct,
            over,
            filter,
            order_by,
            ..
        } if *distinct
            || over.is_some()
            || filter.is_some()
            || !order_by.is_empty()
            || is_volatile_call(expr)
            || is_session_function(name)
            || is_kvist_session_fn(name)
            || is_aggregate_call(expr)
            || contains_srf(expr) =>
        {
            false
        }
        _ => {
            let mut ok = true;
            for_each_child(expr, &mut |e| {
                ok = ok && is_pure_row_expr(e, schema, alias);
            });
            ok
        }
    }
}

impl Session {
    /// Sort `rows` according to `plan.sort` and `order_by`, using a bounded [`TopK`] heap when
    /// `bound` is `Some((limit, offset))` and `limit + offset` is small relative to `rows.len()`.
    ///
    /// Kept `#[inline(never)]` so `exec_query_body` stays flat for nested views and subqueries.
    #[inline(never)]
    #[allow(clippy::too_many_arguments)]
    pub(super) fn sort_query_rows(
        &self,
        rows: Vec<Vec<Value>>,
        cols: &[ColumnInfo],
        sort_keys: &[SortKey],
        order_by: &[OrderByExpr],
        enum_keys: &[Option<EnumType>],
        width: usize,
        bound: Option<(usize, usize)>,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Vec<Vec<Value>>> {
        let key_column = |key: &SortKey| match key {
            SortKey::Column(i) => Some(*i),
            SortKey::Hidden(i) => Some(width + i),
            SortKey::Expr => None,
        };
        let has_expr_key = sort_keys.iter().any(|k| matches!(k, SortKey::Expr));

        if rows.is_empty() {
            return Ok(rows);
        }
        if let Some((lim, off)) = bound
            && (lim == 0 || off >= rows.len())
        {
            if has_expr_key {
                let outer = self.outer();
                let names: Vec<(Option<String>, String)> =
                    cols.iter().map(|c| (None, c.name.clone())).collect();
                let types: Vec<DataType> = cols.iter().map(|c| c.data_type.clone()).collect();
                for row in &rows {
                    self.interrupt.tick()?;
                    let env = RowEnv {
                        col_names: &names,
                        values: row,
                        types: &types,
                        params,
                        active_branch: &self.branch,
                        outer: &outer,
                    };
                    for (key, ob) in sort_keys.iter().zip(order_by) {
                        if matches!(key, SortKey::Expr) {
                            self.eval_expr_full(&ob.expr, &env, ctes)?;
                        }
                    }
                }
            }
            return Ok(Vec::new());
        }

        if let Some((lim, off)) = bound {
            let cap = off.saturating_add(lim);
            if cap > 0 && cap <= MAX_TOPK_CAP && rows.len() > cap {
                return self.sort_query_rows_topk(
                    rows, cols, sort_keys, order_by, enum_keys, width, cap, params, ctes,
                );
            }
        }

        let outer = self.outer();
        let names: Vec<(Option<String>, String)> =
            cols.iter().map(|c| (None, c.name.clone())).collect();
        let types: Vec<DataType> = cols.iter().map(|c| c.data_type.clone()).collect();
        let mut sort_mem = crate::memory::MemoryReservation::new();
        let mut keyed = Vec::with_capacity(rows.len());
        for row in rows {
            self.interrupt.tick()?;
            let env = RowEnv {
                col_names: &names,
                values: &row,
                types: &types,
                params,
                active_branch: &self.branch,
                outer: &outer,
            };
            let mut keys = Vec::with_capacity(sort_keys.len());
            for (i, (key, ob)) in sort_keys.iter().zip(order_by).enumerate() {
                let value = match key_column(key) {
                    Some(i) => row.get(i).cloned().unwrap_or(Value::Null),
                    None => self.eval_expr_full(&ob.expr, &env, ctes)?,
                };
                keys.push(match enum_keys.get(i) {
                    Some(Some(ty)) => label_position(ty, &value),
                    _ => value,
                });
            }
            sort_mem.try_grow_with(|| {
                crate::memory::estimate_row_bytes(&keys) + crate::memory::estimate_row_bytes(&row)
            })?;
            keyed.push((keys, row));
        }
        keyed.sort_by(|(a, _), (b, _)| compare_order_keys(a, b, order_by));
        Ok(keyed.into_iter().map(|(_, row)| row).collect())
    }

    #[inline(never)]
    #[allow(clippy::too_many_arguments)]
    fn sort_query_rows_topk(
        &self,
        rows: Vec<Vec<Value>>,
        cols: &[ColumnInfo],
        sort_keys: &[SortKey],
        order_by: &[OrderByExpr],
        enum_keys: &[Option<EnumType>],
        width: usize,
        cap: usize,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Vec<Vec<Value>>> {
        let key_column = |key: &SortKey| match key {
            SortKey::Column(i) => Some(*i),
            SortKey::Hidden(i) => Some(width + i),
            SortKey::Expr => None,
        };
        let mut topk = TopK::new(cap, order_by);

        if enum_keys.is_empty()
            && let Some(key_cols) = sort_keys
                .iter()
                .map(key_column)
                .collect::<Option<Vec<usize>>>()
        {
            for row in rows {
                self.interrupt.tick()?;
                if topk.would_accept_cols(&row, &key_cols) {
                    let keys = key_cols
                        .iter()
                        .map(|&i| row.get(i).cloned().unwrap_or(Value::Null))
                        .collect();
                    topk.push(keys, row);
                }
            }
            return Ok(topk.into_sorted());
        }

        let outer = self.outer();
        let names: Vec<(Option<String>, String)> =
            cols.iter().map(|c| (None, c.name.clone())).collect();
        let types: Vec<DataType> = cols.iter().map(|c| c.data_type.clone()).collect();
        let mut key_buf = Vec::with_capacity(sort_keys.len());
        for row in rows {
            self.interrupt.tick()?;
            let env = RowEnv {
                col_names: &names,
                values: &row,
                types: &types,
                params,
                active_branch: &self.branch,
                outer: &outer,
            };
            key_buf.clear();
            for (i, (key, ob)) in sort_keys.iter().zip(order_by).enumerate() {
                let value = match key_column(key) {
                    Some(i) => row.get(i).cloned().unwrap_or(Value::Null),
                    None => self.eval_expr_full(&ob.expr, &env, ctes)?,
                };
                key_buf.push(match enum_keys.get(i) {
                    Some(Some(ty)) => label_position(ty, &value),
                    _ => value,
                });
            }
            if topk.would_accept(&key_buf) {
                topk.push(std::mem::take(&mut key_buf), row);
            }
        }
        Ok(topk.into_sorted())
    }

    /// Stream rows from a single-table scan straight into a bounded [`TopK`] heap so memory stays
    /// O(K) instead of O(N). Returns `Ok(None)` when the general scan path should run instead.
    #[inline(never)]
    pub(super) fn scan_top_k(&self, p: TopKScanParams<'_>) -> SqlResult<Option<TopKScan>> {
        if p.limit == 0 || p.limit > MAX_TOPK_CAP || p.order_by.is_empty() {
            return Ok(None);
        }

        let mut index_width = None;
        let (start, end, full_scan) = match p.base {
            ScanPlan::SeqScan {
                limit_pushdown: None,
                ..
            } => {
                let pref = row_prefix(p.table.id);
                let end = next_prefix(&pref);
                (Some(pref), end, true)
            }
            ScanPlan::IndexRangeScan {
                index,
                eq,
                low,
                high,
                limit_pushdown: None,
                ..
            } => {
                let env = RowEnv::empty(p.params, &self.branch);
                let index = index.as_ref();
                if let Some((_, id, _)) = index {
                    match p.table.indexes.iter().find(|i| i.id == *id) {
                        Some(i)
                            if !i.may_repeat_rows(
                                p.table,
                                known_columns((low, high), p.table, &i.columns, eq.len()),
                            ) =>
                        {
                            index_width = Some(i.key_len());
                        }
                        _ => return Ok(None),
                    }
                }
                let Ok(keys) = index_range(p.table, index, eq, low, high, &env) else {
                    return Ok(None);
                };
                if has_odd_entries(p.view, p.table, (index, eq), &keys, &env)? {
                    return Ok(None);
                }
                (keys.0, keys.1, false)
            }
            _ => return Ok(None),
        };

        if p.where_clause
            .is_some_and(|w| !is_pure_row_expr(w, p.table, p.alias))
            || !p
                .order_by
                .iter()
                .all(|ob| is_pure_row_expr(&ob.expr, p.table, p.alias))
        {
            return Ok(None);
        }

        // Bare non-enum columns are already checked by `enum_sort_keys` before reaching here.
        // Expressions over columns could be rewritten by `with_enum_order` when enums exist.
        let all_bare = p
            .order_by
            .iter()
            .all(|ob| extract_col_for_scan(&ob.expr, p.table, p.alias).is_some());
        if !all_bare {
            if p.is_as_of {
                return Ok(None);
            }
            let base_view = self.base_view()?;
            if !self.catalog()?.enums(&base_view)?.is_empty() {
                return Ok(None);
            }
        }

        let mut resolved_order = Vec::with_capacity(p.order_by.len());
        for ob in p.order_by {
            let Ok(expr) = self.resolve_expr(&ob.expr, p.names, p.types, p.ctes) else {
                return Ok(None);
            };
            resolved_order.push(expr);
        }

        let mut conjuncts = Vec::new();
        if let Some(wc) = p.where_clause {
            split_and_conjuncts(wc, &mut conjuncts);
        }
        let conditions = self.compile_conditions(conjuncts, p.names, p.params, None);
        let compiled_order: Vec<Option<CompiledExpr>> = resolved_order
            .iter()
            .map(|e| compile_expr(e, p.names, p.params))
            .collect();

        let num_cols = p.table.columns.len();
        let all_compiled = conditions.iter().all(|(c, _)| c.is_some())
            && compiled_order.iter().all(Option::is_some);
        let (decode_mask, decode_end, partial_decode) = if all_compiled {
            let mut mask = vec![false; num_cols];
            for (c, _) in &conditions {
                if let Some(c) = c {
                    c.mark_cols(&mut mask);
                }
            }
            for c in compiled_order.iter().flatten() {
                c.mark_cols(&mut mask);
            }
            let end = mask.iter().rposition(|&m| m).map_or(0, |i| i + 1);
            let partial = p
                .columns
                .map_or_else(|| mask.contains(&false), |c| mask != c.wanted);
            (mask, end, partial)
        } else {
            match p.columns {
                Some(c) => (c.wanted.clone(), c.end, false),
                None => (vec![true; num_cols], num_cols, false),
            }
        };

        let row_keys = match index_width {
            Some(width) => Some(self.row_keys_of_range(&p, (&start, &end), width)?),
            None => None,
        };

        let scoped_start = start.map(|k| self.scope_physical_key(&k));
        let scoped_end = end.map(|k| self.scope_physical_key(&k));
        let range = (scoped_start.as_deref(), scoped_end.as_deref());

        if row_keys.is_none() && matches!(range, (Some(s), Some(e)) if s >= e) {
            self.record_top_k_range(p.snapshot, p.track_standalone, range);
            return Ok(Some(TopKScan {
                rows: Vec::new(),
                seen: 0,
                full_scan,
            }));
        }

        let decoder = RowDecoder::new(p.table);
        let mut scratch = row_not_loaded(p.table.id, num_cols);
        let mut key_buf = Vec::with_capacity(p.order_by.len());
        let mut topk: TopK<(Vec<u8>, Vec<Value>)> = TopK::new(p.limit, p.order_by);
        let mut seen = 0usize;
        let outer = self.outer();
        let db_prefix_len = self.db_prefix.len();
        let columns = p.columns;

        let visit = |scoped_key: &[u8], raw: &[u8]| -> SqlResult<()> {
            self.interrupt.tick()?;
            seen += 1;
            decoder.decode_into_mask(raw, &decode_mask, decode_end, &mut scratch)?;
            if !conditions.is_empty() {
                let env = RowEnv {
                    col_names: p.names,
                    values: &scratch,
                    types: p.types,
                    params: p.params,
                    active_branch: &self.branch,
                    outer: &outer,
                };
                if !self.all_true(&conditions, &env, p.ctes)? {
                    return Ok(());
                }
            }
            key_buf.clear();
            for (compiled, expr) in compiled_order.iter().zip(&resolved_order) {
                let value = match compiled {
                    Some(c) => c.eval_val(&scratch)?,
                    None => {
                        let env = RowEnv {
                            col_names: p.names,
                            values: &scratch,
                            types: p.types,
                            params: p.params,
                            active_branch: &self.branch,
                            outer: &outer,
                        };
                        self.eval_expr_full(expr, &env, p.ctes)?
                    }
                };
                key_buf.push(value);
            }
            if topk.would_accept(&key_buf) {
                let full_row = if partial_decode {
                    match columns {
                        Some(c) => decoder.decode_columns(raw, c)?,
                        None => decoder.decode(raw)?,
                    }
                } else {
                    std::mem::replace(&mut scratch, row_not_loaded(p.table.id, num_cols))
                };
                let row_key = scoped_key[db_prefix_len..].to_vec();
                topk.push(std::mem::take(&mut key_buf), (row_key, full_row));
            }
            Ok(())
        };

        let source = match row_keys {
            Some(keys) => RowSource::Keys(p.row_view, keys),
            None => RowSource::Range(p.snapshot, p.track_standalone, range),
        };
        self.for_each_table_row(source, columns, visit)?;

        Ok(Some(TopKScan {
            rows: topk.into_sorted(),
            seen,
            full_scan,
        }))
    }

    /// The scoped keys of the rows of a range of an index, in the order in which they are read.
    fn row_keys_of_range(
        &self,
        p: &TopKScanParams<'_>,
        (start, end): (&Option<Vec<u8>>, &Option<Vec<u8>>),
        index_width: usize,
    ) -> SqlResult<Vec<Vec<u8>>> {
        let mut keys = Vec::new();
        for (entry, _) in p.view.kv_range(start.as_deref(), end.as_deref())? {
            self.interrupt.tick()?;
            keys.push(self.scope_physical_key(index_entry_row_key(&entry, index_width)?));
        }
        if p.in_table_order || stream::keeps_table_order(p.base) {
            // This also reads each page of the table once.
            keys.sort_unstable();
        }
        Ok(keys)
    }

    fn record_top_k_range(
        &self,
        snapshot: Option<&Arc<ReadSnapshot>>,
        track_standalone: bool,
        range: (Option<&[u8]>, Option<&[u8]>),
    ) {
        if snapshot.is_some() {
            if track_standalone && let Some(rs) = self.last_read_set.borrow_mut().as_mut() {
                rs.record_range(range.0.map(Vec::from), range.1.map(Vec::from));
            }
        } else if let Some(tx) = &self.tx {
            tx.record_range(range.0, range.1);
        }
    }

    /// Visit the rows of `source`. A range is walked in ascending key order over either its snapshot
    /// or the active transaction (merging uncommitted overlay writes on top of `tx.snapshot`).
    fn for_each_table_row(
        &self,
        source: RowSource<'_>,
        columns: Option<&Columns<'_>>,
        mut visit: impl FnMut(&[u8], &[u8]) -> SqlResult<()>,
    ) -> SqlResult<()> {
        let (snapshot, track_standalone, range) = match source {
            RowSource::Range(snapshot, track_standalone, range) => {
                (snapshot, track_standalone, range)
            }
            RowSource::Keys(view, keys) => {
                let own = |key: &'_ Vec<u8>| self.db_prefix.len()..key.len();
                let mut ahead = ReadAhead::default();
                for (i, key) in keys.iter().enumerate() {
                    ahead.before(view, keys[i..].iter().map(|key| &key[own(key)]));
                    if let Some(raw) = view.kv_get(&key[own(key)])? {
                        visit(key, &raw)?;
                    }
                }
                return Ok(());
            }
        };
        let shorten_fn = columns.map(|c| move |row: &mut ValueReader<'_>| c.shorten(row));
        let shorten = shorten_fn.as_ref().map(|s| s as &Shorten<'_>);

        if let Some(snap) = snapshot {
            if track_standalone && let Some(rs) = self.last_read_set.borrow_mut().as_mut() {
                rs.record_range(range.0.map(Vec::from), range.1.map(Vec::from));
            }
            return snap
                .for_each_in_range(range, false, shorten, |k, raw| {
                    visit(k, raw)?;
                    Ok(true)
                })
                .map_err(stream::scan_error);
        }

        let Some(tx) = &self.tx else {
            return Err(SqlError::internal("missing snapshot for table scan"));
        };
        tx.record_range(range.0, range.1);
        let before = self.overlay_before();
        let overlay = before.as_deref().unwrap_or(&tx.overlay);
        let mut writes = overlay_range(overlay, range.0, range.1).peekable();
        if writes.peek().is_none() {
            return tx
                .snapshot
                .for_each_in_range(range, false, shorten, |k, raw| {
                    visit(k, raw)?;
                    Ok(true)
                })
                .map_err(stream::scan_error);
        }

        tx.snapshot
            .for_each_in_range(range, false, shorten, |k, raw| {
                while let Some((pk, ov)) = writes.next_if(|(pk, _)| pk.as_slice() < k) {
                    if let Some(v) = ov {
                        visit(pk, v)?;
                    }
                }
                match writes.next_if(|(pk, _)| pk.as_slice() == k) {
                    Some((pk, Some(v))) => visit(pk, v)?,
                    Some((_, None)) => {}
                    None => visit(k, raw)?,
                }
                Ok(true)
            })
            .map_err(stream::scan_error)?;

        for (pk, ov) in writes {
            if let Some(v) = ov {
                visit(pk, v)?;
            }
        }
        Ok(())
    }
}
