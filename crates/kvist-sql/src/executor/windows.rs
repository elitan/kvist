//! Window functions: `f(...) OVER (PARTITION BY ... ORDER BY ... ROWS BETWEEN ...)`.

use super::select::Bindings;
use super::sliding::Sliding;
use super::*;
use crate::ast::FrameExclusion;
use crate::interval::PgInterval;
use std::ops::Range;

/// One partition, sorted.
struct Partition<'a> {
    /// Positions in the input.
    rows: &'a [usize],
    /// For each row, the range of rows that `ORDER BY` puts in the same place.
    peers: Vec<(usize, usize)>,
    /// These ranges once each, and for each row, which one it is in. Only for `GROUPS`.
    groups: Vec<(usize, usize)>,
    group_of: Vec<usize>,
    /// For each row, the value of the first `ORDER BY` expression.
    keys: Vec<Value>,
}

/// Values computed for one window function across the input rows.
pub(super) enum WindowColumn {
    PerRow(Vec<Value>),
    /// Same value for every row (e.g., an aggregate over `()`).
    Constant(Value),
}

impl WindowColumn {
    pub(super) fn sample_type(&self) -> Option<DataType> {
        match self {
            Self::PerRow(vals) => vals.iter().find(|v| !v.is_null()).map(Value::data_type),
            Self::Constant(val) => (!val.is_null()).then(|| val.data_type()),
        }
    }
}

enum WindowValues {
    PerRow(std::vec::IntoIter<Value>),
    Constant(Value),
}

/// The rows that a select list reads. Each one is freed when the next one is read, so that they do
/// not fill the memory together with the rows of the result.
pub(super) struct InputRows {
    rows: std::vec::IntoIter<Vec<Value>>,
    /// The values of each window function. They come after the columns of the row.
    windows: Vec<WindowValues>,
    current: Vec<Value>,
}

impl From<Vec<Vec<Value>>> for InputRows {
    fn from(rows: Vec<Vec<Value>>) -> Self {
        Self {
            rows: rows.into_iter(),
            windows: Vec::new(),
            current: Vec::new(),
        }
    }
}

impl InputRows {
    /// `windows` has the values of each window function for all rows.
    pub(super) fn with_windows(rows: Vec<Vec<Value>>, windows: Vec<WindowColumn>) -> Self {
        let windows = windows
            .into_iter()
            .map(|w| match w {
                WindowColumn::PerRow(vals) => WindowValues::PerRow(vals.into_iter()),
                WindowColumn::Constant(val) => WindowValues::Constant(val),
            })
            .collect();
        Self {
            windows,
            ..rows.into()
        }
    }

    pub(super) fn len(&self) -> usize {
        self.rows.len()
    }

    pub(super) fn next(&mut self) -> Option<&[Value]> {
        let mut row = self.rows.next()?;
        if self.windows.is_empty() {
            self.current = row;
        } else {
            // One buffer for all rows, as making each of them larger is slow.
            self.current.clear();
            self.current.append(&mut row);
            let values = self.windows.iter_mut().filter_map(|w| match w {
                WindowValues::PerRow(iter) => iter.next(),
                WindowValues::Constant(val) => Some(val.clone()),
            });
            self.current.extend(values);
        }
        Some(&self.current)
    }
}

/// Does `spec` put all rows into one partition and give each row the whole partition?
pub(super) fn is_whole_partition(spec: &WindowSpec) -> bool {
    spec.partition_by.is_empty()
        && spec.order_by.is_empty()
        && match &spec.frame {
            None => true,
            Some(frame) => {
                frame.exclude == FrameExclusion::NoOthers
                    && matches!(frame.start, FrameBound::UnboundedPreceding)
                    && (matches!(frame.end, FrameBound::UnboundedFollowing)
                        || (!frame.by_rows && matches!(frame.end, FrameBound::CurrentRow)))
            }
        }
}

impl Session {
    /// The value of the window function call `call` for each of `rows`.
    pub(super) fn eval_window(
        &self,
        call: &Expr,
        bindings: &Bindings,
        types: &[DataType],
        rows: &[Vec<Value>],
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<WindowColumn> {
        let outer = self.outer();
        let Expr::Function {
            name,
            args,
            distinct,
            over: Some(spec),
            filter,
            ..
        } = call
        else {
            return Err(SqlError::internal("not a window function"));
        };
        let name = name.to_ascii_lowercase();
        let is_agg = is_agg_name(&name);
        if *distinct {
            return Err(SqlError::feature_not_supported(
                "DISTINCT is not implemented for window functions",
            ));
        }
        if filter.is_some() && !is_agg {
            return Err(SqlError::feature_not_supported(
                "FILTER is not implemented for non-aggregate window functions",
            ));
        }
        if rows.is_empty() {
            return Ok(WindowColumn::PerRow(Vec::new()));
        }
        let eval = |expr: &Expr, row: usize| {
            let env = RowEnv {
                col_names: bindings,
                values: &rows[row],
                types,
                params,
                active_branch: &self.branch,
                outer: &outer,
            };
            self.eval_expr_full(expr, &env, ctes)
        };
        if is_agg && is_whole_partition(spec) {
            if name == "count"
                && filter.is_none()
                && matches!(args.as_slice(), [] | [Expr::Wildcard])
            {
                self.interrupt.check()?;
                return Ok(WindowColumn::Constant(Value::Int64(rows.len() as i64)));
            }
            let const_env = RowEnv::empty(&[], &self.branch);
            let mut state = make_agg_state(call, &const_env);
            let is_pair = takes_pairs(call, &const_env);
            for row in 0..rows.len() {
                self.interrupt.tick()?;
                if let Some(f) = filter
                    && eval(f, row)?.as_bool()? != Some(true)
                {
                    continue;
                }
                match &args[..] {
                    [] | [Expr::Wildcard] => state.update(&Value::Int64(1))?,
                    [first, second, ..] if is_pair => {
                        state.update_pair(&eval(first, row)?, &eval(second, row)?)?
                    }
                    [value, ..] => state.update(&eval(value, row)?)?,
                }
            }
            return Ok(WindowColumn::Constant(state.finalize()?));
        }
        let arg = |i: usize, row: usize| match args.get(i) {
            Some(e) => eval(e, row),
            None => Err(SqlError::Pg {
                code: "42883",
                message: format!("function {name}() needs more arguments"),
            }),
        };
        let int_arg = |i: usize, row: usize| arg(i, row)?.as_i64();

        let mut part_mem = crate::memory::MemoryReservation::new();
        let mut partitions: HashMap<GroupKey, Vec<usize>> = HashMap::new();
        let tracking = crate::memory::is_tracking_active();
        for row in 0..rows.len() {
            self.interrupt.tick()?;
            let key: Vec<HashableValue> = (spec.partition_by.iter())
                .map(|e| Ok(HashableValue::from_value(&eval(e, row)?)))
                .collect::<SqlResult<_>>()?;
            let kbytes = if tracking {
                crate::memory::estimate_group_key_bytes(&key)
            } else {
                0
            };
            let entry = partitions.entry(GroupKey(key)).or_default();
            if tracking {
                let delta = if entry.is_empty() {
                    kbytes + std::mem::size_of::<Vec<usize>>() + std::mem::size_of::<usize>() + 16
                } else {
                    std::mem::size_of::<usize>()
                };
                part_mem.try_grow(delta)?;
            }
            entry.push(row);
        }

        part_mem.try_grow_with(|| rows.len() * std::mem::size_of::<Value>())?;
        let mut results = vec![Value::Null; rows.len()];
        for sorted in partitions.into_values() {
            let mut sort_mem = crate::memory::MemoryReservation::new();
            let mut keyed = Vec::with_capacity(sorted.len());
            for row in sorted {
                self.interrupt.tick()?;
                let keys = spec
                    .order_by
                    .iter()
                    .map(|ob| eval(&ob.expr, row))
                    .collect::<SqlResult<Vec<_>>>()?;
                sort_mem.try_grow_with(|| {
                    crate::memory::estimate_row_bytes(&keys) + std::mem::size_of::<usize>()
                })?;
                keyed.push((keys, row));
            }
            let compare = |a: &[Value], b: &[Value]| {
                (spec.order_by.iter().enumerate())
                    .map(|(i, ob)| compare_order_values(&a[i], &b[i], ob.asc, ob.nulls_first))
                    .find(|c| c.is_ne())
                    .unwrap_or(Ordering::Equal)
            };
            keyed.sort_by(|(a, _), (b, _)| compare(a, b));
            let by_groups = spec.frame.as_ref().is_some_and(|f| f.by_groups);
            let mut peers = Vec::with_capacity(keyed.len());
            let (mut groups, mut group_of) = (Vec::new(), Vec::new());
            for group in keyed.chunk_by(|(a, _), (b, _)| compare(a, b).is_eq()) {
                let start = peers.len();
                let range = (start, start + group.len());
                peers.resize(range.1, range);
                if by_groups {
                    group_of.resize(range.1, groups.len());
                    groups.push(range);
                }
            }
            let (keys, sorted): (Vec<Value>, Vec<usize>) = (keyed.into_iter())
                .map(|(keys, row)| (keys.into_iter().next().unwrap_or(Value::Null), row))
                .unzip();
            let part = Partition {
                rows: &sorted,
                peers,
                groups,
                group_of,
                keys,
            };

            if is_agg {
                self.eval_window_aggregate(call, &part, spec, &eval, &mut results)?;
                continue;
            }
            let n = sorted.len();
            let mut dense_rank = 0;
            for (pos, &row) in sorted.iter().enumerate() {
                self.interrupt.tick()?;
                let (first_peer, peers_end) = part.peers[pos];
                dense_rank += i64::from(first_peer == pos);
                results[row] = match name.as_str() {
                    "row_number" => Value::Int64(pos as i64 + 1),
                    "rank" => Value::Int64(first_peer as i64 + 1),
                    "dense_rank" => Value::Int64(dense_rank),
                    "percent_rank" if n == 1 => Value::Float64(0.0),
                    "percent_rank" => Value::Float64(first_peer as f64 / (n - 1) as f64),
                    "cume_dist" => Value::Float64(peers_end as f64 / n as f64),
                    "ntile" => match int_arg(0, sorted[0])? {
                        None => Value::Null,
                        Some(k) if k <= 0 => {
                            return Err(SqlError::Pg {
                                code: "22014",
                                message: "argument of ntile must be greater than zero".into(),
                            });
                        }
                        Some(k) => {
                            // The first buckets get one row more if it does not add up.
                            let (n, pos) = (n as i64, pos as i64);
                            let (size, larger) = (n / k, n % k);
                            let in_larger = larger * (size + 1);
                            Value::Int64(if pos < in_larger {
                                pos / (size + 1) + 1
                            } else {
                                larger + (pos - in_larger) / size + 1
                            })
                        }
                    },
                    "lag" | "lead" => {
                        let offset = match args.len() {
                            0 | 1 => Some(1),
                            _ => int_arg(1, row)?,
                        };
                        let target = |offset: i64| {
                            let pos = pos as i64;
                            let target = match name.as_str() {
                                "lag" => pos.checked_sub(offset),
                                _ => pos.checked_add(offset),
                            };
                            sorted.get(usize::try_from(target?).ok()?).copied()
                        };
                        match offset {
                            None => Value::Null,
                            Some(offset) => match target(offset) {
                                Some(other) => arg(0, other)?,
                                None if args.len() > 2 => arg(2, row)?,
                                None => Value::Null,
                            },
                        }
                    }
                    "first_value" | "last_value" | "nth_value" => {
                        let (start, end) = part.frame(spec, pos, &eval)?;
                        let gaps = part.excluded(spec, pos);
                        let mut frame =
                            (start..end).filter(|p| !gaps.iter().any(|g| g.contains(p)));
                        let target = match name.as_str() {
                            "first_value" => frame.next(),
                            "last_value" => frame.next_back(),
                            _ => match int_arg(1, row)? {
                                None => None,
                                Some(k) if k <= 0 => {
                                    return Err(SqlError::Pg {
                                        code: "22016",
                                        message: "argument of nth_value must be greater than zero"
                                            .into(),
                                    });
                                }
                                Some(k) => frame.nth(k as usize - 1),
                            },
                        };
                        match target {
                            Some(t) => arg(0, sorted[t])?,
                            None => Value::Null,
                        }
                    }
                    _ => {
                        return Err(SqlError::Pg {
                            code: "42883",
                            message: format!("window function {name}() does not exist"),
                        });
                    }
                };
            }
        }
        Ok(WindowColumn::PerRow(results))
    }

    fn eval_window_aggregate(
        &self,
        call: &Expr,
        part: &Partition<'_>,
        spec: &WindowSpec,
        eval: &dyn Fn(&Expr, usize) -> SqlResult<Value>,
        results: &mut [Value],
    ) -> SqlResult<()> {
        let Expr::Function { args, filter, .. } = call else {
            return Err(SqlError::internal("not a window function"));
        };
        let const_env = RowEnv::empty(&[], &self.branch);
        let empty = make_agg_state(call, &const_env);
        let is_pair = takes_pairs(call, &const_env);
        let add = |state: &mut AggState, row: usize| -> SqlResult<()> {
            self.interrupt.tick()?;
            if let Some(f) = filter
                && eval(f, row)?.as_bool()? != Some(true)
            {
                return Ok(());
            }
            match &args[..] {
                [] | [Expr::Wildcard] => state.update(&Value::Int64(1)),
                [first, second, ..] if is_pair => {
                    state.update_pair(&eval(first, row)?, &eval(second, row)?)
                }
                [value, ..] => state.update(&eval(value, row)?),
            }
        };
        if let Some(frame) = Sliding::new(call, spec, &empty) {
            return self.eval_sliding_aggregate((args, filter), part, spec, eval, frame, results);
        }
        // Frames mostly grow at the end only, so go on from the state of the row before.
        let mut state = empty.clone();
        let mut covered = (0, 0);
        let mut value = empty.clone().finalize()?;
        for (pos, &row) in part.rows.iter().enumerate() {
            let (start, end) = part.frame(spec, pos, eval)?;
            let gaps = part.excluded(spec, pos);
            if gaps.iter().any(|g| !g.is_empty()) {
                let mut state = empty.clone();
                for p in (start..end).filter(|p| !gaps.iter().any(|g| g.contains(p))) {
                    add(&mut state, part.rows[p])?;
                }
                results[row] = state.finalize()?;
                continue;
            }
            if (start, end) != covered {
                if start != covered.0 || end < covered.1 {
                    state = empty.clone();
                    covered = (start, start);
                }
                for &r in &part.rows[covered.1..end] {
                    add(&mut state, r)?;
                }
                covered = (start, end);
                value = state.clone().finalize()?;
            }
            results[row] = value.clone();
        }
        Ok(())
    }

    #[inline(never)]
    fn eval_sliding_aggregate(
        &self,
        (args, filter): (&[Expr], &Option<Box<Expr>>),
        part: &Partition<'_>,
        spec: &WindowSpec,
        eval: &dyn Fn(&Expr, usize) -> SqlResult<Value>,
        mut frame: Sliding,
        results: &mut [Value],
    ) -> SqlResult<()> {
        let value_of = |row: usize| -> SqlResult<Value> {
            if let Some(f) = filter
                && eval(f, row)?.as_bool()? != Some(true)
            {
                return Ok(Value::Null);
            }
            match args {
                [] | [Expr::Wildcard] => Ok(Value::Int64(1)),
                [value, ..] => eval(value, row),
            }
        };
        let mut covered = (0, 0);
        let mut value = frame.result()?;
        for (pos, &row) in part.rows.iter().enumerate() {
            self.interrupt.tick()?;
            let (start, end) = part.frame(spec, pos, eval)?;
            if (start, end) != covered {
                if start < covered.0 || start >= covered.1 || end < covered.1 {
                    frame.clear();
                    covered = (start, start);
                }
                for _ in covered.0..start {
                    frame.pop(&self.interrupt)?;
                }
                for &r in &part.rows[covered.1..end] {
                    self.interrupt.tick()?;
                    frame.push(value_of(r)?);
                }
                covered = (start, end);
                value = frame.result()?;
            }
            results[row] = value.clone();
        }
        Ok(())
    }
}

impl Partition<'_> {
    /// The rows that `EXCLUDE` takes out of the frame of the row at `pos`.
    fn excluded(&self, spec: &WindowSpec, pos: usize) -> [Range<usize>; 2] {
        let (start, end) = self.peers[pos];
        match spec
            .frame
            .as_ref()
            .map_or_else(Default::default, |f| f.exclude)
        {
            FrameExclusion::NoOthers => [0..0, 0..0],
            FrameExclusion::CurrentRow => [pos..pos + 1, 0..0],
            FrameExclusion::Group => [start..end, 0..0],
            FrameExclusion::Ties => [start..pos, pos + 1..end],
        }
    }

    /// The rows that the function looks at for the row at `pos`; the end is exclusive and never
    /// before the start.
    fn frame(
        &self,
        spec: &WindowSpec,
        pos: usize,
        eval: &dyn Fn(&Expr, usize) -> SqlResult<Value>,
    ) -> SqlResult<(usize, usize)> {
        let n = self.rows.len();
        let peers = self.peers[pos];
        let Some(frame) = &spec.frame else {
            return Ok((0, peers.1));
        };
        let bad_offset = || SqlError::Pg {
            code: "22013",
            message: "frame offset must not be null or negative".into(),
        };
        let distance = |e: &Expr| -> SqlResult<usize> {
            let distance = eval(e, self.rows[pos])?.as_i64()?;
            (distance.and_then(|d| usize::try_from(d).ok())).ok_or_else(bad_offset)
        };
        let current = if frame.by_rows { (pos, pos + 1) } else { peers };
        let by_value = !frame.by_rows && !frame.by_groups;
        // The first row of the frame, or the last one if `is_end`, plus one for the end.
        let bound = |b: &FrameBound, is_end: bool| -> SqlResult<usize> {
            let (e, following) = match b {
                FrameBound::UnboundedPreceding => return Ok(0),
                FrameBound::CurrentRow if is_end => return Ok(current.1),
                FrameBound::CurrentRow => return Ok(current.0),
                FrameBound::UnboundedFollowing => return Ok(n),
                FrameBound::Preceding(e) => (e, false),
                FrameBound::Following(e) => (e, true),
            };
            if by_value {
                let offset = eval(e, self.rows[pos])?;
                return self.value_bound(spec, pos, offset, following, is_end);
            }
            let d = distance(e)?;
            if frame.by_rows {
                let pos = pos + usize::from(is_end);
                let target = if following {
                    pos.saturating_add(d)
                } else {
                    pos.saturating_sub(d)
                };
                return Ok(target.min(n));
            }
            let current = self.group_of[pos];
            let group = match following {
                true => current.checked_add(d),
                false => current.checked_sub(d),
            };
            let Some(group) = group.and_then(|g| self.groups.get(g)) else {
                // The group before the first one ends at 0, the one after the last starts at n.
                return Ok(if following { n } else { 0 });
            };
            Ok(if is_end { group.1 } else { group.0 })
        };
        let start = bound(&frame.start, false)?;
        Ok((start, bound(&frame.end, true)?.max(start)))
    }

    /// The first row whose value is at least `offset` before (or after) that of the row at `pos`,
    /// or behind the last row whose value is at most that, for the end of a frame.
    fn value_bound(
        &self,
        spec: &WindowSpec,
        pos: usize,
        offset: Value,
        following: bool,
        is_end: bool,
    ) -> SqlResult<usize> {
        let [ob] = &spec.order_by[..] else {
            return Err(SqlError::Pg {
                code: "42P20",
                message:
                    "RANGE with offset PRECEDING/FOLLOWING requires exactly one ORDER BY column"
                        .into(),
            });
        };
        let zero = match &offset {
            Value::Interval(_) => Value::Interval(PgInterval::new(0, 0, 0)),
            _ => Value::Int64(0),
        };
        if offset.is_null() || offset.cmp_sql(&zero).is_none_or(Ordering::is_lt) {
            return Err(SqlError::Pg {
                code: "22013",
                message: "invalid preceding or following size in window function".into(),
            });
        }
        let key = &self.keys[pos];
        if key.is_null() {
            let peers = self.peers[pos];
            return Ok(if is_end { peers.1 } else { peers.0 });
        }
        let up = following == ob.asc;
        let op = if up { BinaryOp::Add } else { BinaryOp::Sub };
        let target = match crate::eval::arithmetic(op, key.clone(), offset) {
            Ok(target) => target,
            // Beyond all values.
            Err(e) if matches!(e.sqlstate(), "22003" | "22008") => {
                let nulls = |v: &&Value| v.is_null();
                let leading = self.keys.iter().take_while(nulls).count();
                let trailing = self.keys.iter().rev().take_while(nulls).count();
                return Ok(if following {
                    self.keys.len() - trailing
                } else {
                    leading
                });
            }
            Err(e) => return Err(e),
        };
        let nulls_first = ob.nulls_first.unwrap_or(!ob.asc);
        // Is the row at `i` before the start of the frame, or not yet behind its end?
        let is_before = |v: &Value| {
            if v.is_null() {
                return nulls_first;
            }
            let order = v.cmp_sql(&target).unwrap_or(Ordering::Equal);
            let order = if ob.asc { order } else { order.reverse() };
            order.is_lt() || (is_end && order.is_eq())
        };
        Ok(self.keys.partition_point(is_before))
    }
}
