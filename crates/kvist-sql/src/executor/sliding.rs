//! Aggregates over window frames whose start moves on, such as `ROWS BETWEEN 100 PRECEDING AND ...`.

use super::exists::is_volatile;
use super::*;
use crate::ast::FrameExclusion;
use std::collections::VecDeque;

/// The rows of a frame, oldest first. A row only comes in at the end and only leaves at the start.
///
/// Rows are never taken out of a sum, so `NaN`, infinity and the scale of a numeric leave no trace.
/// `older` has a state for each of the first rows: that row and all after it that `older` covers.
/// `newer` has the rest. When `older` runs out, all rows move there, which each row does once.
pub(super) struct Sliding {
    empty: AggState,
    values: VecDeque<Value>,
    /// The state of the first row is the last one.
    older: Vec<AggState>,
    newer: AggState,
    /// How many of `values` are floats that are added up. The order matters for them, so they are
    /// added from the first to the last one, as PostgreSQL does it.
    floats: usize,
    /// Something is only out of range if the rows are added in another order.
    needs_order: bool,
    /// The sum of the first rows and their number, if they are added in order.
    in_order: Option<(AggState, usize)>,
}

impl Sliding {
    /// `None` if the frame does not move, or if states of `call` do not add up quickly.
    pub(super) fn new(call: &Expr, spec: &WindowSpec, empty: &AggState) -> Option<Self> {
        let Expr::Function { args, filter, .. } = call else {
            return None;
        };
        let frame = spec.frame.as_ref()?;
        let moves = !matches!(frame.start, FrameBound::UnboundedPreceding)
            && matches!(frame.exclude, FrameExclusion::NoOthers);
        let adds_up = matches!(
            empty,
            AggState::CountStar(_)
                | AggState::Count { distinct: None, .. }
                | AggState::Sum(_)
                | AggState::Avg(_)
                | AggState::Min(_)
                | AggState::Max(_)
                | AggState::BoolAnd(_)
                | AggState::BoolOr(_)
        );
        // Each frame may have to see another value.
        let may_change = |e: &Expr| is_volatile(e) || has_real_subquery(e);
        if !moves || !adds_up || args.iter().chain(filter.as_deref()).any(may_change) {
            return None;
        }
        Some(Self {
            empty: empty.clone(),
            values: VecDeque::new(),
            older: Vec::new(),
            newer: empty.clone(),
            floats: 0,
            needs_order: false,
            in_order: None,
        })
    }

    pub(super) fn clear(&mut self) {
        self.values.clear();
        self.older.clear();
        self.newer = self.empty.clone();
        self.floats = 0;
        self.needs_order = false;
        self.in_order = None;
    }

    /// A float whose sum depends on the order.
    fn is_float(&self, value: &Value) -> bool {
        matches!(value, Value::Float64(_))
            && matches!(self.empty, AggState::Sum(_) | AggState::Avg(_))
    }

    /// Add a row at the end. All of these aggregates skip NULL; `count(*)` gets another value.
    pub(super) fn push(&mut self, value: Value) {
        if self.is_float(&value) {
            self.floats += 1;
        } else if !value.is_null() && !self.needs_order {
            // If the rows are wrong in any order, `result` tells.
            self.needs_order = self.newer.update(&value).is_err();
        }
        self.values.push_back(value);
    }

    /// Take out the first row.
    pub(super) fn pop(&mut self, interrupt: &Interrupt) -> SqlResult<()> {
        if self.older.is_empty() && !self.needs_order {
            let mut state = self.empty.clone();
            for value in self.values.iter().rev() {
                interrupt.tick()?;
                let mut first = self.empty.clone();
                let mut res = Ok(());
                if !self.is_float(value) && !value.is_null() {
                    res = first.update(value);
                }
                if res.and_then(|()| first.merge(state)).is_err() {
                    self.needs_order = true;
                    break;
                }
                state = first.clone();
                self.older.push(first);
            }
            self.newer = self.empty.clone();
        }
        self.older.pop();
        let first = self.values.pop_front();
        self.floats -= usize::from(first.is_some_and(|v| self.is_float(&v)));
        self.in_order = None;
        Ok(())
    }

    pub(super) fn result(&mut self) -> SqlResult<Value> {
        let mut state = self.older.last().unwrap_or(&self.empty).clone();
        if !self.needs_order && self.floats == 0 {
            self.needs_order = state.merge(self.newer.clone()).is_err();
        }
        if self.needs_order || self.floats > 0 {
            let (state, done) = (self.in_order).get_or_insert_with(|| (self.empty.clone(), 0));
            crate::interrupt::count_work(self.values.len() - *done)?;
            for value in self.values.range(*done..) {
                state.update(value)?;
            }
            *done = self.values.len();
            return state.clone().finalize();
        }
        state.finalize()
    }
}
