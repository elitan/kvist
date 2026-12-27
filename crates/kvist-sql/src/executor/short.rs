//! Reads that are so short that they need not give their thread away first, which costs more than they
//! do. Such a read starts on the thread of its connection. If it turns out to be longer, what it did so
//! far is dropped, and it runs again from the start after it has left the thread.
//!
//! What ends the first try: a number of rows, a page that is not in memory, a few large values, a scan
//! on several cores, a view, and a commit that comes in between.

use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use kvist_store::is_short_read;

use super::catalog_tables::is_system_name;
use super::stream::{has_certain_type, is_known_operator};
use super::*;
use crate::interrupt::allow_steps;

/// How much a read may do on the thread of its connection. A row usually takes three steps: it is read,
/// compared, and put out. Only tests change it.
#[doc(hidden)]
pub static STEPS: AtomicUsize = AtomicUsize::new(600);

pub(super) fn max_steps() -> usize {
    STEPS.load(Relaxed)
}

/// With more columns than this, each row takes longer.
const MANY_COLUMNS: usize = 64;

/// To be called before the rows of a table are read.
pub(super) fn before_scan(columns: usize) {
    if columns > MANY_COLUMNS && is_short_read() {
        allow_steps(max_steps() * MANY_COLUMNS / columns);
    }
}

/// Lists that are compared with every row.
const MAX_LIST: usize = 100;
/// Bytes of one parameter.
const MAX_PARAM: usize = 1024;

/// Runs what it is given after the other tasks of this thread have moved to another one.
pub type LeaveThread = fn(&mut dyn FnMut());

impl Session {
    /// May `stmt` start with [`Self::start_here`]? Only a read that can run twice: it changes nothing,
    /// waits for nobody, and nobody notes what it reads.
    pub fn may_be_short(&self, stmt: &Statement, params: &[Value]) -> bool {
        let Statement::Query(query) = stmt else {
            return false;
        };
        let SetExpr::Select(sel) = &query.body else {
            return false;
        };
        if self.is_as_of_pinned() || !params.iter().all(is_small) {
            return false;
        }
        let is_light_item = |item: &SelectItem| match item {
            SelectItem::Wildcard | SelectItem::QualifiedWildcard(_) => true,
            SelectItem::Expr { expr, .. } => is_light(expr),
        };
        // Joins read far more rows than they return.
        let is_light_select = sel.joins.is_empty()
            && sel.projection.iter().all(is_light_item)
            && sel.where_clause.as_ref().is_none_or(is_light);
        is_light_select
            && match &sel.from[..] {
                [
                    TableFactor::Table {
                        schema,
                        name,
                        as_of: None,
                        ..
                    },
                ] => !is_system_name(schema.as_deref(), name) && self.can_stream_query(query),
                [] => self.is_constant(query, sel),
                _ => false,
            }
    }

    /// Like `SELECT 1`, which many pools send before they use a connection.
    fn is_constant(&self, query: &Query, sel: &SelectStmt) -> bool {
        fn is_fixed(expr: &Expr) -> bool {
            match expr {
                Expr::Literal(_) | Expr::Param(_) => true,
                Expr::Cast {
                    expr,
                    type_name: None,
                    ..
                } => is_fixed(expr),
                _ => false,
            }
        }
        let is_plain = sel.where_clause.is_none()
            && sel.group_by.is_empty()
            && sel.having.is_none()
            && !sel.distinct
            && sel.distinct_on.is_empty()
            && query.with.is_empty()
            && query.order_by.is_empty()
            && query.limit.is_none()
            && query.offset.is_none()
            && query.locking.is_none();
        is_plain
            && !self.notes_reads()
            && (sel.projection.iter())
                .all(|item| matches!(item, SelectItem::Expr { expr, .. } if is_fixed(expr)))
    }

    /// Run `f`, which runs one statement for which [`Self::may_be_short`] holds. It starts on this
    /// thread, and goes through `leave` if it takes longer. Also tells whether it did.
    pub fn start_here<T>(
        &mut self,
        leave: LeaveThread,
        f: impl FnOnce(&mut Self) -> T,
    ) -> (T, bool) {
        self.left_thread = false;
        self.leave_thread = Some(leave);
        let res = f(self);
        // Still there if it failed before it ran.
        self.leave_thread = None;
        (res, self.left_thread)
    }
}

/// Does `expr` take next to no time for a row? One that is not known here does not.
fn is_light(expr: &Expr) -> bool {
    let all = |exprs: &[Expr]| exprs.iter().all(is_light);
    match expr {
        Expr::Literal(value) => is_small(value),
        Expr::ArrayLiteral(items) => items.len() <= MAX_LIST && all(items),
        Expr::AnyAll { expr, right, .. } => is_light(expr) && is_light(right),
        Expr::InList { expr, list, .. } => list.len() <= MAX_LIST && is_light(expr) && all(list),
        Expr::Binary { left, op, right } => {
            is_known_operator(op) && is_light(left) && is_light(right)
        }
        Expr::Unary { expr, .. } | Expr::IsNull { expr, .. } => is_light(expr),
        Expr::Cast {
            expr,
            type_name: None,
            ..
        } => is_light(expr),
        Expr::Between {
            expr, low, high, ..
        } => [expr, low, high].into_iter().all(|e| is_light(e)),
        // It has to compile its pattern, and can make a text much longer.
        Expr::Function { name, args, .. } => {
            !name.eq_ignore_ascii_case("regexp_replace")
                && !name.eq_ignore_ascii_case("replace")
                && has_certain_type(expr)
                && all(args)
        }
        Expr::Case { .. } => {
            let mut light = has_certain_type(expr);
            for_each_child(expr, &mut |e| light = light && is_light(e));
            light
        }
        _ => has_certain_type(expr),
    }
}

fn is_small(value: &Value) -> bool {
    match value {
        Value::Text(s) => s.len() <= MAX_PARAM,
        Value::Bytea(b) => b.len() <= MAX_PARAM,
        Value::Array(items) => items.len() <= MAX_LIST && items.iter().all(is_small),
        Value::Jsonb(_) | Value::Vector(_) | Value::Spatial(_) => false,
        Value::TsVector(_) | Value::TsQuery(_) | Value::Row(_) => false,
        _ => true,
    }
}
