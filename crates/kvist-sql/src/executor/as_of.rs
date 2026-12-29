//! Resolve uniform inline `AS OF` queries once and run them on a scoped historical snapshot,
//! reusing the streaming, index-only, window, and join fast paths that already work for
//! `SET kvist.as_of_commit`.

use super::select::{for_each_child, for_each_child_mut};
use super::*;

/// RAII guard restoring `StatementState::as_of_snap` on drop.
pub(super) struct AsOfSnapGuard<'a> {
    session: &'a Session,
    prev: Option<Arc<ReadSnapshot>>,
    changed: bool,
}

impl Drop for AsOfSnapGuard<'_> {
    fn drop(&mut self) {
        if self.changed {
            self.session.statement.borrow_mut().as_of_snap = self.prev.take();
        }
    }
}

/// Collects distinct `AS OF` strings from a query if every non-CTE table reference uses `AS OF`.
struct UniformCollector<'a> {
    outer_ctes: &'a CteMap,
    local_ctes: Vec<Vec<&'a str>>,
    specs: Vec<&'a str>,
    ok: bool,
}

impl<'a> UniformCollector<'a> {
    fn new(outer_ctes: &'a CteMap) -> Self {
        Self {
            outer_ctes,
            local_ctes: Vec::new(),
            specs: Vec::new(),
            ok: true,
        }
    }

    fn is_cte(&self, name: &str) -> bool {
        if self
            .local_ctes
            .iter()
            .rev()
            .any(|scope| scope.iter().any(|c| c.eq_ignore_ascii_case(name)))
        {
            return true;
        }
        !self.outer_ctes.is_empty() && self.outer_ctes.contains_key(&name.to_ascii_lowercase())
    }

    fn visit_query(&mut self, query: &'a Query, include_with: bool) {
        if !self.ok {
            return;
        }
        if query.locking.is_some() {
            self.ok = false;
            return;
        }
        let pushed_scope = include_with && !query.with.is_empty();
        if pushed_scope {
            self.local_ctes.push(Vec::with_capacity(query.with.len()));
            for cte in &query.with {
                let CteBody::Query(q) = &cte.body else {
                    self.ok = false;
                    self.local_ctes.pop();
                    return;
                };
                if query.recursive {
                    self.local_ctes.last_mut().unwrap().push(&cte.name);
                }
                self.visit_query(q, true);
                if !self.ok {
                    self.local_ctes.pop();
                    return;
                }
                if !query.recursive {
                    self.local_ctes.last_mut().unwrap().push(&cte.name);
                }
            }
        }
        self.visit_set_expr(&query.body);
        for ob in &query.order_by {
            self.visit_expr(&ob.expr);
        }
        if let Some(e) = &query.limit {
            self.visit_expr(e);
        }
        if let Some(e) = &query.offset {
            self.visit_expr(e);
        }
        if pushed_scope {
            self.local_ctes.pop();
        }
    }

    fn visit_set_expr(&mut self, body: &'a SetExpr) {
        if !self.ok {
            return;
        }
        match body {
            SetExpr::Select(sel) => {
                for tf in &sel.from {
                    self.visit_table_factor(tf);
                }
                for j in &sel.joins {
                    self.visit_table_factor(&j.right);
                    if let Some(on) = &j.on {
                        self.visit_expr(on);
                    }
                }
                for item in &sel.projection {
                    if let SelectItem::Expr { expr, .. } = item {
                        self.visit_expr(expr);
                    }
                }
                if let Some(wc) = &sel.where_clause {
                    self.visit_expr(wc);
                }
                sel.for_each_group_expr(&mut |e| self.visit_expr(e));
                if let Some(h) = &sel.having {
                    self.visit_expr(h);
                }
                for d in &sel.distinct_on {
                    self.visit_expr(d);
                }
            }
            SetExpr::Query(q) => self.visit_query(q, true),
            SetExpr::Union { left, right, .. }
            | SetExpr::Intersect { left, right, .. }
            | SetExpr::Except { left, right, .. } => {
                self.visit_set_expr(left);
                self.visit_set_expr(right);
            }
            SetExpr::Values(rows) => {
                for row in rows {
                    for e in row {
                        self.visit_expr(e);
                    }
                }
            }
        }
    }

    fn visit_table_factor(&mut self, tf: &'a TableFactor) {
        if !self.ok {
            return;
        }
        match tf {
            TableFactor::Table {
                schema,
                name,
                as_of,
                ..
            } => {
                if schema.is_none() && self.is_cte(name) {
                    // `FROM cte AS OF '...'` intentionally bypasses the CTE to read the real table;
                    // stripping `as_of` would redirect it to the CTE.
                    if as_of.is_some() {
                        self.ok = false;
                    }
                    return;
                }
                let Some(spec) = as_of.as_deref() else {
                    self.ok = false;
                    return;
                };
                if !self.specs.contains(&spec) {
                    self.specs.push(spec);
                }
            }
            TableFactor::Subquery { query, .. } => self.visit_query(query, true),
            TableFactor::GenerateSeries {
                start, stop, step, ..
            } => {
                self.visit_expr(start);
                self.visit_expr(stop);
                if let Some(step) = step {
                    self.visit_expr(step);
                }
            }
            TableFactor::Unnest { exprs, is_call, .. } => {
                if *is_call {
                    self.ok = false;
                    return;
                }
                for e in exprs {
                    self.visit_expr(e);
                }
            }
        }
    }

    fn visit_expr(&mut self, expr: &'a Expr) {
        if !self.ok {
            return;
        }
        match expr {
            Expr::Subquery(q) | Expr::Exists { subquery: q, .. } => {
                self.visit_query(q, true);
            }
            Expr::InSubquery {
                expr: inner,
                subquery,
                ..
            } => {
                self.visit_expr(inner);
                self.visit_query(subquery, true);
            }
            _ => for_each_child(expr, &mut |child| self.visit_expr(child)),
        }
    }
}

fn strip_query_as_of(query: &mut Query, include_with: bool) {
    if include_with {
        for cte in &mut query.with {
            if let CteBody::Query(q) = &mut cte.body {
                strip_query_as_of(q, true);
            }
        }
    }
    strip_set_expr_as_of(&mut query.body);
    for ob in &mut query.order_by {
        strip_expr_as_of(&mut ob.expr);
    }
    if let Some(e) = &mut query.limit {
        strip_expr_as_of(e);
    }
    if let Some(e) = &mut query.offset {
        strip_expr_as_of(e);
    }
}

fn strip_set_expr_as_of(body: &mut SetExpr) {
    match body {
        SetExpr::Select(sel) => {
            for tf in &mut sel.from {
                strip_table_factor_as_of(tf);
            }
            for j in &mut sel.joins {
                strip_table_factor_as_of(&mut j.right);
                if let Some(on) = &mut j.on {
                    strip_expr_as_of(on);
                }
            }
            for item in &mut sel.projection {
                if let SelectItem::Expr { expr, .. } = item {
                    strip_expr_as_of(expr);
                }
            }
            if let Some(wc) = &mut sel.where_clause {
                strip_expr_as_of(wc);
            }
            sel.for_each_group_expr_mut(&mut strip_expr_as_of);
            if let Some(h) = &mut sel.having {
                strip_expr_as_of(h);
            }
            for d in &mut sel.distinct_on {
                strip_expr_as_of(d);
            }
        }
        SetExpr::Query(q) => strip_query_as_of(q, true),
        SetExpr::Union { left, right, .. }
        | SetExpr::Intersect { left, right, .. }
        | SetExpr::Except { left, right, .. } => {
            strip_set_expr_as_of(left);
            strip_set_expr_as_of(right);
        }
        SetExpr::Values(rows) => {
            for row in rows {
                for e in row {
                    strip_expr_as_of(e);
                }
            }
        }
    }
}

fn strip_table_factor_as_of(tf: &mut TableFactor) {
    match tf {
        TableFactor::Table { as_of, .. } => *as_of = None,
        TableFactor::Subquery { query, .. } => strip_query_as_of(query, true),
        TableFactor::GenerateSeries {
            start, stop, step, ..
        } => {
            strip_expr_as_of(start);
            strip_expr_as_of(stop);
            if let Some(step) = step {
                strip_expr_as_of(step);
            }
        }
        TableFactor::Unnest { exprs, .. } => {
            for e in exprs {
                strip_expr_as_of(e);
            }
        }
    }
}

fn strip_expr_as_of(expr: &mut Expr) {
    match expr {
        Expr::Subquery(q) | Expr::Exists { subquery: q, .. } => {
            strip_query_as_of(q, true);
        }
        Expr::InSubquery {
            expr: inner,
            subquery,
            ..
        } => {
            strip_expr_as_of(inner);
            strip_query_as_of(subquery, true);
        }
        _ => for_each_child_mut(expr, &mut strip_expr_as_of),
    }
}

/// True if a join tree is plain tables all sharing one `AS OF` string (for `can_stream_query`).
pub(super) fn may_stream_uniform_as_of_join(from: &[TableFactor], joins: &[Join]) -> bool {
    fn check_table<'a>(t: &'a TableFactor, expected: &mut Option<&'a str>) -> bool {
        match t {
            TableFactor::Table {
                as_of: Some(spec), ..
            } => match *expected {
                None => {
                    *expected = Some(spec.as_str());
                    true
                }
                Some(prev) => prev == spec.as_str(),
            },
            _ => false,
        }
    }
    fn check<'a>(
        from: &'a [TableFactor],
        joins: &'a [Join],
        expected: &mut Option<&'a str>,
    ) -> bool {
        if from.len() != 1 || !check_table(&from[0], expected) {
            return false;
        }
        joins.iter().all(|j| {
            matches!(
                j.join_type,
                JoinType::Inner | JoinType::Left | JoinType::Cross
            ) && !j.has_using()
                && (check_table(&j.right, expected)
                    || j.join_type == JoinType::Cross
                        && j.right
                            .as_joins()
                            .is_some_and(|(f, js)| check(f, js, expected)))
                && j.on.as_ref().is_none_or(stream::only_needs_row)
        })
    }
    let mut expected: Option<&str> = None;
    check(from, joins, &mut expected) && expected.is_some()
}

/// Boxed payload returned by [`Session::resolve_uniform_as_of`] so recursive query execution
/// frames only hold an 8-byte `Option<Box<PinnedAsOf>>` on the stack.
pub(super) struct PinnedAsOf {
    pub(super) snap: Arc<ReadSnapshot>,
    pub(super) query: Query,
}

/// Statement snapshot overrides temporarily suspended during a user-defined function call.
pub(super) struct SuspendedCallState {
    before: Option<Arc<Overlay>>,
    as_of_snap: Option<Arc<ReadSnapshot>>,
}

impl Session {
    #[inline(never)]
    pub(super) fn suspend_for_call(
        &self,
        is_shared: bool,
        is_volatile: bool,
    ) -> SuspendedCallState {
        if !is_shared {
            return SuspendedCallState {
                before: None,
                as_of_snap: None,
            };
        }
        let mut st = self.statement.borrow_mut();
        SuspendedCallState {
            before: if is_volatile { st.before.take() } else { None },
            as_of_snap: st.as_of_snap.take(),
        }
    }

    #[inline(never)]
    pub(super) fn resume_after_call(&self, state: SuspendedCallState) {
        if state.before.is_none() && state.as_of_snap.is_none() {
            return;
        }
        let mut st = self.statement.borrow_mut();
        if state.before.is_some() {
            st.before = state.before;
        }
        if state.as_of_snap.is_some() {
            st.as_of_snap = state.as_of_snap;
        }
    }

    pub(super) fn as_of_snap(&self) -> Option<Arc<ReadSnapshot>> {
        self.statement.borrow().as_of_snap.clone()
    }

    pub(super) fn has_as_of_override(&self) -> bool {
        self.statement.borrow().as_of_snap.is_some()
    }

    /// True whenever reads target a historical snapshot (either `SET kvist.as_of_commit` or a
    /// scoped inline `AS OF` override).
    pub(super) fn is_historical_read(&self) -> bool {
        self.is_as_of_pinned() || self.has_as_of_override()
    }

    /// Wall-clock timestamp (ms) captured once per statement so relative `AS OF` times
    /// (`'-1ms'`, `'-5 minutes'`) are evaluated consistently across all tables in a statement.
    pub(super) fn statement_now_ms(&self) -> u64 {
        let mut st = self.statement.borrow_mut();
        if let Some(ms) = st.as_of_now_ms {
            return ms;
        }
        let ms = now_epoch_ms();
        if self.in_statement {
            st.as_of_now_ms = Some(ms);
        }
        ms
    }

    pub(super) fn push_as_of_snap(&self, snap: Arc<ReadSnapshot>) -> AsOfSnapGuard<'_> {
        let prev = self.statement.borrow_mut().as_of_snap.replace(snap);
        AsOfSnapGuard {
            session: self,
            prev,
            changed: true,
        }
    }

    /// Temporarily suspend any scoped inline `AS OF` snapshot override (e.g. while evaluating
    /// user-defined functions or RLS policy subqueries, which must read today's data).
    pub(super) fn suspend_as_of_snap(&self) -> AsOfSnapGuard<'_> {
        if !self.has_as_of_override() {
            return AsOfSnapGuard {
                session: self,
                prev: None,
                changed: false,
            };
        }
        let prev = self.statement.borrow_mut().as_of_snap.take();
        AsOfSnapGuard {
            session: self,
            prev,
            changed: true,
        }
    }

    #[inline(never)]
    pub(super) fn take_as_of_snap(&self) -> Option<Arc<ReadSnapshot>> {
        self.statement.borrow().as_of_snap.as_ref()?;
        self.statement.borrow_mut().as_of_snap.take()
    }

    #[cold]
    #[inline(never)]
    pub(super) fn restore_as_of_snap(&self, snap: Arc<ReadSnapshot>) {
        self.statement.borrow_mut().as_of_snap = Some(snap);
    }

    #[cold]
    #[inline(never)]
    pub(super) fn with_as_of_snap_mut<T>(
        &mut self,
        snap: Arc<ReadSnapshot>,
        f: impl FnOnce(&mut Self) -> SqlResult<T>,
    ) -> SqlResult<T> {
        let prev = self.statement.get_mut().as_of_snap.replace(snap);
        let res = f(self);
        self.statement.get_mut().as_of_snap = prev;
        res
    }

    /// Fast-rejects ordinary root queries without cloning `transitions`, then delegates to
    /// [`Session::resolve_uniform_as_of`].
    #[inline(never)]
    pub(super) fn resolve_uniform_as_of_root(
        &self,
        query: &Query,
    ) -> SqlResult<Option<Box<PinnedAsOf>>> {
        if query.locking.is_some() {
            return Ok(None);
        }
        let transitions = self.transitions.borrow();
        if transitions.is_empty()
            && query.with.is_empty()
            && let SetExpr::Select(sel) = &query.body
            && let Some(TableFactor::Table { as_of: None, .. }) = sel.from.first()
        {
            return Ok(None);
        }
        self.resolve_uniform_as_of(query, &transitions, true)
    }

    /// If every non-CTE table reference in `query` reads the same historical commit via inline
    /// `AS OF`, resolve that commit once and return `(snapshot, stripped_query)` so callers can
    /// pin it on `StatementState` and reuse existing fast paths.
    #[inline(never)]
    pub(super) fn resolve_uniform_as_of(
        &self,
        query: &Query,
        outer_ctes: &CteMap,
        include_with: bool,
    ) -> SqlResult<Option<Box<PinnedAsOf>>> {
        if query.locking.is_some() {
            return Ok(None);
        }
        if outer_ctes.is_empty()
            && (!include_with || query.with.is_empty())
            && let SetExpr::Select(sel) = &query.body
            && let Some(TableFactor::Table { as_of: None, .. }) = sel.from.first()
        {
            return Ok(None);
        }
        let mut collector = UniformCollector::new(outer_ctes);
        collector.visit_query(query, include_with);
        if !collector.ok || collector.specs.is_empty() {
            return Ok(None);
        }
        let now_ms = self.statement_now_ms();
        let ts_ms = parse_as_of_timestamp_ms(collector.specs[0], now_ms)?;
        let snap = Arc::new(self.store.read_branch_as_of(&self.branch, ts_ms)?);
        for spec in &collector.specs[1..] {
            let other_ms = parse_as_of_timestamp_ms(spec, now_ms)?;
            let other = self.store.read_branch_as_of(&self.branch, other_ms)?;
            if other.commit_id() != snap.commit_id() {
                return Ok(None);
            }
        }
        let mut stripped = query.clone();
        strip_query_as_of(&mut stripped, include_with);
        Ok(Some(Box::new(PinnedAsOf {
            snap,
            query: stripped,
        })))
    }
}
