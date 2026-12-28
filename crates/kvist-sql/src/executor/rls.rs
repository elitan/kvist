//! PostgreSQL Row-Level Security (RLS): policy DDL, role resolution, predicate construction,
//! and runtime enforcement helpers.

use super::functions;
use super::*;
use crate::ast::{
    AlterPolicyAction, AlterPolicyStmt, CreatePolicyStmt, PolicyCommand, PolicyRoleSpec,
};
use crate::catalog::{PolicySchema, save_table_to_batch};
use crate::eval::pg_quote_ident;

#[cfg(test)]
thread_local! {
    /// Test-only toggle forcing legacy per-row `eval_rls_row` for differential tests.
    pub(crate) static FORCE_OLD_RLS_EVAL: Cell<bool> = const { Cell::new(false) };
}

#[inline]
pub(super) fn force_old_rls_eval() -> bool {
    #[cfg(test)]
    {
        FORCE_OLD_RLS_EVAL.get()
    }
    #[cfg(not(test))]
    {
        false
    }
}

/// Whether `expr` can be evaluated via `CompiledExpr::eval_bool` with identical error behavior
/// to SQL 3-valued `eval_val()?.as_bool()? == Some(true)`. Only differs when `AND` has a fallible
/// RHS (since `eval_bool` short-circuits on `NULL` LHS).
fn can_use_fast_bool(expr: &CompiledExpr) -> bool {
    fn may_error(e: &CompiledExpr) -> bool {
        match e {
            CompiledExpr::Col(_) | CompiledExpr::Lit(_) => false,
            CompiledExpr::Add(_, _)
            | CompiledExpr::Sub(_, _)
            | CompiledExpr::Mul(_, _)
            | CompiledExpr::Div(_, _)
            | CompiledExpr::Neg(_)
            | CompiledExpr::Cast(_, _)
            | CompiledExpr::LikeDynamic { .. } => true,
            CompiledExpr::Eq(a, b)
            | CompiledExpr::NotEq(a, b)
            | CompiledExpr::Lt(a, b)
            | CompiledExpr::LtEq(a, b)
            | CompiledExpr::Gt(a, b)
            | CompiledExpr::GtEq(a, b)
            | CompiledExpr::And(a, b)
            | CompiledExpr::Or(a, b) => may_error(a) || may_error(b),
            CompiledExpr::Not(a)
            | CompiledExpr::IsNull { expr: a, .. }
            | CompiledExpr::InSet { expr: a, .. }
            | CompiledExpr::Like { expr: a, .. } => may_error(a),
            CompiledExpr::Between {
                expr, low, high, ..
            } => may_error(expr) || may_error(low) || may_error(high),
            CompiledExpr::InList { expr, list, .. } => {
                may_error(expr) || list.iter().any(may_error)
            }
            CompiledExpr::Case {
                operand,
                when_then,
                else_result,
            } => {
                operand.as_ref().is_some_and(|e| may_error(e))
                    || when_then.iter().any(|(w, t)| may_error(w) || may_error(t))
                    || else_result.as_ref().is_some_and(|e| may_error(e))
            }
        }
    }
    match expr {
        CompiledExpr::And(a, b) => !may_error(b) && can_use_fast_bool(a) && can_use_fast_bool(b),
        CompiledExpr::Or(a, b) => can_use_fast_bool(a) && can_use_fast_bool(b),
        _ => true,
    }
}

/// Evaluate the first `RLS_PREPARE_AFTER` rows of a scan or write directly via `eval_rls_row`
/// before paying one-time AST folding/compilation cost, so 1-row PK lookups and small scans stay
/// free of prepare overhead.
pub(super) const RLS_PREPARE_AFTER: usize = 4;

/// Pre-resolved (and, when pure, compiled) RLS predicate for a single scan or statement.
///
/// Invariance rule: only state that cannot change while the statement runs may be fixed here —
/// `role`, `row_security`, custom settings, and `search_path` ONLY when `session.settings_are_fixed()`
/// is true, plus `branch`, `snapshot`, and `catalog` (never reused across statements).
/// Initialization is lazy and deferred until more than [`RLS_PREPARE_AFTER`] rows are checked
/// (and never performed for single-row unique lookups), so 0-row and 1-row scans never pay
/// preparation cost or shift error timing.
pub(super) struct PreparedRlsCheck<'a> {
    table: &'a TableSchema,
    qual: &'a str,
    pred: &'a Expr,
    seen: usize,
    never_prepare: bool,
    state: Option<PreparedRlsState>,
}

enum PreparedRlsState {
    /// Dynamic fallback (settings may change mid-statement, or forced by tests).
    Dynamic,
    Const(bool),
    Compiled {
        expr: CompiledExpr,
        fast_bool: bool,
    },
    Interpreted(Box<InterpretedRls>),
}

struct InterpretedRls {
    expr: Expr,
    names: Vec<(Option<String>, String)>,
    types: Vec<DataType>,
    empty_ctes: CteMap,
}

/// Guard held across a pure RLS-only row loop (like `scan_table` / `scan_merge_target_rows`)
/// to avoid per-row `rls_active_tables` / `outer_scope` churn. Never hold while evaluating user
/// `WHERE` clauses.
pub(super) struct RlsLoopGuard<'a> {
    _rec: RlsRecursionGuard<'a>,
    _outer: ClearOuterGuard<'a>,
}

impl<'a> PreparedRlsCheck<'a> {
    pub(super) fn new(table: &'a TableSchema, qual: &'a str, pred: &'a Expr) -> Self {
        Self {
            table,
            qual,
            pred,
            seen: 0,
            never_prepare: false,
            state: None,
        }
    }

    /// Never fold or compile (e.g. when the scan plan is known to return at most one row).
    pub(super) fn with_never_prepare(mut self, never_prepare: bool) -> Self {
        self.never_prepare = never_prepare;
        self
    }

    fn init(&mut self, session: &Session, params: &[Value]) -> SqlResult<&PreparedRlsState> {
        if self.state.is_none() {
            let state = if force_old_rls_eval() || !session.settings_are_fixed() {
                PreparedRlsState::Dynamic
            } else if let Expr::Literal(Value::Bool(b)) = self.pred {
                PreparedRlsState::Const(*b)
            } else {
                let names = column_bindings(self.table, self.qual);
                let types = column_types(self.table);
                let empty_ctes = CteMap::new();
                let resolved =
                    session.resolve_condition(self.pred, "POLICY", &names, &types, &empty_ctes)?;
                let folded = session.fold_stable_session(&resolved, params);
                if let Expr::Literal(Value::Bool(b)) = folded.as_ref() {
                    PreparedRlsState::Const(*b)
                } else if !rls_needs_eval_row(&folded)
                    && let Some(compiled) = compile_expr(&folded, &names, params)
                {
                    let fast_bool = can_use_fast_bool(&compiled);
                    PreparedRlsState::Compiled {
                        expr: compiled,
                        fast_bool,
                    }
                } else {
                    PreparedRlsState::Interpreted(Box::new(InterpretedRls {
                        expr: folded.into_owned(),
                        names,
                        types,
                        empty_ctes,
                    }))
                }
            };
            self.state = Some(state);
        }
        Ok(self.state.as_ref().expect("initialized above"))
    }

    /// Check one row when the caller is NOT holding an [`RlsLoopGuard`].
    pub(super) fn check_row(
        &mut self,
        session: &Session,
        row: &[Value],
        params: &[Value],
    ) -> SqlResult<bool> {
        let table = self.table;
        let qual = self.qual;
        let pred = self.pred;
        if self.state.is_none() && (self.never_prepare || self.seen < RLS_PREPARE_AFTER) {
            self.seen += 1;
            return session.eval_rls_row(table, qual, pred, row, params);
        }
        match self.init(session, params)? {
            PreparedRlsState::Dynamic => session.eval_rls_row(table, qual, pred, row, params),
            PreparedRlsState::Const(b) => Ok(*b),
            PreparedRlsState::Compiled { expr, fast_bool } => {
                session.interrupt.tick()?;
                let slice = &row[..table.columns.len()];
                if *fast_bool {
                    expr.eval_bool(slice)
                } else {
                    Ok(expr.eval_val(slice)?.as_bool()? == Some(true))
                }
            }
            PreparedRlsState::Interpreted(interp) => {
                let _rec = session.enter_rls_eval(table)?;
                let saved =
                    std::mem::replace(&mut *session.outer_scope.borrow_mut(), Arc::new(Vec::new()));
                let _outer = ClearOuterGuard { session, saved };
                let env = RowEnv {
                    col_names: &interp.names,
                    values: &row[..table.columns.len()],
                    types: &interp.types,
                    params,
                    active_branch: &session.branch,
                    outer: &[],
                };
                let val = session.eval_expr_full(&interp.expr, &env, &interp.empty_ctes)?;
                Ok(val.as_bool()? == Some(true))
            }
        }
    }

    /// Prepare for a pure RLS-only row loop, returning an optional guard to hold across the loop.
    pub(super) fn begin_loop<'s>(
        &mut self,
        session: &'s Session,
        params: &[Value],
    ) -> SqlResult<Option<RlsLoopGuard<'s>>> {
        let table = self.table;
        match self.init(session, params)? {
            PreparedRlsState::Interpreted(_) => {
                let rec = session.enter_rls_eval(table)?;
                let saved =
                    std::mem::replace(&mut *session.outer_scope.borrow_mut(), Arc::new(Vec::new()));
                Ok(Some(RlsLoopGuard {
                    _rec: rec,
                    _outer: ClearOuterGuard { session, saved },
                }))
            }
            _ => Ok(None),
        }
    }

    /// Check one row while the guard returned by [`Self::begin_loop`] is held.
    pub(super) fn check_row_in_loop(
        &self,
        session: &Session,
        row: &[Value],
        params: &[Value],
    ) -> SqlResult<bool> {
        match self
            .state
            .as_ref()
            .expect("begin_loop must be called first")
        {
            PreparedRlsState::Dynamic => {
                session.eval_rls_row(self.table, self.qual, self.pred, row, params)
            }
            PreparedRlsState::Const(b) => Ok(*b),
            PreparedRlsState::Compiled { expr, fast_bool } => {
                session.interrupt.tick()?;
                let slice = &row[..self.table.columns.len()];
                if *fast_bool {
                    expr.eval_bool(slice)
                } else {
                    Ok(expr.eval_val(slice)?.as_bool()? == Some(true))
                }
            }
            PreparedRlsState::Interpreted(interp) => {
                session.interrupt.tick()?;
                let env = RowEnv {
                    col_names: &interp.names,
                    values: &row[..self.table.columns.len()],
                    types: &interp.types,
                    params,
                    active_branch: &session.branch,
                    outer: &[],
                };
                let val = session.eval_expr_full(&interp.expr, &env, &interp.empty_ctes)?;
                Ok(val.as_bool()? == Some(true))
            }
        }
    }
}

/// Owned per-statement RLS cache for `Writes` (`INSERT`/`UPDATE`/`DELETE`/`COPY`/`MERGE`).
/// Only constructed when `schema.row_security_enabled` is true; non-RLS tables hold `None`.
#[derive(Default)]
pub(super) struct WriteRls {
    insert_check: Option<Option<OwnedRlsCheck>>,
    update_check: Option<Option<OwnedRlsCheck>>,
    select_using: Option<Option<OwnedRlsCheck>>,
    update_using: Option<Option<OwnedRlsCheck>>,
    delete_using: Option<Option<OwnedRlsCheck>>,
}

struct OwnedRlsCheck {
    pred: Expr,
    state: PreparedRlsState,
}

impl OwnedRlsCheck {
    fn build(
        session: &Session,
        table: &TableSchema,
        pred: Expr,
        params: &[Value],
    ) -> SqlResult<Self> {
        let mut tmp = PreparedRlsCheck::new(table, &table.name, &pred);
        let _ = tmp.init(session, params)?;
        let state = tmp.state.expect("initialized");
        Ok(Self { pred, state })
    }

    fn check(
        &self,
        session: &Session,
        table: &TableSchema,
        row: &[Value],
        params: &[Value],
    ) -> SqlResult<bool> {
        match &self.state {
            PreparedRlsState::Dynamic => {
                session.eval_rls_row(table, &table.name, &self.pred, row, params)
            }
            PreparedRlsState::Const(b) => Ok(*b),
            PreparedRlsState::Compiled { expr, fast_bool } => {
                session.interrupt.tick()?;
                let slice = &row[..table.columns.len()];
                if *fast_bool {
                    expr.eval_bool(slice)
                } else {
                    Ok(expr.eval_val(slice)?.as_bool()? == Some(true))
                }
            }
            PreparedRlsState::Interpreted(interp) => {
                let _rec = session.enter_rls_eval(table)?;
                let saved =
                    std::mem::replace(&mut *session.outer_scope.borrow_mut(), Arc::new(Vec::new()));
                let _outer = ClearOuterGuard { session, saved };
                let env = RowEnv {
                    col_names: &interp.names,
                    values: &row[..table.columns.len()],
                    types: &interp.types,
                    params,
                    active_branch: &session.branch,
                    outer: &[],
                };
                let val = session.eval_expr_full(&interp.expr, &env, &interp.empty_ctes)?;
                Ok(val.as_bool()? == Some(true))
            }
        }
    }
}

impl WriteRls {
    pub(super) fn enforce_with_check(
        &mut self,
        session: &Session,
        table: &TableSchema,
        cmd: RlsCommand,
        row: &[Value],
        params: &[Value],
        returning: bool,
    ) -> SqlResult<()> {
        if force_old_rls_eval() || !session.settings_are_fixed() {
            return session.enforce_rls_with_check(table, cmd, row, params, returning);
        }
        let slot = match cmd {
            RlsCommand::Insert => &mut self.insert_check,
            RlsCommand::Update => &mut self.update_check,
            _ => return session.enforce_rls_with_check(table, cmd, row, params, returning),
        };
        if slot.is_none() {
            let built = match session.rls_with_check_predicate(table, &table.name, cmd)? {
                Some(pred) => Some(OwnedRlsCheck::build(session, table, pred, params)?),
                None => None,
            };
            *slot = Some(built);
        }
        if let Some(check) = slot.as_ref().and_then(Option::as_ref)
            && !check.check(session, table, row, params)?
        {
            return Err(rls_violation(&table.name));
        }
        if returning {
            self.enforce_using_slot(session, table, RlsCommand::Select, row, params)?;
        }
        Ok(())
    }

    pub(super) fn enforce_using(
        &mut self,
        session: &Session,
        table: &TableSchema,
        cmd: RlsCommand,
        check_select: bool,
        row: &[Value],
        params: &[Value],
    ) -> SqlResult<()> {
        if force_old_rls_eval() || !session.settings_are_fixed() {
            return session.enforce_rls_using(table, cmd, check_select, row, params);
        }
        if check_select {
            self.enforce_using_slot(session, table, RlsCommand::Select, row, params)?;
        }
        self.enforce_using_slot(session, table, cmd, row, params)
    }

    fn enforce_using_slot(
        &mut self,
        session: &Session,
        table: &TableSchema,
        cmd: RlsCommand,
        row: &[Value],
        params: &[Value],
    ) -> SqlResult<()> {
        let slot = match cmd {
            RlsCommand::Select => &mut self.select_using,
            RlsCommand::Update => &mut self.update_using,
            RlsCommand::Delete => &mut self.delete_using,
            RlsCommand::Insert => return Ok(()),
        };
        if slot.is_none() {
            let built = match session.rls_using_predicate(table, &table.name, cmd)? {
                Some(pred) => Some(OwnedRlsCheck::build(session, table, pred, params)?),
                None => None,
            };
            *slot = Some(built);
        }
        if let Some(check) = slot.as_ref().and_then(Option::as_ref)
            && !check.check(session, table, row, params)?
        {
            return Err(rls_using_violation(&table.name));
        }
        Ok(())
    }
}

/// Whether an RLS predicate must evaluate through `eval_rls_row` (with empty CTEs, empty outer
/// scope, and recursion guard `42P17`) rather than fast scan filters: true whenever it contains a
/// subquery or a user-defined function call.
pub(super) fn rls_needs_eval_row(expr: &Expr) -> bool {
    has_real_subquery(expr) || functions::has_user_call(expr)
}

/// Effective value of the `row_security` GUC.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RowSecurityGuc {
    On,
    Off,
    Force,
}

/// Whether RLS applies to a table in the current session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RlsMode {
    Bypass,
    Enforce,
    /// Non-owner/non-superuser has `row_security = off` on an RLS-enabled table -> SQLSTATE 42501.
    ErrorOnOff,
}

/// DML/query command class for policy selection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RlsCommand {
    Select,
    Insert,
    Update,
    Delete,
}

/// RAII guard tracking active RLS table evaluations to detect infinite recursion (`42P17`).
pub(super) struct RlsRecursionGuard<'a> {
    session: &'a Session,
}

impl Drop for RlsRecursionGuard<'_> {
    fn drop(&mut self) {
        self.session.rls_active_tables.borrow_mut().pop();
    }
}

/// RAII guard that temporarily hides the enclosing query's outer row scope while evaluating a
/// table's RLS policy expression (preventing outer aliases from shadowing policy columns).
struct ClearOuterGuard<'a> {
    session: &'a Session,
    saved: Arc<Vec<OuterRow>>,
}

impl Drop for ClearOuterGuard<'_> {
    fn drop(&mut self) {
        *self.session.outer_scope.borrow_mut() = Arc::clone(&self.saved);
    }
}

pub(super) fn rls_violation(table_name: &str) -> SqlError {
    SqlError::Pg {
        code: "42501",
        message: format!("new row violates row-level security policy for table \"{table_name}\""),
    }
}

pub(super) fn rls_using_violation(table_name: &str) -> SqlError {
    SqlError::Pg {
        code: "42501",
        message: format!(
            "new row violates row-level security policy (USING expression) for table \"{table_name}\""
        ),
    }
}

pub(super) fn rls_off_error(table_name: &str) -> SqlError {
    SqlError::Pg {
        code: "42501",
        message: format!(
            "query would be affected by row-level security policy for table \"{table_name}\""
        ),
    }
}

fn error(code: &'static str, message: impl Into<String>) -> SqlError {
    SqlError::Pg {
        code,
        message: message.into(),
    }
}

fn and_expr(a: Expr, b: Expr) -> Expr {
    Expr::Binary {
        left: Box::new(a),
        op: BinaryOp::And,
        right: Box::new(b),
    }
}

fn or_expr(a: Expr, b: Expr) -> Expr {
    Expr::Binary {
        left: Box::new(a),
        op: BinaryOp::Or,
        right: Box::new(b),
    }
}

/// Combine an optional RLS predicate on the LEFT of an optional user `WHERE` clause so the RLS
/// predicate short-circuits first (acting as a security barrier against leaky predicates).
pub(super) fn combine_rls_and_where(rls: Option<Expr>, user_where: Option<&Expr>) -> Option<Expr> {
    match (rls, user_where) {
        (None, None) => None,
        (None, Some(w)) => Some(w.clone()),
        (Some(r), None) => Some(r),
        (Some(r), Some(w)) => Some(and_expr(r, w.clone())),
    }
}

pub(super) fn policy_applies_to_role(policy: &PolicySchema, current_role: &str) -> bool {
    if policy.roles.is_empty() {
        return true;
    }
    policy
        .roles
        .iter()
        .any(|r| r.eq_ignore_ascii_case("public") || r == current_role)
}

fn policy_applies_to_cmd(policy: &PolicySchema, cmd: RlsCommand) -> bool {
    matches!(
        (policy.command, cmd),
        (PolicyCommand::All, _)
            | (PolicyCommand::Select, RlsCommand::Select)
            | (PolicyCommand::Insert, RlsCommand::Insert)
            | (PolicyCommand::Update, RlsCommand::Update)
            | (PolicyCommand::Delete, RlsCommand::Delete)
    )
}

/// Qualify references to `table`'s columns in `expr` with `qual` so the policy expression binds
/// cleanly even when the table is aliased (e.g. `FROM docs d`), and give each `(subquery, qual)`
/// its own stable per-statement `QueryId` so distinct aliases never collide in `Session::subqueries`.
pub(super) fn qualify_policy_expr(
    session: &Session,
    expr: &Expr,
    table: &TableSchema,
    qual: &str,
) -> Expr {
    let mut out = expr.clone();
    qualify_expr_mut(session, &mut out, table, qual, false);
    out
}

fn qualify_expr_mut(
    session: &Session,
    expr: &mut Expr,
    table: &TableSchema,
    qual: &str,
    in_subquery: bool,
) {
    match expr {
        Expr::Identifier(col) if !in_subquery => {
            if table.col_index(col).is_some() {
                *expr = Expr::CompoundIdent(vec![qual.to_string(), col.clone()]);
            }
        }
        Expr::CompoundIdent(parts) if parts.len() == 2 => {
            if parts[0].eq_ignore_ascii_case(&table.name)
                && (parts[1] == "*" || table.col_index(&parts[1]).is_some())
            {
                parts[0] = qual.to_string();
            }
        }
        Expr::CompoundIdent(parts) if parts.len() == 3 => {
            if parts[0].eq_ignore_ascii_case(&table.schema)
                && parts[1].eq_ignore_ascii_case(&table.name)
                && (parts[2] == "*" || table.col_index(&parts[2]).is_some())
            {
                let col = parts[2].clone();
                *expr = Expr::CompoundIdent(vec![qual.to_string(), col]);
            }
        }
        Expr::Subquery(q) => qualify_query_mut(session, q, table, qual),
        Expr::Exists { subquery, .. } => qualify_query_mut(session, subquery, table, qual),
        Expr::InSubquery {
            expr: inner,
            subquery,
            ..
        } => {
            qualify_expr_mut(session, inner, table, qual, in_subquery);
            qualify_query_mut(session, subquery, table, qual);
        }
        _ => {
            for_each_child_mut(expr, &mut |child| {
                qualify_expr_mut(session, child, table, qual, in_subquery);
            });
        }
    }
}

fn query_shadows_name(sel: &SelectStmt, target_name: &str) -> bool {
    fn factor_shadows(tf: &TableFactor, target: &str) -> bool {
        match tf {
            TableFactor::Table { name, alias, .. } => alias
                .as_deref()
                .unwrap_or(name)
                .eq_ignore_ascii_case(target),
            TableFactor::Subquery { alias, .. }
            | TableFactor::GenerateSeries { alias, .. }
            | TableFactor::Unnest { alias, .. } => alias
                .as_deref()
                .is_some_and(|a| a.eq_ignore_ascii_case(target)),
        }
    }
    sel.from.iter().any(|f| factor_shadows(f, target_name))
        || sel
            .joins
            .iter()
            .any(|j| factor_shadows(&j.right, target_name))
}

fn qualify_query_mut(session: &Session, q: &mut Query, table: &TableSchema, qual: &str) {
    q.id = session.rls_query_id(q.id, qual);
    for cte in &mut q.with {
        if let CteBody::Query(cq) = &mut cte.body {
            qualify_query_mut(session, cq, table, qual);
        }
    }
    qualify_set_expr_mut(session, &mut q.body, table, qual);
    for ob in &mut q.order_by {
        qualify_expr_mut(session, &mut ob.expr, table, qual, true);
    }
}

fn qualify_set_expr_mut(session: &Session, body: &mut SetExpr, table: &TableSchema, qual: &str) {
    match body {
        SetExpr::Select(sel) => {
            // If this subquery shadows the outer table name in its own FROM clause, stop rewriting
            // qualified references inside it.
            if query_shadows_name(sel, &table.name) {
                return;
            }
            for item in &mut sel.projection {
                if let SelectItem::Expr { expr, .. } = item {
                    qualify_expr_mut(session, expr, table, qual, true);
                }
            }
            for f in &mut sel.from {
                qualify_table_factor_mut(session, f, table, qual);
            }
            for j in &mut sel.joins {
                qualify_table_factor_mut(session, &mut j.right, table, qual);
                if let Some(on) = &mut j.on {
                    qualify_expr_mut(session, on, table, qual, true);
                }
            }
            if let Some(wc) = &mut sel.where_clause {
                qualify_expr_mut(session, wc, table, qual, true);
            }
            for g in &mut sel.group_by {
                qualify_grouping_mut(session, g, table, qual);
            }
            if let Some(h) = &mut sel.having {
                qualify_expr_mut(session, h, table, qual, true);
            }
            for d in &mut sel.distinct_on {
                qualify_expr_mut(session, d, table, qual, true);
            }
        }
        SetExpr::Query(q) => qualify_query_mut(session, q, table, qual),
        SetExpr::Union { left, right, .. }
        | SetExpr::Intersect { left, right, .. }
        | SetExpr::Except { left, right, .. } => {
            qualify_set_expr_mut(session, left, table, qual);
            qualify_set_expr_mut(session, right, table, qual);
        }
        SetExpr::Values(rows) => {
            for row in rows {
                for e in row {
                    qualify_expr_mut(session, e, table, qual, true);
                }
            }
        }
    }
}

fn qualify_grouping_mut(
    session: &Session,
    g: &mut GroupingElement,
    table: &TableSchema,
    qual: &str,
) {
    match g {
        GroupingElement::Expr(e) => qualify_expr_mut(session, e, table, qual, true),
        GroupingElement::Set(set) => match set {
            GroupingSetExpr::Tuple(exprs) => {
                for e in exprs {
                    qualify_expr_mut(session, e, table, qual, true);
                }
            }
            GroupingSetExpr::Rollup(sets) | GroupingSetExpr::Cube(sets) => {
                for s in sets {
                    for e in s {
                        qualify_expr_mut(session, e, table, qual, true);
                    }
                }
            }
            GroupingSetExpr::GroupingSets(elems) => {
                for elem in elems {
                    qualify_grouping_mut(session, elem, table, qual);
                }
            }
        },
    }
}

fn qualify_table_factor_mut(
    session: &Session,
    tf: &mut TableFactor,
    table: &TableSchema,
    qual: &str,
) {
    match tf {
        TableFactor::Subquery { query, .. } => qualify_query_mut(session, query, table, qual),
        TableFactor::GenerateSeries {
            start, stop, step, ..
        } => {
            qualify_expr_mut(session, start, table, qual, true);
            qualify_expr_mut(session, stop, table, qual, true);
            if let Some(s) = step {
                qualify_expr_mut(session, s, table, qual, true);
            }
        }
        TableFactor::Unnest { exprs, .. } => {
            for e in exprs {
                qualify_expr_mut(session, e, table, qual, true);
            }
        }
        TableFactor::Table { .. } => {}
    }
}

fn validate_policy_clauses(
    cmd: PolicyCommand,
    has_using: bool,
    has_with_check: bool,
) -> SqlResult<()> {
    match cmd {
        PolicyCommand::Select | PolicyCommand::Delete if has_with_check => {
            return Err(error(
                "42601",
                "WITH CHECK cannot be applied to SELECT or DELETE",
            ));
        }
        PolicyCommand::Insert if has_using => {
            return Err(error(
                "42601",
                "only WITH CHECK expression allowed for INSERT",
            ));
        }
        _ => {}
    }
    Ok(())
}

/// Whether an `UPDATE` or `DELETE` statement reads any column of the target table (in which case
/// PostgreSQL requires `SELECT` RLS policies to pass in addition to `UPDATE`/`DELETE` policies).
pub(super) fn dml_reads_target_columns(
    table: &TableSchema,
    qual: &str,
    where_clause: Option<&Expr>,
    assignments: Option<&[(String, Expr)]>,
    returning: &[SelectItem],
    from: &[TableFactor],
    joins: &[Join],
) -> bool {
    if !returning.is_empty() {
        return true;
    }
    let is_target_col = |col: &str| {
        col == "*"
            || col.eq_ignore_ascii_case("ctid")
            || col.eq_ignore_ascii_case("tableoid")
            || table.col_index(col).is_some()
    };
    fn expr_reads(
        expr: &Expr,
        table: &TableSchema,
        qual: &str,
        is_target_col: &dyn Fn(&str) -> bool,
    ) -> bool {
        match expr {
            Expr::Identifier(col) => is_target_col(col),
            Expr::CompoundIdent(parts) => match parts.as_slice() {
                [q, col] => {
                    (q.eq_ignore_ascii_case(qual) || q.eq_ignore_ascii_case(&table.name))
                        && is_target_col(col)
                }
                [s, t, col] => {
                    s.eq_ignore_ascii_case(&table.schema)
                        && t.eq_ignore_ascii_case(&table.name)
                        && is_target_col(col)
                }
                _ => false,
            },
            Expr::Subquery(q) | Expr::Exists { subquery: q, .. } => {
                query_reads(q, table, qual, is_target_col)
            }
            Expr::InSubquery {
                expr: inner,
                subquery,
                ..
            } => {
                expr_reads(inner, table, qual, is_target_col)
                    || query_reads(subquery, table, qual, is_target_col)
            }
            _ => {
                let mut found = false;
                for_each_child(expr, &mut |child| {
                    if !found {
                        found = expr_reads(child, table, qual, is_target_col);
                    }
                });
                found
            }
        }
    }
    fn query_reads(
        q: &Query,
        table: &TableSchema,
        qual: &str,
        is_target_col: &dyn Fn(&str) -> bool,
    ) -> bool {
        if q.with.iter().any(|c| match &c.body {
            CteBody::Query(cq) => query_reads(cq, table, qual, is_target_col),
            _ => false,
        }) {
            return true;
        }
        if q.order_by
            .iter()
            .any(|ob| expr_reads(&ob.expr, table, qual, is_target_col))
        {
            return true;
        }
        set_expr_reads(&q.body, table, qual, is_target_col)
    }
    fn set_expr_reads(
        body: &SetExpr,
        table: &TableSchema,
        qual: &str,
        is_target_col: &dyn Fn(&str) -> bool,
    ) -> bool {
        match body {
            SetExpr::Select(sel) => {
                if query_shadows_name(sel, qual) {
                    return false;
                }
                sel.projection.iter().any(|item| match item {
                    SelectItem::Expr { expr, .. } => expr_reads(expr, table, qual, is_target_col),
                    _ => false,
                }) || sel
                    .from
                    .iter()
                    .any(|f| factor_reads(f, table, qual, is_target_col))
                    || sel.joins.iter().any(|j| {
                        factor_reads(&j.right, table, qual, is_target_col)
                            || j.on
                                .as_ref()
                                .is_some_and(|e| expr_reads(e, table, qual, is_target_col))
                    })
                    || sel
                        .where_clause
                        .as_ref()
                        .is_some_and(|e| expr_reads(e, table, qual, is_target_col))
                    || sel
                        .having
                        .as_ref()
                        .is_some_and(|e| expr_reads(e, table, qual, is_target_col))
            }
            SetExpr::Query(q) => query_reads(q, table, qual, is_target_col),
            SetExpr::Union { left, right, .. }
            | SetExpr::Intersect { left, right, .. }
            | SetExpr::Except { left, right, .. } => {
                set_expr_reads(left, table, qual, is_target_col)
                    || set_expr_reads(right, table, qual, is_target_col)
            }
            SetExpr::Values(rows) => rows
                .iter()
                .flatten()
                .any(|e| expr_reads(e, table, qual, is_target_col)),
        }
    }
    fn factor_reads(
        tf: &TableFactor,
        table: &TableSchema,
        qual: &str,
        is_target_col: &dyn Fn(&str) -> bool,
    ) -> bool {
        match tf {
            TableFactor::Subquery { query, .. } => query_reads(query, table, qual, is_target_col),
            TableFactor::GenerateSeries {
                start, stop, step, ..
            } => {
                expr_reads(start, table, qual, is_target_col)
                    || expr_reads(stop, table, qual, is_target_col)
                    || step
                        .as_ref()
                        .is_some_and(|s| expr_reads(s, table, qual, is_target_col))
            }
            TableFactor::Unnest { exprs, .. } => exprs
                .iter()
                .any(|e| expr_reads(e, table, qual, is_target_col)),
            TableFactor::Table { .. } => false,
        }
    }

    if where_clause.is_some_and(|e| expr_reads(e, table, qual, &is_target_col)) {
        return true;
    }
    if let Some(assigns) = assignments {
        for (_, e) in assigns {
            if expr_reads(e, table, qual, &is_target_col) {
                return true;
            }
        }
    }
    if from
        .iter()
        .any(|f| factor_reads(f, table, qual, &is_target_col))
    {
        return true;
    }
    for j in joins {
        if factor_reads(&j.right, table, qual, &is_target_col)
            || j.on
                .as_ref()
                .is_some_and(|e| expr_reads(e, table, qual, &is_target_col))
        {
            return true;
        }
    }
    false
}

impl Session {
    /// Active role name for `CURRENT_USER` / `CURRENT_ROLE` and RLS policy matching, honoring
    /// in-statement `set_config('role', ...)` pending updates and active function forks.
    pub(super) fn current_role(&self) -> String {
        if let Some(pending) = self
            .pending_settings
            .borrow()
            .iter()
            .rev()
            .find(|(k, _, _)| k == "role")
            .map(|(_, v, _)| v.clone())
        {
            return match pending.as_deref() {
                Some(r) if !r.is_empty() && !r.eq_ignore_ascii_case("none") => r.to_string(),
                _ => "postgres".to_string(),
            };
        }
        let fork = self.fork.borrow();
        let settings = fork.as_ref().map_or(&self.settings, |f| &f.settings);
        match settings.get("role").map(String::as_str) {
            Some(r) if !r.is_empty() && !r.eq_ignore_ascii_case("none") => r.to_string(),
            _ => "postgres".to_string(),
        }
    }

    /// Whether the current role is the superuser/owner (`postgres`).
    pub(super) fn is_superuser(&self) -> bool {
        if let Some(pending) = self
            .pending_settings
            .borrow()
            .iter()
            .rev()
            .find(|(k, _, _)| k == "role")
        {
            return match pending.1.as_deref() {
                Some(r) if !r.is_empty() && !r.eq_ignore_ascii_case("none") => r == "postgres",
                _ => true,
            };
        }
        let fork = self.fork.borrow();
        let settings = fork.as_ref().map_or(&self.settings, |f| &f.settings);
        match settings.get("role").map(String::as_str) {
            Some(r) if !r.is_empty() && !r.eq_ignore_ascii_case("none") => r == "postgres",
            _ => true,
        }
    }

    /// Current value of `row_security` GUC (`on`, `off`, `force`), honoring in-statement
    /// `set_config('row_security', ...)` pending updates and active function forks.
    pub(super) fn row_security_setting(&self) -> RowSecurityGuc {
        let raw = if let Some(pending) = self
            .pending_settings
            .borrow()
            .iter()
            .rev()
            .find(|(k, _, _)| k == "row_security")
            .map(|(_, v, _)| v.clone())
        {
            pending
        } else {
            let fork = self.fork.borrow();
            let settings = fork.as_ref().map_or(&self.settings, |f| &f.settings);
            settings.get("row_security").cloned()
        };
        match raw.as_deref().unwrap_or("on").to_ascii_lowercase().as_str() {
            "off" => RowSecurityGuc::Off,
            "force" => RowSecurityGuc::Force,
            _ => RowSecurityGuc::On,
        }
    }

    /// Determine whether RLS should be enforced, bypassed, or rejected (`row_security = off`).
    pub(super) fn rls_mode(&self, table: &TableSchema) -> RlsMode {
        if !table.row_security_enabled || is_view(table) {
            return RlsMode::Bypass;
        }
        match self.row_security_setting() {
            RowSecurityGuc::Force => RlsMode::Enforce,
            RowSecurityGuc::Off => {
                if self.is_superuser() {
                    RlsMode::Bypass
                } else {
                    RlsMode::ErrorOnOff
                }
            }
            RowSecurityGuc::On => {
                if !self.is_superuser() || table.row_security_forced {
                    RlsMode::Enforce
                } else {
                    RlsMode::Bypass
                }
            }
        }
    }

    /// Returns `Ok(true)` if RLS must be enforced on `table`, `Ok(false)` if bypassed, or
    /// `Err(42501)` if a non-superuser set `row_security = off`.
    pub(super) fn rls_enforced(&self, table: &TableSchema) -> SqlResult<bool> {
        match self.rls_mode(table) {
            RlsMode::Bypass => Ok(false),
            RlsMode::Enforce => Ok(true),
            RlsMode::ErrorOnOff => Err(rls_off_error(&table.name)),
        }
    }

    /// Whether `pg_catalog.pg_stats` may expose column statistics (MCVs, histograms, etc.) for
    /// `table` to the current role.
    ///
    /// Matches PostgreSQL's `pg_stats` view predicate:
    /// `has_column_privilege(c.oid, a.attnum, 'select') AND (NOT c.relrowsecurity OR NOT row_security_active(c.oid))`.
    ///
    /// Uses `rls_mode(table) == RlsMode::Bypass` (rather than `rls_enforced(table)?`) to match
    /// PostgreSQL's `row_security_active(c.oid)` (`check_enable_rls(..., noError = true)`): when a
    /// non-superuser sets `row_security = off`, `pg_stats` hides the RLS-enabled table's rows
    /// instead of failing the catalog query with `42501`.
    ///
    /// Kvist currently has no SQL `GRANT`/`REVOKE` ACLs (all roles hold `SELECT` unless restricted
    /// by RLS); when per-table/column privileges are added, gate them here alongside RLS.
    pub(super) fn table_stats_visible(&self, table: &TableSchema) -> bool {
        self.rls_mode(table) == RlsMode::Bypass
    }

    /// Push `table.id` onto the active RLS evaluation stack, rejecting cycles with `42P17`.
    pub(super) fn enter_rls_eval(&self, table: &TableSchema) -> SqlResult<RlsRecursionGuard<'_>> {
        let mut active = self.rls_active_tables.borrow_mut();
        if active.contains(&table.id) {
            return Err(error(
                "42P17",
                format!(
                    "infinite recursion detected in policy for relation \"{}\"",
                    table.name
                ),
            ));
        }
        active.push(table.id);
        Ok(RlsRecursionGuard { session: self })
    }

    /// Combined `USING` RLS predicate for `(table, cmd)`, qualified with `qual`.
    /// Returns `Ok(None)` when RLS is bypassed; `Ok(Some(false))` when active with zero matching
    /// permissive policies (default-deny).
    pub(super) fn rls_using_predicate(
        &self,
        table: &TableSchema,
        qual: &str,
        cmd: RlsCommand,
    ) -> SqlResult<Option<Expr>> {
        if !self.rls_enforced(table)? {
            return Ok(None);
        }
        let role = self.current_role();
        let mut permissive = Vec::new();
        let mut restrictive = Vec::new();
        for p in &table.policies {
            if !policy_applies_to_cmd(p, cmd) || !policy_applies_to_role(p, &role) {
                continue;
            }
            if let Some(u) = &p.using_expr {
                let expr = qualify_policy_expr(self, u, table, qual);
                if p.permissive {
                    permissive.push(expr);
                } else {
                    restrictive.push(expr);
                }
            }
        }
        let combined = combine_policy_exprs(permissive, restrictive);
        Ok(Some(combined))
    }

    /// Combined `USING` RLS predicate for `UPDATE` or `DELETE`, including `SELECT` policies when
    /// `reads_target` is true. Deduplicates when both select the exact same non-volatile policies
    /// (the common `FOR ALL` case) and settings are fixed.
    pub(super) fn rls_dml_using_predicate(
        &self,
        table: &TableSchema,
        qual: &str,
        cmd: RlsCommand,
        reads_target: bool,
    ) -> SqlResult<Option<Expr>> {
        if !self.rls_enforced(table)? {
            return Ok(None);
        }
        if !reads_target {
            return self.rls_using_predicate(table, qual, cmd);
        }
        if !force_old_rls_eval() && self.settings_are_fixed() {
            let role = self.current_role();
            let same_policies = table.policies.iter().all(|p| {
                if !policy_applies_to_role(p, &role) || p.using_expr.is_none() {
                    return true;
                }
                let for_sel = policy_applies_to_cmd(p, RlsCommand::Select);
                let for_cmd = policy_applies_to_cmd(p, cmd);
                for_sel == for_cmd
                    && (!for_cmd
                        || p.using_expr
                            .as_ref()
                            .is_none_or(|e| !contains_volatile(e) && !functions::has_user_call(e)))
            });
            if same_policies {
                return self.rls_using_predicate(table, qual, cmd);
            }
        }
        let rls_sel = self.rls_using_predicate(table, qual, RlsCommand::Select)?;
        let rls_cmd = self.rls_using_predicate(table, qual, cmd)?;
        Ok(combine_rls_and_where(rls_sel, rls_cmd.as_ref()))
    }

    /// Combined `WITH CHECK` RLS predicate for `(table, cmd)`, qualified with `qual`.
    /// Falls back to `USING` when `WITH CHECK` is omitted (matching PostgreSQL `FOR ALL` / `FOR UPDATE`).
    pub(super) fn rls_with_check_predicate(
        &self,
        table: &TableSchema,
        qual: &str,
        cmd: RlsCommand,
    ) -> SqlResult<Option<Expr>> {
        if !self.rls_enforced(table)? {
            return Ok(None);
        }
        let role = self.current_role();
        let mut permissive = Vec::new();
        let mut restrictive = Vec::new();
        for p in &table.policies {
            if !policy_applies_to_cmd(p, cmd) || !policy_applies_to_role(p, &role) {
                continue;
            }
            let effective = p.with_check_expr.as_ref().or(p.using_expr.as_ref());
            if let Some(e) = effective {
                let expr = qualify_policy_expr(self, e, table, qual);
                if p.permissive {
                    permissive.push(expr);
                } else {
                    restrictive.push(expr);
                }
            }
        }
        let combined = combine_policy_exprs(permissive, restrictive);
        Ok(Some(combined))
    }

    /// Evaluate an RLS predicate expression against a single row of `table`.
    /// Evaluates with empty CTEs and empty outer row scope so user CTEs / outer aliases cannot
    /// hijack or shadow policy expressions, and guards against infinite recursion (`42P17`).
    pub(super) fn eval_rls_row(
        &self,
        table: &TableSchema,
        qual: &str,
        pred: &Expr,
        row: &[Value],
        params: &[Value],
    ) -> SqlResult<bool> {
        let _rec = self.enter_rls_eval(table)?;
        let saved = std::mem::replace(&mut *self.outer_scope.borrow_mut(), Arc::new(Vec::new()));
        let _outer_guard = ClearOuterGuard {
            session: self,
            saved,
        };
        let names = column_bindings(table, qual);
        let types = column_types(table);
        let empty_ctes = CteMap::new();
        let resolved = self.resolve_condition(pred, "POLICY", &names, &types, &empty_ctes)?;
        let env = RowEnv {
            col_names: &names,
            values: &row[..table.columns.len()],
            types: &types,
            params,
            active_branch: &self.branch,
            outer: &[],
        };
        let val = self.eval_expr_full(&resolved, &env, &empty_ctes)?;
        Ok(val.as_bool()? == Some(true))
    }

    /// Check `WITH CHECK` policies (and `SELECT` `USING` policies if `returning` is true) on a
    /// newly inserted or updated row, failing with SQLSTATE `42501` on violation.
    pub(super) fn enforce_rls_with_check(
        &self,
        table: &TableSchema,
        cmd: RlsCommand,
        row: &[Value],
        params: &[Value],
        returning: bool,
    ) -> SqlResult<()> {
        if let Some(pred) = self.rls_with_check_predicate(table, &table.name, cmd)?
            && !self.eval_rls_row(table, &table.name, &pred, row, params)?
        {
            return Err(rls_violation(&table.name));
        }
        if returning
            && let Some(sel_pred) =
                self.rls_using_predicate(table, &table.name, RlsCommand::Select)?
            && !self.eval_rls_row(table, &table.name, &sel_pred, row, params)?
        {
            return Err(rls_using_violation(&table.name));
        }
        Ok(())
    }

    /// Check `USING` policies on an existing row during `ON CONFLICT DO UPDATE` or `MERGE`,
    /// failing with SQLSTATE `42501` on violation.
    pub(super) fn enforce_rls_using(
        &self,
        table: &TableSchema,
        cmd: RlsCommand,
        check_select: bool,
        row: &[Value],
        params: &[Value],
    ) -> SqlResult<()> {
        if check_select
            && let Some(sel_pred) =
                self.rls_using_predicate(table, &table.name, RlsCommand::Select)?
            && !self.eval_rls_row(table, &table.name, &sel_pred, row, params)?
        {
            return Err(rls_using_violation(&table.name));
        }
        if let Some(pred) = self.rls_using_predicate(table, &table.name, cmd)?
            && !self.eval_rls_row(table, &table.name, &pred, row, params)?
        {
            return Err(rls_using_violation(&table.name));
        }
        Ok(())
    }

    /// Resolve a target relation for policy DDL (must be a plain table, not a view or sequence).
    fn policy_table(&self, schema: Option<&str>, name: &str) -> SqlResult<TableSchema> {
        match self.require_table(schema, name) {
            Ok(t) => Ok(t),
            Err(e) if e.sqlstate() == "42P01" => {
                if self.find_view(schema, name)?.is_some()
                    || self.lookup_sequence(schema, name)?.is_some()
                {
                    return Err(error("42809", format!("\"{name}\" is not a table")));
                }
                Err(e)
            }
            Err(e) => Err(e),
        }
    }

    fn resolve_policy_roles(&self, specs: &[PolicyRoleSpec]) -> Vec<String> {
        let mut roles = Vec::with_capacity(specs.len());
        for spec in specs {
            let name = match spec {
                PolicyRoleSpec::Public => "public".to_string(),
                PolicyRoleSpec::CurrentRole | PolicyRoleSpec::CurrentUser => self.current_role(),
                PolicyRoleSpec::SessionUser => "postgres".to_string(),
                PolicyRoleSpec::Named(n) => n.clone(),
            };
            if !roles.contains(&name) {
                roles.push(name);
            }
        }
        if roles.is_empty() {
            roles.push("public".to_string());
        }
        roles
    }

    fn prepare_policy_expr(
        &self,
        expr: &Expr,
        clause_name: &str,
        table: &TableSchema,
    ) -> SqlResult<Expr> {
        // Normalize 3-part `schema.table.col` to 2-part `table.col` before validation.
        let mut expr = qualify_policy_expr(self, expr, table, &table.name);
        let names = column_bindings(table, &table.name);
        let types = column_types(table);
        let relation = (names, types);
        self.check_policy_expr(&expr, clause_name, &relation)?;
        self.pin_times(&mut expr, &relation, None)?;
        self.qualify_types(&mut expr)?;
        Ok(expr)
    }

    #[inline(never)]
    pub(super) fn exec_create_policy(
        &mut self,
        create: &CreatePolicyStmt,
    ) -> SqlResult<QueryResult> {
        let mut table = self.policy_table(create.schema.as_deref(), &create.table)?;
        validate_policy_clauses(
            create.command,
            create.using_expr.is_some(),
            create.with_check_expr.is_some(),
        )?;
        if table.policies.iter().any(|p| p.name == create.name) {
            return Err(error(
                "42710",
                format!(
                    "policy \"{}\" for table \"{}\" already exists",
                    create.name, table.name
                ),
            ));
        }
        let using_expr = create
            .using_expr
            .as_ref()
            .map(|e| self.prepare_policy_expr(e, "USING", &table))
            .transpose()?;
        let with_check_expr = create
            .with_check_expr
            .as_ref()
            .map(|e| self.prepare_policy_expr(e, "WITH CHECK", &table))
            .transpose()?;
        let roles = self.resolve_policy_roles(&create.roles);
        let mut wb =
            WriteBatch::new(&self.branch).with_message(format!("CREATE POLICY {}", create.name));
        let id = self.alloc_object_id(&mut wb, 1)?;
        table.policies.push(PolicySchema {
            id,
            name: create.name.clone(),
            permissive: create.permissive,
            command: create.command,
            roles,
            using_expr,
            with_check_expr,
        });
        table.policies.sort_by(|a, b| a.name.cmp(&b.name));
        save_table_to_batch(&mut wb, &table)?;
        self.commit_or_stage(wb, Effects::redefining(&table))?;
        Ok(QueryResult::empty("CREATE POLICY"))
    }

    #[inline(never)]
    pub(super) fn exec_alter_policy(&mut self, alter: &AlterPolicyStmt) -> SqlResult<QueryResult> {
        let mut table = self.policy_table(alter.schema.as_deref(), &alter.table)?;
        let Some(idx) = table.policies.iter().position(|p| p.name == alter.name) else {
            return Err(error(
                "42704",
                format!(
                    "policy \"{}\" for table \"{}\" does not exist",
                    alter.name, table.name
                ),
            ));
        };
        match &alter.action {
            AlterPolicyAction::Rename(new_name) => {
                if table.policies.iter().any(|p| p.name == *new_name) {
                    return Err(error(
                        "42710",
                        format!(
                            "policy \"{}\" for table \"{}\" already exists",
                            new_name, table.name
                        ),
                    ));
                }
                table.policies[idx].name = new_name.clone();
                table.policies.sort_by(|a, b| a.name.cmp(&b.name));
            }
            AlterPolicyAction::Modify {
                roles,
                using_expr,
                with_check_expr,
            } => {
                let cmd = table.policies[idx].command;
                validate_policy_clauses(cmd, using_expr.is_some(), with_check_expr.is_some())?;
                let new_using = using_expr
                    .as_deref()
                    .map(|e| self.prepare_policy_expr(e, "USING", &table))
                    .transpose()?;
                let new_check = with_check_expr
                    .as_deref()
                    .map(|e| self.prepare_policy_expr(e, "WITH CHECK", &table))
                    .transpose()?;
                if let Some(specs) = roles {
                    table.policies[idx].roles = self.resolve_policy_roles(specs);
                }
                if let Some(u) = new_using {
                    table.policies[idx].using_expr = Some(u);
                }
                if let Some(wc) = new_check {
                    table.policies[idx].with_check_expr = Some(wc);
                }
            }
        }
        let mut wb =
            WriteBatch::new(&self.branch).with_message(format!("ALTER POLICY {}", alter.name));
        save_table_to_batch(&mut wb, &table)?;
        self.commit_or_stage(wb, Effects::redefining(&table))?;
        Ok(QueryResult::empty("ALTER POLICY"))
    }

    #[inline(never)]
    pub(super) fn exec_drop_policy(
        &mut self,
        name: &str,
        (schema, table_name): (Option<&str>, &str),
        if_exists: bool,
    ) -> SqlResult<QueryResult> {
        let mut table = self.policy_table(schema, table_name)?;
        let Some(idx) = table.policies.iter().position(|p| p.name == name) else {
            if if_exists {
                return Ok(QueryResult::empty("DROP POLICY"));
            }
            return Err(error(
                "42704",
                format!(
                    "policy \"{name}\" for table \"{}\" does not exist",
                    table.name
                ),
            ));
        };
        table.policies.remove(idx);
        let mut wb = WriteBatch::new(&self.branch).with_message(format!("DROP POLICY {name}"));
        save_table_to_batch(&mut wb, &table)?;
        self.commit_or_stage(wb, Effects::redefining(&table))?;
        Ok(QueryResult::empty("DROP POLICY"))
    }
}

fn combine_policy_exprs(permissive: Vec<Expr>, restrictive: Vec<Expr>) -> Expr {
    let Some(perm) = permissive.into_iter().reduce(or_expr) else {
        return Expr::Literal(Value::Bool(false));
    };
    match restrictive.into_iter().reduce(and_expr) {
        Some(rest) => and_expr(perm, rest),
        None => perm,
    }
}

// ---- Column/table rename & drop integration for policies ----

fn policy_expr_uses_table_column(
    expr: &Expr,
    table: &TableSchema,
    column: &str,
    in_subquery: bool,
) -> bool {
    match expr {
        Expr::Identifier(c) if !in_subquery => c.eq_ignore_ascii_case(column),
        Expr::CompoundIdent(parts) => match parts.as_slice() {
            [t, c] => t.eq_ignore_ascii_case(&table.name) && c.eq_ignore_ascii_case(column),
            [s, t, c] => {
                s.eq_ignore_ascii_case(&table.schema)
                    && t.eq_ignore_ascii_case(&table.name)
                    && c.eq_ignore_ascii_case(column)
            }
            _ => false,
        },
        Expr::Subquery(q) | Expr::Exists { subquery: q, .. } => {
            policy_query_uses_table_column(q, table, column)
        }
        Expr::InSubquery {
            expr: inner,
            subquery,
            ..
        } => {
            policy_expr_uses_table_column(inner, table, column, in_subquery)
                || policy_query_uses_table_column(subquery, table, column)
        }
        _ => {
            let mut found = false;
            for_each_child(expr, &mut |child| {
                if !found {
                    found = policy_expr_uses_table_column(child, table, column, in_subquery);
                }
            });
            found
        }
    }
}

fn policy_query_uses_table_column(q: &Query, table: &TableSchema, column: &str) -> bool {
    q.with.iter().any(|c| match &c.body {
        CteBody::Query(cq) => policy_query_uses_table_column(cq, table, column),
        _ => false,
    }) || q
        .order_by
        .iter()
        .any(|ob| policy_expr_uses_table_column(&ob.expr, table, column, true))
        || policy_set_expr_uses_table_column(&q.body, table, column)
}

fn policy_set_expr_uses_table_column(body: &SetExpr, table: &TableSchema, column: &str) -> bool {
    match body {
        SetExpr::Select(sel) => {
            if query_shadows_name(sel, &table.name) {
                return false;
            }
            sel.projection.iter().any(|item| match item {
                SelectItem::Expr { expr, .. } => {
                    policy_expr_uses_table_column(expr, table, column, true)
                }
                _ => false,
            }) || sel
                .from
                .iter()
                .any(|f| policy_factor_uses_table_column(f, table, column))
                || sel.joins.iter().any(|j| {
                    policy_factor_uses_table_column(&j.right, table, column)
                        || j.on
                            .as_ref()
                            .is_some_and(|e| policy_expr_uses_table_column(e, table, column, true))
                })
                || sel
                    .where_clause
                    .as_ref()
                    .is_some_and(|e| policy_expr_uses_table_column(e, table, column, true))
                || sel
                    .having
                    .as_ref()
                    .is_some_and(|e| policy_expr_uses_table_column(e, table, column, true))
                || sel
                    .distinct_on
                    .iter()
                    .any(|e| policy_expr_uses_table_column(e, table, column, true))
        }
        SetExpr::Query(q) => policy_query_uses_table_column(q, table, column),
        SetExpr::Union { left, right, .. }
        | SetExpr::Intersect { left, right, .. }
        | SetExpr::Except { left, right, .. } => {
            policy_set_expr_uses_table_column(left, table, column)
                || policy_set_expr_uses_table_column(right, table, column)
        }
        SetExpr::Values(rows) => rows
            .iter()
            .flatten()
            .any(|e| policy_expr_uses_table_column(e, table, column, true)),
    }
}

fn policy_factor_uses_table_column(tf: &TableFactor, table: &TableSchema, column: &str) -> bool {
    match tf {
        TableFactor::Subquery { query, .. } => policy_query_uses_table_column(query, table, column),
        TableFactor::GenerateSeries {
            start, stop, step, ..
        } => {
            policy_expr_uses_table_column(start, table, column, true)
                || policy_expr_uses_table_column(stop, table, column, true)
                || step
                    .as_ref()
                    .is_some_and(|s| policy_expr_uses_table_column(s, table, column, true))
        }
        TableFactor::Unnest { exprs, .. } => exprs
            .iter()
            .any(|e| policy_expr_uses_table_column(e, table, column, true)),
        TableFactor::Table { .. } => false,
    }
}

fn policy_using<'a>(table: &'a TableSchema, column: &str) -> Option<&'a PolicySchema> {
    table.policies.iter().find(|p| {
        p.using_expr
            .as_ref()
            .is_some_and(|e| policy_expr_uses_table_column(e, table, column, false))
            || p.with_check_expr
                .as_ref()
                .is_some_and(|e| policy_expr_uses_table_column(e, table, column, false))
    })
}

/// Before `column` is dropped from `table`.
pub(super) fn drop_policies_using(
    table: &mut TableSchema,
    column: &str,
    cascade: bool,
    what: &str,
) -> SqlResult<()> {
    while let Some(policy) = policy_using(table, column) {
        if !cascade {
            let (pol, name) = (pg_quote_ident(&policy.name), pg_quote_ident(&table.name));
            let detail = format!("policy {pol} on table {name} depends on {what}");
            return Err(SqlError::still_needed(what, detail));
        }
        let id = policy.id;
        table.policies.retain(|p| p.id != id);
    }
    Ok(())
}

/// Rename references to `old_col` -> `new_col` in top-level (and outer-qualified) policy expressions.
pub(super) fn rename_column_in_policies(table: &mut TableSchema, old_col: &str, new_col: &str) {
    let table_schema = table.schema.clone();
    let table_name = table.name.clone();
    for p in &mut table.policies {
        if let Some(u) = &mut p.using_expr {
            rename_col_expr(u, &table_schema, &table_name, old_col, new_col, false);
        }
        if let Some(wc) = &mut p.with_check_expr {
            rename_col_expr(wc, &table_schema, &table_name, old_col, new_col, false);
        }
    }
}

fn rename_col_expr(
    expr: &mut Expr,
    table_schema: &str,
    table_name: &str,
    old_col: &str,
    new_col: &str,
    in_subquery: bool,
) {
    match expr {
        Expr::Identifier(c) if !in_subquery && c.eq_ignore_ascii_case(old_col) => {
            *c = new_col.to_string();
        }
        Expr::CompoundIdent(parts) if parts.len() == 2 => {
            if parts[0].eq_ignore_ascii_case(table_name) && parts[1].eq_ignore_ascii_case(old_col) {
                parts[1] = new_col.to_string();
            }
        }
        Expr::CompoundIdent(parts) if parts.len() == 3 => {
            if parts[0].eq_ignore_ascii_case(table_schema)
                && parts[1].eq_ignore_ascii_case(table_name)
                && parts[2].eq_ignore_ascii_case(old_col)
            {
                parts[2] = new_col.to_string();
            }
        }
        Expr::Subquery(q) | Expr::Exists { subquery: q, .. } => {
            rename_col_in_query(q, table_schema, table_name, old_col, new_col);
        }
        Expr::InSubquery {
            expr: inner,
            subquery,
            ..
        } => {
            rename_col_expr(
                inner,
                table_schema,
                table_name,
                old_col,
                new_col,
                in_subquery,
            );
            rename_col_in_query(subquery, table_schema, table_name, old_col, new_col);
        }
        _ => {
            for_each_child_mut(expr, &mut |child| {
                rename_col_expr(
                    child,
                    table_schema,
                    table_name,
                    old_col,
                    new_col,
                    in_subquery,
                );
            });
        }
    }
}

fn rename_col_in_query(
    q: &mut Query,
    table_schema: &str,
    table_name: &str,
    old_col: &str,
    new_col: &str,
) {
    for cte in &mut q.with {
        if let CteBody::Query(cq) = &mut cte.body {
            rename_col_in_query(cq, table_schema, table_name, old_col, new_col);
        }
    }
    rename_col_in_set_expr(&mut q.body, table_schema, table_name, old_col, new_col);
    for ob in &mut q.order_by {
        rename_col_expr(
            &mut ob.expr,
            table_schema,
            table_name,
            old_col,
            new_col,
            true,
        );
    }
}

fn rename_col_in_set_expr(
    body: &mut SetExpr,
    table_schema: &str,
    table_name: &str,
    old_col: &str,
    new_col: &str,
) {
    match body {
        SetExpr::Select(sel) => {
            if query_shadows_name(sel, table_name) {
                return;
            }
            for item in &mut sel.projection {
                if let SelectItem::Expr { expr, .. } = item {
                    rename_col_expr(expr, table_schema, table_name, old_col, new_col, true);
                }
            }
            for f in &mut sel.from {
                rename_col_in_factor(f, table_schema, table_name, old_col, new_col);
            }
            for j in &mut sel.joins {
                rename_col_in_factor(&mut j.right, table_schema, table_name, old_col, new_col);
                if let Some(on) = &mut j.on {
                    rename_col_expr(on, table_schema, table_name, old_col, new_col, true);
                }
            }
            if let Some(wc) = &mut sel.where_clause {
                rename_col_expr(wc, table_schema, table_name, old_col, new_col, true);
            }
            for g in &mut sel.group_by {
                rename_col_in_grouping(g, table_schema, table_name, old_col, new_col);
            }
            if let Some(h) = &mut sel.having {
                rename_col_expr(h, table_schema, table_name, old_col, new_col, true);
            }
            for d in &mut sel.distinct_on {
                rename_col_expr(d, table_schema, table_name, old_col, new_col, true);
            }
        }
        SetExpr::Query(q) => rename_col_in_query(q, table_schema, table_name, old_col, new_col),
        SetExpr::Union { left, right, .. }
        | SetExpr::Intersect { left, right, .. }
        | SetExpr::Except { left, right, .. } => {
            rename_col_in_set_expr(left, table_schema, table_name, old_col, new_col);
            rename_col_in_set_expr(right, table_schema, table_name, old_col, new_col);
        }
        SetExpr::Values(rows) => {
            for row in rows {
                for e in row {
                    rename_col_expr(e, table_schema, table_name, old_col, new_col, true);
                }
            }
        }
    }
}

fn rename_col_in_factor(
    tf: &mut TableFactor,
    table_schema: &str,
    table_name: &str,
    old_col: &str,
    new_col: &str,
) {
    match tf {
        TableFactor::Subquery { query, .. } => {
            rename_col_in_query(query, table_schema, table_name, old_col, new_col)
        }
        TableFactor::GenerateSeries {
            start, stop, step, ..
        } => {
            rename_col_expr(start, table_schema, table_name, old_col, new_col, true);
            rename_col_expr(stop, table_schema, table_name, old_col, new_col, true);
            if let Some(s) = step {
                rename_col_expr(s, table_schema, table_name, old_col, new_col, true);
            }
        }
        TableFactor::Unnest { exprs, .. } => {
            for e in exprs {
                rename_col_expr(e, table_schema, table_name, old_col, new_col, true);
            }
        }
        TableFactor::Table { .. } => {}
    }
}

fn rename_col_in_grouping(
    g: &mut GroupingElement,
    table_schema: &str,
    table_name: &str,
    old_col: &str,
    new_col: &str,
) {
    match g {
        GroupingElement::Expr(e) => {
            rename_col_expr(e, table_schema, table_name, old_col, new_col, true)
        }
        GroupingElement::Set(set) => match set {
            GroupingSetExpr::Tuple(exprs) => {
                for e in exprs {
                    rename_col_expr(e, table_schema, table_name, old_col, new_col, true);
                }
            }
            GroupingSetExpr::Rollup(sets) | GroupingSetExpr::Cube(sets) => {
                for s in sets {
                    for e in s {
                        rename_col_expr(e, table_schema, table_name, old_col, new_col, true);
                    }
                }
            }
            GroupingSetExpr::GroupingSets(elems) => {
                for elem in elems {
                    rename_col_in_grouping(elem, table_schema, table_name, old_col, new_col);
                }
            }
        },
    }
}

/// Rename table-qualified column references (`old_table.col` -> `new_table.col`) in policies on
/// `ALTER TABLE old_table RENAME TO new_table`.
pub(super) fn rename_table_in_policies(table: &mut TableSchema, old_name: &str, new_name: &str) {
    let table_schema = table.schema.clone();
    for p in &mut table.policies {
        if let Some(u) = &mut p.using_expr {
            rename_tbl_expr(u, &table_schema, old_name, new_name);
        }
        if let Some(wc) = &mut p.with_check_expr {
            rename_tbl_expr(wc, &table_schema, old_name, new_name);
        }
    }
}

fn rename_tbl_expr(expr: &mut Expr, table_schema: &str, old_name: &str, new_name: &str) {
    match expr {
        Expr::CompoundIdent(parts) if parts.len() == 2 => {
            if parts[0].eq_ignore_ascii_case(old_name) {
                parts[0] = new_name.to_string();
            }
        }
        Expr::CompoundIdent(parts) if parts.len() == 3 => {
            if parts[0].eq_ignore_ascii_case(table_schema)
                && parts[1].eq_ignore_ascii_case(old_name)
            {
                parts[1] = new_name.to_string();
            }
        }
        Expr::Subquery(q) | Expr::Exists { subquery: q, .. } => {
            rename_tbl_in_query(q, table_schema, old_name, new_name);
        }
        Expr::InSubquery {
            expr: inner,
            subquery,
            ..
        } => {
            rename_tbl_expr(inner, table_schema, old_name, new_name);
            rename_tbl_in_query(subquery, table_schema, old_name, new_name);
        }
        _ => {
            for_each_child_mut(expr, &mut |child| {
                rename_tbl_expr(child, table_schema, old_name, new_name);
            });
        }
    }
}

fn rename_tbl_in_query(q: &mut Query, table_schema: &str, old_name: &str, new_name: &str) {
    for cte in &mut q.with {
        if let CteBody::Query(cq) = &mut cte.body {
            rename_tbl_in_query(cq, table_schema, old_name, new_name);
        }
    }
    rename_tbl_in_set_expr(&mut q.body, table_schema, old_name, new_name);
    for ob in &mut q.order_by {
        rename_tbl_expr(&mut ob.expr, table_schema, old_name, new_name);
    }
}

fn rename_tbl_in_set_expr(body: &mut SetExpr, table_schema: &str, old_name: &str, new_name: &str) {
    match body {
        SetExpr::Select(sel) => {
            if query_shadows_name(sel, old_name) {
                return;
            }
            for item in &mut sel.projection {
                if let SelectItem::Expr { expr, .. } = item {
                    rename_tbl_expr(expr, table_schema, old_name, new_name);
                }
            }
            for f in &mut sel.from {
                rename_tbl_in_factor(f, table_schema, old_name, new_name);
            }
            for j in &mut sel.joins {
                rename_tbl_in_factor(&mut j.right, table_schema, old_name, new_name);
                if let Some(on) = &mut j.on {
                    rename_tbl_expr(on, table_schema, old_name, new_name);
                }
            }
            if let Some(wc) = &mut sel.where_clause {
                rename_tbl_expr(wc, table_schema, old_name, new_name);
            }
            for g in &mut sel.group_by {
                rename_tbl_in_grouping(g, table_schema, old_name, new_name);
            }
            if let Some(h) = &mut sel.having {
                rename_tbl_expr(h, table_schema, old_name, new_name);
            }
            for d in &mut sel.distinct_on {
                rename_tbl_expr(d, table_schema, old_name, new_name);
            }
        }
        SetExpr::Query(q) => rename_tbl_in_query(q, table_schema, old_name, new_name),
        SetExpr::Union { left, right, .. }
        | SetExpr::Intersect { left, right, .. }
        | SetExpr::Except { left, right, .. } => {
            rename_tbl_in_set_expr(left, table_schema, old_name, new_name);
            rename_tbl_in_set_expr(right, table_schema, old_name, new_name);
        }
        SetExpr::Values(rows) => {
            for row in rows {
                for e in row {
                    rename_tbl_expr(e, table_schema, old_name, new_name);
                }
            }
        }
    }
}

fn rename_tbl_in_factor(tf: &mut TableFactor, table_schema: &str, old_name: &str, new_name: &str) {
    match tf {
        TableFactor::Subquery { query, .. } => {
            rename_tbl_in_query(query, table_schema, old_name, new_name)
        }
        TableFactor::GenerateSeries {
            start, stop, step, ..
        } => {
            rename_tbl_expr(start, table_schema, old_name, new_name);
            rename_tbl_expr(stop, table_schema, old_name, new_name);
            if let Some(s) = step {
                rename_tbl_expr(s, table_schema, old_name, new_name);
            }
        }
        TableFactor::Unnest { exprs, .. } => {
            for e in exprs {
                rename_tbl_expr(e, table_schema, old_name, new_name);
            }
        }
        TableFactor::Table { .. } => {}
    }
}

fn rename_tbl_in_grouping(
    g: &mut GroupingElement,
    table_schema: &str,
    old_name: &str,
    new_name: &str,
) {
    match g {
        GroupingElement::Expr(e) => rename_tbl_expr(e, table_schema, old_name, new_name),
        GroupingElement::Set(set) => match set {
            GroupingSetExpr::Tuple(exprs) => {
                for e in exprs {
                    rename_tbl_expr(e, table_schema, old_name, new_name);
                }
            }
            GroupingSetExpr::Rollup(sets) | GroupingSetExpr::Cube(sets) => {
                for s in sets {
                    for e in s {
                        rename_tbl_expr(e, table_schema, old_name, new_name);
                    }
                }
            }
            GroupingSetExpr::GroupingSets(elems) => {
                for elem in elems {
                    rename_tbl_in_grouping(elem, table_schema, old_name, new_name);
                }
            }
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kvist_store::{KvistStore, SimIo, StoreConfig, SystemClock};

    fn mem_store() -> KvistStore {
        KvistStore::open_with_io(
            Arc::new(SimIo::new()),
            Arc::new(SimIo::new()),
            Arc::new(SystemClock),
            StoreConfig::default(),
        )
        .unwrap()
    }

    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            let mut x = self.0;
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            self.0 = x;
            x
        }
        fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
            &items[(self.next() as usize) % items.len()]
        }
    }

    struct ForceOldGuard(bool);
    impl ForceOldGuard {
        fn set(v: bool) -> Self {
            Self(FORCE_OLD_RLS_EVAL.replace(v))
        }
    }
    impl Drop for ForceOldGuard {
        fn drop(&mut self) {
            FORCE_OLD_RLS_EVAL.set(self.0);
        }
    }

    fn exec_outcome(
        s: &mut Session,
        sql: &str,
        force_old: bool,
    ) -> Result<(Vec<Vec<Value>>, u64), String> {
        let _g = ForceOldGuard::set(force_old);
        match s.execute_sql(sql) {
            Ok(results) => {
                let last = results.last().unwrap();
                Ok((last.rows.clone(), last.rows_affected))
            }
            Err(e) => Err(e.sqlstate().to_string()),
        }
    }

    #[test]
    fn differential_random_rls_matches_legacy() {
        let mut rng = Rng(0x51a7_c0de_f00d_beef);
        let roles = ["alice", "bob", "postgres"];
        let cmds = ["ALL", "SELECT", "INSERT", "UPDATE", "DELETE"];
        let preds = [
            "tenant_id = 1",
            "tenant_id = 2",
            "tenant_id = current_setting('app.tenant', true)::int",
            "owner = current_user",
            "team_id IN (SELECT team_id FROM members WHERE user_id = current_setting('app.user_id', true)::int)",
            "EXISTS (SELECT 1 FROM members m WHERE m.team_id = t.team_id AND m.user_id = current_setting('app.user_id', true)::int)",
            "true",
            "false",
            "random() >= 0.0 AND tenant_id = 1",
            "val IS NOT NULL AND tenant_id = 1",
            "NULL::boolean AND (1 / 0 = 1)",
            "tenant_id = current_setting('app.bad_int')::int",
        ];

        for trial in 0..24 {
            let store_new = mem_store();
            let store_old = mem_store();
            let mut s_new = Session::new(store_new, "main");
            let mut s_old = Session::new(store_old, "main");

            let ddl = "
                CREATE TABLE members (user_id INT, team_id INT);
                CREATE INDEX idx_members_user ON members(user_id);
                INSERT INTO members VALUES (1, 10), (1, 20), (2, 20), (2, 30);
                CREATE TABLE t (
                    id INT PRIMARY KEY,
                    tenant_id INT,
                    team_id INT,
                    owner TEXT,
                    status INT,
                    val INT
                );
                CREATE INDEX idx_t_tenant ON t(tenant_id);
                CREATE INDEX idx_t_tenant_status ON t(tenant_id, status);
            ";
            s_new.execute_sql(ddl).unwrap();
            s_old.execute_sql(ddl).unwrap();

            // Cover 0 rows (empty table error timing), small tables, and >=220 rows (parallel_filter).
            let n_rows = match trial % 6 {
                0 => 0,
                5 => 220,
                _ => 12,
            };
            if n_rows > 0 {
                let mut vals = Vec::with_capacity(n_rows);
                for id in 1..=n_rows {
                    let tenant = (rng.next() % 3) as i64 + 1;
                    let team = ((rng.next() % 3) as i64 + 1) * 10;
                    let owner = if rng.next().is_multiple_of(2) {
                        "alice"
                    } else {
                        "bob"
                    };
                    let status = (rng.next() % 3) as i64;
                    let val = if rng.next().is_multiple_of(5) {
                        "NULL".to_string()
                    } else {
                        ((rng.next() % 10) as i64).to_string()
                    };
                    vals.push(format!(
                        "({id}, {tenant}, {team}, '{owner}', {status}, {val})"
                    ));
                }
                let ins = format!("INSERT INTO t VALUES {};", vals.join(", "));
                s_new.execute_sql(&ins).unwrap();
                s_old.execute_sql(&ins).unwrap();
            }

            let force = if rng.next().is_multiple_of(2) {
                ", FORCE ROW LEVEL SECURITY"
            } else {
                ""
            };
            let enable = format!("ALTER TABLE t ENABLE ROW LEVEL SECURITY{force};");
            s_new.execute_sql(&enable).unwrap();
            s_old.execute_sql(&enable).unwrap();

            let n_policies = (rng.next() % 4) + 1;
            for p_idx in 0..n_policies {
                let kind = if rng.next().is_multiple_of(4) {
                    "RESTRICTIVE"
                } else {
                    "PERMISSIVE"
                };
                let cmd = *rng.pick(&cmds);
                let to_role = *rng.pick(&["PUBLIC", "alice", "bob"]);
                // Keep bad_int / div-by-zero less frequent so most trials exercise full DML.
                let pred_pool = if trial % 5 == 0 {
                    &preds[..]
                } else {
                    &preds[..preds.len() - 2]
                };
                let using_p = *rng.pick(pred_pool);
                let check_p = *rng.pick(pred_pool);
                let policy_sql = match cmd {
                    "INSERT" => format!(
                        "CREATE POLICY p_{p_idx} ON t AS {kind} FOR INSERT TO {to_role} WITH CHECK ({check_p});"
                    ),
                    "SELECT" | "DELETE" => format!(
                        "CREATE POLICY p_{p_idx} ON t AS {kind} FOR {cmd} TO {to_role} USING ({using_p});"
                    ),
                    _ => {
                        if rng.next().is_multiple_of(2) {
                            format!(
                                "CREATE POLICY p_{p_idx} ON t AS {kind} FOR {cmd} TO {to_role} USING ({using_p}) WITH CHECK ({check_p});"
                            )
                        } else {
                            format!(
                                "CREATE POLICY p_{p_idx} ON t AS {kind} FOR {cmd} TO {to_role} USING ({using_p});"
                            )
                        }
                    }
                };
                s_new.execute_sql(&policy_sql).unwrap();
                s_old.execute_sql(&policy_sql).unwrap();
            }

            let active_role = *rng.pick(&roles);
            let tenant_val = *rng.pick(&["1", "2"]);
            let user_val = *rng.pick(&["1", "2"]);
            let bad_int = if rng.next().is_multiple_of(2) {
                "''"
            } else {
                "'1'"
            };
            let setup = format!(
                "SET app.tenant = '{tenant_val}';
                 SET app.user_id = '{user_val}';
                 SET app.bad_int = {bad_int};
                 SET ROLE {active_role};"
            );
            s_new.execute_sql(&setup).unwrap();
            s_old.execute_sql(&setup).unwrap();

            let stmts = [
                "SELECT id, val FROM t ORDER BY id",
                "SELECT id, val FROM t WHERE status = 1 ORDER BY id",
                "SELECT id, val FROM t WHERE status = 1 ORDER BY id DESC LIMIT 5",
                "SELECT count(*) FROM t",
                "SELECT count(*) FROM t WHERE status = 1",
                "SELECT status, count(*) FROM t GROUP BY status ORDER BY status",
                "SELECT a.id, b.id FROM t a JOIN t b ON a.id = b.id ORDER BY a.id LIMIT 10",
                "INSERT INTO t VALUES (1001, 1, 10, 'alice', 1, 5)",
                "INSERT INTO t VALUES (1002, 2, 20, 'bob', 1, 6) RETURNING id",
                "INSERT INTO t VALUES (1, 1, 10, 'alice', 1, 99) ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val",
                "UPDATE t SET val = COALESCE(val, 0) + 1 WHERE id = 1",
                "UPDATE t SET val = COALESCE(val, 0) + 1 WHERE id = 2 RETURNING id, val",
                "DELETE FROM t WHERE id = 3",
                "DELETE FROM t WHERE id = 4 RETURNING id",
                "MERGE INTO t USING (VALUES (5, 1, 10, 'alice', 1, 77), (1003, 1, 10, 'alice', 1, 88)) AS s(id, tenant_id, team_id, owner, status, val) ON t.id = s.id WHEN MATCHED THEN UPDATE SET val = s.val WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.tenant_id, s.team_id, s.owner, s.status, s.val)",
                "SELECT id, val FROM t ORDER BY id",
            ];

            for stmt in stmts {
                let res_new = exec_outcome(&mut s_new, stmt, false);
                let res_old = exec_outcome(&mut s_old, stmt, true);
                assert_eq!(
                    res_new, res_old,
                    "mismatch on trial {trial} (n_rows={n_rows}, role={active_role}) for: {stmt}"
                );
            }

            // Re-run one prepared statement across two sessions with changing settings/roles
            // AND test SET LOCAL ROLE + ROLLBACK TO SAVEPOINT.
            let prep =
                crate::parse_one("SELECT id, val FROM t WHERE status = $1 ORDER BY id").unwrap();
            let mut s2_new = Session::new(s_new.store.clone(), "main");
            let mut s2_old = Session::new(s_old.store.clone(), "main");
            let role2 = *rng.pick(&roles);
            let tenant2 = *rng.pick(&["1", "2"]);
            let user2 = *rng.pick(&["1", "2"]);
            let setup2 = format!(
                "SET app.tenant = '{tenant2}';
                 SET app.user_id = '{user2}';
                 SET app.bad_int = {bad_int};
                 SET ROLE {role2};"
            );
            s2_new.execute_sql(&setup2).unwrap();
            s2_old.execute_sql(&setup2).unwrap();

            let exec_prep = |s: &mut Session, force_old: bool| -> Result<Vec<Vec<Value>>, String> {
                let _g = ForceOldGuard::set(force_old);
                s.execute_stmt(&prep, &[Value::Int64(1)])
                    .map(|r| r.rows)
                    .map_err(|e| e.sqlstate().to_string())
            };
            for step in 0..3 {
                let next_t = *rng.pick(&["1", "2"]);
                let next_u = *rng.pick(&["1", "2"]);
                let next_r = *rng.pick(&roles);
                let flip = format!(
                    "SET app.tenant = '{next_t}'; SET app.user_id = '{next_u}'; SET ROLE {next_r};"
                );
                if step % 2 == 0 {
                    s_new.execute_sql(&flip).unwrap();
                    s_old.execute_sql(&flip).unwrap();
                } else {
                    s2_new.execute_sql(&flip).unwrap();
                    s2_old.execute_sql(&flip).unwrap();
                }
                assert_eq!(
                    exec_prep(&mut s_new, false),
                    exec_prep(&mut s_old, true),
                    "prepared session-1 mismatch trial {trial} step {step}"
                );
                assert_eq!(
                    exec_prep(&mut s2_new, false),
                    exec_prep(&mut s2_old, true),
                    "prepared session-2 mismatch trial {trial} step {step}"
                );
            }

            // SET LOCAL ROLE + SAVEPOINT + SET LOCAL ROLE/setting + ROLLBACK TO SAVEPOINT.
            let sp_role1 = *rng.pick(&roles);
            let sp_role2 = *rng.pick(&roles);
            let sp_tenant = *rng.pick(&["1", "2"]);
            let sp_begin = format!(
                "BEGIN; SET LOCAL ROLE {sp_role1}; SAVEPOINT sp1; SET LOCAL ROLE {sp_role2}; SET LOCAL app.tenant = '{sp_tenant}';"
            );
            s_new.execute_sql(&sp_begin).unwrap();
            s_old.execute_sql(&sp_begin).unwrap();
            assert_eq!(
                exec_prep(&mut s_new, false),
                exec_prep(&mut s_old, true),
                "savepoint inner mismatch trial {trial}"
            );
            s_new.execute_sql("ROLLBACK TO SAVEPOINT sp1;").unwrap();
            s_old.execute_sql("ROLLBACK TO SAVEPOINT sp1;").unwrap();
            assert_eq!(
                exec_prep(&mut s_new, false),
                exec_prep(&mut s_old, true),
                "savepoint after rollback mismatch trial {trial}"
            );
            s_new.execute_sql("COMMIT;").unwrap();
            s_old.execute_sql("COMMIT;").unwrap();
        }
    }

    #[test]
    fn parallel_scan_matching_rls_barrier_skips_second_check_safely() {
        let store = mem_store();
        let mut s = Session::new(store, "main");
        s.execute_sql(
            "CREATE TABLE big (id INT PRIMARY KEY, tenant_id INT, status INT, divisor INT);
             INSERT INTO big
             SELECT g, CASE WHEN g <= 50 THEN 1 ELSE 2 END, g % 3,
                    CASE WHEN g <= 50 THEN 1 ELSE 0 END
             FROM generate_series(1, 250) AS g;
             ALTER TABLE big ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY;
             CREATE POLICY p_tenant ON big FOR ALL TO alice
                 USING (tenant_id = current_setting('app.tenant')::int);
             SET app.tenant = '1';
             SET ROLE alice;",
        )
        .unwrap();

        super::super::parallel_filter::FOUND.with_borrow_mut(Vec::clear);
        let res_new = exec_outcome(
            &mut s,
            "SELECT count(*) FROM big WHERE status = 1 AND 1 / divisor = 1",
            false,
        )
        .unwrap();
        let found_records = super::super::parallel_filter::FOUND.with_borrow(|f| f.clone());
        assert!(
            found_records.iter().any(|&(n, checked)| n == 50 && checked),
            "expected scan_matching to completely check the 50-row RLS predicate, got {found_records:?}"
        );
        let res_old = exec_outcome(
            &mut s,
            "SELECT count(*) FROM big WHERE status = 1 AND 1 / divisor = 1",
            true,
        )
        .unwrap();
        assert_eq!(res_new, res_old);
        assert_eq!(res_new.0, vec![vec![Value::Int64(17)]]);
    }
}
