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

/// Whether evaluating `e` can raise a SQL runtime error (division by zero, overflow, invalid cast,
/// dynamic LIKE pattern error).
pub(super) fn compiled_may_error(e: &CompiledExpr) -> bool {
    match e {
        CompiledExpr::Col(_) | CompiledExpr::Lit(_) => false,
        CompiledExpr::Add(_, _)
        | CompiledExpr::Sub(_, _)
        | CompiledExpr::Mul(_, _)
        | CompiledExpr::Div(_, _)
        | CompiledExpr::Neg(_)
        | CompiledExpr::Cast(_, _)
        | CompiledExpr::LikeDynamic { .. }
        | CompiledExpr::JsonBuildObject(_) => true,
        CompiledExpr::Eq(a, b)
        | CompiledExpr::NotEq(a, b)
        | CompiledExpr::Lt(a, b)
        | CompiledExpr::LtEq(a, b)
        | CompiledExpr::Gt(a, b)
        | CompiledExpr::GtEq(a, b)
        | CompiledExpr::And(a, b)
        | CompiledExpr::Or(a, b) => compiled_may_error(a) || compiled_may_error(b),
        CompiledExpr::Not(a)
        | CompiledExpr::IsNull { expr: a, .. }
        | CompiledExpr::InSet { expr: a, .. }
        | CompiledExpr::Like { expr: a, .. } => compiled_may_error(a),
        CompiledExpr::Between {
            expr, low, high, ..
        } => compiled_may_error(expr) || compiled_may_error(low) || compiled_may_error(high),
        CompiledExpr::InList { expr, list, .. } => {
            compiled_may_error(expr) || list.iter().any(compiled_may_error)
        }
        CompiledExpr::Case {
            operand,
            when_then,
            else_result,
        } => {
            operand.as_ref().is_some_and(|e| compiled_may_error(e))
                || when_then
                    .iter()
                    .any(|(w, t)| compiled_may_error(w) || compiled_may_error(t))
                || else_result.as_ref().is_some_and(|e| compiled_may_error(e))
        }
    }
}

/// Whether `expr` can be evaluated via `CompiledExpr::eval_bool` with identical error behavior
/// to SQL 3-valued `eval_val()?.as_bool()? == Some(true)`. Only differs when `AND` has a fallible
/// RHS (since `eval_bool` short-circuits on `NULL` LHS).
pub(super) fn can_use_fast_bool(expr: &CompiledExpr) -> bool {
    match expr {
        CompiledExpr::And(a, b) => {
            !compiled_may_error(b) && can_use_fast_bool(a) && can_use_fast_bool(b)
        }
        CompiledExpr::Or(a, b) => can_use_fast_bool(a) && can_use_fast_bool(b),
        _ => true,
    }
}

/// Whether splitting an RLS AST `AND` into separate conjuncts or evaluating it via `eval_bool`
/// could drop a runtime error when the LHS evaluates to `NULL` (e.g. `i4 = 1 AND (1 / div = 1)`).
pub(super) fn rls_and_may_lose_error(expr: &Expr) -> bool {
    fn expr_may_error(e: &Expr) -> bool {
        match e {
            Expr::Identifier(_) | Expr::CompoundIdent(_) | Expr::Literal(_) | Expr::Param(_) => {
                false
            }
            Expr::IsNull { expr, .. }
            | Expr::Unary {
                op: UnaryOp::Not,
                expr,
            } => expr_may_error(expr),
            Expr::Binary {
                left,
                op:
                    BinaryOp::Eq
                    | BinaryOp::Neq
                    | BinaryOp::Lt
                    | BinaryOp::Lte
                    | BinaryOp::Gt
                    | BinaryOp::Gte
                    | BinaryOp::And
                    | BinaryOp::Or,
                right,
            } => expr_may_error(left) || expr_may_error(right),
            Expr::Between {
                expr, low, high, ..
            } => expr_may_error(expr) || expr_may_error(low) || expr_may_error(high),
            Expr::InList { expr, list, .. } => {
                expr_may_error(expr) || list.iter().any(expr_may_error)
            }
            _ => true,
        }
    }
    match expr {
        Expr::Binary {
            left,
            op: BinaryOp::And,
            right,
        } => expr_may_error(right) || rls_and_may_lose_error(left) || rls_and_may_lose_error(right),
        Expr::Binary {
            left,
            op: BinaryOp::Or,
            right,
        } => rls_and_may_lose_error(left) || rls_and_may_lose_error(right),
        _ => false,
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
    _as_of: super::as_of::AsOfSnapGuard<'a>,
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

/// Built-in scalar comparability classes whose comparisons (`=`, `<>`, `<`, `<=`, `>`, `>=`,
/// `BETWEEN`, `IN`, `IS [NOT] DISTINCT FROM`, `ANY`/`ALL`) are total and infallible in Kvist.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ScalarClass {
    Bool,
    Numeric,
    Text,
    Bytea,
    Uuid,
    Inet,
    TimePoint,
    TimeOfDay,
    Interval,
}

/// Cap on uncorrelated `IN (SELECT ...)` rows materialized into a constant `InList` for RLS.
const MAX_RLS_IN_SUBQUERY_ROWS: usize = 10_000;

#[deny(clippy::wildcard_enum_match_arm)]
fn scalar_class(dt: &DataType) -> Option<ScalarClass> {
    match dt {
        DataType::Bool => Some(ScalarClass::Bool),
        DataType::Int2
        | DataType::Int4
        | DataType::Int8
        | DataType::Oid
        | DataType::Float4
        | DataType::Float8
        | DataType::Numeric => Some(ScalarClass::Numeric),
        DataType::Text => Some(ScalarClass::Text),
        DataType::Bytea => Some(ScalarClass::Bytea),
        DataType::Uuid => Some(ScalarClass::Uuid),
        DataType::Inet | DataType::Cidr => Some(ScalarClass::Inet),
        DataType::Date | DataType::Timestamp | DataType::Timestamptz => {
            Some(ScalarClass::TimePoint)
        }
        DataType::Time | DataType::Timetz => Some(ScalarClass::TimeOfDay),
        DataType::Interval => Some(ScalarClass::Interval),
        DataType::Jsonb
        | DataType::Vector(_)
        | DataType::TsVector
        | DataType::TsQuery
        | DataType::Spatial(_)
        | DataType::Composite(_)
        | DataType::Array(_)
        | DataType::Shown(_) => None,
    }
}

/// `Some(None)` for SQL `NULL`, `Some(Some(class))` for a built-in scalar value, `None` otherwise.
#[deny(clippy::wildcard_enum_match_arm)]
fn value_class(v: &Value) -> Option<Option<ScalarClass>> {
    match v {
        Value::Null => Some(None),
        Value::Bool(_) => Some(Some(ScalarClass::Bool)),
        Value::Int64(_) | Value::Float64(_) | Value::Numeric(_) => Some(Some(ScalarClass::Numeric)),
        Value::Text(_) => Some(Some(ScalarClass::Text)),
        Value::Bytea(_) => Some(Some(ScalarClass::Bytea)),
        Value::Uuid(_) => Some(Some(ScalarClass::Uuid)),
        Value::Inet(_) => Some(Some(ScalarClass::Inet)),
        Value::Date(_) | Value::Timestamp(_) | Value::LocalTimestamp(_) => {
            Some(Some(ScalarClass::TimePoint))
        }
        Value::Time(_) | Value::Timetz(_) => Some(Some(ScalarClass::TimeOfDay)),
        Value::Interval(_) => Some(Some(ScalarClass::Interval)),
        Value::NotLoaded { .. }
        | Value::Jsonb(_)
        | Value::Array(_)
        | Value::Vector(_)
        | Value::TsVector(_)
        | Value::TsQuery(_)
        | Value::Spatial(_)
        | Value::Row(_) => None,
    }
}

/// Budget for eagerly materializing uncorrelated `col IN (SELECT ...)` into a constant `InList`
/// during RLS splitting without scanning a huge subquery when scanning the RLS subset (or using
/// `in_lookup`) is cheaper.
#[derive(Clone, Copy)]
pub(super) struct RlsInSubqueryBudget {
    /// Estimated rows read by the RLS policy alone (for `prefers_in_lookup`).
    pub(super) outer_rows: u64,
    /// Work budget passed to `run_subquery_within`.
    pub(super) early: super::exists::EarlyCost,
}

/// Context for [`split_where_for_rls`] and [`is_leakproof_predicate`].
pub(super) struct RlsSplitCtx<'a> {
    pub(super) session: &'a Session,
    pub(super) names: &'a [(Option<String>, String)],
    pub(super) types: &'a [DataType],
    /// Outer query rows whose values `bind_outer_refs` will bind before index planning and
    /// ordered/top-K scans. Empty whenever `bind_outer_refs` will not run.
    pub(super) outer: &'a [OuterRow],
    pub(super) params: &'a [Value],
    pub(super) ctes: Option<&'a CteMap>,
    /// False during plain `EXPLAIN` (without `ANALYZE`) so subqueries are not executed.
    pub(super) allow_subquery_eval: bool,
    /// Optional work budget for eagerly executing an uncached uncorrelated `IN (SELECT ...)`.
    /// `None` disables uncached eager execution (e.g. empty/tiny tenant or plain `EXPLAIN`).
    pub(super) in_subquery_budget: Option<RlsInSubqueryBudget>,
}

enum LeakproofOperand<'a> {
    Column(&'a DataType, ScalarClass, Expr),
    /// Reference to an outer query column (LATERAL / correlated subquery). Kept as its original
    /// `Expr` so `bind_outer_refs` + `OuterReads` bookkeeping remains exact.
    Outer(ScalarClass, Expr),
    Const(Value, Option<ScalarClass>, Expr),
}

impl LeakproofOperand<'_> {
    fn into_expr(self) -> Expr {
        match self {
            LeakproofOperand::Column(_, _, e)
            | LeakproofOperand::Outer(_, e)
            | LeakproofOperand::Const(_, _, e) => e,
        }
    }
}

/// True iff `expr` matches any column, table alias (whole-row reference), or synthetic `ctid` of
/// the inner table. Mirrors `RowEnv::lookup_own` shadowing so an inner column never falls through
/// to an outer scope.
fn inner_table_matches_ident(expr: &Expr, names: &[(Option<String>, String)]) -> bool {
    match expr {
        Expr::Identifier(name) => {
            name.eq_ignore_ascii_case("ctid")
                || names.iter().any(|(t, c)| {
                    c.eq_ignore_ascii_case(name)
                        || t.as_deref().is_some_and(|tn| tn.eq_ignore_ascii_case(name))
                })
        }
        Expr::CompoundIdent(parts) if parts.len() == 2 => {
            let (q, c) = (&parts[0], &parts[1]);
            names.iter().any(|(t, col)| {
                t.as_deref().is_some_and(|tn| tn.eq_ignore_ascii_case(q))
                    && (col.eq_ignore_ascii_case(c) || c.eq_ignore_ascii_case("ctid") || c == "*")
            })
        }
        _ => false,
    }
}

/// Resolve a table column's type. Returns `None` if no column matches OR if more than one column
/// matches ignoring ASCII case (e.g. `"A"` text and `a` int), or if the column is synthetic `ctid`.
fn resolve_table_col_type<'a>(
    expr: &Expr,
    names: &[(Option<String>, String)],
    types: &'a [DataType],
) -> Option<&'a DataType> {
    let mut matched: Option<usize> = None;
    match expr {
        Expr::Identifier(name) => {
            for (i, (_, c)) in names.iter().enumerate() {
                if c.eq_ignore_ascii_case(name) {
                    if matched.is_some() {
                        return None;
                    }
                    matched = Some(i);
                }
            }
        }
        Expr::CompoundIdent(parts) if parts.len() == 2 => {
            for (i, (t, c)) in names.iter().enumerate() {
                if t.as_deref()
                    .is_some_and(|tn| tn.eq_ignore_ascii_case(&parts[0]))
                    && c.eq_ignore_ascii_case(&parts[1])
                {
                    if matched.is_some() {
                        return None;
                    }
                    matched = Some(i);
                }
            }
        }
        _ => return None,
    }
    let idx = matched?;
    // Never treat synthetic `ctid` as a leakproof scalar column.
    if names[idx].1.eq_ignore_ascii_case("ctid") {
        return None;
    }
    types.get(idx)
}

/// Resolve an outer query column's type, walking `outer` innermost-first identically to
/// `RowEnv::lookup`. Caller must ensure `!inner_table_matches_ident(expr, names)`. Returns `None`
/// if ambiguous within a scope, synthetic `ctid`, or a whole-row table reference.
fn resolve_outer_col_type<'a>(expr: &Expr, outer: &'a [OuterRow]) -> Option<&'a DataType> {
    for row in outer.iter().rev() {
        let mut matched: Option<usize> = None;
        match expr {
            Expr::Identifier(name) => {
                if name.eq_ignore_ascii_case("ctid") {
                    return None;
                }
                for (i, (_, c)) in row.names.iter().enumerate() {
                    if c.eq_ignore_ascii_case(name) {
                        if matched.is_some() {
                            return None;
                        }
                        matched = Some(i);
                    }
                }
                if matched.is_none()
                    && row
                        .names
                        .iter()
                        .any(|(t, _)| t.as_deref().is_some_and(|tn| tn.eq_ignore_ascii_case(name)))
                {
                    // Whole-row table match in this outer scope stops further outer lookup.
                    return None;
                }
            }
            Expr::CompoundIdent(parts) if parts.len() == 2 => {
                let (q, col_name) = (&parts[0], &parts[1]);
                for (i, (t, c)) in row.names.iter().enumerate() {
                    if t.as_deref().is_some_and(|tn| tn.eq_ignore_ascii_case(q))
                        && c.eq_ignore_ascii_case(col_name)
                    {
                        if matched.is_some() {
                            return None;
                        }
                        matched = Some(i);
                    }
                }
                if matched.is_none()
                    && (col_name.eq_ignore_ascii_case("ctid") || col_name == "*")
                    && row
                        .names
                        .iter()
                        .any(|(t, _)| t.as_deref().is_some_and(|tn| tn.eq_ignore_ascii_case(q)))
                {
                    return None;
                }
            }
            _ => return None,
        }
        if let Some(idx) = matched {
            if row.names[idx].1.eq_ignore_ascii_case("ctid") {
                return None;
            }
            return row.types.get(idx);
        }
    }
    None
}

/// True iff `expr` contains a positive `Expr::InSubquery` under top-level `AND`s.
pub(super) fn has_in_subquery(expr: &Expr) -> bool {
    match expr {
        Expr::Binary {
            left,
            op: BinaryOp::And,
            right,
        } => has_in_subquery(left) || has_in_subquery(right),
        Expr::InSubquery { negated: false, .. } => true,
        _ => false,
    }
}

/// Closed allowlist of immutable and statement-stable built-in functions that may be evaluated
/// ONCE at plan time inside a columnless expression (never receiving any table column).
fn is_safe_const_builtin(name: &str, settings_fixed: bool) -> bool {
    let lower = name.to_ascii_lowercase();
    match lower.as_str() {
        // Immutable date/time built-ins
        "date_trunc"
        | "date_part"
        | "extract"
        | "make_date"
        | "make_time"
        | "make_timestamp"
        | "make_timestamptz"
        | "make_interval"
        | "to_timestamp"
        | "to_date"
        | "age"
        | "justify_days"
        | "justify_hours"
        | "justify_interval"
        // Immutable math built-ins
        | "abs"
        | "ceil"
        | "ceiling"
        | "floor"
        | "round"
        | "trunc"
        | "sign"
        | "sqrt"
        | "cbrt"
        | "power"
        | "pow"
        | "exp"
        | "ln"
        | "log"
        | "log10"
        | "mod"
        | "div"
        | "greatest"
        | "least"
        // Immutable string/general built-ins
        | "lower"
        | "upper"
        | "initcap"
        | "trim"
        | "btrim"
        | "ltrim"
        | "rtrim"
        | "left"
        | "right"
        | "substr"
        | "substring"
        | "length"
        | "char_length"
        | "character_length"
        | "octet_length"
        | "concat"
        | "concat_ws"
        | "replace"
        | "reverse"
        | "repeat"
        | "lpad"
        | "rpad"
        | "split_part"
        | "md5"
        | "sha224"
        | "sha256"
        | "sha384"
        | "sha512"
        | "encode"
        | "decode"
        | "coalesce"
        | "nullif"
        // Immutable array builders (for `= ANY(...)` and array operators)
        | "string_to_array"
        | "array_cat"
        | "array_append"
        | "array_prepend"
        // Immutable full-text query constructors (default text search config is fixed "english")
        | "to_tsquery"
        | "plainto_tsquery"
        | "phraseto_tsquery"
        | "websearch_to_tsquery"
        // Internal desugared distinctness operators
        | "__kvist_distinct_from"
        | "__kvist_not_distinct_from"
        // Statement/transaction-stable time functions (fixed for the running statement)
        | "now"
        | "current_timestamp"
        | "transaction_timestamp"
        | "statement_timestamp"
        | "current_date"
        | "current_time"
        | "localtime"
        | "localtimestamp" => true,
        // Session-stable functions: allowed only while session settings are proven fixed.
        "current_setting" | "current_user" | "session_user" | "current_schema"
        | "current_database" => settings_fixed,
        _ => false,
    }
}

/// True when `dt` is a safe built-in scalar, 1-D array of safe built-in scalars, `jsonb`, or
/// `tsquery` (for columnless plan-time constant casts like `$1::uuid`, `'{...}'::uuid[]`,
/// `'{"a":1}'::jsonb`, or `'foo & bar'::tsquery`).
fn is_safe_const_cast_type(dt: &DataType) -> bool {
    match dt {
        DataType::Array(inner) => scalar_class(inner).is_some(),
        DataType::Jsonb | DataType::TsQuery => true,
        other => scalar_class(other).is_some(),
    }
}

/// Closed-`match` check: true iff `expr` references NO table column, NO outer column, NO subquery,
/// NO UDF, and NO volatile function, so it can be safely evaluated ONCE at plan time.
#[deny(clippy::wildcard_enum_match_arm)]
fn is_safe_columnless_expr(expr: &Expr, params: &[Value], settings_fixed: bool) -> bool {
    match expr {
        Expr::Literal(_) => true,
        Expr::Param(n) => n.checked_sub(1).and_then(|i| params.get(i)).is_some(),
        Expr::Unary { op, expr: inner } => match op {
            UnaryOp::Not | UnaryOp::Neg | UnaryOp::Plus => {
                is_safe_columnless_expr(inner, params, settings_fixed)
            }
        },
        Expr::Binary { left, op, right } => {
            let op_ok = match op {
                BinaryOp::Add
                | BinaryOp::Sub
                | BinaryOp::Mul
                | BinaryOp::Div
                | BinaryOp::Mod
                | BinaryOp::BitAnd
                | BinaryOp::BitOr
                | BinaryOp::BitXor
                | BinaryOp::ShiftLeft
                | BinaryOp::ShiftRight
                | BinaryOp::Concat
                | BinaryOp::Eq
                | BinaryOp::Neq
                | BinaryOp::Lt
                | BinaryOp::Lte
                | BinaryOp::Gt
                | BinaryOp::Gte
                | BinaryOp::And
                | BinaryOp::Or => true,
                BinaryOp::Like
                | BinaryOp::ILike
                | BinaryOp::NotLike
                | BinaryOp::NotILike
                | BinaryOp::RegexMatch
                | BinaryOp::RegexIMatch
                | BinaryOp::RegexNotMatch
                | BinaryOp::RegexNotIMatch
                | BinaryOp::JsonGet
                | BinaryOp::JsonGetText
                | BinaryOp::JsonPath
                | BinaryOp::JsonPathText
                | BinaryOp::JsonContains
                | BinaryOp::ContainedBy
                | BinaryOp::ArrayOverlap
                | BinaryOp::JsonKeyExists
                | BinaryOp::JsonKeyAny
                | BinaryOp::JsonKeyAll
                | BinaryOp::VecL2
                | BinaryOp::VecCosine
                | BinaryOp::VecIp
                | BinaryOp::TsMatch
                | BinaryOp::JsonPathExists
                | BinaryOp::Similar
                | BinaryOp::WordSimilar
                | BinaryOp::HasSimilarWord
                | BinaryOp::StrictWordSimilar
                | BinaryOp::HasStrictSimilarWord
                | BinaryOp::NetWithinEq
                | BinaryOp::NetContainsEq
                | BinaryOp::StartsWith => false,
            };
            op_ok
                && is_safe_columnless_expr(left, params, settings_fixed)
                && is_safe_columnless_expr(right, params, settings_fixed)
        }
        Expr::Cast {
            expr: inner,
            data_type,
            type_name: None,
            is_domain: false,
            ..
        } => {
            is_safe_const_cast_type(data_type)
                && is_safe_columnless_expr(inner, params, settings_fixed)
        }
        Expr::Cast { .. } => false,
        Expr::Function {
            name,
            function_id: None,
            args,
            distinct: false,
            over: None,
            filter: None,
            order_by,
        } if order_by.is_empty() && is_safe_const_builtin(name, settings_fixed) => args
            .iter()
            .all(|a| is_safe_columnless_expr(a, params, settings_fixed)),
        Expr::Function { .. } => false,
        Expr::ArrayLiteral(items) => items
            .iter()
            .all(|e| is_safe_columnless_expr(e, params, settings_fixed)),
        Expr::IsNull { expr: inner, .. } => is_safe_columnless_expr(inner, params, settings_fixed),
        Expr::Between {
            expr: v, low, high, ..
        } => {
            is_safe_columnless_expr(v, params, settings_fixed)
                && is_safe_columnless_expr(low, params, settings_fixed)
                && is_safe_columnless_expr(high, params, settings_fixed)
        }
        Expr::InList { expr: v, list, .. } => {
            is_safe_columnless_expr(v, params, settings_fixed)
                && list
                    .iter()
                    .all(|e| is_safe_columnless_expr(e, params, settings_fixed))
        }
        Expr::Case {
            operand,
            when_then,
            else_expr,
        } => {
            operand
                .as_ref()
                .is_none_or(|o| is_safe_columnless_expr(o, params, settings_fixed))
                && when_then.iter().all(|(w, t)| {
                    is_safe_columnless_expr(w, params, settings_fixed)
                        && is_safe_columnless_expr(t, params, settings_fixed)
                })
                && else_expr
                    .as_ref()
                    .is_none_or(|e| is_safe_columnless_expr(e, params, settings_fixed))
        }
        Expr::Identifier(_)
        | Expr::CompoundIdent(_)
        | Expr::InSubquery { .. }
        | Expr::AnyAll { .. }
        | Expr::Subscript { .. }
        | Expr::Field { .. }
        | Expr::Exists { .. }
        | Expr::Subquery(_)
        | Expr::Grouping(_)
        | Expr::Wildcard
        | Expr::Default => false,
    }
}

/// Fatal errors that must NEVER be swallowed during plan-time RLS splitting/evaluation
/// (cancel, statement/transaction timeout, lost connection, serialization/deadlock, OOM,
/// storage, or missing-column retry signals).
fn is_fatal_plan_error(e: &SqlError) -> bool {
    if matches!(
        e,
        SqlError::ColumnNotRead { .. } | SqlError::Store(_) | SqlError::OutOfMemory(_)
    ) {
        return true;
    }
    let code = e.sqlstate();
    matches!(
        code,
        "57014" | "57P01" | "25P04" | "40001" | "40P01" | "53200"
    ) || code.starts_with("08")
}

/// Convert a recoverable plan-time SQL error into `Ok(None)` (leaving the predicate behind the
/// RLS barrier), while propagating fatal/interrupt errors immediately to end the statement.
fn check_plan_err<T>(session: &Session, res: SqlResult<T>) -> SqlResult<Option<T>> {
    match res {
        Ok(v) => Ok(Some(v)),
        Err(e) if is_fatal_plan_error(&e) => Err(e),
        Err(e) => {
            session.if_retry_may_help(e)?;
            Ok(None)
        }
    }
}

/// Evaluate a proven-safe columnless expression ONCE at plan time. Returns `Ok(None)` if it is not
/// columnless/safe OR if evaluation hits a recoverable SQL error (leaving it behind the barrier),
/// while propagating fatal errors (cancel, timeout, lost connection, serialization, OOM, store).
fn eval_columnless(ctx: &RlsSplitCtx<'_>, expr: &Expr) -> SqlResult<Option<Value>> {
    if !is_safe_columnless_expr(expr, ctx.params, ctx.session.settings_are_fixed()) {
        return Ok(None);
    }
    match expr {
        Expr::Literal(v) => Ok(Some(v.clone())),
        Expr::Param(n) => Ok(n.checked_sub(1).and_then(|i| ctx.params.get(i)).cloned()),
        _ => {
            let env = RowEnv::empty(ctx.params, &ctx.session.branch);
            if !uses_stable_session(expr) {
                return check_plan_err(ctx.session, eval_expr(expr, &env));
            }
            let empty_ctes = CteMap::new();
            let Some(resolved) = check_plan_err(
                ctx.session,
                ctx.session.resolve_expr(expr, &[], &[], &empty_ctes),
            )?
            else {
                return Ok(None);
            };
            check_plan_err(
                ctx.session,
                ctx.session.eval_expr_full(&resolved, &env, &empty_ctes),
            )
        }
    }
}

#[deny(clippy::wildcard_enum_match_arm)]
fn leakproof_operand<'a>(
    ctx: &'a RlsSplitCtx<'a>,
    expr: &Expr,
) -> SqlResult<Option<LeakproofOperand<'a>>> {
    match expr {
        Expr::Identifier(_) | Expr::CompoundIdent(_) => {
            if inner_table_matches_ident(expr, ctx.names) {
                let Some(dt) = resolve_table_col_type(expr, ctx.names, ctx.types) else {
                    return Ok(None);
                };
                let Some(class) = scalar_class(dt) else {
                    return Ok(None);
                };
                return Ok(Some(LeakproofOperand::Column(dt, class, expr.clone())));
            }
            let Some(dt) = resolve_outer_col_type(expr, ctx.outer) else {
                return Ok(None);
            };
            let Some(class) = scalar_class(dt) else {
                return Ok(None);
            };
            Ok(Some(LeakproofOperand::Outer(class, expr.clone())))
        }
        Expr::Literal(v) => {
            Ok(value_class(v).map(|class| LeakproofOperand::Const(v.clone(), class, expr.clone())))
        }
        Expr::Param(n) => Ok(n
            .checked_sub(1)
            .and_then(|i| ctx.params.get(i))
            .and_then(|v| {
                value_class(v).map(|class| LeakproofOperand::Const(v.clone(), class, expr.clone()))
            })),
        // Any columnless expression (e.g. `$1::uuid`, `$1::int + 1`, `now() - interval '7 days'`,
        // `current_setting('x')::int`, `date_trunc('day', now())`): evaluate ONCE at plan time;
        // on `Ok(val)` treat as constant literal, on recoverable `Err` return `Ok(None)`.
        Expr::Cast { .. }
        | Expr::Binary { .. }
        | Expr::Unary { .. }
        | Expr::IsNull { .. }
        | Expr::Between { .. }
        | Expr::InList { .. }
        | Expr::Case { .. }
        | Expr::Function { .. }
        | Expr::ArrayLiteral(_) => {
            let Some(val) = eval_columnless(ctx, expr)? else {
                return Ok(None);
            };
            let Some(class) = value_class(&val) else {
                return Ok(None);
            };
            let lit = Expr::Literal(val.clone());
            Ok(Some(LeakproofOperand::Const(val, class, lit)))
        }
        Expr::InSubquery { .. }
        | Expr::AnyAll { .. }
        | Expr::Subscript { .. }
        | Expr::Field { .. }
        | Expr::Exists { .. }
        | Expr::Subquery(_)
        | Expr::Grouping(_)
        | Expr::Wildcard
        | Expr::Default => Ok(None),
    }
}

fn value_compatible_with_col(dt: &DataType, cc: ScalarClass, val: &Value) -> bool {
    match value_class(val) {
        Some(None) => true,
        Some(Some(vc)) if vc == cc => true,
        Some(Some(ScalarClass::Text)) => matches!(val, Value::Text(_)) && val.cast_to(dt).is_ok(),
        _ => false,
    }
}

fn operands_compatible(a: &LeakproofOperand<'_>, b: &LeakproofOperand<'_>) -> bool {
    match (a, b) {
        // Two columns or column vs outer column: allowed ONLY in the same built-in scalar class
        // (never via a text cast).
        (LeakproofOperand::Column(_, ca, _), LeakproofOperand::Column(_, cb, _))
        | (LeakproofOperand::Column(_, ca, _), LeakproofOperand::Outer(cb, _))
        | (LeakproofOperand::Outer(ca, _), LeakproofOperand::Column(_, cb, _))
        | (LeakproofOperand::Outer(ca, _), LeakproofOperand::Outer(cb, _)) => ca == cb,
        // Column vs constant/param: same class, NULL, or untyped text literal that casts cleanly.
        (LeakproofOperand::Column(dt, cc, _), LeakproofOperand::Const(val, _, _))
        | (LeakproofOperand::Const(val, _, _), LeakproofOperand::Column(dt, cc, _)) => {
            value_compatible_with_col(dt, *cc, val)
        }
        // Outer column vs constant/param: NULL or exact same class.
        (LeakproofOperand::Outer(ca, _), LeakproofOperand::Const(_, cb, _))
        | (LeakproofOperand::Const(_, cb, _), LeakproofOperand::Outer(ca, _)) => {
            cb.is_none() || *cb == Some(*ca)
        }
        (LeakproofOperand::Const(_, ca, _), LeakproofOperand::Const(_, cb, _)) => {
            ca.is_none() || cb.is_none() || ca == cb
        }
    }
}

/// Validate a columnless LIKE/ILIKE pattern (`NULL` or text with no trailing unescaped `\`).
fn eval_validated_like_pattern(
    ctx: &RlsSplitCtx<'_>,
    expr: &Expr,
    ignore_case: bool,
) -> SqlResult<Option<Value>> {
    let Some(pat) = eval_columnless(ctx, expr)? else {
        return Ok(None);
    };
    Ok(match &pat {
        Value::Null => Some(pat),
        Value::Text(s) if crate::like::LikePattern::compile(s, ignore_case).is_some() => Some(pat),
        _ => None,
    })
}

/// Evaluate and validate a columnless JSONB constant operand once at plan time (`NULL`, `Jsonb`,
/// or valid JSON text cast to `Jsonb`). Any parse error returns `Ok(None)` (stays behind barrier).
fn eval_validated_jsonb_const(ctx: &RlsSplitCtx<'_>, expr: &Expr) -> SqlResult<Option<Value>> {
    let Some(val) = eval_columnless(ctx, expr)? else {
        return Ok(None);
    };
    Ok(match val {
        Value::Null | Value::Jsonb(_) => Some(val),
        Value::Text(_) => val.cast_to(&DataType::Jsonb).ok(),
        _ => None,
    })
}

/// Evaluate and validate a columnless `TsQuery` constant operand once at plan time (`NULL`,
/// `TsQuery`, or valid tsquery text cast to `TsQuery`).
fn eval_validated_tsquery_const(ctx: &RlsSplitCtx<'_>, expr: &Expr) -> SqlResult<Option<Value>> {
    let Some(val) = eval_columnless(ctx, expr)? else {
        return Ok(None);
    };
    Ok(match val {
        Value::Null | Value::TsQuery(_) => Some(val),
        Value::Text(_) => val.cast_to(&DataType::TsQuery).ok(),
        _ => None,
    })
}

/// Element type expected by `eval::any_all_items` for a leakproof scalar column type.
fn any_all_item_type(dt: &DataType) -> DataType {
    match dt {
        DataType::Int2 | DataType::Int4 | DataType::Oid => DataType::Int8,
        DataType::Float4 => DataType::Float8,
        other => other.clone(),
    }
}

/// True iff `q` is a read-only, non-volatile query safe to evaluate once as an uncorrelated
/// `col IN (SELECT ...)` constant list (still subject to its own tables' RLS).
fn subquery_safe_for_rls_in_list(q: &Query, settings_fixed: bool) -> bool {
    fn expr_safe(e: &Expr, settings_fixed: bool) -> bool {
        if contains_volatile(e) {
            return false;
        }
        let mut ok = true;
        match e {
            Expr::Function {
                name, function_id, ..
            } => {
                if function_id.is_some()
                    || !crate::builtins::is_builtin(name)
                    || name.eq_ignore_ascii_case("set_config")
                    || name.eq_ignore_ascii_case("set_limit")
                    || (!settings_fixed && uses_stable_session(e))
                {
                    return false;
                }
            }
            Expr::Subquery(sub)
            | Expr::Exists { subquery: sub, .. }
            | Expr::InSubquery { subquery: sub, .. }
                if !subquery_safe_for_rls_in_list(sub, settings_fixed) =>
            {
                return false;
            }
            _ => {}
        }
        for_each_child(e, &mut |child| {
            if ok && !expr_safe(child, settings_fixed) {
                ok = false;
            }
        });
        ok
    }
    fn factor_safe(tf: &TableFactor, settings_fixed: bool) -> bool {
        match tf {
            TableFactor::Table { .. } => true,
            TableFactor::Subquery { query, .. } => {
                subquery_safe_for_rls_in_list(query, settings_fixed)
            }
            TableFactor::GenerateSeries {
                start, stop, step, ..
            } => {
                expr_safe(start, settings_fixed)
                    && expr_safe(stop, settings_fixed)
                    && step.as_ref().is_none_or(|e| expr_safe(e, settings_fixed))
            }
            TableFactor::Unnest { exprs, is_call, .. } => {
                !*is_call && exprs.iter().all(|e| expr_safe(e, settings_fixed))
            }
        }
    }
    fn set_safe(body: &SetExpr, settings_fixed: bool) -> bool {
        match body {
            SetExpr::Select(sel) => {
                let mut group_ok = true;
                sel.for_each_group_expr(&mut |e| {
                    if group_ok && !expr_safe(e, settings_fixed) {
                        group_ok = false;
                    }
                });
                group_ok
                    && sel.distinct_on.iter().all(|e| expr_safe(e, settings_fixed))
                    && sel.projection.iter().all(|i| match i {
                        SelectItem::Expr { expr, .. } => expr_safe(expr, settings_fixed),
                        SelectItem::Wildcard | SelectItem::QualifiedWildcard(_) => true,
                    })
                    && sel.from.iter().all(|f| factor_safe(f, settings_fixed))
                    && sel.joins.iter().all(|j| {
                        factor_safe(&j.right, settings_fixed)
                            && j.on.as_ref().is_none_or(|e| expr_safe(e, settings_fixed))
                    })
                    && sel
                        .where_clause
                        .as_ref()
                        .is_none_or(|e| expr_safe(e, settings_fixed))
                    && sel
                        .having
                        .as_ref()
                        .is_none_or(|e| expr_safe(e, settings_fixed))
            }
            SetExpr::Query(inner) => subquery_safe_for_rls_in_list(inner, settings_fixed),
            SetExpr::Union { left, right, .. }
            | SetExpr::Intersect { left, right, .. }
            | SetExpr::Except { left, right, .. } => {
                set_safe(left, settings_fixed) && set_safe(right, settings_fixed)
            }
            SetExpr::Values(rows) => rows.iter().flatten().all(|e| expr_safe(e, settings_fixed)),
        }
    }
    q.locking.is_none()
        && q.with.iter().all(|c| match &c.body {
            CteBody::Query(cq) => subquery_safe_for_rls_in_list(cq, settings_fixed),
            _ => false,
        })
        && set_safe(&q.body, settings_fixed)
        && q.order_by
            .iter()
            .all(|o| expr_safe(&o.expr, settings_fixed))
        && q.limit
            .as_ref()
            .is_none_or(|e| expr_safe(e, settings_fixed))
        && q.offset
            .as_ref()
            .is_none_or(|e| expr_safe(e, settings_fixed))
}

/// Closed-`match` PostgreSQL-style leakproof check and constant-side rewriter: returns
/// `Some(rewritten)` ONLY when `expr` can neither fail nor produce observable side effects
/// (`NOTICE`, writes, correlated subqueries, UDFs) for any row values of this table.
/// Every `Expr`, `BinaryOp`, `UnaryOp`, and `DataType` variant is matched exhaustively so new
/// variants cannot silently become leakproof.
#[deny(clippy::wildcard_enum_match_arm)]
fn rewrite_leakproof_predicate(ctx: &RlsSplitCtx<'_>, expr: &Expr) -> SqlResult<Option<Expr>> {
    match expr {
        Expr::Literal(v) => Ok(matches!(v, Value::Bool(_) | Value::Null).then(|| expr.clone())),
        Expr::Param(n) => Ok(n
            .checked_sub(1)
            .and_then(|i| ctx.params.get(i))
            .filter(|v| matches!(v, Value::Bool(_) | Value::Null))
            .map(|_| expr.clone())),
        Expr::Identifier(_) | Expr::CompoundIdent(_) => {
            let dt = if inner_table_matches_ident(expr, ctx.names) {
                resolve_table_col_type(expr, ctx.names, ctx.types)
            } else {
                resolve_outer_col_type(expr, ctx.outer)
            };
            Ok((dt == Some(&DataType::Bool)).then(|| expr.clone()))
        }
        Expr::Unary { op, expr: inner } => match op {
            UnaryOp::Not => {
                let Some(inner_rw) = rewrite_leakproof_predicate(ctx, inner)? else {
                    return Ok(None);
                };
                Ok(Some(Expr::Unary {
                    op: UnaryOp::Not,
                    expr: Box::new(inner_rw),
                }))
            }
            UnaryOp::Neg | UnaryOp::Plus => Ok(None),
        },
        Expr::Binary { left, op, right } => match op {
            BinaryOp::And | BinaryOp::Or => {
                let Some(l) = rewrite_leakproof_predicate(ctx, left)? else {
                    return Ok(None);
                };
                let Some(r) = rewrite_leakproof_predicate(ctx, right)? else {
                    return Ok(None);
                };
                Ok(Some(Expr::Binary {
                    left: Box::new(l),
                    op: *op,
                    right: Box::new(r),
                }))
            }
            BinaryOp::Eq
            | BinaryOp::Neq
            | BinaryOp::Lt
            | BinaryOp::Lte
            | BinaryOp::Gt
            | BinaryOp::Gte => {
                let Some(a) = leakproof_operand(ctx, left)? else {
                    return Ok(None);
                };
                let Some(b) = leakproof_operand(ctx, right)? else {
                    return Ok(None);
                };
                Ok(operands_compatible(&a, &b).then(|| Expr::Binary {
                    left: Box::new(a.into_expr()),
                    op: *op,
                    right: Box::new(b.into_expr()),
                }))
            }
            // `text_col [NOT] [I]LIKE <valid const pattern>`: `LikePattern::compile` validates
            // there is no trailing unescaped `\`, proving `sql_like` cannot fail for any text or
            // NULL column value; invalid patterns (which can raise 22025) stay behind the barrier.
            BinaryOp::Like | BinaryOp::ILike | BinaryOp::NotLike | BinaryOp::NotILike => {
                if resolve_table_col_type(left, ctx.names, ctx.types) != Some(&DataType::Text) {
                    return Ok(None);
                }
                let ignore_case = matches!(op, BinaryOp::ILike | BinaryOp::NotILike);
                let Some(pat) = eval_validated_like_pattern(ctx, right, ignore_case)? else {
                    return Ok(None);
                };
                Ok(Some(Expr::Binary {
                    left: left.clone(),
                    op: *op,
                    right: Box::new(Expr::Literal(pat)),
                }))
            }
            // `jsonb_col @> <valid const jsonb>` (served by `GinJsonbScan`): `jsonb_contains` is
            // infallible once the RHS is validated and typed at plan time. Never allowed on `text`
            // columns (which parse JSON per row). Unindexed array/jsonb operators (`&&`, `<@`,
            // `?`, `?|`, `?&`) stay behind the barrier where they have no index gain.
            BinaryOp::JsonContains => {
                if resolve_table_col_type(left, ctx.names, ctx.types) != Some(&DataType::Jsonb) {
                    return Ok(None);
                }
                let Some(rhs) = eval_validated_jsonb_const(ctx, right)? else {
                    return Ok(None);
                };
                Ok(Some(Expr::Binary {
                    left: left.clone(),
                    op: *op,
                    right: Box::new(Expr::Literal(rhs)),
                }))
            }
            // `tsvector_col @@ <valid const tsquery>` (either side) or
            // `text_col @@ <const TsQuery>` (left-side text ONLY; `tsquery @@ text_col` parses
            // the column as a tsvector and can fail on hidden rows, so it is rejected).
            BinaryOp::TsMatch => {
                if resolve_table_col_type(left, ctx.names, ctx.types) == Some(&DataType::TsVector) {
                    let Some(q) = eval_validated_tsquery_const(ctx, right)? else {
                        return Ok(None);
                    };
                    return Ok(Some(Expr::Binary {
                        left: left.clone(),
                        op: *op,
                        right: Box::new(Expr::Literal(q)),
                    }));
                }
                if resolve_table_col_type(right, ctx.names, ctx.types) == Some(&DataType::TsVector)
                {
                    let Some(q) = eval_validated_tsquery_const(ctx, left)? else {
                        return Ok(None);
                    };
                    return Ok(Some(Expr::Binary {
                        left: Box::new(Expr::Literal(q)),
                        op: *op,
                        right: right.clone(),
                    }));
                }
                if resolve_table_col_type(left, ctx.names, ctx.types) == Some(&DataType::Text) {
                    let Some(q) = eval_columnless(ctx, right)? else {
                        return Ok(None);
                    };
                    if matches!(q, Value::Null | Value::TsQuery(_)) {
                        return Ok(Some(Expr::Binary {
                            left: left.clone(),
                            op: *op,
                            right: Box::new(Expr::Literal(q)),
                        }));
                    }
                }
                Ok(None)
            }
            BinaryOp::Add
            | BinaryOp::Sub
            | BinaryOp::Mul
            | BinaryOp::Div
            | BinaryOp::Mod
            | BinaryOp::BitAnd
            | BinaryOp::BitOr
            | BinaryOp::BitXor
            | BinaryOp::ShiftLeft
            | BinaryOp::ShiftRight
            | BinaryOp::Concat
            | BinaryOp::RegexMatch
            | BinaryOp::RegexIMatch
            | BinaryOp::RegexNotMatch
            | BinaryOp::RegexNotIMatch
            | BinaryOp::JsonGet
            | BinaryOp::JsonGetText
            | BinaryOp::JsonPath
            | BinaryOp::JsonPathText
            | BinaryOp::JsonPathExists
            | BinaryOp::ContainedBy
            | BinaryOp::ArrayOverlap
            | BinaryOp::JsonKeyExists
            | BinaryOp::JsonKeyAny
            | BinaryOp::JsonKeyAll
            | BinaryOp::VecL2
            | BinaryOp::VecCosine
            | BinaryOp::VecIp
            | BinaryOp::Similar
            | BinaryOp::WordSimilar
            | BinaryOp::HasSimilarWord
            | BinaryOp::StrictWordSimilar
            | BinaryOp::HasStrictSimilarWord
            | BinaryOp::NetWithinEq
            | BinaryOp::NetContainsEq
            | BinaryOp::StartsWith => Ok(None),
        },
        Expr::IsNull {
            expr: inner,
            negated,
        } => {
            let Some(op) = leakproof_operand(ctx, inner)? else {
                return Ok(None);
            };
            if matches!(op, LeakproofOperand::Outer(_, _)) {
                return Ok(None);
            }
            Ok(Some(Expr::IsNull {
                expr: Box::new(op.into_expr()),
                negated: *negated,
            }))
        }
        Expr::Between {
            expr: v,
            low,
            high,
            negated,
        } => {
            let Some(vo) = leakproof_operand(ctx, v)? else {
                return Ok(None);
            };
            let Some(lo) = leakproof_operand(ctx, low)? else {
                return Ok(None);
            };
            let Some(hi) = leakproof_operand(ctx, high)? else {
                return Ok(None);
            };
            Ok(
                (operands_compatible(&vo, &lo) && operands_compatible(&vo, &hi)).then(|| {
                    Expr::Between {
                        expr: Box::new(vo.into_expr()),
                        low: Box::new(lo.into_expr()),
                        high: Box::new(hi.into_expr()),
                        negated: *negated,
                    }
                }),
            )
        }
        Expr::InList {
            expr: v,
            list,
            negated,
        } => {
            let Some(vo) = leakproof_operand(ctx, v)? else {
                return Ok(None);
            };
            if matches!(vo, LeakproofOperand::Outer(_, _)) {
                return Ok(None);
            }
            let mut rw_list = Vec::with_capacity(list.len());
            for item in list {
                let Some(io) = leakproof_operand(ctx, item)? else {
                    return Ok(None);
                };
                if !matches!(io, LeakproofOperand::Const(_, _, _)) || !operands_compatible(&vo, &io)
                {
                    return Ok(None);
                }
                rw_list.push(io.into_expr());
            }
            Ok(Some(Expr::InList {
                expr: Box::new(vo.into_expr()),
                list: rw_list,
                negated: *negated,
            }))
        }
        // `col <op> ANY/ALL(<const array>)` (e.g. `= ANY($1)`, `= ANY(ARRAY[...])`,
        // `= ANY('{...}'::uuid[])`): evaluate the columnless RHS once at plan time and verify
        // every array element is NULL or compatible with the column's scalar class.
        Expr::AnyAll {
            expr: left,
            op,
            all,
            right,
        } => {
            let op_ok = match op {
                BinaryOp::Eq
                | BinaryOp::Neq
                | BinaryOp::Lt
                | BinaryOp::Lte
                | BinaryOp::Gt
                | BinaryOp::Gte => true,
                BinaryOp::And
                | BinaryOp::Or
                | BinaryOp::Add
                | BinaryOp::Sub
                | BinaryOp::Mul
                | BinaryOp::Div
                | BinaryOp::Mod
                | BinaryOp::BitAnd
                | BinaryOp::BitOr
                | BinaryOp::BitXor
                | BinaryOp::ShiftLeft
                | BinaryOp::ShiftRight
                | BinaryOp::Concat
                | BinaryOp::Like
                | BinaryOp::ILike
                | BinaryOp::NotLike
                | BinaryOp::NotILike
                | BinaryOp::RegexMatch
                | BinaryOp::RegexIMatch
                | BinaryOp::RegexNotMatch
                | BinaryOp::RegexNotIMatch
                | BinaryOp::JsonGet
                | BinaryOp::JsonGetText
                | BinaryOp::JsonPath
                | BinaryOp::JsonPathText
                | BinaryOp::JsonContains
                | BinaryOp::ContainedBy
                | BinaryOp::ArrayOverlap
                | BinaryOp::JsonKeyExists
                | BinaryOp::JsonKeyAny
                | BinaryOp::JsonKeyAll
                | BinaryOp::VecL2
                | BinaryOp::VecCosine
                | BinaryOp::VecIp
                | BinaryOp::TsMatch
                | BinaryOp::JsonPathExists
                | BinaryOp::Similar
                | BinaryOp::WordSimilar
                | BinaryOp::HasSimilarWord
                | BinaryOp::StrictWordSimilar
                | BinaryOp::HasStrictSimilarWord
                | BinaryOp::NetWithinEq
                | BinaryOp::NetContainsEq
                | BinaryOp::StartsWith => false,
            };
            if !op_ok {
                return Ok(None);
            }
            let Some(LeakproofOperand::Column(dt, cc, left_rw)) = leakproof_operand(ctx, left)?
            else {
                return Ok(None);
            };
            let Some(raw_arr) = eval_columnless(ctx, right)? else {
                return Ok(None);
            };
            if raw_arr.is_null() {
                return Ok(Some(Expr::AnyAll {
                    expr: Box::new(left_rw),
                    op: *op,
                    all: *all,
                    right: Box::new(Expr::Literal(Value::Null)),
                }));
            }
            let item_dt = any_all_item_type(dt);
            let Some(items) =
                check_plan_err(ctx.session, crate::eval::any_all_items(raw_arr, item_dt))?
                    .flatten()
            else {
                return Ok(None);
            };
            if !items.iter().all(|el| value_compatible_with_col(dt, cc, el)) {
                return Ok(None);
            }
            Ok(Some(Expr::AnyAll {
                expr: Box::new(left_rw),
                op: *op,
                all: *all,
                right: Box::new(Expr::Literal(Value::Array(items))),
            }))
        }
        // Uncorrelated `col IN (SELECT ...)`: only at top-level (`ctx.outer.is_empty()`, matching
        // `plan_known_keys` so LATERAL loops keep their outer-ref index and reuse `eval_in_where`'s
        // cached subquery once across outer rows). Respects `prefers_in_lookup` and
        // `in_subquery_budget` so empty/small tenants never scan a 100k+ subquery upfront.
        // Fatal errors (cancel, timeout, lost connection, serialization, OOM, store) are never
        // swallowed and abort the statement immediately.
        Expr::InSubquery {
            expr: left,
            subquery,
            negated: false,
        } if ctx.allow_subquery_eval && ctx.outer.is_empty() => {
            let Some(ctes) = ctx.ctes else {
                return Ok(None);
            };
            let Some(LeakproofOperand::Column(dt, cc, left_rw)) = leakproof_operand(ctx, left)?
            else {
                return Ok(None);
            };
            let qr = if let Some(cached) = ctx.session.known_result(subquery) {
                if cached.rows.len() > MAX_RLS_IN_SUBQUERY_ROWS {
                    return Ok(None);
                }
                if !subquery_safe_for_rls_in_list(subquery, ctx.session.settings_are_fixed()) {
                    return Ok(None);
                }
                cached
            } else {
                let Some(budget) = ctx.in_subquery_budget else {
                    return Ok(None);
                };
                if !subquery_safe_for_rls_in_list(subquery, ctx.session.settings_are_fixed()) {
                    return Ok(None);
                }
                let Some(needs) =
                    check_plan_err(ctx.session, ctx.session.query_needs(subquery, ctes))?.flatten()
                else {
                    return Ok(None);
                };
                if needs.outer_row {
                    return Ok(None);
                }
                if check_plan_err(
                    ctx.session,
                    ctx.session.prefers_in_lookup(
                        left,
                        subquery,
                        (ctx.names, ctx.types),
                        budget.outer_rows,
                        ctx.params,
                        ctes,
                    ),
                )?
                .flatten()
                .is_some()
                {
                    return Ok(None);
                }
                let Some(qr) = check_plan_err(
                    ctx.session,
                    ctx.session
                        .run_subquery_within(subquery, budget.early, ctx.params, ctes),
                )?
                .flatten() else {
                    return Ok(None);
                };
                if qr.rows.len() > MAX_RLS_IN_SUBQUERY_ROWS {
                    return Ok(None);
                }
                qr
            };
            if qr.rows.is_empty() {
                // `NULL IN (SELECT empty)` is FALSE in SQL, whereas empty `Expr::InList` returns
                // NULL for NULL input; fold directly to `false` for exact 3VL parity.
                return Ok(Some(Expr::Literal(Value::Bool(false))));
            }
            let mut list = Vec::with_capacity(qr.rows.len());
            for row in &qr.rows {
                let [val] = row.as_slice() else {
                    return Ok(None);
                };
                if !value_compatible_with_col(dt, cc, val) {
                    return Ok(None);
                }
                list.push(Expr::Literal(val.clone()));
            }
            Ok(Some(Expr::InList {
                expr: Box::new(left_rw),
                list,
                negated: false,
            }))
        }
        Expr::InSubquery { .. } => Ok(None),
        // Parser desugars `IS [NOT] DISTINCT FROM` and `IS [NOT] TRUE/FALSE` into these two
        // infallible internal operators. All other column-bearing functions are rejected.
        Expr::Function {
            name,
            function_id: None,
            args,
            distinct: false,
            over: None,
            filter: None,
            order_by,
        } if order_by.is_empty()
            && args.len() == 2
            && (name.eq_ignore_ascii_case("__kvist_distinct_from")
                || name.eq_ignore_ascii_case("__kvist_not_distinct_from")) =>
        {
            let Some(a) = leakproof_operand(ctx, &args[0])? else {
                return Ok(None);
            };
            let Some(b) = leakproof_operand(ctx, &args[1])? else {
                return Ok(None);
            };
            if matches!(a, LeakproofOperand::Outer(_, _))
                || matches!(b, LeakproofOperand::Outer(_, _))
            {
                return Ok(None);
            }
            Ok(operands_compatible(&a, &b).then(|| Expr::Function {
                name: name.clone(),
                function_id: None,
                args: vec![a.into_expr(), b.into_expr()],
                distinct: false,
                over: None,
                filter: None,
                order_by: Vec::new(),
            }))
        }
        // Pure columnless boolean expression (e.g. `current_setting('app.flag')::bool`).
        Expr::Function { .. } | Expr::Cast { .. } | Expr::Case { .. } => {
            let Some(val) = eval_columnless(ctx, expr)? else {
                return Ok(None);
            };
            Ok(matches!(val, Value::Bool(_) | Value::Null).then_some(Expr::Literal(val)))
        }
        Expr::Subscript { .. }
        | Expr::Field { .. }
        | Expr::Exists { .. }
        | Expr::Subquery(_)
        | Expr::ArrayLiteral(_)
        | Expr::Grouping(_)
        | Expr::Wildcard
        | Expr::Default => Ok(None),
    }
}

/// True iff `expr` passes the closed-`match` PostgreSQL-style leakproof check under `ctx`.
#[cfg(test)]
pub(super) fn is_leakproof_predicate(ctx: &RlsSplitCtx<'_>, expr: &Expr) -> bool {
    rewrite_leakproof_predicate(ctx, expr).unwrap().is_some()
}

/// Result of splitting a user `WHERE` clause against an active RLS policy using the leakproof rule.
pub(super) struct RlsWhereSplit {
    /// Safe user `WHERE` conjuncts (with safe columnless expressions / `= ANY(...)` / uncorrelated
    /// `IN (SELECT ...)` evaluated once into constants) that may join the RLS policy for
    /// index/ordered/LIMIT/parallel scan planning.
    pub(super) leakproof_user: Option<Expr>,
    /// True if at least one user `WHERE` conjunct is NOT leakproof and must stay behind the RLS
    /// security barrier (never entering index planning, ordered/LIMIT scans, or streaming agg).
    pub(super) has_barrier_user: bool,
}

/// Single shared helper partitioning a user `WHERE` clause into leakproof vs barrier conjuncts.
pub(super) fn split_where_for_rls(
    user_where: Option<&Expr>,
    ctx: &RlsSplitCtx<'_>,
) -> SqlResult<RlsWhereSplit> {
    let Some(wc) = user_where else {
        return Ok(RlsWhereSplit {
            leakproof_user: None,
            has_barrier_user: false,
        });
    };
    if !matches!(
        wc,
        Expr::Binary {
            op: BinaryOp::And,
            ..
        }
    ) {
        return Ok(match rewrite_leakproof_predicate(ctx, wc)? {
            Some(rw) => RlsWhereSplit {
                leakproof_user: Some(rw),
                has_barrier_user: false,
            },
            None => RlsWhereSplit {
                leakproof_user: None,
                has_barrier_user: true,
            },
        });
    }
    let mut conjuncts = Vec::new();
    split_and_conjuncts(wc, &mut conjuncts);
    let mut leakproof_user: Option<Expr> = None;
    let mut has_barrier_user = false;
    for c in conjuncts {
        if let Some(rw) = rewrite_leakproof_predicate(ctx, c)? {
            leakproof_user = Some(match leakproof_user {
                Some(acc) => and_expr(acc, rw),
                None => rw,
            });
        } else {
            has_barrier_user = true;
        }
    }
    Ok(RlsWhereSplit {
        leakproof_user,
        has_barrier_user,
    })
}

/// Count top-level `AND` conjuncts of `expr`.
pub(super) fn count_and_conjuncts(expr: &Expr) -> usize {
    match expr {
        Expr::Binary {
            left,
            op: BinaryOp::And,
            right,
        } => count_and_conjuncts(left) + count_and_conjuncts(right),
        _ => 1,
    }
}

/// Combine an optional RLS policy expression (placed strictly on the LEFT) with an optional user
/// `WHERE` clause (placed on the RIGHT).
pub(super) fn combine_rls_and_where(rls: Option<Expr>, user_where: Option<&Expr>) -> Option<Expr> {
    match (rls, user_where) {
        (None, None) => None,
        (None, Some(w)) => Some(w.clone()),
        (Some(r), None) => Some(r),
        (Some(r), Some(w)) => Some(and_expr(r, w.clone())),
    }
}

impl Session {
    /// Compute the work budget for eagerly materializing an uncorrelated `col IN (SELECT ...)`
    /// inside [`split_where_for_rls`]. Mirrors `plan_known_keys` cost gating so:
    /// - Empty or tiny RLS subsets (`cost / 2 < FEW_LOOKUPS`) NEVER run a subquery eagerly.
    /// - Small tenants skip eager execution of huge subqueries so `in_lookup` probes instead.
    /// - Inside correlated/LATERAL outer loops (`!outer.is_empty()`), only tiny subqueries are
    ///   materialized eagerly; larger ones fall back to the cached subquery result / `in_lookup`.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn rls_in_subquery_budget(
        &self,
        planning: &Planning<'_>,
        table: &TableSchema,
        alias: Option<&str>,
        rls_resolved: Option<&Expr>,
        rls_needs_eval: bool,
        params: &[Value],
        outer: &[OuterRow],
    ) -> SqlResult<Option<RlsInSubqueryBudget>> {
        let start = row_prefix(table.id);
        let rows = planning
            .view
            .kv_rough_size(Some(&start), next_prefix(&start).as_deref())?;
        if rows == 0 {
            return Ok(None);
        }
        let mut max_cost = (rows / SCANNED_ROWS_PER_LOOKUP).max(FEW_LOOKUPS);
        let mut outer_rows = rows;
        let mut unknown = rows / 10;
        if let Some(rls_expr) = rls_resolved.filter(|_| !rls_needs_eval) {
            let qual = alias.unwrap_or(&table.name);
            let for_idx = self.condition_for_indexes((table, qual), rls_expr, params);
            let reads = OuterReads::default();
            let bound =
                (!outer.is_empty()).then(|| bind_outer_refs(&for_idx, table, alias, outer, &reads));
            let rls_wc = bound.as_ref().unwrap_or(&for_idx);
            let own = match plan_table_scan(planning, table, alias, Some(rls_wc), &[], None) {
                Ok(plan) => plan,
                Err(e) => return self.if_retry_may_help(e).map(|()| None),
            };
            match own {
                ScanPlan::SeqScan { .. } => {}
                ScanPlan::KeyLookup(_)
                | ScanPlan::IndexScan { .. }
                | ScanPlan::AnyOf(_)
                | ScanPlan::IndexRangeScan { .. } => {
                    let cost = match &own {
                        ScanPlan::KeyLookup(lookup) => lookup.cost,
                        _ => estimate_cost(planning, table, &own, false)?,
                    };
                    max_cost = max_cost.min(cost / 2);
                    if max_cost < FEW_LOOKUPS {
                        return Ok(None);
                    }
                    outer_rows = cost.min(rows);
                    let scanned = cost.saturating_mul(SCANNED_ROWS_PER_LOOKUP).min(rows);
                    unknown = scanned / 10;
                }
                _ => return Ok(None),
            }
        }
        Ok(Some(RlsInSubqueryBudget {
            outer_rows,
            early: super::exists::EarlyCost {
                known: max_cost,
                unknown,
            },
        }))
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
        let _as_of = self.suspend_as_of_snap();
        Ok(RlsRecursionGuard {
            session: self,
            _as_of,
        })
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
            found_records.iter().any(|&(n, checked)| n == 17 && checked),
            "expected scan_matching to check RLS + leakproof status=1 (17 rows) while keeping 1/divisor behind barrier, got {found_records:?}"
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

    #[test]
    fn leakproof_all_type_operator_pairs_infallible() {
        use crate::clock::PgTimeTz;
        use crate::eval::eval_expr;
        use crate::interval::PgInterval;
        use crate::net::PgInet;
        use crate::numeric::PgNumeric;

        let sample_values = |dt: &DataType| -> Vec<Value> {
            match dt {
                DataType::Bool => vec![Value::Null, Value::Bool(false), Value::Bool(true)],
                DataType::Int2 | DataType::Int4 | DataType::Int8 | DataType::Oid => {
                    vec![
                        Value::Null,
                        Value::Int64(i64::MIN),
                        Value::Int64(0),
                        Value::Int64(i64::MAX),
                    ]
                }
                DataType::Float4 | DataType::Float8 => vec![
                    Value::Null,
                    Value::Float64(f64::NAN),
                    Value::Float64(f64::NEG_INFINITY),
                    Value::Float64(-0.0),
                    Value::Float64(0.0),
                    Value::Float64(f64::INFINITY),
                ],
                DataType::Numeric => vec![
                    Value::Null,
                    Value::Numeric(PgNumeric::parse("NaN").unwrap()),
                    Value::Numeric(PgNumeric::parse("Infinity").unwrap()),
                    Value::Numeric(PgNumeric::parse("-Infinity").unwrap()),
                    Value::Numeric(PgNumeric::parse("1e1000").unwrap()),
                    Value::Numeric(PgNumeric::parse("-1e1000").unwrap()),
                    Value::Numeric(PgNumeric::from_i64(0)),
                ],
                DataType::Text => vec![
                    Value::Null,
                    Value::Text(String::new()),
                    Value::Text("not_an_int".into()),
                    Value::Text("äöü🚀".into()),
                ],
                DataType::Bytea => vec![
                    Value::Null,
                    Value::Bytea(vec![]),
                    Value::Bytea(vec![0, 255]),
                ],
                DataType::Uuid => vec![
                    Value::Null,
                    Value::Uuid(uuid::Uuid::from_bytes([0u8; 16])),
                    Value::Uuid(uuid::Uuid::from_bytes([0xffu8; 16])),
                ],
                DataType::Inet | DataType::Cidr => vec![
                    Value::Null,
                    Value::Inet(PgInet::parse_inet("127.0.0.1/32").unwrap()),
                    Value::Inet(PgInet::parse_cidr("::1/128").unwrap()),
                ],
                DataType::Date => vec![
                    Value::Null,
                    Value::Date(i32::MIN),
                    Value::Date(0),
                    Value::Date(i32::MAX),
                ],
                DataType::Time => vec![Value::Null, Value::Time(0), Value::Time(86_399_999_999)],
                DataType::Timetz => vec![
                    Value::Null,
                    Value::Timetz(PgTimeTz {
                        micros: 0,
                        offset: 0,
                    }),
                    Value::Timetz(PgTimeTz {
                        micros: 86_399_999_999,
                        offset: -28800,
                    }),
                ],
                DataType::Timestamp => vec![
                    Value::Null,
                    Value::LocalTimestamp(i64::MIN),
                    Value::LocalTimestamp(0),
                    Value::LocalTimestamp(i64::MAX),
                ],
                DataType::Timestamptz => vec![
                    Value::Null,
                    Value::Timestamp(i64::MIN),
                    Value::Timestamp(0),
                    Value::Timestamp(i64::MAX),
                ],
                DataType::Interval => vec![
                    Value::Null,
                    Value::Interval(PgInterval::parse("1 day").unwrap()),
                    Value::Interval(PgInterval::parse("-100 years").unwrap()),
                ],
                _ => vec![Value::Null],
            }
        };

        let all_types = [
            DataType::Bool,
            DataType::Int2,
            DataType::Int4,
            DataType::Int8,
            DataType::Oid,
            DataType::Float4,
            DataType::Float8,
            DataType::Numeric,
            DataType::Text,
            DataType::Bytea,
            DataType::Uuid,
            DataType::Inet,
            DataType::Cidr,
            DataType::Date,
            DataType::Time,
            DataType::Timetz,
            DataType::Timestamp,
            DataType::Timestamptz,
            DataType::Interval,
        ];
        let cmp_ops = [
            BinaryOp::Eq,
            BinaryOp::Neq,
            BinaryOp::Lt,
            BinaryOp::Lte,
            BinaryOp::Gt,
            BinaryOp::Gte,
        ];

        let store = mem_store();
        let s = Session::new(store, "main");
        let make_ctx = |names: &'static [(Option<String>, String)],
                        types: &'static [DataType],
                        params: &'static [Value]| RlsSplitCtx {
            session: &s,
            names,
            types,
            outer: &[],
            params,
            ctes: None,
            allow_subquery_eval: false,
            in_subquery_budget: None,
        };
        let _ = make_ctx;

        for t1 in &all_types {
            for t2 in &all_types {
                let names = vec![
                    (Some("t".into()), "a".into()),
                    (Some("t".into()), "b".into()),
                ];
                let types = vec![t1.clone(), t2.clone()];
                let ctx = RlsSplitCtx {
                    session: &s,
                    names: &names,
                    types: &types,
                    outer: &[],
                    params: &[],
                    ctes: None,
                    allow_subquery_eval: false,
                    in_subquery_budget: None,
                };
                let vals1 = sample_values(t1);
                let vals2 = sample_values(t2);
                let col_a = Expr::Identifier("a".into());
                let col_b = Expr::Identifier("b".into());

                for &op in &cmp_ops {
                    let expr = Expr::Binary {
                        left: Box::new(col_a.clone()),
                        op,
                        right: Box::new(col_b.clone()),
                    };
                    let allowed = is_leakproof_predicate(&ctx, &expr);
                    assert_eq!(
                        allowed,
                        scalar_class(t1) == scalar_class(t2),
                        "unexpected leakproof result for {t1:?} {op:?} {t2:?}"
                    );
                    if !allowed {
                        continue;
                    }
                    let compiled = compile_expr(&expr, &names, &[]);
                    for v1 in &vals1 {
                        for v2 in &vals2 {
                            let row = vec![v1.clone(), v2.clone()];
                            let env = RowEnv {
                                col_names: &names,
                                values: &row,
                                types: &types,
                                params: &[],
                                active_branch: "main",
                                outer: &[],
                            };
                            assert!(
                                eval_expr(&expr, &env).is_ok(),
                                "eval_expr failed on leakproof {t1:?} {op:?} {t2:?} ({v1:?}, {v2:?})"
                            );
                            if let Some(c) = &compiled {
                                assert!(
                                    c.eval_val(&row).is_ok(),
                                    "compiled eval failed on leakproof {t1:?} {op:?} {t2:?} ({v1:?}, {v2:?})"
                                );
                            }
                        }
                    }
                }

                // IS [NOT] DISTINCT FROM over every pair.
                for fname in ["__kvist_distinct_from", "__kvist_not_distinct_from"] {
                    let expr = Expr::Function {
                        name: fname.into(),
                        function_id: None,
                        args: vec![col_a.clone(), col_b.clone()],
                        distinct: false,
                        over: None,
                        filter: None,
                        order_by: vec![],
                    };
                    if is_leakproof_predicate(&ctx, &expr) {
                        for v1 in &vals1 {
                            for v2 in &vals2 {
                                let row = vec![v1.clone(), v2.clone()];
                                let env = RowEnv {
                                    col_names: &names,
                                    values: &row,
                                    types: &types,
                                    params: &[],
                                    active_branch: "main",
                                    outer: &[],
                                };
                                assert!(eval_expr(&expr, &env).is_ok());
                            }
                        }
                    }
                }
            }

            // Unary IS [NOT] NULL, BETWEEN, and IN (const_list) for each scalar type.
            let names = vec![(Some("t".into()), "a".into())];
            let types = vec![t1.clone()];
            let ctx = RlsSplitCtx {
                session: &s,
                names: &names,
                types: &types,
                outer: &[],
                params: &[],
                ctes: None,
                allow_subquery_eval: false,
                in_subquery_budget: None,
            };
            let vals = sample_values(t1);
            let col_a = Expr::Identifier("a".into());
            for negated in [false, true] {
                let is_null = Expr::IsNull {
                    expr: Box::new(col_a.clone()),
                    negated,
                };
                assert!(is_leakproof_predicate(&ctx, &is_null));
                let between = Expr::Between {
                    expr: Box::new(col_a.clone()),
                    low: Box::new(Expr::Literal(vals[0].clone())),
                    high: Box::new(Expr::Literal(vals[vals.len() - 1].clone())),
                    negated,
                };
                assert!(is_leakproof_predicate(&ctx, &between));
                let in_list = Expr::InList {
                    expr: Box::new(col_a.clone()),
                    list: vals.iter().cloned().map(Expr::Literal).collect(),
                    negated,
                };
                assert!(is_leakproof_predicate(&ctx, &in_list));
                for v in &vals {
                    let row = vec![v.clone()];
                    let env = RowEnv {
                        col_names: &names,
                        values: &row,
                        types: &types,
                        params: &[],
                        active_branch: "main",
                        outer: &[],
                    };
                    assert!(eval_expr(&is_null, &env).is_ok());
                    assert!(eval_expr(&between, &env).is_ok());
                    assert!(eval_expr(&in_list, &env).is_ok());
                }
            }
        }

        // Non-leakproof expressions MUST return false.
        let names = vec![
            (Some("t".into()), "i".into()),
            (Some("t".into()), "s".into()),
            (Some("t".into()), "j".into()),
            (Some("t".into()), "tsv".into()),
            (Some("t".into()), "tags".into()),
            (Some("t".into()), "ip".into()),
        ];
        let types = vec![
            DataType::Int4,
            DataType::Text,
            DataType::Jsonb,
            DataType::TsVector,
            DataType::Array(Box::new(DataType::Text)),
            DataType::Inet,
        ];
        let ctx = RlsSplitCtx {
            session: &s,
            names: &names,
            types: &types,
            outer: &[],
            params: &[],
            ctes: None,
            allow_subquery_eval: false,
            in_subquery_budget: None,
        };
        for bad_sql in [
            "1 / i = 1",
            "i + 1 = 2",
            "-i = 1",
            "s::int = 1",
            "i = 'not_an_int'",
            "i = 'not_an_int'::int",
            "i = 1 / 0",
            "i = random()::int",
            "i = s",
            // Invalid trailing backslash in LIKE/ILIKE can raise 22025 -> stays behind barrier.
            "s LIKE 'a\\'",
            "s ILIKE 'a\\'",
            "s LIKE s",
            "s ~ 'a'",
            // Invalid JSON / text column with @> / invalid tsquery / tsquery @@ text_col
            "j @> '{bad'",
            "s @> '{}'::jsonb",
            "j ?| '{bad'",
            "tsv @@ 'a &'",
            "to_tsquery('english', 'foo') @@ s",
            "tags && '{bad'",
            "ip && '10.0.0.0/8'::inet",
            "coalesce(i, 0) = 1",
            "CASE WHEN i > 0 THEN true ELSE false END",
        ] {
            let stmt = crate::parser::parse_sql(&format!("SELECT 1 FROM t WHERE {bad_sql}"))
                .unwrap()
                .pop()
                .unwrap();
            let Statement::Query(q) = stmt else {
                unreachable!()
            };
            let SetExpr::Select(sel) = q.body else {
                unreachable!()
            };
            let wc = sel.where_clause.unwrap();
            assert!(
                !is_leakproof_predicate(&ctx, &wc),
                "must NOT be leakproof: {bad_sql}"
            );
        }
    }

    #[test]
    fn leakproof_columnless_any_and_case_ambiguous_columns() {
        let store = mem_store();
        let mut s = Session::new(store, "main");
        s.execute_sql("SET app.u = '42';").unwrap();
        // Mark settings fixed to test stable session functions on the RHS.
        s.settings_may_change.set(false);

        let parse_where = |where_sql: &str| {
            let stmt = crate::parse_one(&format!("SELECT 1 FROM t WHERE {where_sql}")).unwrap();
            let Statement::Query(q) = stmt else {
                unreachable!()
            };
            let SetExpr::Select(sel) = q.body else {
                unreachable!()
            };
            sel.where_clause.unwrap()
        };

        let names = vec![
            (Some("t".into()), "id".into()),
            (Some("t".into()), "uid".into()),
            (Some("t".into()), "created_at".into()),
            (Some("t".into()), "day".into()),
            (Some("t".into()), "user_id".into()),
        ];
        let types = vec![
            DataType::Int4,
            DataType::Uuid,
            DataType::Timestamptz,
            DataType::Timestamptz,
            DataType::Int4,
        ];
        let uuid_p = [Value::Text("00000000-0000-0000-0000-00000000002a".into())];
        let int_p = [Value::Int64(41)];
        let arr_p = [Value::Array(vec![
            Value::Int64(1),
            Value::Null,
            Value::Int64(2),
        ])];
        let uuid_arr_p = [Value::Text("{00000000-0000-0000-0000-000000000001}".into())];
        let empty_p: [Value; 0] = [];
        for (ok_sql, p) in [
            ("uid = $1::uuid", &uuid_p[..]),
            ("id = $1::int + 1", &int_p[..]),
            ("created_at > now() - interval '7 days'", &empty_p[..]),
            ("user_id = current_setting('app.u')::int", &empty_p[..]),
            ("day >= date_trunc('day', now())", &empty_p[..]),
            ("id = ANY($1)", &arr_p[..]),
            ("id = ANY(ARRAY[1, 2, NULL])", &empty_p[..]),
            ("uid = ANY($1::uuid[])", &uuid_arr_p[..]),
            (
                "uid = ANY('{00000000-0000-0000-0000-000000000001}'::uuid[])",
                &empty_p[..],
            ),
        ] {
            let ctx = RlsSplitCtx {
                session: &s,
                names: &names,
                types: &types,
                outer: &[],
                params: p,
                ctes: None,
                allow_subquery_eval: false,
                in_subquery_budget: None,
            };
            let wc = parse_where(ok_sql);
            assert!(
                is_leakproof_predicate(&ctx, &wc),
                "expected leakproof: {ok_sql}"
            );
        }

        // Unfixed settings must reject `current_setting(...)` on the RHS.
        s.settings_may_change.set(true);
        let ctx_unfixed = RlsSplitCtx {
            session: &s,
            names: &names,
            types: &types,
            outer: &[],
            params: &empty_p,
            ctes: None,
            allow_subquery_eval: false,
            in_subquery_budget: None,
        };
        assert!(!is_leakproof_predicate(
            &ctx_unfixed,
            &parse_where("user_id = current_setting('app.u')::int")
        ));
        // Invalid cast / array stays behind the barrier.
        assert!(!is_leakproof_predicate(
            &ctx_unfixed,
            &parse_where("id = ANY('{not_an_int}'::int[])")
        ));
        assert!(!is_leakproof_predicate(
            &ctx_unfixed,
            &parse_where("uid = 'not-a-uuid'::uuid")
        ));

        // B.4: Case-ambiguous columns (`"A"` text and `a` int) MUST return None so we never
        // pick the wrong column's type.
        let ambig_names = vec![
            (Some("t".into()), "A".into()),
            (Some("t".into()), "a".into()),
        ];
        let ambig_types = vec![DataType::Text, DataType::Int4];
        assert!(
            resolve_table_col_type(&Expr::Identifier("a".into()), &ambig_names, &ambig_types)
                .is_none()
        );
        assert!(
            resolve_table_col_type(
                &Expr::CompoundIdent(vec!["t".into(), "A".into()]),
                &ambig_names,
                &ambig_types
            )
            .is_none()
        );
        let ambig_ctx = RlsSplitCtx {
            session: &s,
            names: &ambig_names,
            types: &ambig_types,
            outer: &[],
            params: &[],
            ctes: None,
            allow_subquery_eval: false,
            in_subquery_budget: None,
        };
        assert!(!is_leakproof_predicate(&ambig_ctx, &parse_where("a = 1")));
        assert!(!is_leakproof_predicate(
            &ambig_ctx,
            &parse_where("\"A\" = 'x'")
        ));
    }

    /// Exhaustive unit proof for Fix A (outer row refs, shadowing, strict same-class matching)
    /// and Fix B (GIN / FTS / trigram / array / LIKE / ILIKE infallibility over edge values).
    #[test]
    fn leakproof_outer_refs_and_gin_fts_like_infallible() {
        let store = mem_store();
        let s = Session::new(store, "main");
        let parse_where = |where_sql: &str| {
            let stmt = crate::parse_one(&format!("SELECT 1 FROM items WHERE {where_sql}")).unwrap();
            let Statement::Query(q) = stmt else {
                unreachable!()
            };
            let SetExpr::Select(sel) = q.body else {
                unreachable!()
            };
            sel.where_clause.unwrap()
        };

        // Fix A: Outer row references (LATERAL / correlated subqueries).
        let names = vec![
            (Some("items".into()), "id".into()),
            (Some("items".into()), "order_id".into()),
            (Some("items".into()), "code".into()),
        ];
        let types = vec![DataType::Int4, DataType::Int8, DataType::Text];
        let outer = vec![OuterRow {
            names: vec![
                (Some("o".into()), "id".into()),
                (Some("o".into()), "label".into()),
                (Some("o".into()), "code".into()),
            ],
            values: vec![
                Value::Int64(42),
                Value::Text("abc".into()),
                Value::Int64(99),
            ],
            types: vec![DataType::Int4, DataType::Text, DataType::Int4],
            was_read: WasRead::default(),
            chose_rows: WasRead::default(),
        }];
        let ctx_a = RlsSplitCtx {
            session: &s,
            names: &names,
            types: &types,
            outer: &outer,
            params: &[],
            ctes: None,
            allow_subquery_eval: false,
            in_subquery_budget: None,
        };
        // Same scalar class: Int8 vs outer Int4 -> leakproof, expression left untouched for bind_outer_refs!
        let eq_outer = parse_where("items.order_id = o.id");
        let rw = rewrite_leakproof_predicate(&ctx_a, &eq_outer)
            .unwrap()
            .expect("same-class outer ref");
        assert_eq!(
            format!("{rw:?}"),
            format!("{eq_outer:?}"),
            "outer ref Expr must remain untouched"
        );
        // Unqualified outer ref not in inner table -> allowed when same class.
        assert!(is_leakproof_predicate(&ctx_a, &parse_where("code = label")));
        // Cross-class outer ref (Int8 vs outer Text) -> REJECTED (no text cast!).
        assert!(!is_leakproof_predicate(
            &ctx_a,
            &parse_where("items.order_id = o.label")
        ));
        // Inner column shadowing: unqualified `code` resolves to inner Text, NOT outer Int4!
        assert!(!is_leakproof_predicate(
            &ctx_a,
            &parse_where("items.order_id = code")
        ));
        // Qualified `o.code` IS outer Int4 -> allowed against inner Int8!
        assert!(is_leakproof_predicate(
            &ctx_a,
            &parse_where("items.order_id = o.code")
        ));

        // Fix B: GIN / FTS / trigram / array / LIKE / ILIKE infallibility over edge values.
        let b_names = vec![
            (Some("t".into()), "data".into()),
            (Some("t".into()), "tsv".into()),
            (Some("t".into()), "tags".into()),
            (Some("t".into()), "name".into()),
        ];
        let b_types = vec![
            DataType::Jsonb,
            DataType::TsVector,
            DataType::Array(Box::new(DataType::Text)),
            DataType::Text,
        ];
        let ctx_b = RlsSplitCtx {
            session: &s,
            names: &b_names,
            types: &b_types,
            outer: &[],
            params: &[],
            ctes: None,
            allow_subquery_eval: false,
            in_subquery_budget: None,
        };
        let b_ok_sqls = [
            "data @> '{\"k\": 1}'::jsonb",
            "data @> '{\"k\": 1}'",
            "tsv @@ to_tsquery('english', 'foo & bar')",
            "tsv @@ plainto_tsquery('hello world')",
            "to_tsquery('english', 'foo') @@ tsv",
            "name @@ to_tsquery('english', 'foo')",
            "name LIKE 'abc%'",
            "name ILIKE '%x%'",
            "name NOT LIKE 'z%'",
            "name NOT ILIKE '%q%'",
            "name LIKE 'a\\\\'", // escaped trailing backslash IS valid!
        ];
        // Non-indexed operators stay behind the barrier.
        assert!(!is_leakproof_predicate(
            &ctx_b,
            &parse_where("tags && ARRAY['a', 'b']")
        ));
        assert!(!is_leakproof_predicate(&ctx_b, &parse_where("data ? 'k'")));
        let sample_jsonb = [
            Value::Null,
            Value::Jsonb(serde_json::json!(null)),
            Value::Jsonb(serde_json::json!(42)),
            Value::Jsonb(serde_json::json!("k")),
            Value::Jsonb(serde_json::json!([])),
            Value::Jsonb(serde_json::json!(["k", 1, null])),
            Value::Jsonb(serde_json::json!({"k": 1, "nested": {"x": [true, null]}})),
        ];
        let sample_tsv = [
            Value::Null,
            Value::Text("".into()).cast_to(&DataType::TsVector).unwrap(),
            Value::Text("foo:1 bar:2".into())
                .cast_to(&DataType::TsVector)
                .unwrap(),
        ];
        let sample_arr = [
            Value::Null,
            Value::Array(vec![]),
            Value::Array(vec![Value::Null]),
            Value::Array(vec![Value::Text("a".into()), Value::Null]),
        ];
        let sample_text = [
            Value::Null,
            Value::Text("".into()),
            Value::Text("a".into()),
            Value::Text("abc\\def".into()),
            Value::Text("héllo_🚀_X".into()),
        ];

        for sql in b_ok_sqls {
            let wc = parse_where(sql);
            let rw = rewrite_leakproof_predicate(&ctx_b, &wc)
                .unwrap()
                .unwrap_or_else(|| panic!("expected leakproof: {sql}"));
            for j in &sample_jsonb {
                for tsv in &sample_tsv {
                    for arr in &sample_arr {
                        for txt in &sample_text {
                            let row = vec![j.clone(), tsv.clone(), arr.clone(), txt.clone()];
                            let env = RowEnv {
                                col_names: &b_names,
                                values: &row,
                                types: &b_types,
                                params: &[],
                                active_branch: "main",
                                outer: &[],
                            };
                            assert!(
                                eval_expr(&rw, &env).is_ok(),
                                "rewritten B predicate failed for `{sql}` on row {row:?}"
                            );
                        }
                    }
                }
            }
        }
    }

    /// Deterministic `READS` proof for:
    /// - A: PostgREST-style LATERAL with RLS uses `idx_lat_items_order` (zero full scans, small index reads).
    /// - C1: Uncorrelated `IN (SELECT ...)` inside LATERAL runs the subquery AT MOST ONCE across 25 outer rows.
    /// - C2: Empty tenant and small tenant (20 rows) with `id IN (SELECT id FROM big_list)` (5,000 indexed rows)
    ///   NEVER full-scan `big_list` (`in_lookup` / 0-row skip).
    #[test]
    fn rls_lateral_index_and_in_subquery_reads() {
        let store = mem_store();
        let mut s = Session::new(store, "main");
        s.execute_sql(
            "CREATE TABLE lat_orders (id INT PRIMARY KEY, tenant_id INT);
             CREATE INDEX idx_lo_t ON lat_orders (tenant_id, id);
             INSERT INTO lat_orders SELECT g, CASE WHEN g <= 25 THEN 1 ELSE 2 END FROM generate_series(1, 100) g;

             CREATE TABLE lat_items (id INT PRIMARY KEY, tenant_id INT, order_id INT, val INT);
             CREATE INDEX idx_li_t ON lat_items (tenant_id);
             CREATE INDEX idx_li_o ON lat_items (order_id, id);
             INSERT INTO lat_items
             SELECT g,
                    CASE WHEN g <= 2000 THEN 1 WHEN g <= 2020 THEN 10 ELSE 2 END,
                    1 + (g % 50),
                    g
             FROM generate_series(1, 3000) g;

             CREATE TABLE picked_sm (id INT PRIMARY KEY);
             INSERT INTO picked_sm SELECT g * 10 FROM generate_series(1, 10) g;

             CREATE TABLE big_list (id INT PRIMARY KEY);
             INSERT INTO big_list SELECT generate_series(1, 5000);

             ALTER TABLE lat_orders ENABLE ROW LEVEL SECURITY;
             ALTER TABLE lat_orders FORCE ROW LEVEL SECURITY;
             CREATE POLICY p_lo ON lat_orders FOR SELECT TO app_user
                 USING (tenant_id = current_setting('app.t')::int);

             ALTER TABLE lat_items ENABLE ROW LEVEL SECURITY;
             ALTER TABLE lat_items FORCE ROW LEVEL SECURITY;
             CREATE POLICY p_li ON lat_items FOR SELECT TO app_user
                 USING (tenant_id = current_setting('app.t')::int);

             SET ROLE app_user;
             SET app.t = '1';",
        )
        .unwrap();

        let items_id = s.load_table_cached("lat_items").unwrap().unwrap().id;
        let picked_id = s.load_table_cached("picked_sm").unwrap().unwrap().id;
        let big_id = s.load_table_cached("big_list").unwrap().unwrap().id;

        // A: LATERAL with RLS on both tables uses index on order_id (0 full scans of lat_items).
        super::subquery::READS.take();
        let res = s
            .execute_sql(
                "SELECT o.id, i.id
                 FROM lat_orders o
                 LEFT JOIN LATERAL (
                     SELECT i.id FROM lat_items i
                     WHERE i.order_id = o.id
                     ORDER BY i.id DESC
                     LIMIT 3
                 ) i ON true
                 ORDER BY o.id, i.id DESC",
            )
            .unwrap();
        assert_eq!(res[0].rows.len(), 75);
        let (idx_rows, scanned) = super::subquery::READS.take();
        assert!(
            !scanned.contains(&items_id),
            "LATERAL with RLS full-scanned lat_items: {scanned:?}"
        );
        // 25 outer rows * ~3-5 rows via order_id index (far below 25 * 2000 = 50,000!).
        assert!(
            idx_rows < 2500,
            "LATERAL with RLS read too many index rows: {idx_rows}"
        );

        // C1: Uncorrelated IN (SELECT ...) inside LATERAL must run `picked_sm` AT MOST ONCE!
        super::subquery::READS.take();
        let res = s
            .execute_sql(
                "SELECT o.id, i.id
                 FROM lat_orders o
                 LEFT JOIN LATERAL (
                     SELECT i.id FROM lat_items i
                     WHERE i.order_id = o.id AND i.id IN (SELECT id FROM picked_sm)
                     ORDER BY i.id
                 ) i ON true
                 ORDER BY o.id, i.id",
            )
            .unwrap();
        assert!(!res[0].rows.is_empty());
        let (_, scanned) = super::subquery::READS.take();
        let picked_scans = scanned.iter().filter(|&&id| id == picked_id).count();
        assert!(
            picked_scans <= 1,
            "uncorrelated IN subquery inside LATERAL ran {picked_scans} times (expected <= 1): {scanned:?}"
        );

        // C2a: Empty tenant (tenant 999 -> 0 rows) must NOT scan `big_list` at all.
        s.execute_sql("SET app.t = '999';").unwrap();
        super::subquery::READS.take();
        let res = s
            .execute_sql("SELECT count(*) FROM lat_items WHERE id IN (SELECT id FROM big_list)")
            .unwrap();
        assert_eq!(res[0].rows[0][0], Value::Int64(0));
        let (idx_rows, scanned) = super::subquery::READS.take();
        assert!(
            !scanned.contains(&big_id),
            "empty tenant eagerly scanned big_list: {scanned:?}"
        );
        assert!(idx_rows <= 5, "empty tenant read {idx_rows} index rows");

        // C2b: Small tenant (tenant 10 -> 20 rows) must NOT full-scan 5,000-row indexed `big_list`.
        s.execute_sql("SET app.t = '10';").unwrap();
        super::subquery::READS.take();
        let res = s
            .execute_sql("SELECT count(*) FROM lat_items WHERE id IN (SELECT id FROM big_list)")
            .unwrap();
        assert_eq!(res[0].rows[0][0], Value::Int64(20));
        let (_, scanned) = super::subquery::READS.take();
        assert!(
            !scanned.contains(&big_id),
            "small tenant full-scanned big_list instead of using in_lookup: {scanned:?}"
        );
    }

    /// Direct unit proof that `split_where_for_rls` propagates cancel/timeout (`57014`) instead of
    /// swallowing it and falling back to the barrier path.
    #[test]
    fn split_where_for_rls_propagates_cancel_and_timeout() {
        let store = mem_store();
        let mut s = Session::new(store, "main");
        s.execute_sql(
            "CREATE TABLE t_src (id INT PRIMARY KEY);
             INSERT INTO t_src SELECT generate_series(1, 500);",
        )
        .unwrap();

        let stmt = crate::parse_one(
            "SELECT id FROM items WHERE id IN (SELECT id FROM t_src WHERE md5(repeat('x', 4000) || id::text) = 'never')",
        )
        .unwrap();
        let Statement::Query(q) = stmt else {
            unreachable!()
        };
        let SetExpr::Select(sel) = q.body else {
            unreachable!()
        };
        let wc = sel.where_clause.unwrap();
        let names = vec![(Some("items".into()), "id".into())];
        let types = vec![DataType::Int4];
        let empty_ctes = CteMap::new();
        let budget = RlsInSubqueryBudget {
            outer_rows: 100_000,
            early: super::exists::EarlyCost {
                known: 10_000,
                unknown: 100_000,
            },
        };

        // 1. Cancel armed while plan-time IN subquery runs -> must return Err("57014"), NOT Ok!
        let handle = s.interrupt();
        s.interrupt.start(0, 0, 0, 0);
        handle.cancel();
        let ctx = RlsSplitCtx {
            session: &s,
            names: &names,
            types: &types,
            outer: &[],
            params: &[],
            ctes: Some(&empty_ctes),
            allow_subquery_eval: true,
            in_subquery_budget: Some(budget),
        };
        let err = split_where_for_rls(Some(&wc), &ctx)
            .err()
            .expect("cancel during plan-time IN subquery must return Err");
        assert_eq!(err.sqlstate(), "57014");
        s.interrupt.finish();

        // 2. Expired statement_timeout -> must return Err("57014"), NOT Ok!
        s.interrupt.start(1, 0, 0, 0);
        std::thread::sleep(std::time::Duration::from_millis(5));
        let err = split_where_for_rls(Some(&wc), &ctx)
            .err()
            .expect("statement_timeout during plan-time IN subquery must return Err");
        assert_eq!(err.sqlstate(), "57014");
        s.interrupt.finish();
    }
}
