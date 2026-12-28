//! PostgreSQL Row-Level Security (RLS): policy DDL, role resolution, predicate construction,
//! and runtime enforcement helpers.

use super::functions;
use super::*;
use crate::ast::{
    AlterPolicyAction, AlterPolicyStmt, CreatePolicyStmt, PolicyCommand, PolicyRoleSpec,
};
use crate::catalog::{PolicySchema, save_table_to_batch};
use crate::eval::pg_quote_ident;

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

fn policy_applies_to_role(policy: &PolicySchema, current_role: &str) -> bool {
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
        self.current_role() == "postgres"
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
