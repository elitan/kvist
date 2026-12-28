//! Turning a top-level `x IN (SELECT c FROM t WHERE w)` in `WHERE` into an `EXISTS` lookup when
//! few outer rows remain and `t` has an index starting with `c`.
//!
//! Only positive `IN` / `= ANY (SELECT ...)` directly under `WHERE` (or `AND` in `WHERE`) uses
//! this: there NULL and false mean the same, so `EXISTS (SELECT 1 FROM t WHERE w AND c = x)` gives
//! the same result while reusing `exists.rs` for index lookups, work counting, switching to a hash
//! set, and read tracking for `SERIALIZABLE` and live queries.

use super::exists::{has_equal_keys, is_volatile};
use super::*;
use crate::eval::eval_expr;
use crate::key_lookup::{has_one_key_per_value, lookup_keys};
use crate::planner::is_const_or_param;
use crate::typing::row_items;

/// Synthetic outer column name for the left side of `x IN (SELECT ...)`. The lexer forbids NUL
/// bytes in SQL identifiers, so no column of the inner table can shadow it.
const IN_OUTER_COL: &str = "\0in";

/// One `EXISTS` index lookup costs about as much as scanning this many inner rows (matching
/// `SCANNED_PER_INDEX_ROW = 10` for 1 row in `subquery.rs`).
const LOOKUP_COST_ROWS: u64 = 20;

/// Only choose lookup when its estimated cost is at most 1 / `LOOKUP_MARGIN` of the inner scan.
const LOOKUP_MARGIN: u64 = 4;

/// A rewritten `EXISTS` plan for an uncorrelated single-column `IN` subquery.
#[derive(Clone)]
pub(super) struct InAsExists {
    /// `SELECT 1 FROM t WHERE [w AND] qual.col = "\0in"`, with its own `QueryId`.
    pub query: Arc<Query>,
    /// Schema type of the selected inner column.
    pub col_type: DataType,
    /// Estimated cost of reading the inner query, in inner rows.
    pub inner_scan_rows: u64,
}

/// `x` and `sq` for a positive `x IN (sq)` or `x = ANY (sq)` (not `NOT IN`, not `ARRAY(...)`).
pub(super) fn positive_in_subquery(expr: &Expr) -> Option<(&Expr, &Query)> {
    match expr {
        Expr::InSubquery {
            expr,
            subquery,
            negated: false,
        } => Some((expr, subquery)),
        Expr::AnyAll {
            expr,
            op: BinaryOp::Eq,
            all: false,
            right,
        } => match &**right {
            Expr::Subquery(subquery) => Some((expr, subquery)),
            _ => None,
        },
        _ => None,
    }
}

/// Is looking up `outer_rows` values clearly cheaper than scanning `inner_scan_rows`?
pub(super) fn lookup_is_clearly_cheaper(outer_rows: u64, inner_scan_rows: u64) -> bool {
    inner_scan_rows > 0
        && outer_rows
            .saturating_mul(LOOKUP_COST_ROWS)
            .saturating_mul(LOOKUP_MARGIN)
            <= inner_scan_rows
}

fn types_compatible_for_lookup(col_type: &DataType, outer_type: &DataType) -> bool {
    has_equal_keys(col_type, outer_type)
        // A float rounds multiple numerics to the same value, so an index on NUMERIC cannot be used.
        && !matches!(
            (outer_type, col_type),
            (DataType::Float4 | DataType::Float8, DataType::Numeric)
        )
}

fn types_infallibly_comparable(a: Option<&DataType>, b: Option<&DataType>) -> bool {
    match (a, b) {
        (None, _) | (_, None) => true,
        (Some(a), Some(b)) => {
            has_equal_keys(a, b) && has_one_key_per_value(a) && has_one_key_per_value(b)
        }
    }
}

impl Session {
    /// Cached `InAsExists` plan for `sq`, independent of the outer expression. `None` if `sq` is
    /// already materialized, correlated, not a single indexed plain table, or has a `WHERE` that
    /// may fail or have effects. When `outer_rows` is given and already too large for a full scan
    /// of the inner table, bails out before planning or resolving the inner `WHERE`.
    fn in_lookup_plan(
        &self,
        sq: &Query,
        outer_rows: Option<u64>,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Option<InAsExists>> {
        if self.known_result(sq).is_some() {
            return Ok(None);
        }
        if let Some(cached) = self.in_exists_plan(sq) {
            return Ok(cached);
        }
        let (has_result, ignores_row) = self.subquery_row_usage(sq, ctes)?;
        if has_result {
            return Ok(None);
        }
        if !ignores_row {
            // Correlated `IN` never qualifies; cache `None` so later rows skip checking again.
            self.set_in_exists_plan(sq, None);
            return Ok(None);
        }
        let Some(plan) = self.build_in_lookup_plan(sq, outer_rows, params, ctes)? else {
            return Ok(None);
        };
        self.set_in_exists_plan(sq, plan.clone());
        Ok(plan)
    }

    /// `Ok(None)` means "outer rows already beat even a full inner scan; do not cache `None`".
    /// `Ok(Some(plan))` is the definitive per-statement plan (or `None` if ineligible).
    fn build_in_lookup_plan(
        &self,
        sq: &Query,
        outer_rows: Option<u64>,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Option<Option<InAsExists>>> {
        let SetExpr::Select(sel) = &sq.body else {
            return Ok(Some(None));
        };
        let is_plain = sq.with.is_empty()
            && sq.order_by.is_empty()
            && sq.limit.is_none()
            && sq.offset.is_none()
            && sq.locking.is_none()
            && !sel.distinct
            && sel.distinct_on.is_empty()
            && sel.from.len() == 1
            && sel.joins.is_empty()
            && sel.group_by.is_empty()
            && sel.having.is_none();
        if !is_plain {
            return Ok(Some(None));
        }
        let [
            SelectItem::Expr {
                expr: proj_expr, ..
            },
        ] = &sel.projection[..]
        else {
            return Ok(Some(None));
        };
        let Some((qual, table)) = self.plain_table(&sel.from[0], ctes)? else {
            return Ok(Some(None));
        };
        // Fast bailout before read-only check, WHERE resolution, and rough_cost when the outer
        // table is already too large even for a full scan of the inner table.
        if let Some(outer_rows) = outer_rows
            && !lookup_is_clearly_cheaper(outer_rows, self.rough_rows(&table)?)
        {
            return Ok(None);
        }
        if !self.subquery_is_read_only(sq)? || query_may_write(sq) {
            return Ok(Some(None));
        }
        let names = column_bindings(&table, qual);
        let Some(col_idx) = select::column_of(proj_expr, &names) else {
            return Ok(Some(None));
        };
        if col_idx >= table.columns.len() {
            return Ok(Some(None));
        }
        let col = &table.columns[col_idx];
        if col.type_display.is_some()
            || !has_one_key_per_value(&col.data_type)
            || !has_equal_keys(&col.data_type, &col.data_type)
        {
            return Ok(Some(None));
        }
        let types = column_types(&table);
        let resolved_wc = match &sel.where_clause {
            Some(wc) => {
                let resolved = match self.resolve_condition(wc, "WHERE", &names, &types, ctes) {
                    Ok(r) => r,
                    Err(e) => {
                        self.if_retry_may_help(e)?;
                        return Ok(Some(None));
                    }
                };
                if is_volatile(&resolved)
                    || !self.is_infallible_where(&resolved, &table, &names, params)
                {
                    return Ok(Some(None));
                }
                Some(resolved.into_owned())
            }
            None => None,
        };
        let env = RowEnv::empty(params, &self.branch);
        let has_index = lookup_keys(&table, Some(qual), resolved_wc.as_ref(), &env)
            .any(|(_, cols)| cols.first() == Some(&col_idx));
        if !has_index {
            return Ok(Some(None));
        }
        let Some(inner_cost) = self.rough_cost(sq, params, ctes)? else {
            return Ok(Some(None));
        };
        let inner_scan_rows = inner_cost.saturating_mul(SCANNED_ROWS_PER_LOOKUP);
        if inner_scan_rows == 0 {
            return Ok(Some(None));
        }
        let col_ref = Expr::CompoundIdent(vec![qual.to_string(), col.name.clone()]);
        let eq = Expr::Binary {
            left: Box::new(col_ref),
            op: BinaryOp::Eq,
            right: Box::new(Expr::Identifier(IN_OUTER_COL.to_string())),
        };
        let where_clause = match &sel.where_clause {
            Some(w) => Expr::Binary {
                left: Box::new(w.clone()),
                op: BinaryOp::And,
                right: Box::new(eq),
            },
            None => eq,
        };
        let exists_sq = Query {
            with: Vec::new(),
            recursive: false,
            body: SetExpr::Select(Box::new(SelectStmt {
                distinct: false,
                distinct_on: Vec::new(),
                projection: vec![SelectItem::Expr {
                    expr: Expr::Literal(Value::Int64(1)),
                    alias: None,
                }],
                from: sel.from.clone(),
                joins: Vec::new(),
                where_clause: Some(where_clause),
                group_by: Vec::new(),
                group_by_distinct: false,
                having: None,
            })),
            order_by: Vec::new(),
            limit: None,
            offset: None,
            locking: None,
            id: QueryId::default(),
        };
        Ok(Some(Some(InAsExists {
            query: Arc::new(exists_sq),
            col_type: col.data_type.clone(),
            inner_scan_rows,
        })))
    }

    /// The `InAsExists` plan and resolved outer type if `left IN (sq)` can use index lookups.
    pub(super) fn in_lookup_plan_for(
        &self,
        left: &Expr,
        sq: &Query,
        (names, types): (&[(Option<String>, String)], &[DataType]),
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Option<(InAsExists, DataType)>> {
        self.in_lookup_plan_for_rows(left, sq, (names, types), None, params, ctes)
    }

    fn in_lookup_plan_for_rows(
        &self,
        left: &Expr,
        sq: &Query,
        (names, types): (&[(Option<String>, String)], &[DataType]),
        outer_rows: Option<u64>,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Option<(InAsExists, DataType)>> {
        if row_items(left).len() != 1 {
            return Ok(None);
        }
        let Some(plan) = self.in_lookup_plan(sq, outer_rows, params, ctes)? else {
            return Ok(None);
        };
        let Some(outer_type) = self.with_types(names, types, ctes, |tenv| static_type(left, tenv))
        else {
            return Ok(None);
        };
        if !types_compatible_for_lookup(&plan.col_type, &outer_type) {
            return Ok(None);
        }
        Ok(Some((plan, outer_type)))
    }

    /// Returns the lookup plan if `left IN (sq)` should look up values instead of scanning `sq`
    /// upfront for `outer_rows` rows, or if it already started doing so earlier in this statement.
    pub(super) fn prefers_in_lookup(
        &self,
        left: &Expr,
        sq: &Query,
        outer_schema: (&[(Option<String>, String)], &[DataType]),
        outer_rows: u64,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Option<(InAsExists, DataType)>> {
        let Some((plan, outer_type)) =
            self.in_lookup_plan_for_rows(left, sq, outer_schema, Some(outer_rows), params, ctes)?
        else {
            return Ok(None);
        };
        let already_started = self.has_subquery_entry(&plan.query);
        if already_started || lookup_is_clearly_cheaper(outer_rows, plan.inner_scan_rows) {
            Ok(Some((plan, outer_type)))
        } else {
            Ok(None)
        }
    }

    /// Evaluate a top-level `WHERE` condition `left IN (sq)` (or `left = ANY (sq)`), using
    /// `eval_exists` when index lookup is clearly cheaper for `outer_rows` rows.
    pub(super) fn eval_in_where(
        &self,
        left: &Expr,
        sq: &Query,
        outer_rows: u64,
        env: &RowEnv<'_>,
        ctes: &CteMap,
    ) -> SqlResult<bool> {
        let plan = self.prefers_in_lookup(
            left,
            sq,
            (env.col_names, env.types),
            outer_rows,
            env.params,
            ctes,
        )?;
        let Some((plan, outer_type)) = plan else {
            let wanted = row_items(left)
                .iter()
                .map(|e| self.eval_expr_full(e, env, ctes))
                .collect::<SqlResult<Vec<_>>>()?;
            return Ok(self.is_in_subquery(&wanted, sq, env, ctes)? == Some(true));
        };
        let val = self.eval_expr_full(left, env, ctes)?;
        if val.is_null() {
            return Ok(false);
        }
        if !types_compatible_for_lookup(&plan.col_type, &val.data_type()) {
            return Ok(self.is_in_subquery(&[val], sq, env, ctes)? == Some(true));
        }
        let in_names = [(None, IN_OUTER_COL.to_string())];
        let in_values = [val];
        let in_types = [outer_type];
        let in_env = RowEnv {
            col_names: &in_names,
            values: &in_values,
            types: &in_types,
            params: env.params,
            active_branch: env.active_branch,
            outer: &[],
        };
        self.eval_exists(&plan.query, &in_env, ctes)
    }

    /// Is `expr` guaranteed not to fail for any row of `table`? Conditions that can error (division,
    /// non-constant casts, arbitrary functions) stay on the old set path so errors on unmatched rows
    /// are still reported.
    fn is_infallible_where(
        &self,
        expr: &Expr,
        table: &TableSchema,
        names: &[(Option<String>, String)],
        params: &[Value],
    ) -> bool {
        matches!(
            self.infallible_type(expr, table, names, params),
            Some(None | Some(DataType::Bool))
        )
    }

    /// `None` if `expr` might fail; `Some(None)` if it is infallible and NULL; `Some(Some(dt))` if
    /// it is infallible and produces values of type `dt` (or NULL).
    fn infallible_type(
        &self,
        expr: &Expr,
        table: &TableSchema,
        names: &[(Option<String>, String)],
        params: &[Value],
    ) -> Option<Option<DataType>> {
        let check = |e: &Expr| self.infallible_type(e, table, names, params);
        match expr {
            Expr::Literal(v) => Some((!v.is_null()).then(|| v.data_type())),
            Expr::Param(n) if *n >= 1 && *n <= params.len() => {
                let v = &params[*n - 1];
                Some((!v.is_null()).then(|| v.data_type()))
            }
            Expr::Identifier(_) | Expr::CompoundIdent(_) => {
                let col_idx = select::column_of(expr, names)?;
                let col = table.columns.get(col_idx)?;
                col.type_display
                    .is_none()
                    .then(|| Some(col.data_type.clone()))
            }
            Expr::Cast {
                expr: inner,
                data_type,
                type_name: None,
                ..
            } if is_const_or_param(inner) => {
                let v = eval_expr(expr, &RowEnv::empty(params, &self.branch)).ok()?;
                Some(Some(if v.is_null() {
                    data_type.clone()
                } else {
                    v.data_type()
                }))
            }
            Expr::IsNull { expr: inner, .. } => {
                check(inner)?;
                Some(Some(DataType::Bool))
            }
            Expr::Unary {
                op: UnaryOp::Not,
                expr: inner,
            } => {
                matches!(check(inner)?, None | Some(DataType::Bool)).then_some(Some(DataType::Bool))
            }
            Expr::Binary {
                left,
                op: BinaryOp::And | BinaryOp::Or,
                right,
            } => {
                let (lt, rt) = (check(left)?, check(right)?);
                (matches!(lt, None | Some(DataType::Bool))
                    && matches!(rt, None | Some(DataType::Bool)))
                .then_some(Some(DataType::Bool))
            }
            Expr::Binary {
                left,
                op:
                    BinaryOp::Eq
                    | BinaryOp::Neq
                    | BinaryOp::Lt
                    | BinaryOp::Lte
                    | BinaryOp::Gt
                    | BinaryOp::Gte,
                right,
            } => {
                let (lt, rt) = (check(left)?, check(right)?);
                types_infallibly_comparable(lt.as_ref(), rt.as_ref())
                    .then_some(Some(DataType::Bool))
            }
            Expr::Binary {
                left,
                op: BinaryOp::Like | BinaryOp::ILike | BinaryOp::NotLike | BinaryOp::NotILike,
                right,
            } => {
                let (lt, rt) = (check(left)?, check(right)?);
                if !matches!(lt, None | Some(DataType::Text))
                    || !matches!(rt, None | Some(DataType::Text))
                    || !is_const_or_param(right)
                {
                    return None;
                }
                let pat = eval_expr(right, &RowEnv::empty(params, &self.branch)).ok()?;
                if let Value::Text(s) = pat
                    && s.bytes().rev().take_while(|&b| b == b'\\').count() % 2 == 1
                {
                    return None;
                }
                Some(Some(DataType::Bool))
            }
            Expr::Between {
                expr: mid,
                low,
                high,
                ..
            } => {
                let (mt, lt, ht) = (check(mid)?, check(low)?, check(high)?);
                (types_infallibly_comparable(mt.as_ref(), lt.as_ref())
                    && types_infallibly_comparable(mt.as_ref(), ht.as_ref()))
                .then_some(Some(DataType::Bool))
            }
            Expr::InList {
                expr: left, list, ..
            } => {
                let lt = check(left)?;
                for item in list {
                    let it = check(item)?;
                    if !types_infallibly_comparable(lt.as_ref(), it.as_ref()) {
                        return None;
                    }
                }
                Some(Some(DataType::Bool))
            }
            Expr::Function {
                name,
                args,
                distinct: false,
                over: None,
                filter: None,
                order_by,
                function_id: None,
            } if order_by.is_empty() => match (name.to_ascii_lowercase().as_str(), args.as_slice())
            {
                ("length" | "char_length" | "character_length" | "octet_length", [a]) => {
                    matches!(check(a)?, None | Some(DataType::Text | DataType::Bytea))
                        .then_some(Some(DataType::Int8))
                }
                ("lower" | "upper", [a]) => {
                    matches!(check(a)?, None | Some(DataType::Text)).then_some(Some(DataType::Text))
                }
                ("trim" | "btrim" | "ltrim" | "rtrim", [a]) => {
                    matches!(check(a)?, None | Some(DataType::Text)).then_some(Some(DataType::Text))
                }
                ("trim" | "btrim" | "ltrim" | "rtrim", [a, b]) => {
                    let (ta, tb) = (check(a)?, check(b)?);
                    (matches!(ta, None | Some(DataType::Text))
                        && matches!(tb, None | Some(DataType::Text)))
                    .then_some(Some(DataType::Text))
                }
                ("starts_with", [a, b]) => {
                    let (ta, tb) = (check(a)?, check(b)?);
                    (matches!(ta, None | Some(DataType::Text))
                        && matches!(tb, None | Some(DataType::Text)))
                    .then_some(Some(DataType::Bool))
                }
                ("__kvist_distinct_from" | "__kvist_not_distinct_from", [a, b]) => {
                    let (ta, tb) = (check(a)?, check(b)?);
                    types_infallibly_comparable(ta.as_ref(), tb.as_ref())
                        .then_some(Some(DataType::Bool))
                }
                ("nullif", [a, b]) => {
                    let (ta, tb) = (check(a)?, check(b)?);
                    types_infallibly_comparable(ta.as_ref(), tb.as_ref()).then_some(ta)
                }
                ("coalesce", args) if !args.is_empty() => {
                    let mut common: Option<DataType> = None;
                    for a in args {
                        if let Some(t) = check(a)? {
                            if let Some(c) = &common {
                                if !types_infallibly_comparable(Some(c), Some(&t)) {
                                    return None;
                                }
                            } else {
                                common = Some(t);
                            }
                        }
                    }
                    Some(common)
                }
                _ => None,
            },
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::parallel_filter::FOUND;
    use super::*;
    use kvist_store::{SimIo, StoreConfig, SystemClock};

    fn session() -> Session {
        let io = || Arc::new(SimIo::new());
        let config = StoreConfig::default();
        let store = KvistStore::open_with_io(io(), io(), Arc::new(SystemClock), config).unwrap();
        Session::new(store, "main")
    }

    /// Few outer rows against a large indexed inner table look values up without scanning the
    /// inner table. Covers PK, composite PK, secondary index, composite index, `= ANY`, `UPDATE`,
    /// `DELETE`, inner `WHERE`, and colliding table/column names.
    #[test]
    fn few_outer_rows_look_up_large_indexed_list() {
        let mut s = session();
        s.execute_sql(
            "CREATE TABLE small (id INT PRIMARY KEY, order_id INT, x TEXT);
             INSERT INTO small SELECT g, g * 50, 'x' FROM generate_series(1, 30) g;
             INSERT INTO small VALUES (31, NULL, 'x'), (32, 999999, 'x');
             CREATE TABLE marks (id INT PRIMARY KEY, order_id INT, kind TEXT);
             INSERT INTO marks SELECT g, g, CASE WHEN g % 10 = 0 THEN 'rare' ELSE 'common' END
             FROM generate_series(1, 20000) g;
             CREATE INDEX ON marks (order_id);
             CREATE TABLE comp_pk (order_id INT, seq INT, kind TEXT, PRIMARY KEY (order_id, seq));
             INSERT INTO comp_pk SELECT g, 1, 'common' FROM generate_series(1, 20000) g;
             CREATE TABLE comp_idx (id INT PRIMARY KEY, order_id INT, extra INT);
             INSERT INTO comp_idx SELECT g, g, g % 5 FROM generate_series(1, 20000) g;
             CREATE INDEX ON comp_idx (order_id, extra)",
        )
        .unwrap();
        let marks_id = s.load_table_cached("marks").unwrap().unwrap().id;
        let comp_pk_id = s.load_table_cached("comp_pk").unwrap().unwrap().id;
        let comp_idx_id = s.load_table_cached("comp_idx").unwrap().unwrap().id;

        for (sql, inner_id, want) in [
            (
                "SELECT count(*) FROM small t WHERE t.order_id IN (SELECT k.order_id FROM marks k)",
                marks_id,
                30,
            ),
            (
                "SELECT count(*) FROM small t WHERE t.order_id = ANY (SELECT k.order_id FROM marks k)",
                marks_id,
                30,
            ),
            (
                "SELECT count(*) FROM small t WHERE t.order_id IN (SELECT k.id FROM marks k)",
                marks_id,
                30,
            ),
            (
                "SELECT count(*) FROM small t WHERE t.order_id IN (SELECT k.order_id FROM marks k WHERE length(k.kind) > 4)",
                marks_id,
                0,
            ),
            (
                "SELECT count(*) FROM small t WHERE t.order_id IN (SELECT k.order_id FROM marks k WHERE k.kind LIKE 'r%')",
                marks_id,
                30,
            ),
            (
                "SELECT count(*) FROM small t WHERE t.order_id IN (SELECT c.order_id FROM comp_pk c)",
                comp_pk_id,
                30,
            ),
            (
                "SELECT count(*) FROM small t WHERE t.order_id IN (SELECT c.order_id FROM comp_idx c)",
                comp_idx_id,
                30,
            ),
            // Same table and column name on both sides: inner `order_id` must not shadow outer.
            (
                "SELECT count(*) FROM marks WHERE id <= 25 AND order_id IN (SELECT order_id FROM marks WHERE kind = 'rare')",
                marks_id,
                2,
            ),
        ] {
            subquery::READS.take();
            let res = s.execute_sql(sql).unwrap();
            assert_eq!(res[0].rows[0][0], Value::Int64(want), "{sql}");
            let (index_rows, scanned) = subquery::READS.take();
            assert!(
                !scanned.contains(&inner_id),
                "{sql}: inner table was full-scanned ({scanned:?})"
            );
            assert!(index_rows <= 64, "{sql}: read {index_rows} index rows");
        }

        // UPDATE and DELETE also look up instead of scanning `marks`.
        for sql in [
            "BEGIN; UPDATE small SET x = 'y' WHERE order_id IN (SELECT order_id FROM marks); ROLLBACK",
            "BEGIN; DELETE FROM small WHERE order_id IN (SELECT order_id FROM marks); ROLLBACK",
        ] {
            subquery::READS.take();
            s.execute_sql(sql).unwrap();
            let (_, scanned) = subquery::READS.take();
            assert!(!scanned.contains(&marks_id), "{sql}: scanned {scanned:?}");
        }
    }

    /// `plan_known_keys` must not scan a large inner table when the outer table is small,
    /// but must still run a small list early to look up keys of a large outer table.
    #[test]
    fn known_keys_respects_outer_vs_inner_cost() {
        let mut s = session();
        s.execute_sql(
            "CREATE TABLE small (id INT PRIMARY KEY);
             INSERT INTO small SELECT generate_series(1, 30);
             CREATE TABLE big (id INT PRIMARY KEY, org_id INT, pad TEXT);
             INSERT INTO big SELECT g, 1 + g % 100, 'p' FROM generate_series(1, 20000) g;
             CREATE INDEX ON big (org_id, id);
             CREATE TABLE small_list (id INT PRIMARY KEY, v INT);
             INSERT INTO small_list SELECT g, g * 50 FROM generate_series(1, 80) g;
             CREATE INDEX ON small_list (v)",
        )
        .unwrap();
        let big_id = s.load_table_cached("big").unwrap().unwrap().id;
        let list_id = s.load_table_cached("small_list").unwrap().unwrap().id;

        // Small outer PK against large indexed inner: inner must NOT be scanned by known_keys.
        subquery::READS.take();
        let res = s
            .execute_sql("SELECT count(*) FROM small t WHERE t.id IN (SELECT o.org_id FROM big o)")
            .unwrap();
        assert_eq!(res[0].rows[0][0], Value::Int64(30));
        let (_, scanned) = subquery::READS.take();
        assert!(!scanned.contains(&big_id), "scanned {scanned:?}");

        // Large outer PK against small indexed list (Case 4): list runs early, outer is NOT scanned.
        subquery::READS.take();
        let res = s
            .execute_sql("SELECT count(*) FROM big o WHERE o.id IN (SELECT l.v FROM small_list l)")
            .unwrap();
        assert_eq!(res[0].rows[0][0], Value::Int64(80));
        let (_, scanned) = subquery::READS.take();
        assert!(
            scanned.contains(&list_id),
            "expected list scan: {scanned:?}"
        );
        assert!(
            !scanned.contains(&big_id),
            "large outer table should use known_keys lookup: {scanned:?}"
        );
    }

    /// Prior selective filters defer `IN` to lookup; broad filters or many outer rows keep the
    /// parallel hash-set path; selective indexed inner WHERE builds the small set.
    #[test]
    fn cost_threshold_keeps_set_when_cheaper() {
        let mut s = session();
        s.execute_sql(
            "CREATE TABLE outer_t (id INT PRIMARY KEY, n INT);
             INSERT INTO outer_t SELECT g, g FROM generate_series(1, 2000) g;
             CREATE TABLE big (id INT PRIMARY KEY, n INT, tag TEXT);
             INSERT INTO big SELECT g, g, CASE WHEN g <= 10 THEN 'rare' ELSE 'common' END
             FROM generate_series(1, 25000) g;
             CREATE INDEX ON big (n);
             CREATE INDEX ON big (tag)",
        )
        .unwrap();
        let big_id = s.load_table_cached("big").unwrap().unwrap().id;

        // Selective prior filter (non-indexed) -> defers IN to lookup, 0 full scans of `big`.
        subquery::READS.take();
        let res = s
            .execute_sql(
                "SELECT count(*) FROM outer_t WHERE abs(n) <= 5 AND n IN (SELECT n FROM big)",
            )
            .unwrap();
        assert_eq!(res[0].rows[0][0], Value::Int64(5));
        assert!(!subquery::READS.take().1.contains(&big_id));

        // Many outer rows (2,000 * 80 > 25,000) -> stays on set + parallel filter.
        FOUND.take();
        subquery::READS.take();
        let res = s
            .execute_sql("SELECT count(*) FROM outer_t WHERE n IN (SELECT n FROM big)")
            .unwrap();
        assert_eq!(res[0].rows[0][0], Value::Int64(2000));
        assert!(subquery::READS.take().1.contains(&big_id));
        assert!(!FOUND.take().is_empty());

        // Broad prior filter -> stays on set + parallel filter.
        subquery::READS.take();
        let res = s
            .execute_sql(
                "SELECT count(*) FROM outer_t WHERE abs(n) <= 1500 AND n IN (SELECT n FROM big)",
            )
            .unwrap();
        assert_eq!(res[0].rows[0][0], Value::Int64(1500));
        assert!(subquery::READS.take().1.contains(&big_id));

        // Selective indexed inner WHERE (`tag = 'rare'`, 10 rows) -> rough_cost is small -> set.
        subquery::READS.take();
        let res = s
            .execute_sql(
                "SELECT count(*) FROM outer_t WHERE id <= 20 AND n IN (SELECT n FROM big WHERE tag = 'rare')",
            )
            .unwrap();
        assert_eq!(res[0].rows[0][0], Value::Int64(10));
        let (index_rows, scanned) = subquery::READS.take();
        assert!(!scanned.contains(&big_id));
        // 10 rows via `tag` index (plus up to 20 outer PK rows), not 20 separate lookups on `big(n)` + `tag`.
        assert!(index_rows <= 40, "index_rows={index_rows}");
    }

    /// Heavy duplicate inner WHERE and repeated uses of the same list in one statement accumulate
    /// work and switch to `HashedExists`.
    #[test]
    fn high_work_and_multi_use_switch_to_set() {
        let mut s = session();
        s.execute_sql(
            "CREATE TABLE small (id INT PRIMARY KEY, n INT);
             INSERT INTO small SELECT g, g FROM generate_series(1, 50) g;
             CREATE TABLE dupes (id INT PRIMARY KEY, n INT, flag TEXT);
             INSERT INTO dupes SELECT g, 1 + g % 50, 'no' FROM generate_series(1, 10000) g;
             CREATE INDEX ON dupes (n);
             CREATE TABLE loops (id INT PRIMARY KEY);
             INSERT INTO loops SELECT generate_series(1, 60)",
        )
        .unwrap();
        let dupes_id = s.load_table_cached("dupes").unwrap().unwrap().id;

        // Each outer key has 200 duplicates that fail `flag = 'yes'`: will_read switches to set.
        subquery::READS.take();
        let res = s
            .execute_sql(
                "SELECT count(*) FROM small WHERE n IN (SELECT n FROM dupes WHERE flag = 'yes')",
            )
            .unwrap();
        assert_eq!(res[0].rows[0][0], Value::Int64(0));
        let (index_rows, scanned) = subquery::READS.take();
        assert_eq!(
            scanned.iter().filter(|id| **id == dupes_id).count(),
            1,
            "should switch to one scan of dupes"
        );
        assert!(index_rows < 2000, "switched too late: {index_rows}");

        // Same subquery evaluated 60 times across a statement: work accumulates and switches once.
        subquery::READS.take();
        let res = s
            .execute_sql(
                "SELECT sum((SELECT count(*) FROM small WHERE small.id + 0 <= 15 AND small.n IN (SELECT d.n FROM dupes d) AND small.id + 0 > l.id - 100)) FROM loops l",
            )
            .unwrap();
        assert_eq!(res[0].rows[0][0], Value::Int64(900));
        let (index_rows, scanned) = subquery::READS.take();
        assert_eq!(
            scanned.iter().filter(|id| **id == dupes_id).count(),
            1,
            "multi-use should switch to set once: {scanned:?}"
        );
        // 10,000 rows / 20 per lookup = 500 lookups before switching to set (vs 900 if reset).
        assert!(index_rows <= 520, "work reset between uses: {index_rows}");
    }

    /// Partial indexes only qualify when `partial_index::lists_all` proves the inner WHERE implies
    /// the index predicate; expression indexes, `NOT IN`, `OR`, and erroring inner WHERE stay on
    /// the old way.
    #[test]
    fn partial_expression_and_fallible_where_behave_correctly() {
        let mut s = session();
        s.execute_sql(
            "CREATE TABLE small (id INT PRIMARY KEY, n INT);
             INSERT INTO small SELECT g, g FROM generate_series(1, 10) g;
             CREATE TABLE p (id INT PRIMARY KEY, n INT, active BOOL, txt TEXT);
             INSERT INTO p SELECT g, g, g % 2 = 0, CASE WHEN g = 4500 THEN 'bad' ELSE '1' END
             FROM generate_series(1, 5000) g;
             CREATE INDEX p_active ON p (n) WHERE active = true;
             CREATE TABLE e (id INT PRIMARY KEY, n INT);
             INSERT INTO e SELECT g, g FROM generate_series(1, 5000) g;
             CREATE INDEX e_expr ON e ((n + 0))",
        )
        .unwrap();
        let p_id = s.load_table_cached("p").unwrap().unwrap().id;
        let e_id = s.load_table_cached("e").unwrap().unwrap().id;

        // Partial index predicate IS implied -> lookup (0 full scans).
        subquery::READS.take();
        let res = s
            .execute_sql(
                "SELECT count(*) FROM small WHERE n IN (SELECT n FROM p WHERE active = true)",
            )
            .unwrap();
        assert_eq!(res[0].rows[0][0], Value::Int64(5));
        assert!(!subquery::READS.take().1.contains(&p_id));

        // Partial index predicate NOT implied -> old set path (scans `p`, finds all 10).
        subquery::READS.take();
        let res = s
            .execute_sql("SELECT count(*) FROM small WHERE n IN (SELECT n FROM p)")
            .unwrap();
        assert_eq!(res[0].rows[0][0], Value::Int64(10));
        assert!(subquery::READS.take().1.contains(&p_id));

        // Expression index -> old set path (scans `e`).
        subquery::READS.take();
        let res = s
            .execute_sql("SELECT count(*) FROM small WHERE n IN (SELECT n FROM e)")
            .unwrap();
        assert_eq!(res[0].rows[0][0], Value::Int64(10));
        assert!(subquery::READS.take().1.contains(&e_id));

        // Inner WHERE that can error on an unmatched row (row 4500) -> old set path, still errors!
        for sql in [
            "SELECT count(*) FROM small WHERE n IN (SELECT n FROM p WHERE active = true AND 1 / (id - 4500) < 2)",
            "SELECT count(*) FROM small WHERE n IN (SELECT n FROM p WHERE active = true AND txt::int > 0)",
        ] {
            assert!(s.execute_sql(sql).is_err(), "expected error for {sql}");
        }
    }

    /// Streamed `UPDATE` / `DELETE` on a large table where `counts` is false (e.g. a non-parallel
    /// condition or two subqueries) must not treat `candidates.len() == 0` as 0 outer rows.
    #[test]
    fn streamed_update_and_delete_on_large_table_use_set_not_lookups() {
        let mut s = session();
        s.execute_sql(
            "CREATE TABLE big (id INT PRIMARY KEY, n INT, m INT, x TEXT);
             INSERT INTO big SELECT g, g % 500, g % 500, 'a' FROM generate_series(1, 2000) g;
             CREATE TABLE big2 (id INT PRIMARY KEY, n INT);
             INSERT INTO big2 SELECT g, g FROM generate_series(1, 10000) g;
             CREATE INDEX ON big2 (n)",
        )
        .unwrap();
        let big2_id = s.load_table_cached("big2").unwrap().unwrap().id;

        for sql in [
            "BEGIN; UPDATE big SET x = 'b' WHERE random() >= 0 AND n IN (SELECT n FROM big2); ROLLBACK",
            "BEGIN; DELETE FROM big WHERE random() >= 0 AND n IN (SELECT n FROM big2); ROLLBACK",
            "BEGIN; UPDATE big SET x = 'b' WHERE n IN (SELECT n FROM big2) AND m IN (SELECT n FROM big2) AND random() >= 0; ROLLBACK",
            "BEGIN; DELETE FROM big WHERE n IN (SELECT n FROM big2) AND m IN (SELECT n FROM big2) AND random() >= 0; ROLLBACK",
        ] {
            subquery::READS.take();
            s.execute_sql(sql).unwrap();
            let (index_rows, scanned) = subquery::READS.take();
            assert_eq!(
                index_rows, 0,
                "{sql}: large streamed write did {index_rows} index lookups instead of using set"
            );
            assert!(
                scanned.contains(&big2_id),
                "{sql}: expected full scan of big2 for set: {scanned:?}"
            );
        }
    }

    /// Float/numeric/int8 boundary equalities match PostgreSQL 18 and the usual path.
    #[test]
    fn float_precision_boundary_cases() {
        let mut s = session();
        s.execute_sql(
            "CREATE TABLE small (id INT PRIMARY KEY, num NUMERIC, f4 FLOAT4, f8 FLOAT8);
             INSERT INTO small VALUES
                 (1, 0.1, 0.1, 9007199254740992),
                 (2, 0.2, 0.2, 9007199254740996);
             CREATE TABLE big (id INT PRIMARY KEY, f8 FLOAT8, i8 BIGINT);
             INSERT INTO big SELECT g, g::float8, g FROM generate_series(1, 5000) g;
             INSERT INTO big VALUES (5001, 0.1, 9007199254740993);
             CREATE INDEX ON big (f8);
             CREATE INDEX ON big (i8)",
        )
        .unwrap();

        for cond in [
            // NUMERIC 0.1 against FLOAT8 0.1.
            "num IN (SELECT f8 FROM big)",
            // FLOAT4 0.1 against FLOAT8 0.1.
            "f4 IN (SELECT f8 FROM big)",
            // FLOAT8 2^53 against INT8 (2^53 + 1).
            "f8 IN (SELECT i8 FROM big)",
        ] {
            let new_sql = format!("SELECT id FROM small WHERE {cond} ORDER BY id");
            let old_sql = format!(
                "SELECT id FROM small WHERE random() >= 0 AND ({cond} OR false) ORDER BY id"
            );
            let got: Vec<Value> = s.execute_sql(&new_sql).unwrap()[0]
                .rows
                .iter()
                .map(|r| r[0].clone())
                .collect();
            let old: Vec<Value> = s.execute_sql(&old_sql).unwrap()[0]
                .rows
                .iter()
                .map(|r| r[0].clone())
                .collect();
            assert_eq!(got, old, "{new_sql} vs {old_sql}");
            assert_eq!(got, vec![Value::Int64(1)], "{new_sql}");
        }
    }

    struct Rng(u64);

    impl Rng {
        fn below(&mut self, n: usize) -> usize {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            (self.0 >> 11) as usize % n
        }

        fn pick<'a>(&mut self, of: &[&'a str]) -> &'a str {
            of[self.below(of.len())]
        }
    }

    fn outcome(s: &mut Session, sql: &str) -> String {
        match s.execute_sql(sql) {
            Ok(res) => format!("{:?}", res.last().unwrap().rows),
            Err(e) => format!("{} {e}", e.sqlstate()),
        }
    }

    fn run_random_comparison(seed: u64, rounds: usize) {
        let mut s = session();
        s.execute_sql(
            "CREATE TABLE small (
                 id INT PRIMARY KEY, i4 INT4, i8 BIGINT, num NUMERIC, f4 FLOAT4, f8 FLOAT8,
                 txt TEXT, u UUID, extra INT
             );
             INSERT INTO small SELECT g,
                 CASE WHEN g % 7 = 0 THEN NULL WHEN g % 5 = 0 THEN 1 ELSE g % 25 END,
                 CASE WHEN g = 1 THEN 9007199254740993 WHEN g % 8 = 0 THEN NULL ELSE g % 25 END,
                 CASE WHEN g = 2 THEN 0.1 WHEN g % 9 = 0 THEN NULL ELSE (g % 20)::numeric / 2 END,
                 CASE WHEN g = 2 THEN 0.1 WHEN g % 10 = 0 THEN NULL WHEN g = 3 THEN -0.0 ELSE (g % 20)::float4 END,
                 CASE WHEN g = 1 THEN 9007199254740992 WHEN g = 2 THEN 0.1 WHEN g = 3 THEN -0.0 WHEN g = 4 THEN 'NaN' WHEN g % 11 = 0 THEN NULL ELSE (g % 20)::float8 END,
                 CASE WHEN g % 6 = 0 THEN NULL ELSE (ARRAY['a', 'A', 'åäö', 'é ', ''])[1 + g % 5] || (g % 4) END,
                 CASE WHEN g % 7 = 1 THEN NULL ELSE ('00000000-0000-0000-0000-' || lpad((1 + g % 15)::text, 12, '0'))::uuid END,
                 CASE WHEN g % 4 = 0 THEN NULL ELSE g % 10 END
             FROM generate_series(1, 35) g;
             CREATE TABLE big (
                 id INT PRIMARY KEY, i4 INT4, i8 BIGINT, num NUMERIC, f8 FLOAT8,
                 txt TEXT, u UUID, tag TEXT, extra INT
             );
             INSERT INTO big SELECT g,
                 CASE WHEN g % 40 = 0 THEN NULL ELSE g % 400 END,
                 CASE WHEN g = 10 THEN 9007199254740993 WHEN g % 45 = 0 THEN NULL ELSE g % 400 END,
                 CASE WHEN g = 11 THEN 0.1 WHEN g % 50 = 0 THEN NULL ELSE (g % 400)::numeric / 2 END,
                 CASE WHEN g = 11 THEN 0.1 WHEN g = 12 THEN 0.0 WHEN g = 13 THEN 'NaN' WHEN g % 55 = 0 THEN NULL ELSE (g % 400)::float8 END,
                 CASE WHEN g % 35 = 0 THEN NULL ELSE (ARRAY['a', 'A', 'åäö', 'é ', ''])[1 + g % 5] || (g % 80) END,
                 CASE WHEN g % 30 = 0 THEN NULL ELSE ('00000000-0000-0000-0000-' || lpad((1 + g % 400)::text, 12, '0'))::uuid END,
                 CASE WHEN g % 3 = 0 THEN 'a' WHEN g % 3 = 1 THEN 'ab' ELSE 'z' END,
                 CASE WHEN g % 10 = 0 THEN NULL ELSE g % 60 END
             FROM generate_series(1, 5000) g;
             CREATE INDEX ON big (i4);
             CREATE INDEX ON big (i8, extra);
             CREATE INDEX ON big (num);
             CREATE INDEX ON big (f8);
             CREATE INDEX ON big (txt DESC);
             CREATE INDEX ON big (u);
             CREATE TABLE big_p (id INT PRIMARY KEY, i4 INT4, tag TEXT, extra INT);
             INSERT INTO big_p SELECT id, i4, tag, extra FROM big;
             CREATE INDEX big_p_a ON big_p (i4) WHERE tag = 'a'",
        )
        .unwrap();
        let big_id = s.load_table_cached("big").unwrap().unwrap().id;
        let big_p_id = s.load_table_cached("big_p").unwrap().unwrap().id;

        let mut rng = Rng(seed);
        let mut used_lookup = 0usize;
        let pairs: &[(&str, &str, &str)] = &[
            ("o.i4", "b.i4", "big"),
            ("o.i4", "b.i8", "big"),
            ("o.i8", "b.i4", "big"),
            ("o.num", "b.i4", "big"),
            ("o.num", "b.num", "big"),
            ("o.num", "b.f8", "big"),
            ("o.f4", "b.f8", "big"),
            ("o.f8", "b.f8", "big"),
            ("o.f8", "b.i8", "big"),
            ("o.txt", "b.txt", "big"),
            ("o.u", "b.u", "big"),
            ("o.i4", "b.i4", "big_p"),
        ];
        let inner_wheres = [
            "",
            "WHERE b.tag = 'a'",
            "WHERE length(b.tag) > 1",
            "WHERE lower(b.tag) = 'a'",
            "WHERE b.tag LIKE 'a%'",
            "WHERE b.tag ILIKE '%b'",
            "WHERE b.tag IN ('a', 'ab')",
            "WHERE b.extra BETWEEN 1 AND 30",
            "WHERE b.extra IS NOT NULL AND b.tag <> 'z'",
            "WHERE coalesce(b.tag, 'a') = 'a'",
            "WHERE nullif(b.extra, 0) IS NOT NULL",
            "WHERE starts_with(b.tag, 'a')",
        ];
        let outer_filters = [
            "",
            "o.id % 3 <> 0",
            "o.id > 5",
            "o.extra IS NOT NULL",
            "o.id <= 25",
        ];

        for round in 0..rounds {
            let in_tx = round % 4 == 3;
            if in_tx {
                s.execute_sql(
                    "BEGIN;
                     DELETE FROM big WHERE id % 200 = 0;
                     INSERT INTO big VALUES (6001, 2, 2, 0.1, 0.1, 'åäö2', '00000000-0000-0000-0000-000000000002', 'a', 5);
                     UPDATE big SET tag = 'a' WHERE id % 250 = 1;
                     DELETE FROM small WHERE id = 35;
                     INSERT INTO small VALUES (36, 2, 9007199254740993, 0.1, 0.1, 9007199254740992, 'åäö2', '00000000-0000-0000-0000-000000000002', 5);
                     UPDATE small SET i4 = NULL WHERE id = 34",
                )
                .unwrap();
            }
            let &(left, right, inner_tbl) = &pairs[rng.below(pairs.len())];
            let inner_id = if inner_tbl == "big" { big_id } else { big_p_id };
            let inner_w = rng.pick(&inner_wheres);
            let op = rng.pick(&["IN", "= ANY"]);
            let in_cond = format!("{left} {op} (SELECT {right} FROM {inner_tbl} b {inner_w})");
            let before = rng.pick(&outer_filters);
            let after = rng.pick(&outer_filters);
            let mut parts = Vec::new();
            if !before.is_empty() {
                parts.push(before.to_string());
            }
            parts.push(in_cond.clone());
            if !after.is_empty() {
                parts.push(after.to_string());
            }
            let cond = parts.join(" AND ");
            let mut old_parts = vec!["random() >= 0".to_string()];
            if !before.is_empty() {
                old_parts.push(before.to_string());
            }
            old_parts.push(format!("({in_cond} OR false)"));
            if !after.is_empty() {
                old_parts.push(after.to_string());
            }
            let old_cond = old_parts.join(" AND ");

            let kind = rng.below(6);
            let (new_sql, old_sql, wraps_tx) = match kind {
                0 => (
                    format!("SELECT o.id FROM small o WHERE {cond} ORDER BY o.id"),
                    format!("SELECT o.id FROM small o WHERE {old_cond} ORDER BY o.id"),
                    false,
                ),
                1 => (
                    format!("SELECT o.id FROM small o WHERE {cond} ORDER BY o.id LIMIT 7"),
                    format!("SELECT o.id FROM small o WHERE {old_cond} ORDER BY o.id LIMIT 7"),
                    false,
                ),
                2 => (
                    format!(
                        "SELECT count(*) FROM (SELECT o.id FROM small o WHERE {cond} ORDER BY o.id LIMIT 5) x"
                    ),
                    format!(
                        "SELECT count(*) FROM (SELECT o.id FROM small o WHERE {old_cond} ORDER BY o.id LIMIT 5) x"
                    ),
                    false,
                ),
                3 => (
                    format!(
                        "SELECT o.id, j.id FROM small o JOIN small j ON j.id = o.id WHERE {cond} ORDER BY o.id"
                    ),
                    format!(
                        "SELECT o.id, j.id FROM small o JOIN small j ON j.id = o.id WHERE {old_cond} ORDER BY o.id"
                    ),
                    false,
                ),
                4 => (
                    format!(
                        "UPDATE small o SET extra = coalesce(extra, 0) + 1 WHERE {cond} RETURNING o.id"
                    ),
                    format!(
                        "UPDATE small o SET extra = coalesce(extra, 0) + 1 WHERE {old_cond} RETURNING o.id"
                    ),
                    true,
                ),
                _ => (
                    format!("DELETE FROM small o WHERE {cond} RETURNING o.id"),
                    format!("DELETE FROM small o WHERE {old_cond} RETURNING o.id"),
                    true,
                ),
            };

            let run_one = |s: &mut Session, sql: &str| -> (String, Vec<u32>) {
                if wraps_tx {
                    s.execute_sql(if in_tx { "SAVEPOINT sp" } else { "BEGIN" })
                        .unwrap();
                }
                subquery::READS.take();
                let out = outcome(s, sql);
                let scanned = subquery::READS.take().1;
                if wraps_tx {
                    s.execute_sql(if in_tx {
                        "ROLLBACK TO SAVEPOINT sp; RELEASE SAVEPOINT sp"
                    } else {
                        "ROLLBACK"
                    })
                    .unwrap();
                }
                (out, scanned)
            };

            let (got, scanned) = run_one(&mut s, &new_sql);
            let (want, _) = run_one(&mut s, &old_sql);
            assert_eq!(got, want, "round {round}: {new_sql}");
            if !scanned.contains(&inner_id) {
                used_lookup += 1;
            }
            if in_tx {
                s.execute_sql("ROLLBACK").unwrap();
            }
        }
        assert!(
            used_lookup * 3 >= rounds,
            "new lookup path used in only {used_lookup}/{rounds} rounds"
        );
    }

    #[test]
    fn random_queries_match_usual_path_1() {
        run_random_comparison(0x517c_c1b7_2722_0a95, 45);
    }

    #[test]
    fn random_queries_match_usual_path_2() {
        run_random_comparison(0xa5a3_564e_27f8_862d, 45);
    }
}
