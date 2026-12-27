//! Joins on expressions, such as `a.id = b.name::int`. What each side computes becomes a column of
//! its rows while the join runs, so that equal values are looked up as those of real columns are.

use super::levels::for_each_column;
use super::select::{Bindings, column_of};
use super::*;
use crate::typing::static_type;

/// Which of `tables` has all columns of `expr`? `None` if it has no column, if a name could mean one
/// of several tables, or if it matters how often or when `expr` runs.
pub(super) fn only_table(expr: &Expr, tables: &[&Bindings]) -> Option<usize> {
    if contains_volatile(expr) || contains_subquery(expr) {
        return None;
    }
    let mut found = None;
    let mut is_only = true;
    for_each_column(expr, &mut |table, name| {
        let is_column = |(t, c): &(Option<String>, String)| {
            let is_table =
                |table: &str| t.as_deref().is_some_and(|t| t.eq_ignore_ascii_case(table));
            c.eq_ignore_ascii_case(name) && table.is_none_or(is_table)
        };
        let mut owners = (0..tables.len()).filter(|t| tables[*t].iter().any(is_column));
        let owner = owners.next().filter(|_| owners.next().is_none());
        is_only &= owner.is_some() && (found.is_none() || found == owner);
        found = owner;
    });
    found.filter(|_| is_only)
}

/// The two sides of an `=` between two of `tables`, each after its table and in their order.
pub(super) fn equal_sides<'e>(
    condition: &'e Expr,
    tables: &[&Bindings],
) -> Option<[(usize, &'e Expr); 2]> {
    let Expr::Binary {
        left,
        op: BinaryOp::Eq,
        right,
    } = condition
    else {
        return None;
    };
    let (a, b) = (only_table(left, tables)?, only_table(right, tables)?);
    match a.cmp(&b) {
        Ordering::Less => Some([(a, left), (b, right)]),
        Ordering::Greater => Some([(b, right), (a, left)]),
        Ordering::Equal => None,
    }
}

/// Is one of a few values in most rows of both sides, for each of `keys`? A join on these tries many
/// pairs of rows.
fn have_few_values(keys: &[JoinKey], left: &[Vec<Value>], right: &[Vec<Value>]) -> bool {
    const SAMPLE: usize = 500;
    let has_few = |rows: &[Vec<Value>], column: usize| {
        let sample = rows.iter().step_by(rows.len().div_ceil(SAMPLE).max(1));
        let count = sample.len();
        let values: HashSet<_> = sample
            .map(|row| HashableValue::from_value(&row[column]))
            .collect();
        count >= SAMPLE / 5 && values.len() < count / 2
    };
    (keys.iter()).all(|(l, r, _)| has_few(left, *l) && has_few(right, *r))
}

/// The index of a table and that of one of its columns.
type TableColumn = (usize, usize);

/// What `WHERE` tells about a join.
#[derive(Default)]
pub(super) struct WhereOfJoin<'a> {
    pub keys: Vec<JoinKey>,
    pub conditions: &'a [&'a Expr],
    /// Is every row that does not meet a condition left out?
    pub drop_rows: bool,
    /// The conditions that may become keys, if they compare the two sides.
    pub equal: Vec<usize>,
    /// Which conditions need no further check.
    pub used: &'a mut [bool],
    /// How many rows are enough, and the joins that follow.
    pub limit: (JoinLimit, &'a [Join]),
    /// The join after this one, if both may trade places.
    pub next: Option<NextJoin<'a>>,
}

/// How many columns were added to the end of each side of a join, and a row of one of the sides (0 or
/// 1) for which an expression fails.
#[derive(Default)]
pub(super) struct AddedKeys {
    pub columns: [usize; 2],
    pub failed: Option<(usize, usize)>,
}

impl AddedKeys {
    pub fn is_empty(&self) -> bool {
        self.columns == [0, 0] && self.failed.is_none()
    }

    /// Remove the columns from the joined rows. The left side has `left_width` columns.
    pub fn remove(&self, (names, types, rows): &mut Relation, left_width: usize) {
        let [left, right] = self.columns;
        if left + right == 0 {
            return;
        }
        let (added, end) = (left_width - left..left_width, names.len() - right);
        names.truncate(end);
        names.drain(added.clone());
        types.truncate(end);
        types.drain(added.clone());
        for row in rows {
            row.truncate(end);
            row.drain(added.clone());
        }
    }
}

impl Session {
    /// The value of `expr` for each of the rows, or the first row for which it fails. If that row does
    /// not meet one of `needed`, which are conditions on it alone, it has no match anyway: it gets NULL.
    pub(super) fn key_values(
        &self,
        expr: &Expr,
        (names, types, rows): (&Bindings, &[DataType], &[Vec<Value>]),
        needed: &[&Expr],
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Result<Vec<Value>, usize>> {
        let compiled = compile_expr(expr, names, params);
        let outer = self.outer();
        let mut conditions: Option<Vec<Cow<'_, Expr>>> = None;
        let mut values = Vec::with_capacity(rows.len());
        for (i, row) in rows.iter().enumerate() {
            self.interrupt.tick()?;
            let env = RowEnv {
                col_names: names,
                values: row,
                types,
                params,
                active_branch: &self.branch,
                outer: &outer,
            };
            let value = match &compiled {
                Some(c) => c.eval_val(row),
                None => self.eval_expr_full(expr, &env, ctes),
            };
            if let Err(e) = value {
                self.if_retry_may_help(e)?;
            } else {
                values.push(value?);
                continue;
            }
            let conditions = conditions.get_or_insert_with(|| {
                (needed.iter())
                    .filter_map(|c| self.resolve_condition(c, "WHERE", names, types, ctes).ok())
                    .collect()
            });
            let fails = |c: &Cow<'_, Expr>| {
                let value = self.eval_expr_full(c, &env, ctes);
                matches!(value.and_then(|v| v.as_bool()), Ok(v) if v != Some(true))
            };
            if !conditions.iter().any(fails) {
                return Ok(Err(i));
            }
            values.push(Value::Null);
        }
        Ok(Ok(values))
    }

    /// The values that `conjuncts` want for a column of the table on the right side of a join, if they
    /// come from an expression on one table in `left`: after that column, as a table with one column.
    pub(super) fn computed_values(
        &self,
        left: &[Relation],
        conjuncts: &[&Expr],
        (names, types): (&Bindings, &[DataType]),
        max_rows: u64,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Vec<(usize, Relation)>> {
        let mut found = Vec::new();
        let tables: Vec<&Bindings> = (left.iter()).map(|t| &t.0[..]).chain([names]).collect();
        for condition in conjuncts {
            let Some([a, b]) = equal_sides(condition, &tables) else {
                continue;
            };
            let Some(column) = column_of(b.1, names).filter(|_| b.0 == left.len()) else {
                continue;
            };
            let (left_names, left_types, rows) = &left[a.0];
            if column_of(a.1, left_names).is_some() || rows.len() as u64 > max_rows {
                continue;
            }
            // How the side is computed can depend on the type of the other one.
            let both = [&left_names[..], names].concat();
            let both_types = [&left_types[..], types].concat();
            let condition = self.resolve_condition(condition, "WHERE", &both, &both_types, ctes);
            let sides = condition
                .as_ref()
                .ok()
                .and_then(|c| equal_sides(c, &[left_names, names]));
            let Some([(_, expr), _]) = sides else {
                continue;
            };
            let Some(data_type) =
                self.with_types(left_names, left_types, ctes, |env| static_type(expr, env))
            else {
                continue;
            };
            let from = (&left_names[..], &left_types[..], &rows[..]);
            if let Ok(values) = self.key_values(expr, from, &[], params, ctes)? {
                let rows = values.into_iter().map(|v| vec![v]).collect();
                found.push((column, (Vec::new(), vec![data_type], rows)));
            }
        }
        Ok(found)
    }

    /// Turn each of the conditions in `on` that compares an expression on the left side with one on the
    /// right into a key on columns with their values, and those of `where_`.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn add_computed_keys(
        &self,
        (left, right): (&mut Relation, &mut Relation),
        join_type: JoinType,
        on: &mut Vec<&Expr>,
        where_: &mut WhereOfJoin<'_>,
        keys: &mut Vec<JoinKey>,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<AddedKeys> {
        let mut added = AddedKeys::default();
        // Without a pair of rows, nothing may fail.
        if left.2.is_empty() || right.2.is_empty() || !have_few_values(keys, &left.2, &right.2) {
            return Ok(added);
        }
        // The conditions on one side alone, for the rows that are left out or have no match otherwise.
        let of_side = |side: usize| -> Vec<&Expr> {
            let all = where_.conditions.iter().filter(|_| where_.drop_rows);
            let (from_on, from_where) = match (join_type, side) {
                (JoinType::Inner | JoinType::Cross, _) => (true, true),
                (JoinType::Left, 0) => (false, true),
                (JoinType::Left, _) | (JoinType::Right, 0) => (true, false),
                _ => (false, false),
            };
            (on.iter().filter(|_| from_on))
                .chain(all.filter(|_| from_where))
                .filter(|c| only_table(c, &[&left.0, &right.0]) == Some(side))
                .copied()
                .collect()
        };
        let needed = [of_side(0), of_side(1)];
        let mut others = Vec::new();
        for condition in std::mem::take(on) {
            match self.computed_key(left, right, condition, &needed, &mut added, params, ctes)? {
                Some(Ok(key)) => keys.push(key),
                Some(Err(failed)) => {
                    added.failed.get_or_insert(failed);
                    others.push(condition);
                }
                None => others.push(condition),
            }
        }
        *on = others;
        for &i in &where_.equal {
            let condition = where_.conditions[i];
            if equal_sides(condition, &[&left.0, &right.0]).is_none() {
                continue;
            }
            let names = [&left.0[..], &right.0].concat();
            let types = [&left.1[..], &right.1].concat();
            // If it is invalid or fails for a row, that is up to `WHERE`: another condition or join may
            // leave out the row.
            if let Ok(condition) = self.resolve_condition(condition, "WHERE", &names, &types, ctes)
                && let Some(Ok(key)) =
                    self.computed_key(left, right, &condition, &needed, &mut added, params, ctes)?
            {
                keys.push(key);
                where_.used[i] = true;
            }
        }
        Ok(added)
    }

    /// The key for one condition, or the side and the row for which it fails. `None` if it does not
    /// compare the two sides.
    #[allow(clippy::too_many_arguments)]
    fn computed_key(
        &self,
        left: &mut Relation,
        right: &mut Relation,
        condition: &Expr,
        needed: &[Vec<&Expr>; 2],
        added: &mut AddedKeys,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Option<Result<JoinKey, (usize, usize)>>> {
        let Some(sides) = equal_sides(condition, &[&left.0, &right.0]) else {
            return Ok(None);
        };
        let mut columns = [Ok(0), Ok(0)];
        for (side, expr) in sides {
            let (names, types, rows) = if side == 0 { &*left } else { &*right };
            columns[side] = match column_of(expr, names) {
                Some(column) => Ok(column),
                None => {
                    let from = (&names[..], &types[..], &rows[..]);
                    match self.key_values(expr, from, &needed[side], params, ctes)? {
                        Ok(values) => Err(values),
                        Err(row) => return Ok(Some(Err((side, row)))),
                    }
                }
            };
        }
        let [l, r] = columns;
        let mut place = |side: usize, rel: &mut Relation, column: Result<usize, Vec<Value>>| {
            column.unwrap_or_else(|values| {
                added.columns[side] += 1;
                add_column(rel, values)
            })
        };
        let (l, r) = (place(0, left, l), place(1, right, r));
        Ok(Some(Ok((
            l,
            r,
            JoinKeys::for_columns(&left.2, l, &right.2, r)?,
        ))))
    }

    /// The same for `FROM a, b, c`: for each condition in `early` between two of the tables that no
    /// other condition connects, add a pair of (table, column) to `equal`. The tables have their rows
    /// without names. These are in `columns`, with where each table starts.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn add_comma_keys(
        &self,
        tables: &mut [Relation],
        (names, types, starts): (&Bindings, &[DataType], &[usize]),
        early: &EarlyWhere<'_>,
        equal: &mut Vec<(TableColumn, TableColumn, JoinKeys)>,
        used: &mut [bool],
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<()> {
        let range = |t: usize| starts[t]..starts.get(t + 1).copied().unwrap_or(names.len());
        let of: Vec<&Bindings> = (0..tables.len()).map(|t| &names[range(t)]).collect();
        for (i, condition) in early.conjuncts.iter().enumerate() {
            let is_open = !used[i] && equal_sides(condition, &of).is_some();
            // `WHERE` reports an invalid one.
            let condition = (is_open
                .then(|| self.resolve_condition(condition, "WHERE", names, types, ctes)))
            .and_then(Result::ok);
            let Some(sides) = condition.as_ref().and_then(|c| equal_sides(c, &of)) else {
                continue;
            };
            let [a, b] = sides.map(|(table, _)| table);
            let connects = |x: usize, y: usize| (x, y) == (a, b) || (x, y) == (b, a);
            if equal.iter().any(|(x, y, _)| connects(x.0, y.0)) {
                continue;
            }
            let mut columns = Vec::new();
            for (t, expr) in sides {
                if let Some(column) = column_of(expr, of[t]) {
                    columns.push((t, Ok(column)));
                    continue;
                }
                let needed: Vec<&Expr> = (early.conjuncts.iter())
                    .map(|c| &**c)
                    .filter(|c| only_table(c, &of) == Some(t))
                    .collect();
                let own = (of[t], &types[range(t)], &tables[t].2[..]);
                // If it fails for a row, `WHERE` may still leave out that row.
                let Ok(values) = self.key_values(expr, own, &needed, params, ctes)? else {
                    break;
                };
                columns.push((t, Err(values)));
            }
            let Ok([a, b]) = <[_; 2]>::try_from(columns) else {
                continue;
            };
            let [a, b] = [a, b].map(|(t, column)| {
                let width = of[t].len();
                (
                    t,
                    column.unwrap_or_else(|values| width + add_column(&mut tables[t], values)),
                )
            });
            let keys = JoinKeys::for_columns(&tables[a.0].2, a.1, &tables[b.0].2, b.1)?;
            equal.push((a, b, keys));
            used[i] = true;
        }
        Ok(())
    }
}

/// Returns where the new column is. No name leads to it.
pub(super) fn add_column((names, types, rows): &mut Relation, values: Vec<Value>) -> usize {
    for (row, value) in rows.iter_mut().zip(values) {
        row.reserve_exact(1);
        row.push(value);
    }
    names.push((None, "\0key".into()));
    types.push(DataType::Text);
    names.len() - 1
}
