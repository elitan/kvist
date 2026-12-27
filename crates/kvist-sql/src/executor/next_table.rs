//! Joining the table after the next one first, if the next one multiplies the rows.
//!
//! The rows of inner joins are the same in any order, but the steps in between are not:
//! `FROM a JOIN b ON b.name = a.name JOIN c ON c.id = b.id AND c.no = a.no` has all pairs of an `a`
//! and a `b` with the same name before `c` removes most of them.

use super::computed_keys::WhereOfJoin;
use super::joins::{JoinKey, RowIndex};
use super::select::check_unambiguous;
use super::{CteMap, EarlyWhere, ReadBefore, Relation, resolve_equi_join_cols};
use crate::Session;
use crate::ast::{BinaryOp, Expr, Join, JoinType};
use crate::columns::UsedNames;
use crate::compiled::split_and_conjuncts;
use crate::error::{SqlError, SqlResult};
use crate::interrupt::Interrupt;
use crate::types::Value;
use crate::vectorized::{JoinKeys, joined_row, vectorized_hash_join_multi};

type Row = Vec<Value>;

/// The join after the one that is being made.
pub(super) struct NextJoin<'a> {
    pub join: &'a Join,
    /// Of its table, see [`ReadBefore`].
    pub place: usize,
    pub read: &'a mut ReadBefore,
    pub early: &'a EarlyWhere<'a>,
    pub columns: Option<&'a UsedNames<'a>>,
    /// Set if that table was joined as well.
    pub is_done: &'a mut bool,
}

/// As a step of a join, more than this is a lot for tables that have `rows` rows together.
const MANY: usize = 100_000;

/// From how many rows on it costs little to count all pairs, for tables with `rows` rows together.
const WORTH_COUNTING: usize = 25_000;

/// 8 for each of the `rows`, but at least `least`.
fn limit(rows: usize, least: usize) -> usize {
    #[cfg(test)]
    if let Some(limit) = tests::LIMIT.get() {
        return limit;
    }
    rows.saturating_mul(8).max(least)
}

/// How many pairs of a row and one in `index` have equal keys. Stops counting after `max`.
fn count_pairs(
    rows: &[Row],
    index: &RowIndex,
    max: usize,
    interrupt: &Interrupt,
) -> SqlResult<usize> {
    let mut found = 0_usize;
    for row in rows {
        interrupt.tick()?;
        found = found.saturating_add(index.matches(row).len());
        if found > max {
            break;
        }
    }
    Ok(found)
}

impl Session {
    /// The rows of an inner join, or how many there would be if these are too many.
    pub(super) fn join_unless_many(
        &self,
        left: &[Row],
        right: &[Row],
        keys: &[JoinKey],
        (left_width, right_width): (usize, usize),
    ) -> SqlResult<Result<Vec<Row>, usize>> {
        let rows = left.len() + right.len();
        let (many, count_at) = (limit(rows, MANY), limit(rows, WORTH_COUNTING));
        let mut made = 0;
        let mut too_many = None;
        let mut join_pair = |l: &[Value], r: &[Value]| {
            if made == count_at {
                // Looking up a row is faster than adding it to an index.
                let swapped = keys.iter().map(|&(l, r, keys)| (r, l, keys));
                let (keys, small, large) = match left.len() < right.len() {
                    true => (swapped.collect(), left, right),
                    false => (keys.to_vec(), right, left),
                };
                let index = RowIndex::new(keys, small, &self.interrupt)?;
                let pairs = match &index {
                    Some(index) => count_pairs(large, index, usize::MAX, &self.interrupt)?,
                    None => 0,
                };
                // The rows so far were made for nothing, so there should be a lot more to save.
                if pairs / 4 >= many {
                    too_many = Some(pairs);
                    return Err(SqlError::syntax("too many rows"));
                }
            }
            made += 1;
            Ok(Some(joined_row(l, r)))
        };
        let rows = vectorized_hash_join_multi(
            left,
            right,
            keys,
            left_width,
            right_width,
            JoinType::Inner,
            &mut join_pair,
            &self.interrupt,
        );
        #[cfg(test)]
        super::joins::MOST_ROWS.set(super::joins::MOST_ROWS.get().max(made));
        match too_many {
            Some(pairs) => Ok(Err(pairs)),
            None => rows.map(Ok),
        }
    }

    /// Join two tables, which have `pairs` pairs of rows with equal `keys`, and the next one: that one
    /// comes before the left or the right one. Gives the two back if no step would have fewer rows.
    pub(super) fn join_next_first(
        &self,
        tables: [Relation; 2],
        (keys, pairs): (&[JoinKey], usize),
        next: NextJoin<'_>,
        where_: &mut WhereOfJoin<'_>,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Result<Relation, [Relation; 2]>> {
        let third = match next.read.take(next.place) {
            Some(third) => third,
            None => self.scan_joined_table(
                &tables,
                next.join,
                Some(next.early),
                next.columns,
                Some((where_.conditions, &mut *where_.used)),
                None,
                params,
                ctes,
            )?,
        };
        let keys = (keys, pairs);
        let joined =
            self.join_third_first(&tables, &third, keys, next.join, where_, params, ctes)?;
        *next.is_done = joined.is_some();
        Ok(joined.ok_or_else(|| {
            next.read.insert(next.place, third);
            tables
        }))
    }

    #[allow(clippy::too_many_arguments)]
    fn join_third_first(
        &self,
        tables: &[Relation; 2],
        third: &Relation,
        (keys, pairs): (&[JoinKey], usize),
        join: &Join,
        where_: &mut WhereOfJoin<'_>,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Option<Relation>> {
        let [left, right] = tables;
        let left_width = left.0.len();
        let names = [&left.0[..], &right.0, &third.0].concat();
        let types = [&left.1[..], &right.1, &third.1].concat();
        let two = left_width + right.0.len();
        let Some(on) = &join.on else {
            return Ok(None);
        };
        check_unambiguous(on, &names)?;
        let on = self.resolve_condition(on, "JOIN/ON", &names, &types, ctes)?;

        // `=` between a column of the third table and one of table 0 or 1, in this order
        let key_of = |condition: &Expr| -> SqlResult<Option<(usize, JoinKey)>> {
            let Expr::Binary {
                left,
                op: BinaryOp::Eq,
                right,
            } = condition
            else {
                return Ok(None);
            };
            let Some((column, c)) = resolve_equi_join_cols(&names[..two], &third.0, left, right)
            else {
                return Ok(None);
            };
            let (table, column) = match column.checked_sub(left_width) {
                Some(column) => (1, column),
                None => (0, column),
            };
            let keys = JoinKeys::for_columns(&third.2, c, &tables[table].2, column)?;
            Ok(Some((table, (c, column, keys))))
        };
        let mut on_conjuncts = Vec::new();
        split_and_conjuncts(&on, &mut on_conjuncts);
        let (mut equal, mut others, mut from_where) = (Vec::new(), Vec::new(), Vec::new());
        for condition in on_conjuncts {
            match key_of(condition)? {
                Some(key) => equal.push(key),
                None => others.push(condition),
            }
        }
        for (i, condition) in where_.conditions.iter().enumerate() {
            if !where_.used[i]
                && let Some(key) = key_of(condition)?
            {
                equal.push(key);
                from_where.push(i);
            }
        }

        let mut max = limit(left.2.len() + right.2.len(), MANY);
        // Rows without a match were mostly left out when this table was read.
        if third.2.len() > max {
            return Ok(None);
        }
        let mut best = None;
        for table in [0, 1] {
            let columns = (equal.iter()).filter(|(t, _)| *t == table);
            let columns = columns.map(|(_, key)| *key).collect();
            let Some(index) = RowIndex::new(columns, &tables[table].2, &self.interrupt)? else {
                continue;
            };
            let found = count_pairs(&third.2, &index, max, &self.interrupt)?;
            if found <= max {
                max = found;
                best = Some((table, index));
            }
        }
        let Some((table, index)) = best else {
            return Ok(None);
        };
        let (first, last) = (&tables[table], &tables[1 - table]);
        let mut both = Vec::with_capacity(max);
        for c in &third.2 {
            for &i in index.matches(c) {
                self.interrupt.tick()?;
                if index.equal(c, &first.2[i]) {
                    both.push(joined_row(&first.2[i], c));
                }
            }
        }
        #[cfg(test)]
        super::joins::MOST_ROWS.set(super::joins::MOST_ROWS.get().max(both.len()));

        let of_both = (keys.iter()).map(|&(l, r, keys)| match table {
            0 => (l, r, keys),
            _ => (r, l, keys),
        });
        let of_third = (equal.iter())
            .filter(|(t, _)| *t != table)
            .map(|&(_, (c, column, keys))| (first.0.len() + c, column, keys));
        let columns = of_both.chain(of_third).collect();
        let Some(index) = RowIndex::new(columns, &last.2, &self.interrupt)? else {
            return Ok(None);
        };
        if count_pairs(&both, &index, pairs, &self.interrupt)? > pairs {
            return Ok(None);
        }

        // If the right table is last, its columns still have to go before those of the third.
        let (mut pair_names, mut pair_types) = (names.clone(), types.clone());
        let mut widths = (left_width, names.len() - left_width);
        if table == 0 {
            pair_names[left_width..].rotate_right(third.0.len());
            pair_types[left_width..].rotate_right(third.0.len());
            widths = (left_width + third.0.len(), right.0.len());
        }
        let mut join_pair =
            self.pair_joiner(widths, &others, (&pair_names, &pair_types), params, ctes);
        let mut rows = Vec::new();
        for row in &both {
            for &i in index.matches(row) {
                self.interrupt.tick()?;
                if !index.equal(row, &last.2[i]) {
                    continue;
                }
                if table == 1 {
                    rows.extend(join_pair(&last.2[i], row)?);
                } else if let Some(mut joined) = join_pair(row, &last.2[i])? {
                    joined[left_width..].rotate_left(third.0.len());
                    rows.push(joined);
                }
            }
        }
        #[cfg(test)]
        super::joins::MOST_ROWS.set(super::joins::MOST_ROWS.get().max(rows.len()));
        for i in from_where {
            where_.used[i] = true;
        }
        Ok(Some((names, types, rows)))
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::sync::Arc;

    use kvist_store::{KvistStore, SimIo, StoreConfig, SystemClock};

    use super::super::joins::MOST_ROWS;
    use super::*;

    thread_local! {
        /// Instead of the usual number, so that a few rows are many.
        pub(super) static LIMIT: Cell<Option<usize>> = const { Cell::new(None) };
    }

    fn store() -> KvistStore {
        let io = || Arc::new(SimIo::new());
        KvistStore::open_with_io(io(), io(), Arc::new(SystemClock), StoreConfig::default()).unwrap()
    }

    fn session(store: &KvistStore) -> Session {
        let mut s = Session::new(store.clone(), "main");
        s.execute_sql("SET statement_timeout = '5s'").unwrap();
        s
    }

    /// The sorted rows or the code of the error, and the most rows that a step made.
    fn run(s: &mut Session, sql: &str, many: usize) -> (Result<Vec<String>, String>, usize) {
        LIMIT.set(Some(many));
        MOST_ROWS.set(0);
        let res = s.execute_sql(sql);
        LIMIT.set(None);
        let rows = res.map_err(|e| e.sqlstate().to_string()).map(|res| {
            let rows = &res.last().unwrap().rows;
            let mut rows: Vec<String> = rows.iter().map(|r| format!("{r:?}")).collect();
            rows.sort();
            rows
        });
        (rows, MOST_ROWS.get())
    }

    /// The joins as they are written, which the tests of joins compare with a nested loop.
    const NEVER: usize = usize::MAX;

    #[test]
    fn another_order_gives_the_same_rows() {
        let mut seed = 0x9E37_79B9_7F4A_7C15_u64;
        let mut below = |n: usize| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed >> 20) as usize % n
        };
        // With so few values, many rows are the same.
        let columns: [(&str, &str, &[&str]); 3] = [
            ("i", "INT", &["0", "1", "2"]),
            ("n", "NUMERIC", &["0", "1.0", "1.5", "2.00", "'NaN'"]),
            ("f", "FLOAT8", &["0", "'-0'", "1", "1.5", "'NaN'"]),
        ];
        let mut smaller = 0;
        for _ in 0..25 {
            let mut s = session(&store());
            for (table, most) in [("a", 30), ("b", 30), ("c", 20), ("d", 8)] {
                let types = columns.map(|(name, ty, _)| format!("{name} {ty}"));
                let mut sql = format!("CREATE TABLE {table} ({});", types.join(", "));
                for _ in 0..below(most) {
                    let row = columns.map(|(_, _, values)| match below(6) {
                        0 => "NULL",
                        _ => values[below(values.len())],
                    });
                    sql += &format!("INSERT INTO {table} VALUES ({});", row.join(", "));
                }
                s.execute_sql(&sql).unwrap();
            }
            for _ in 0..40 {
                let mut equal = |x: &str, y: &str| {
                    let (l, r) = (columns[below(3)].0, columns[below(3)].0);
                    format!("{x}.{l} = {y}.{r}")
                };
                let (on_b, ac, bc) = (equal("a", "b"), equal("a", "c"), equal("c", "b"));
                let (also, bd) = (equal("b", "c"), equal("d", "b"));
                let on_c = match below(7) {
                    0 => ac,
                    1 => bc,
                    2 => format!("{bc} AND a.i < c.i AND c.n >= 1"),
                    3 => format!("{ac} AND b.i + c.i = a.i + 1"),
                    4 => format!("{ac} AND a.i = b.i AND {also}"),
                    _ => format!("{ac} AND {bc}"),
                };
                let ab = ["a JOIN b", "b JOIN a"][below(2)].to_string() + " ON " + &on_b;
                let from = match below(6) {
                    0 => format!("{ab} JOIN c ON {on_c} WHERE {also} AND a.i >= 1"),
                    1 => format!("{ab} JOIN c ON {on_c} LEFT JOIN d ON {bd}"),
                    2 => format!("{ab} JOIN c ON {on_c} RIGHT JOIN d ON {bd}"),
                    3 => format!("{ab} JOIN c ON {on_c} JOIN d ON {bd}"),
                    4 => format!("d LEFT JOIN a ON d.i = a.i JOIN b ON {on_b} JOIN c ON {on_c}"),
                    _ => format!("{ab} JOIN c ON {on_c}"),
                };
                let sql = format!("SELECT * FROM {from}");
                let (expected, most) = run(&mut s, &sql, NEVER);
                assert!(expected.is_ok(), "{expected:?}: {sql}");
                let (rows, made) = run(&mut s, &sql, 1 + below(20));
                assert_eq!(rows, expected, "{sql}");
                smaller += usize::from(made < most);
            }
        }
        assert!(smaller > 50, "only {smaller} queries had a better order");
    }

    /// All `l` and `r` have the same `k`, and `t` tells which belong together.
    fn tables(store: &KvistStore) -> Session {
        let mut s = session(store);
        s.execute_sql(
            "CREATE TABLE l (id INT, k INT); CREATE TABLE r (id INT, k INT);
             CREATE TABLE t (l INT, r INT, v INT); CREATE TABLE e (l INT, r INT);
             CREATE SCHEMA x; CREATE TABLE x.r (id INT, k INT, l INT);
             INSERT INTO l SELECT i, 1 FROM generate_series(1, 20) i;
             INSERT INTO r SELECT i, 1 FROM generate_series(1, 20) i;
             INSERT INTO x.r SELECT i, 1, 21 - i FROM generate_series(1, 20) i;
             INSERT INTO t SELECT i, 21 - i, i % 2 FROM generate_series(1, 20) i;",
        )
        .unwrap();
        s
    }

    #[test]
    fn the_next_table_goes_first_if_that_makes_fewer_rows() {
        let mut s = tables(&store());
        s.execute_sql(
            "CREATE TABLE same (k INT, l INT);
             INSERT INTO same SELECT 1, 1 + i % 20 FROM generate_series(1, 40) i;
             INSERT INTO same VALUES (NULL, NULL), (NULL, 1), (1, NULL)",
        )
        .unwrap();
        let first = "l JOIN r ON l.k = r.k";
        for (from, rows, most) in [
            (
                format!("{first} JOIN t ON t.l = l.id AND t.r = r.id"),
                20,
                20,
            ),
            (
                format!("{first} JOIN t ON t.r = r.id AND t.l = l.id + 0"),
                20,
                20,
            ),
            (
                format!("{first} JOIN t ON t.l = l.id WHERE t.r = r.id"),
                20,
                20,
            ),
            (format!("{first} JOIN t ON t.v = l.id"), 200, 200),
            (
                format!("{first} JOIN e ON e.l = l.id AND e.r = r.id"),
                0,
                20,
            ),
            (
                format!("{first} JOIN (SELECT * FROM t) t ON t.l = l.id AND t.r = r.id"),
                20,
                20,
            ),
            (
                format!("{first} JOIN t ON t.l = l.id AND t.r = r.id LEFT JOIN e ON e.l = t.l"),
                20,
                20,
            ),
            (
                "l a JOIN l b ON a.k = b.k JOIN l c ON c.id = a.id AND c.id = b.id".into(),
                20,
                20,
            ),
            (
                "l JOIN r ON l.k = r.k JOIN x.r ON x.r.id = public.r.id AND x.r.l = l.id".into(),
                20,
                20,
            ),
            (
                "same a JOIN same b ON a.k = b.k JOIN same c ON c.l = a.l AND c.l = b.l".into(),
                164,
                164,
            ),
            // No other order
            (format!("{first} JOIN t ON t.v > l.id"), 0, 400),
            (
                format!("{first} JOIN t ON t.l = l.id OR t.r = r.id"),
                780,
                780,
            ),
            (
                format!("{first} JOIN r c ON c.k = l.k AND c.k = r.k AND c.id = 1"),
                400,
                400,
            ),
            (
                format!("{first} LEFT JOIN t ON t.l = l.id AND t.r = r.id"),
                400,
                400,
            ),
            (
                format!("{first} JOIN t ON t.l = l.id AND t.r = r.id RIGHT JOIN e ON true"),
                0,
                400,
            ),
        ] {
            let sql = format!("SELECT 1 FROM {from}");
            let many = if from.starts_with("same") { 100 } else { 20 };
            let (found, made) = run(&mut s, &sql, many);
            assert_eq!(found, run(&mut s, &sql, NEVER).0, "{sql}");
            assert_eq!(found.unwrap().len(), rows, "{sql}");
            assert!(made <= most, "{made} rows: {sql}");
        }
    }

    /// Another page may join only the first rows of `l`, see `ordered_join`.
    #[test]
    fn rows_that_tie_stay_in_the_order_of_the_first_table() {
        let mut s = tables(&store());
        s.execute_sql(
            "CREATE TABLE down (l INT, r INT);
             INSERT INTO down SELECT l, r FROM t ORDER BY l DESC",
        )
        .unwrap();
        let mut pages = Vec::new();
        for offset in [0, 5, 10, 15] {
            LIMIT.set(Some(20));
            let sql = format!(
                "SELECT l.id FROM l JOIN r ON l.k = r.k JOIN down t ON t.l = l.id AND t.r = r.id
                 ORDER BY l.k LIMIT 5 OFFSET {offset}"
            );
            let res = s.execute_sql(&sql);
            LIMIT.set(None);
            pages.extend(res.unwrap().remove(0).rows.concat());
        }
        let ids = (1..=20).map(Value::Int64);
        assert_eq!(pages, ids.collect::<Vec<_>>());
    }

    #[test]
    fn errors_stay_the_same() {
        let mut s = tables(&store());
        let first =
            "SELECT count(*) FROM l JOIN r ON l.k = r.k JOIN t ON t.l = l.id AND t.r = r.id";
        for (more, code) in [
            ("AND 1 / (t.v - 1) < 0", "22012"),
            ("AND nothing = 1", "42703"),
            ("AND id = 1", "42702"),
            ("AND t.v = 'x'::text", "42883"),
            ("WHERE nothing = 1", "42703"),
            ("WHERE 1 / (t.v - 1) < 0", "22012"),
        ] {
            let sql = format!("{first} {more}");
            for many in [20, NEVER] {
                assert_eq!(run(&mut s, &sql, many).0, Err(code.into()), "{sql}");
            }
        }
        // The rows that the third table leaves out cause no errors.
        let sql = format!("{first} AND 1 / (l.id + r.id - 20) = 1");
        for many in [20, NEVER] {
            assert_eq!(run(&mut s, &sql, many).0.unwrap().len(), 1, "{sql}");
        }
        s.execute_sql("CREATE SEQUENCE n").unwrap();
        let sql = format!("{first} AND nextval('n') > 0");
        run(&mut s, &sql, 20).0.unwrap();
        let calls = run(&mut s, "SELECT nextval('n')", NEVER).0;
        assert_eq!(calls.unwrap(), ["[Int64(21)]"]);
    }

    #[test]
    fn the_first_join_can_time_out() {
        let mut s = session(&store());
        s.execute_sql(
            "CREATE TABLE l (k INT); INSERT INTO l SELECT 1 FROM generate_series(1, 20000) i;
             CREATE TABLE t (k INT); INSERT INTO t VALUES (1);
             SET statement_timeout = '300ms'",
        )
        .unwrap();
        let sql = "SELECT count(*) FROM l a JOIN l b ON a.k = b.k JOIN t ON t.k > a.k";
        assert_eq!(s.execute_sql(sql).unwrap_err().sqlstate(), "57014");
    }

    #[test]
    fn a_change_of_the_next_table_is_a_conflict() {
        let store = store();
        let mut other = tables(&store);
        let sql = "SELECT 1 FROM l JOIN r ON l.k = r.k JOIN t ON t.l = l.id AND t.r = r.id";
        for change in [
            "UPDATE t SET r = 1 WHERE l = 5",
            "INSERT INTO t VALUES (3, 3, 3)",
        ] {
            let mut s = session(&store);
            s.execute_sql("BEGIN ISOLATION LEVEL SERIALIZABLE").unwrap();
            let (rows, made) = run(&mut s, sql, 20);
            assert!(rows.is_ok() && made == 20, "{rows:?}, {made} rows");
            s.execute_sql("INSERT INTO e VALUES (1, 1)").unwrap();
            other.execute_sql(change).unwrap();
            assert_eq!(
                s.execute_sql("COMMIT").unwrap_err().sqlstate(),
                "40001",
                "{change}"
            );
        }
    }
}
