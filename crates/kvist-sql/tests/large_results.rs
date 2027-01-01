//! Large results are read in parts. The rows must be those that reading all at once gives.

mod common;

use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Mutex, MutexGuard, PoisonError};

use common::{run, sess, store};
use kvist_sql::ast::Statement;
use kvist_sql::{
    ColumnInfo, DataType, PART_BYTES, RowStream, Session, SqlResult, Value, parse_one,
};
use kvist_store::WriteBatch;
use rand::rngs::StdRng;
use rand::seq::IndexedRandom;
use rand::{Rng, SeedableRng};

/// The size of a part belongs to all tests, so they run one by one.
fn alone(part_bytes: usize) -> MutexGuard<'static, ()> {
    static LOCK: Mutex<()> = Mutex::new(());
    let guard = LOCK.lock().unwrap_or_else(PoisonError::into_inner);
    PART_BYTES.store(part_bytes, Relaxed);
    guard
}

type Result = SqlResult<(Vec<ColumnInfo>, Vec<Vec<Value>>)>;

/// The types of the parameters, as the server finds them for a client that tells none.
fn types_of(s: &Session, stmt: &Statement, params: &[Value]) -> Vec<Option<DataType>> {
    let none = vec![None; params.len()];
    s.parameter_types(stmt, &none).unwrap_or(none)
}

fn at_once(s: &mut Session, stmt: &Statement, params: &[Value]) -> Result {
    let types = types_of(s, stmt, params);
    let res = s.execute_typed(stmt, params, types)?;
    Ok((res.columns, res.rows))
}

fn all_rows(s: &Session, stream: &mut RowStream) -> SqlResult<Vec<Vec<Value>>> {
    let mut rows = Vec::new();
    while !stream.is_done() {
        rows.extend(s.next_rows(stream)?);
    }
    Ok(rows)
}

/// The result, and whether it took more than one part.
fn in_parts(s: &mut Session, stmt: &Statement, params: &[Value]) -> (Result, bool) {
    match s.can_stream(stmt) {
        true => offered(s, stmt, params),
        false => (at_once(s, stmt, params), false),
    }
}

/// The same for any query, as if `can_stream` had allowed it.
fn offered(s: &mut Session, stmt: &Statement, params: &[Value]) -> (Result, bool) {
    let types = types_of(s, stmt, params);
    let (first, rest) = match s.execute_in_parts(stmt, params, types, |_| Ok(())) {
        Ok(res) => res,
        Err(e) => return (Err(e), false),
    };
    let (columns, mut rows) = (first.columns, first.rows);
    let Some((mut stream, _running)) = rest else {
        return (Ok((columns, rows)), false);
    };
    let more = all_rows(s, &mut stream);
    let all = more.map(|more| {
        rows.extend(more);
        (columns, rows)
    });
    (all, true)
}

const BAD_ROW: &str = "a row fails";

fn text(result: &Result) -> String {
    match result {
        Ok((columns, rows)) => format!("{columns:?} {rows:?}"),
        // Another row may be the first one to fail, in the WHERE or the select list.
        Err(e) if e.sqlstate().starts_with("22") => BAD_ROW.into(),
        Err(e) => e.sqlstate().to_string(),
    }
}

/// An expression for a select list of the table `ints`.
fn expression(rng: &mut StdRng, depth: usize) -> String {
    let columns = [
        "id", "n", "k", "v", "big", "d", "f", "ts", "lt", "j", "u", "m", "t.n",
    ];
    let constants = [
        "1",
        "0",
        "2.5",
        "'x'",
        "'7'",
        "NULL",
        "true",
        "3000000000",
        "current_date",
        "$1",
        "CASE WHEN n > 4 THEN '7' END",
        "coalesce(NULL, '{}')",
        "v::bytea",
        "'{1,2}'::int[]",
        "interval '1 day'",
    ];
    if depth == 0 {
        return match rng.random_bool(0.8) {
            true => columns.choose(rng).unwrap().to_string(),
            false => constants.choose(rng).unwrap().to_string(),
        };
    }
    let forms = [
        "(# + #)",
        "(# * #)",
        "(# - #)",
        "(n / #)",
        "(# || #)",
        "(v || ' ' || #)",
        "(# = #)",
        "(# > n AND # < 5)",
        "coalesce(#, #)",
        "nullif(#, #)",
        "greatest(#, n)",
        "CASE WHEN n > 4 THEN # ELSE # END",
        "CASE # WHEN 3 THEN # END",
        "lower(#)",
        "length(#)",
        "left(#, n)",
        "concat(#, '-', #)",
        "abs(#)",
        "round(#, 1)",
        "(#)::text",
        "(#)::int",
        "(#)::numeric",
        "date_trunc('month', ts)",
        "extract(epoch FROM ts)",
        "extract(day FROM lt)",
        "(j->'a')",
        "(j->>'a')",
        "(# IS NULL)",
        "(# IN (1, 2, #))",
        "(NOT # BETWEEN 1 AND #)",
        "-(#)",
    ];
    let mut out = String::new();
    for c in forms.choose(rng).unwrap().chars() {
        match c {
            '#' => out += &expression(rng, depth - 1),
            c => out.push(c),
        }
    }
    out
}

#[test]
fn the_rows_are_the_same_as_at_once() {
    let _alone = alone(1);
    let mut rng = StdRng::seed_from_u64(7);
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy');
         CREATE TABLE ints (id INT PRIMARY KEY, n INT, v TEXT, big TEXT, d NUMERIC, f FLOAT8,
             ts TIMESTAMPTZ, lt TIMESTAMP, j JSONB, a INT[], m mood, b BYTEA, u UUID, k SMALLINT);
         CREATE INDEX ints_n ON ints (n);
         CREATE INDEX ints_ts ON ints (ts);
         CREATE INDEX ints_v ON ints (v);
         CREATE INDEX ints_d ON ints (d, n);
         CREATE INDEX ints_f ON ints (f);
         CREATE TABLE texts (name TEXT, part INT, v INT, PRIMARY KEY (name, part));
         CREATE TABLE floats (id FLOAT8 PRIMARY KEY, v INT);
         CREATE TABLE plain (id INT, v TEXT);
         CREATE TABLE none (id INT PRIMARY KEY, v TEXT);
         CREATE TYPE pair AS (a INT, b TEXT);
         CREATE TABLE pairs (id INT PRIMARY KEY, v TEXT, n INT, p pair);
         CREATE TABLE late (id INT PRIMARY KEY DEFERRABLE, v TEXT, n INT);
         CREATE TABLE nets (id INET PRIMARY KEY, c CIDR, n TIME, v TIMETZ, i INTERVAL);
         CREATE VIEW seen AS SELECT id, v FROM ints WHERE n > 3;
         CREATE TABLE few (id INT PRIMARY KEY, v TEXT, n INT);
         INSERT INTO few SELECT i, 'v' || i, i FROM generate_series(1, 5) i;
         CREATE VIEW held AS SELECT id, v, n FROM few t WHERE id IN (SELECT v FROM texts)",
    );
    for i in 0..120 {
        let id = rng.random_range(-500..500) * 2 + i % 2;
        let value = |rng: &mut StdRng, v: String| match rng.random_bool(0.2) {
            true => "NULL".to_string(),
            false => v,
        };
        let n = rng.random_range(0..10);
        // Some values do not fit in a page.
        let len = *[0, 3, 40, 700, 9_000].choose(&mut rng).unwrap();
        let small = value(&mut rng, format!("'v{n}'"));
        let big = value(&mut rng, format!("'{}'", "x".repeat(len)));
        let rest = [
            format!("{n}.50"),
            format!("{n}.25"),
            format!("'2026-01-0{} 12:00:00+00'", n % 9 + 1),
            format!("'2026-02-0{} 12:00:00'", n % 9 + 1),
            format!("'{{\"a\": {n}}}'"),
            format!("'{{{n},NULL}}'"),
            format!("'{}'", ["sad", "ok", "happy"][n % 3]),
            format!("'\\x0{n}'"),
            format!("'00000000-0000-0000-0000-00000000000{n}'"),
            n.to_string(),
        ]
        .map(|v| value(&mut rng, v))
        .join(", ");
        run(
            &mut s,
            &format!("INSERT INTO ints VALUES ({id}, {n}, {small}, {big}, {rest}) ON CONFLICT DO NOTHING;
                      INSERT INTO texts VALUES ('t{n}', {i}, {n});
                      INSERT INTO floats VALUES ({id}.5, {n}) ON CONFLICT DO NOTHING;
                      INSERT INTO plain VALUES ({n}, {small});
                      INSERT INTO pairs VALUES ({i}, {small}, {n}, ROW({n}, {small}));
                      INSERT INTO late VALUES ({i}, {small}, {n});
                      INSERT INTO nets VALUES ('10.0.{i}.{n}/{}', '10.{i}.0.0/16', '0{n}:30',
                          '0{n}:30+02', '{n} hours')",
                16 + n
            ),
        );
    }
    let outputs = [
        "*",
        "id",
        "v, id",
        "t.*, id",
        "id, id, v AS id",
        "id::text, id, id::text",
        "v::int",
        "big",
        "m, a, j",
        "t",
        "ctid, id",
        "n + 1",
        "lower(v)",
        "count(*)",
        "name, part, v",
        "k, d, f, ts, lt, b, u",
        "id, (SELECT count(*) FROM texts x WHERE x.v = t.n)",
        "CASE WHEN EXISTS (SELECT 1 FROM texts x WHERE x.v = t.id) THEN 1 ELSE 2 END",
        "coalesce((SELECT name FROM texts x WHERE x.part = t.id), 'none')",
        "abs((SELECT part FROM texts ORDER BY name, part LIMIT 1) - n), id",
    ];
    let conditions = [
        "",
        "WHERE id > 0",
        "WHERE id >= -100 AND id < 300",
        "WHERE id BETWEEN -200 AND 200 AND n <> 3",
        "WHERE n > 4",
        "WHERE n = 4",
        "WHERE n >= 2 AND n < 8",
        "WHERE ts > '2026-01-03'",
        "WHERE v = 'v3'",
        "WHERE v > 'v4' AND id > 0",
        "WHERE d < 5",
        "WHERE f >= 2.25",
        "WHERE v LIKE 'v1%' OR v IS NULL",
        "WHERE lower(v) = 'v2'",
        "WHERE big IS NOT NULL AND n < 5",
        "WHERE m > 'sad'",
        "WHERE 10 / (n - 9) < 0",
        "WHERE id > $1",
        "WHERE name > 't3'",
        "WHERE id IN (SELECT id FROM none)",
        "WHERE false",
        "WHERE random() >= 0",
        "WHERE id > 1.5",
        "WHERE id = 'x'",
        "WHERE id IN (SELECT v FROM texts)",
        "WHERE EXISTS (SELECT 1 FROM texts x WHERE x.v = t.n)",
        "WHERE n > (SELECT min(v) FROM texts)",
        "WHERE n * 2 > (SELECT avg(v) FROM texts)",
        "WHERE k <> (SELECT 1 / 0)",
        "WHERE id > (SELECT id FROM texts WHERE part = t.id)",
        "WHERE CASE WHEN n IN (SELECT v FROM texts WHERE part > 60) THEN true ELSE id > 2 END",
    ];
    let orders = [
        "",
        "ORDER BY id",
        "ORDER BY id DESC",
        "ORDER BY 1",
        "ORDER BY t.id",
        "ORDER BY n, id",
        "ORDER BY id, n DESC",
        "ORDER BY n",
        "ORDER BY n DESC",
        "ORDER BY n DESC NULLS LAST, id DESC",
        "ORDER BY ts",
        "ORDER BY ts DESC",
        "ORDER BY ts NULLS FIRST",
        "ORDER BY v DESC",
        "ORDER BY v, id",
        "ORDER BY d, n",
        "ORDER BY d DESC",
        "ORDER BY f DESC NULLS LAST",
        "ORDER BY name",
        "ORDER BY name DESC",
        "ORDER BY name, part",
        "ORDER BY name DESC, part DESC",
        "ORDER BY name, part DESC",
        "ORDER BY m",
        "ORDER BY (SELECT count(*) FROM texts x WHERE x.v = t.n) DESC, id",
        "ORDER BY (SELECT part FROM texts x WHERE x.part = t.id)",
        "ORDER BY EXISTS (SELECT 1 FROM texts x WHERE x.v = t.id), id DESC",
        "ORDER BY id IN (SELECT v FROM texts)",
        "ORDER BY coalesce((SELECT min(v) FROM texts x WHERE x.part > t.id), 7)",
        "ORDER BY id, (SELECT part FROM texts ORDER BY name, part LIMIT 1)",
        "ORDER BY id, 10 / (n - 9)",
        "ORDER BY id, nothing",
    ];
    let limits = [
        "",
        "LIMIT 5",
        "LIMIT 2000",
        "LIMIT 1000 OFFSET 7",
        "OFFSET 30",
        "OFFSET 5000",
        "LIMIT 0",
        "LIMIT $1",
        "LIMIT NULL",
        "LIMIT (SELECT count(*) FROM texts WHERE v = 3)",
        "OFFSET (SELECT v FROM texts ORDER BY name, part LIMIT 1)",
    ];
    let tables = [
        "ints t",
        "ints t",
        "ints t",
        "texts t",
        "floats t",
        "plain t",
        "none t",
        "seen t",
        "pairs t",
        "late t",
        "nets t",
        "few t",
        "few t",
        "held t",
        "(SELECT * FROM ints) t",
        "ints t JOIN plain p ON p.id = t.n",
    ];
    let commit = st.branch_head("main").unwrap().0;
    let pinned = format!("ROLLBACK; SET kvist.as_of_commit = {commit}");
    let (mut parted, mut worked) = (0, 0);
    for round in 0..6_000 {
        // Most of the time, a query that can work.
        let mut pick = |list: &[&'static str], other: f64| match rng.random_bool(other) {
            true => *list.choose(&mut rng).unwrap(),
            false => list[0],
        };
        let output = pick(&outputs, 0.6);
        let table = pick(&tables, 0.5);
        let is_computed = table == "ints t" && rng.random_bool(0.4);
        let computed = (0..rng.random_range(1..4))
            .map(|_| {
                let depth = rng.random_range(0..3);
                expression(&mut rng, depth)
            })
            .collect::<Vec<_>>()
            .join(", ");
        let output = if is_computed { &computed } else { output };
        let mut pick = |list: &[&'static str], other: f64| match rng.random_bool(other) {
            true => *list.choose(&mut rng).unwrap(),
            false => list[0],
        };
        let rest = [
            pick(&conditions, 0.5),
            pick(&orders, 0.5),
            pick(&limits, 0.4),
        ];
        // Subqueries that run for each row take long, so not for many of those.
        let runs_per_row = |s: &&str| s.contains("(SELECT") && s.contains("t.");
        let table = match runs_per_row(&output) || rest.iter().any(runs_per_row) {
            true => *["few t", "held t"].choose(&mut rng).unwrap(),
            false => table,
        };
        let sql = ["SELECT", output, "FROM", table, rest[0], rest[1], rest[2]].join(" ");
        if round % 1_000 == 0 {
            let setup = [
                "SET TimeZone = 'UTC'",
                "BEGIN; UPDATE plain SET v = 'mine'",
                "COMMIT; BEGIN ISOLATION LEVEL REPEATABLE READ; INSERT INTO ints (id) VALUES (3001)",
                "ROLLBACK; BEGIN ISOLATION LEVEL SERIALIZABLE",
                "ROLLBACK; BEGIN; ALTER TABLE ints ADD COLUMN more INT DEFAULT 5",
                &pinned,
            ][round / 1_000];
            run(&mut s, setup);
        }
        let Ok(stmt) = parse_one(&sql) else {
            panic!("{sql}");
        };
        let params = [Value::Int64(4)];
        let params = &params[..usize::from(sql.contains("$1"))];
        let in_tx = s.tx_status_byte() == b'T';
        if in_tx {
            run(&mut s, "SAVEPOINT a");
        }
        let at_once = at_once(&mut s, &stmt, params);
        let want = text(&at_once);
        if in_tx {
            run(&mut s, "ROLLBACK TO a");
        }
        let size = *[1, 30, 100, 1_000, 20_000].choose(&mut rng).unwrap();
        PART_BYTES.store(size, Relaxed);
        // A row that is left out may fail or not, which also depends on the plan.
        let may_fail = want == BAD_ROW && (sql.contains("LIMIT") || sql.contains("OFFSET"));
        // Such a join may start with the other table. `large_joins.rs` has more about the order.
        let any_order = table.contains(" JOIN ") && rest[1].is_empty();
        let same_rows = |got: &Result| match (got, &at_once) {
            (Ok(got), Ok(want)) if any_order => {
                let sorted = |rows: &[Vec<Value>]| {
                    let mut rows: Vec<_> = rows.iter().map(|r| format!("{r:?}")).collect();
                    rows.sort_unstable();
                    rows
                };
                // Which rows are left out also depends on the order.
                got.1.len() == want.1.len()
                    && (!rest[2].is_empty() || sorted(&got.1) == sorted(&want.1))
            }
            _ => false,
        };
        let mut check = |run_parts: fn(&mut Session, &Statement, &[Value]) -> (Result, bool)| {
            let (got, is_parted) = run_parts(&mut s, &stmt, params);
            if in_tx {
                run(&mut s, "ROLLBACK TO a");
            }
            assert!(
                text(&got) == want || same_rows(&got) || may_fail && got.is_ok(),
                "{sql} in parts of {size}, round {round}: {} instead of {want}",
                text(&got)
            );
            (is_parted, got.is_ok())
        };
        let (is_parted, is_ok) = check(in_parts);
        if sql.matches("SELECT").count() > 1 {
            check(offered);
        }
        parted += usize::from(is_parted);
        worked += usize::from(is_ok);
    }
    assert!(parted > 400 && worked > 2_500, "{parted} {worked}");
}

/// The type of a column is told before its first value is known. Here the first part only has NULLs.
#[test]
fn expressions_have_the_type_that_was_told() {
    let _alone = alone(1);
    let st = store();
    let mut s = sess(&st);
    let columns = [
        ("bool", ["true", "false", "true"]),
        ("smallint", ["2", "-1", "32767"]),
        ("int", ["3", "0", "2147483647"]),
        ("bigint", ["4", "-2", "9223372036854775807"]),
        ("real", ["1.5", "0", "3e30"]),
        ("double precision", ["2.25", "-1", "'NaN'"]),
        ("numeric", ["1.50", "0", "99999999999999999999.5"]),
        ("text", ["'1'", "'a b'", "'2026-01-05'"]),
        ("uuid", ["'00000000-0000-0000-0000-000000000001'"; 3]),
        ("jsonb", ["'{\"a\": 1}'", "'[1, {\"a\": \"x\"}]'", "'7'"]),
        ("date", ["'2026-01-05'", "'1999-12-31'", "'0044-03-15 BC'"]),
        ("time", ["'10:30'", "'00:00'", "'23:59:59.5'"]),
        (
            "timestamp",
            [
                "'2026-01-05 10:00'",
                "'1999-12-31'",
                "'2100-02-28 23:59:59.999999'",
            ],
        ),
        (
            "timestamptz",
            [
                "'2026-01-05 10:00+00'",
                "'1999-12-31'",
                "'2100-02-28 23:59:59.999999'",
            ],
        ),
        ("interval", ["'1 day'", "'-3 hours'", "'2 years 5 minutes'"]),
    ];
    let types: Vec<_> = columns.iter().map(|(t, _)| *t).collect();
    let list: Vec<_> = (types.iter().enumerate())
        .map(|(i, t)| format!("c{i} {t}"))
        .collect();
    run(
        &mut s,
        &format!("CREATE TABLE t (id INT PRIMARY KEY, {})", list.join(", ")),
    );
    run(&mut s, "INSERT INTO t (id) VALUES (0)");
    for row in 0..3 {
        let values: Vec<_> = columns.iter().map(|(_, v)| v[row]).collect();
        let values = values.join(", ");
        run(
            &mut s,
            &format!("INSERT INTO t VALUES ({}, {values})", row + 1),
        );
    }

    // This also stops the clock.
    let commit = st.branch_head("main").unwrap().0;
    run(&mut s, &format!("SET kvist.as_of_commit = {commit}"));

    // Not columns, but arguments of a type that is only known after a cast, or not at all.
    let mut inputs: Vec<_> = (types.iter().enumerate())
        .map(|(i, t)| (format!("c{i}"), *t))
        .collect();
    let texts = "CASE id WHEN 1 THEN '1 day' WHEN 2 THEN '-3 hours' WHEN 3 THEN '7' END";
    inputs.extend([
        (format!("({texts})::interval"), "interval"),
        (format!("({texts})"), "unknown"),
        ("coalesce(NULL, NULL, '7')".into(), "unknown"),
        ("(c7::bytea)".into(), "bytea"),
        ("(('{' || id || '}')::int[])".into(), "int[]"),
    ]);

    // `#` is one of the inputs, and `@` another one.
    let mut forms: Vec<String> = [
        "-#",
        "NOT #",
        "# IS NULL",
        "# BETWEEN # AND @",
        "# IN (1, @)",
        "# IN ('1', #)",
        "# LIKE '1%'",
        "# ILIKE @",
        "# -> 'a'",
        "# ->> 'a'",
        "# -> 1",
        "# ->> @",
        "# #> '{1,a}'",
        "# #>> '{1,a}'",
        "# + 1",
        "1 - #",
        "# * 1.5",
        "# / 2",
        "# % 2",
        "# || 'x'",
        "# = '1'",
        "# + '1'",
        "# - interval '1 day'",
        "# > 1 OR @ IS NULL",
        "# AND @",
        "CASE WHEN id > 1 THEN # END",
        "CASE WHEN id > 1 THEN # ELSE @ END",
        "CASE WHEN id > 1 THEN # ELSE '1' END",
        "CASE # WHEN @ THEN 1 ELSE 2.5 END",
        "CASE WHEN # THEN 1 ELSE 3000000000 END",
        "'x'",
        "NULL",
        "id, NULL || #",
        "abs(#)",
        "btrim(#, '1')",
        "ceil(#)",
        "ceiling(#)",
        "char_length(#)",
        "character_length(#)",
        "coalesce(#, @)",
        "coalesce(#, '1')",
        "coalesce(NULL, #, 1)",
        "coalesce(NULL, 'x')",
        "CASE WHEN id > 1 THEN 'a' ELSE '1' END",
        "CASE # WHEN @ THEN 'a' WHEN '1' THEN NULL END",
        "concat(#, @)",
        "concat_ws('-', #, @)",
        "concat_ws(#, 'a', @)",
        "current_date",
        "current_date - #",
        "date_part('day', #)",
        "date_trunc('day', #)",
        "date_trunc('day', #, 'Europe/Paris')",
        "extract(day FROM #)",
        "extract(epoch FROM #)",
        "floor(#)",
        "greatest(#, @)",
        "greatest(#, '1')",
        "jsonb_array_length(#)",
        "jsonb_extract_path(#, 'a')",
        "jsonb_extract_path_text(#, 'a')",
        "jsonb_typeof(#)",
        "least(#, @)",
        "current_time",
        "localtime",
        "localtimestamp",
        "left(#, 2)",
        "left(#, @)",
        "length(#)",
        "lower(#)",
        "ltrim(#)",
        "md5(#)",
        "now()",
        "now() - #",
        "nullif(#, @)",
        "nullif(#, '1')",
        "nullif('1', #)",
        "octet_length(#)",
        "position(# IN @)",
        "regexp_replace(#, '1', '2')",
        "replace(#, '1', @)",
        "right(#, 2)",
        "round(#)",
        "round(#, 1)",
        "round(#, @)",
        "rtrim(#)",
        "sha224(#)",
        "sha256(#)",
        "sha384(#)",
        "sha512(#)",
        "split_part(#, '1', 1)",
        "starts_with(#, @)",
        "strpos(#, @)",
        "substr(#, 1, 2)",
        "substring(#, '[0-9]')",
        "substring(# FROM 1 FOR 2)",
        "timezone('Europe/Paris', #)",
        "timezone(@, #)",
        "trim(#)",
        "trunc(#)",
        "trunc(#, 1)",
        "upper(#)",
    ]
    .map(String::from)
    .to_vec();
    for op in ["+", "-", "*", "/", "%", "||", "=", "<>", "<", ">="] {
        forms.push(format!("# {op} @"));
    }
    forms.extend(types.iter().map(|t| format!("#::{t}")));
    let source = include_str!("../src/executor/stream.rs");
    let source = source.split("fn is_pure_function").nth(1).unwrap();
    let names = source.split("\n}\n").next().unwrap().split('"').skip(1);
    for name in names.step_by(2) {
        let has_it = |f: &String| {
            f.split(|c: char| c != '_' && !c.is_alphanumeric())
                .any(|w| w == name)
        };
        assert!(forms.iter().any(has_it), "{name} is missing");
    }

    let (mut parted, mut wrong) = (0, Vec::new());
    for form in &forms {
        let count = |what| if form.contains(what) { inputs.len() } else { 1 };
        for (a, a_type) in &inputs[..count('#')] {
            for (b, b_type) in &inputs[..count('@')] {
                let expression =
                    (form.replace("#>", "!>").replace('#', a).replace("!>", "#>")).replace('@', b);
                // If one row fails, look at the others alone.
                for rows in ["true", "id < 2", "id IN (0, 2)", "id IN (0, 3)"] {
                    let sql = format!("SELECT {expression}, id FROM t WHERE {rows}");
                    let stmt = parse_one(&sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
                    let want = at_once(&mut s, &stmt, &[]);
                    let (got, is_parted) = in_parts(&mut s, &stmt, &[]);
                    let show = |r: &Result| match r {
                        Ok(_) => text(r),
                        Err(e) => format!("{} {e}", e.sqlstate()),
                    };
                    if show(&got) != show(&want) {
                        wrong.push(format!(
                            "{sql} ({a_type}, {b_type}): {} not {}",
                            show(&got),
                            show(&want)
                        ));
                    }
                    parted += usize::from(is_parted);
                    match want {
                        Err(e) if e.sqlstate().starts_with("22") => {}
                        _ => break,
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}: {}", wrong.len(), wrong.join("\n"));
    assert!(parted > 3_000, "{parted}");
}

/// Only the table in the `FROM` of the whole query may be read in parts. The scans of subqueries,
/// which may be the first large ones, have to return all of their rows.
#[test]
fn subqueries_read_all_of_their_rows() {
    let _alone = alone(1);
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE users (id INT PRIMARY KEY, name TEXT);
         CREATE TABLE orders (id INT PRIMARY KEY, user_id INT, note TEXT);
         INSERT INTO users SELECT i, 'user ' || i FROM generate_series(1, 12) i;
         INSERT INTO orders SELECT i, i % 40 % 12, 'order ' || i FROM generate_series(1, 400) i;
         CREATE VIEW busy AS SELECT * FROM users u
             WHERE (SELECT count(*) FROM orders o WHERE o.user_id = u.id) > 20;
         CREATE FUNCTION many(n INT) RETURNS BIGINT LANGUAGE sql AS
             'SELECT count(*) FROM orders WHERE user_id = n';
         CREATE FUNCTION last(n INT) RETURNS TEXT LANGUAGE plpgsql AS
             'BEGIN RETURN (SELECT note FROM orders WHERE user_id = n ORDER BY id DESC LIMIT 1); END'",
    );
    // Those with `u.id` are run for each user.
    let subqueries = [
        "(SELECT count(*) FROM orders o WHERE o.user_id = u.id)",
        "(SELECT o.id FROM orders o WHERE o.user_id = u.id ORDER BY o.id DESC LIMIT 1)",
        "(SELECT max(id) FROM orders)",
        "(SELECT id FROM orders ORDER BY id LIMIT 1 OFFSET 7)",
        "(u.id IN (SELECT user_id FROM orders WHERE id > 380))::int",
        "(EXISTS (SELECT 1 FROM orders o WHERE o.user_id = u.id AND o.id > 380))::int",
        "(u.id = ANY (SELECT user_id FROM orders WHERE id > 390))::int",
        "many(u.id)",
        "length(last(u.id))",
    ];
    let expressions = [
        "#",
        "CASE WHEN # > 9 THEN 1 ELSE 2 END",
        "COALESCE(#, 0)",
        "abs(#)",
    ];
    let queries = [
        "SELECT # FROM users u",
        "SELECT *, # AS n FROM users u ORDER BY n DESC, id LIMIT 5",
        "SELECT * FROM users u WHERE # > 1",
        "SELECT id FROM users u WHERE # > 1 ORDER BY id DESC",
        "SELECT * FROM users u ORDER BY # DESC LIMIT 10",
        "SELECT id FROM users u ORDER BY #, id",
        "SELECT id FROM users u ORDER BY id, #",
        "SELECT id::text FROM users u ORDER BY 1, #",
        "SELECT * FROM busy u ORDER BY #",
        "WITH c AS (SELECT * FROM orders) SELECT id FROM users u
             ORDER BY # + (SELECT count(*) FROM c WHERE c.user_id = u.id)",
        "SELECT * FROM (SELECT * FROM users ORDER BY id LIMIT 9) u ORDER BY #",
        "SELECT id FROM users u WHERE # > 1 UNION ALL SELECT id FROM orders",
        // Only without `u.id`.
        "SELECT * FROM users LIMIT #",
        "SELECT * FROM users ORDER BY id OFFSET #",
    ];
    for query in queries {
        for subquery in subqueries {
            let is_constant = query.contains("LIMIT #") || query.contains("OFFSET #");
            if is_constant && subquery.contains("u.id") {
                continue;
            }
            for expression in expressions {
                let sql = query.replace('#', &expression.replace('#', subquery));
                let stmt = parse_one(&sql).unwrap();
                PART_BYTES.store(usize::MAX, Relaxed);
                let want = at_once(&mut s, &stmt, &[]);
                assert!(want.is_ok(), "{sql}: {want:?}");
                let want = text(&want);
                // The users fit in one part, or only their first row does.
                for size in [2_000, 1] {
                    PART_BYTES.store(size, Relaxed);
                    let real = text(&in_parts(&mut s, &stmt, &[]).0);
                    assert!(real == want, "{sql} in parts of {size}: {real}");
                    // Whatever `can_stream` thinks.
                    let got = text(&offered(&mut s, &stmt, &[]).0);
                    assert!(got == want, "{sql} offered in parts of {size}: {got}");
                }
            }
        }
    }
}

/// Queries inside of writes, triggers, defaults and checks read all of their rows, even if
/// everything has to be read in parts.
#[test]
fn queries_inside_of_writes_read_all_of_their_rows() {
    let _alone = alone(1);
    let run_all = |part_bytes: usize| {
        PART_BYTES.store(part_bytes, Relaxed);
        let st = store();
        let mut s = sess(&st);
        run(
            &mut s,
            "CREATE TABLE big (id INT PRIMARY KEY, n INT, note TEXT);
             INSERT INTO big SELECT i, i % 7, 'note ' || i FROM generate_series(1, 300) i;
             CREATE TABLE log (id SERIAL PRIMARY KEY, what TEXT);
             CREATE FUNCTION total() RETURNS BIGINT LANGUAGE sql AS 'SELECT count(*) FROM big';
             CREATE FUNCTION newest() RETURNS TEXT LANGUAGE plpgsql AS
                 'BEGIN RETURN (SELECT note FROM big ORDER BY id DESC LIMIT 1); END';
             CREATE FUNCTION noted() RETURNS TRIGGER LANGUAGE plpgsql AS $$
                 DECLARE r RECORD; twices INT := 0;
                 BEGIN
                     FOR r IN SELECT id * 2 AS twice FROM big LOOP
                         twices := twices + r.twice;
                     END LOOP;
                     INSERT INTO log (what) SELECT TG_OP || ' ' || twices || ' ' ||
                         (SELECT count(*) FROM big WHERE note <> 'x') || ' ' || note
                         FROM big WHERE id > 297;
                     NEW.b := (SELECT max(id) FROM big);
                     RETURN NEW;
                 END $$;
             CREATE TABLE t (id INT PRIMARY KEY, a BIGINT DEFAULT total(), b INT,
                 c TEXT DEFAULT newest(), CHECK (total() >= 300));
             CREATE TRIGGER t_noted BEFORE INSERT OR UPDATE ON t FOR EACH ROW
                 WHEN (total() > 299) EXECUTE FUNCTION noted()",
        );
        let mut results = Vec::new();
        for sql in [
            "INSERT INTO t (id) VALUES (1), (2) RETURNING *, (SELECT count(*) FROM big)",
            "INSERT INTO t (id) SELECT id + 10 FROM big WHERE id < 6 RETURNING id, a, b, c",
            "INSERT INTO t (id) VALUES (1) ON CONFLICT (id) DO UPDATE
                 SET a = (SELECT sum(n) FROM big) RETURNING *",
            "UPDATE t SET c = (SELECT note FROM big WHERE big.id = t.id + 250) RETURNING *",
            "UPDATE t SET a = b.n FROM big b WHERE b.id = t.id + 280 RETURNING t.*",
            "DELETE FROM t WHERE id + 285 IN (SELECT id FROM big) RETURNING id",
            "CREATE TABLE copy (id INT, note TEXT)",
            "INSERT INTO copy SELECT id, upper(note) FROM big",
            "SELECT count(*), max(note), sum(id) FROM copy",
            "INSERT INTO copy SELECT id + 1000, note FROM big",
            "SELECT count(*), max(note), sum(id) FROM copy",
            "WITH gone AS (DELETE FROM copy WHERE id > 1000 RETURNING *) SELECT count(*) FROM gone",
            "SELECT total(), newest()",
            "SELECT id, what FROM log ORDER BY id",
            "SELECT * FROM t ORDER BY id",
        ] {
            let stmt = parse_one(sql).unwrap();
            // The wire asks for it like this, whatever the statement is.
            let res = in_parts(&mut s, &stmt, &[]).0;
            results.push((sql, text(&res), res.is_ok()));
        }
        results
    };
    let want = run_all(usize::MAX);
    let failed: Vec<_> = want.iter().filter(|r| !r.2).collect();
    assert!(failed.is_empty(), "{failed:?}");
    for (got, want) in run_all(1).iter().zip(&want) {
        assert_eq!(got, want);
    }
}

/// The strings are not next to the columns whose type they would need, and come after the first part.
#[test]
fn late_strings_do_not_change_the_type() {
    let _alone = alone(1);
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, n INT, v TEXT, j JSONB);
         INSERT INTO t SELECT i, i, nullif('x' || i, 'x1'), '{}' FROM generate_series(1, 5) i",
    );
    let mut wrong = Vec::new();
    let late = "CASE WHEN id > 3 THEN '7' END";
    for (expression, want_parts) in [
        (
            "CASE WHEN id < 4 THEN n ELSE coalesce(NULL, '7') END",
            false,
        ),
        ("coalesce(CASE WHEN id < 4 THEN n END, #)", false),
        ("nullif(#, n)", false),
        ("greatest(n, #)", false),
        ("least(n, #)", false),
        ("coalesce(CASE WHEN id < 4 THEN j END, #)", false),
        ("substring(CASE WHEN id > 3 THEN v END::bytea, 'x')", false),
        ("substring(v::bytea, 'x')", false),
        ("v::bytea || #", false),
        // These are texts anyway.
        ("v || #", true),
        ("coalesce(v, #)", true),
        ("CASE WHEN n > 2 THEN v ELSE # END", true),
        ("#::int", true),
        ("'2026-01-01'::timestamp + n * interval '1 day'", true),
        ("CASE WHEN id < 4 THEN n ELSE '7' END", true),
        ("n + $1", true),
        ("coalesce(n, $1)", true),
    ] {
        let sql = format!(
            "SELECT id, {} FROM t",
            expression.replace('#', &format!("({late})"))
        );
        let params: &[Value] = match sql.contains('$') {
            true => &[Value::Int64(1)],
            false => &[],
        };
        let stmt = parse_one(&sql).unwrap();
        let want = at_once(&mut s, &stmt, params);
        let (got, is_parted) = in_parts(&mut s, &stmt, params);
        let (got, want) = (text(&got), text(&want));
        if got != want || is_parted != want_parts {
            wrong.push(format!("{sql}: {got} not {want}, in parts: {is_parted}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn the_clock_stands_still() {
    let _alone = alone(1);
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY);
         INSERT INTO t SELECT i FROM generate_series(1, 50) i",
    );
    let stmt = parse_one("SELECT now() FROM t").unwrap();
    for start in ["SELECT 1", "BEGIN"] {
        run(&mut s, start);
        let (res, is_parted) = in_parts(&mut s, &stmt, &[]);
        let rows = res.unwrap().1;
        assert!(is_parted && rows.len() == 50, "{start}");
        assert!(rows.iter().all(|r| *r == rows[0]), "{start}: {rows:?}");
    }
}

#[test]
fn which_statements_run_in_parts() {
    // A result of 16 parts is large even if it takes reading the whole table to find it.
    let _alone = alone(200 * 1024);
    let st = store();
    let mut s = sess(&st);
    let v = "x".repeat(2_000);
    run(
        &mut s,
        &format!(
            "CREATE TABLE t (id INT PRIMARY KEY, v TEXT, n INT);
                  CREATE INDEX t_n ON t (n);
                  CREATE TABLE plain (id INT, v TEXT);
                  INSERT INTO t SELECT i, '{v}', i FROM generate_series(1, 2000) i;
                  INSERT INTO plain SELECT id, v FROM t;
                  CREATE TYPE pair AS (a INT, b TEXT);
                  CREATE TABLE late (id INT PRIMARY KEY DEFERRABLE, v TEXT);
                  CREATE TABLE nets (id INET PRIMARY KEY, n CIDR, v TEXT);
                  CREATE TABLE pairs (id INT PRIMARY KEY, v TEXT, p pair);
                  INSERT INTO late SELECT id, v FROM t;
                  INSERT INTO nets SELECT ('10.0.' || id / 250 || '.' || id % 250)::inet,
                      '10.0.0.0/8', v FROM t;
                  INSERT INTO pairs SELECT id, v, ROW(id, v)::pair FROM t"
        ),
    );
    for (sql, want) in [
        ("SELECT * FROM t", true),
        ("SELECT * FROM t ORDER BY id DESC", true),
        (
            "SELECT id, v FROM t WHERE id % 2 = 0 OR true ORDER BY id DESC",
            true,
        ),
        (
            "SELECT v FROM t WHERE id > 100 ORDER BY id LIMIT 1500",
            true,
        ),
        ("SELECT v FROM t ORDER BY id LIMIT 500", true),
        ("SELECT * FROM plain", true),
        ("SELECT * FROM late", true),
        ("SELECT id, n, v FROM nets ORDER BY id", true),
        // It is no key of the rows, but has an index.
        ("SELECT * FROM late ORDER BY id", true),
        // Its values have types of their own.
        ("SELECT * FROM pairs", false),
        ("SELECT id, v FROM pairs", true),
        ("SELECT id FROM pairs WHERE (p).a > 0", false),
        (
            "SELECT id + 1, upper(v), n > 5 OR v IS NULL, 'x' FROM t",
            true,
        ),
        ("SELECT *, now() FROM t ORDER BY id", true),
        (
            "SELECT CASE WHEN n > 5 THEN 'a' WHEN n > 2 THEN NULL ELSE coalesce(NULL, 'b') END, v FROM t",
            true,
        ),
        // Of the subquery, only the value is left.
        ("SELECT * FROM t WHERE n + 0 > (SELECT 5)", true),
        (
            "SELECT * FROM t WHERE n + 0 >= (SELECT 5) ORDER BY id DESC",
            true,
        ),
        ("SELECT * FROM t WHERE id > (SELECT 5)", true),
        // An index could have used it, but reading the table on all cores is faster.
        ("SELECT * FROM t WHERE n > (SELECT 5)", false),
        (
            "SELECT * FROM t WHERE n + 0 > (SELECT 5) AND n > (SELECT 5)",
            false,
        ),
        ("SELECT * FROM t WHERE n % 2 >= (SELECT 0)", true),
        // Half of the rows are few enough to come at once, as with a constant.
        ("SELECT * FROM t WHERE n % 2 = 0", false),
        ("SELECT * FROM t WHERE n % 2 = (SELECT 0)", false),
        (
            "SELECT * FROM t WHERE n * 4000 > (SELECT avg(n) FROM t)",
            true,
        ),
        ("SELECT * FROM t WHERE n = (SELECT 5)", false),
        ("SELECT * FROM t WHERE n % 2 = (SELECT 1 / 0)", false),
        (
            "SELECT * FROM t WHERE n > (SELECT x.n - 1 FROM t x WHERE x.id = t.id)",
            false,
        ),
        // Numbers have no time to round down to.
        ("SELECT date_trunc('day', n), v FROM t", false),
        ("SELECT * FROM t LIMIT 5", false),
        ("SELECT * FROM t WHERE n > 100 ORDER BY id LIMIT 500", false),
        ("SELECT * FROM t WHERE id > 1990", false),
        ("SELECT * FROM t WHERE id % 100 = 0", false),
        ("SELECT * FROM t ORDER BY n", true),
        ("SELECT * FROM t WHERE n > 100 ORDER BY n DESC", true),
        // The index range is small.
        ("SELECT * FROM t WHERE n > 1500 ORDER BY n", false),
        ("SELECT * FROM t ORDER BY v", false),
    ] {
        let stmt = parse_one(sql).unwrap();
        assert_eq!(in_parts(&mut s, &stmt, &[]).1, want, "{sql}");
    }
}

/// A subquery in `WHERE` reads the same version of the table as all parts.
#[test]
fn a_subquery_has_the_snapshot_of_the_rows() {
    let _alone = alone(1);
    let st = store();
    let (mut s, mut other) = (sess(&st), sess(&st));
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, n INT); CREATE INDEX t_n ON t (n);
         INSERT INTO t SELECT i, i FROM generate_series(1, 500) i",
    );
    for (i, sql) in [
        "SELECT id FROM t WHERE n + 0 >= (SELECT min(n) FROM t)",
        "SELECT id FROM t WHERE n * 2 >= (SELECT 2 * min(n) FROM t)",
    ]
    .into_iter()
    .enumerate()
    {
        for begin in ["", "BEGIN", "BEGIN ISOLATION LEVEL REPEATABLE READ"] {
            run(&mut s, begin);
            let stmt = parse_one(sql).unwrap();
            assert!(s.can_stream(&stmt), "{sql}");
            let (first, rest) = s
                .execute_in_parts(&stmt, &[], Vec::new(), |_| Ok(()))
                .unwrap();
            let (mut stream, running) = rest.expect(sql);
            run(
                &mut other,
                "UPDATE t SET n = n + 100; DELETE FROM t WHERE id > 25",
            );
            let rest = all_rows(&s, &mut stream).unwrap();
            assert_eq!(first.rows.len() + rest.len(), 500, "{i} {begin}");
            drop(running);
            run(
                &mut other,
                "DELETE FROM t; INSERT INTO t SELECT i, i FROM generate_series(1, 500) i",
            );
            if !begin.is_empty() {
                // Its own changes count, for the subquery and for the rows.
                run(&mut s, "ROLLBACK; BEGIN; UPDATE t SET n = -n WHERE id < 10");
                let (result, _) = in_parts(&mut s, &stmt, &[]);
                assert_eq!(result.unwrap().1.len(), 500, "{sql}");
                run(&mut s, "ROLLBACK");
            }
        }
    }
}

/// If a subquery has no value, the first row that needs it reports that, and nobody else.
#[test]
fn a_subquery_without_a_value_fails_before_the_first_part() {
    let _alone = alone(1_000);
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, n INT, v TEXT); CREATE INDEX t_n ON t (n);
         INSERT INTO t SELECT i, i, 'text ' || i FROM generate_series(1, 500) i;
         CREATE TABLE none (id INT PRIMARY KEY, n INT, v TEXT);
         CREATE SEQUENCE q;
         CREATE FUNCTION f() RETURNS INT LANGUAGE plpgsql AS 'BEGIN RETURN 5; END'",
    );
    for (subquery, want) in [
        ("(SELECT 1 / 0)", Err("22012")),
        ("(SELECT 1 / (count(*) - 500)::int FROM t)", Err("22012")),
        ("(SELECT id FROM t)", Err("21000")),
        (
            "(SELECT 1 / (x.id - 400) FROM t x WHERE x.id = t.id)",
            Err("22012"),
        ),
        // These have one, but cannot run early.
        ("(SELECT nextval('q')::int * 0 + 5)", Ok(495)),
        ("(SELECT f())", Ok(495)),
        ("(SELECT x.id - 1 FROM t x WHERE x.id = t.id)", Ok(500)),
        ("(SELECT 5)", Ok(495)),
        ("(SELECT NULL::int)", Ok(0)),
        ("(SELECT id FROM none)", Ok(0)),
    ] {
        for column in ["n", "n + 0", "0 + (SELECT 0) + n"] {
            for order in ["", "ORDER BY id DESC", "ORDER BY n"] {
                let mut check = |from: &str, want: std::result::Result<usize, &str>| {
                    let sql = format!("SELECT * FROM {from} AND {column} > {subquery} {order}");
                    let stmt = parse_one(&sql).unwrap();
                    let results = [
                        at_once(&mut s, &stmt, &[]),
                        in_parts(&mut s, &stmt, &[]).0,
                        // Whatever `can_stream` thinks.
                        offered(&mut s, &stmt, &[]).0,
                    ];
                    for result in results {
                        let got = result.map(|r| r.1.len());
                        let got = got.as_ref().map(|n| *n).map_err(|e| e.sqlstate());
                        assert_eq!(got, want, "{sql}");
                    }
                };
                check("t WHERE true", want);
                check("t WHERE v LIKE 'text%'", want);
                check("t WHERE v = 'no'", Ok(0));
                check("none t WHERE true", Ok(0));
            }
        }
    }
}

/// The rows come from an index, in its order. This needs more entries than are read at once.
#[test]
fn an_index_has_the_rows_in_order() {
    let _alone = alone(1);
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, few INT, near INT, far INT, name TEXT, price NUMERIC, tag INT);
         CREATE INDEX t_tag ON t (tag);
         CREATE INDEX t_few ON t (few);
         CREATE INDEX t_near ON t (near);
         CREATE INDEX t_far ON t (far);
         CREATE INDEX t_name ON t (name);
         CREATE INDEX t_both ON t (few, near);
         CREATE INDEX t_price ON t (few, price);
         INSERT INTO t SELECT i, nullif(i % 4, 3), CASE WHEN i % 700 = 0 THEN NULL ELSE i / 3 END,
             i * 7919 % 10007, 'name ' || lpad((i / 3)::text, 4, '0'), i / 7.0, i % 50 FROM generate_series(1, 5000) i;
         CREATE TABLE heap (id INT, near INT, few INT);
         CREATE INDEX heap_near ON heap (near);
         CREATE INDEX heap_few ON heap (few);
         INSERT INTO heap SELECT i, i / 3, i % 2 FROM generate_series(1, 5000) i",
    );
    // The query, and whether it can do without reading all rows first.
    let queries = [
        ("SELECT * FROM t ORDER BY near", true),
        ("SELECT * FROM t ORDER BY near DESC", true),
        ("SELECT id, near * 2 FROM t ORDER BY near NULLS FIRST", true),
        ("SELECT * FROM t ORDER BY near DESC NULLS LAST", true),
        ("SELECT * FROM t ORDER BY near, id", true),
        ("SELECT * FROM t ORDER BY near DESC, id DESC", true),
        ("SELECT * FROM t ORDER BY near LIMIT 3000 OFFSET 10", true),
        (
            "SELECT * FROM t ORDER BY near DESC LIMIT 3000 OFFSET 10",
            true,
        ),
        ("SELECT * FROM t ORDER BY name", true),
        ("SELECT * FROM heap ORDER BY near", true),
        ("SELECT * FROM heap ORDER BY near DESC", true),
        // The first range of values is one large group each time.
        ("SELECT * FROM t WHERE few >= 0 ORDER BY few", true),
        ("SELECT * FROM t WHERE few >= 0 ORDER BY few DESC", true),
        (
            "SELECT * FROM t WHERE few <= 1 ORDER BY few DESC, id DESC",
            true,
        ),
        ("SELECT * FROM t WHERE tag = 1", true),
        ("SELECT * FROM t WHERE tag = 1 ORDER BY id DESC", true),
        ("SELECT * FROM heap WHERE few = 1", true),
        ("SELECT * FROM t WHERE few = 1 ORDER BY near DESC", true),
        (
            "SELECT * FROM t WHERE few = 1 AND near > 200 ORDER BY near",
            true,
        ),
        (
            "SELECT * FROM t WHERE near > 300 AND id % 2 = 0 ORDER BY near DESC",
            true,
        ),
        ("SELECT * FROM t WHERE near BETWEEN 100 AND 1500", true),
        ("SELECT * FROM t WHERE far > 500 ORDER BY far DESC", true),
        ("SELECT * FROM t WHERE far > 500", true),
        (
            "SELECT * FROM t WHERE name > 'name 02' ORDER BY name DESC",
            true,
        ),
        // A page starts after a row.
        (
            "SELECT * FROM t WHERE near >= 100 AND (near > 100 OR near = 100 AND id > 301) ORDER BY near, id",
            true,
        ),
        (
            "SELECT * FROM t WHERE near <= 1500 AND (near < 1500 OR near = 1500 AND id < 4501)
             ORDER BY near DESC, id DESC",
            true,
        ),
        (
            "SELECT * FROM t WHERE few = 1 AND (near > 200 OR near = 200 AND id > 601) ORDER BY near, id",
            true,
        ),
        (
            "SELECT * FROM t WHERE near >= 0 AND (near > 1600 OR near = 1600 AND id > 4801) ORDER BY near, id",
            true,
        ),
        // The index finds so many rows that the table is read instead.
        ("SELECT * FROM t WHERE near > 5 ORDER BY id", true),
        ("SELECT * FROM t WHERE few >= 1 AND id % 2 = 0", true),
        // The index finds much less than the primary key. The rows stay in the order of the table.
        (
            "SELECT * FROM t WHERE id > 5 AND near BETWEEN 100 AND 200",
            true,
        ),
        (
            "SELECT * FROM t WHERE id > 5 AND far BETWEEN 100 AND 900",
            true,
        ),
        (
            "SELECT * FROM t WHERE id > 5 AND far BETWEEN 100 AND 900 ORDER BY id DESC",
            true,
        ),
        (
            "SELECT * FROM t WHERE id > 5 AND near BETWEEN 100 AND 200 ORDER BY near",
            true,
        ),
        // Each row would be on another page.
        ("SELECT * FROM t ORDER BY far", false),
        ("SELECT * FROM t ORDER BY tag", false),
        // These may need the table in another order, or a sort.
        ("SELECT * FROM t WHERE id % 50 = 0 ORDER BY near", false),
        ("SELECT * FROM t ORDER BY near, name", false),
        ("SELECT * FROM t ORDER BY near, id DESC", false),
        (
            "SELECT * FROM t WHERE near > 5 ORDER BY near LIMIT 900",
            false,
        ),
        // Older versions had other keys for some numbers, after each value of the first column.
        ("SELECT * FROM t WHERE few >= 0 ORDER BY few, price", false),
        ("SELECT * FROM t WHERE few = 1 ORDER BY price", true),
    ];
    let check = |s: &mut Session, when: &str, streams: bool| {
        for (sql, want_parts) in queries {
            let stmt = parse_one(sql).unwrap();
            PART_BYTES.store(usize::MAX, Relaxed);
            let want = text(&at_once(s, &stmt, &[]));
            for size in [1, 3_000, 100_000] {
                PART_BYTES.store(size, Relaxed);
                let (got, is_parted) = in_parts(s, &stmt, &[]);
                assert!(text(&got) == want, "{sql} in parts of {size}, {when}");
                let is_expected = is_parted == (want_parts && streams);
                assert!(size > 3_000 || is_expected, "{sql}, {when}: {is_parted}");
            }
        }
    };
    check(&mut s, "at first", true);
    run(
        &mut s,
        "BEGIN; UPDATE heap SET id = 0 WHERE id = 7; UPDATE t SET far = -1 WHERE id = 9",
    );
    check(&mut s, "with own changes", false);
    run(
        &mut s,
        "ROLLBACK; BEGIN; DROP INDEX t_near; CREATE INDEX t_new ON t (near)",
    );
    let stmt = parse_one("SELECT * FROM t ORDER BY near").unwrap();
    PART_BYTES.store(1, Relaxed);
    let (got, is_parted) = in_parts(&mut s, &stmt, &[]);
    assert_eq!((got.unwrap().1.len(), is_parted), (5_000, false));
    run(
        &mut s,
        "ROLLBACK; UPDATE t SET near = near + 1, few = 2 WHERE id % 3 = 0",
    );
    run(
        &mut s,
        "DELETE FROM t WHERE id % 7 = 0; DELETE FROM heap WHERE near = 40",
    );
    check(&mut s, "after changes", true);
}

/// The keys of arrays and JSON are texts, also in the fields of composite types.
#[test]
fn composite_columns_come_in_the_order_of_their_values() {
    let _alone = alone(1);
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TYPE list AS (a INT[]); CREATE TYPE outer_list AS (i INT, l list);
         CREATE TYPE doc AS (j JSONB); CREATE TYPE pair AS (i INT, x TEXT);
         CREATE TABLE t (id INT PRIMARY KEY, a list, b outer_list, c doc, e pair);
         INSERT INTO t SELECT i, ROW(ARRAY[i]), ROW(1, ROW(ARRAY[i])), ROW(to_jsonb(i)),
             ROW(i, 'x') FROM generate_series(1, 2000) i;
         CREATE INDEX t_a ON t (a); CREATE INDEX t_b ON t (b); CREATE INDEX t_c ON t (c);
         CREATE INDEX t_e ON t (e)",
    );
    let mut wrong = Vec::new();
    for (c, bound) in [
        ("a", "ROW(ARRAY[9])::list"),
        ("b", "ROW(1, ROW(ARRAY[9])::list)::outer_list"),
        ("c", "ROW('9'::jsonb)::doc"),
        ("e", "ROW(9, 'x')::pair"),
    ] {
        for (rest, want) in [
            (format!("ORDER BY {c}"), (1..=2000).collect::<Vec<i64>>()),
            (format!("ORDER BY {c} DESC"), (1..=2000).rev().collect()),
            (format!("ORDER BY {c} LIMIT 12"), (1..=12).collect()),
            (
                format!("ORDER BY {c} DESC LIMIT 12"),
                (1989..=2000).rev().collect(),
            ),
            (
                format!("WHERE {c} > {bound} ORDER BY {c} LIMIT 3"),
                vec![10, 11, 12],
            ),
            (
                format!("WHERE {c} > {bound} ORDER BY {c}"),
                (10..=2000).collect(),
            ),
            (
                format!("WHERE {c} <= {bound} ORDER BY id"),
                (1..=9).collect(),
            ),
        ] {
            let sql = format!("SELECT id FROM t {rest}");
            let stmt = parse_one(&sql).unwrap();
            let got = in_parts(&mut s, &stmt, &[]).0.map(|r| r.1);
            let want: Vec<_> = want.into_iter().map(|i| vec![Value::Int64(i)]).collect();
            if !got.as_ref().is_ok_and(|got| *got == want) {
                let got = format!("{got:?}");
                wrong.push(format!("{sql}: {}", got.get(..100).unwrap_or(&got)));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// An index is only used instead of the table, or of another index, if that does not mean to read a
/// page for each row.
#[test]
fn an_index_in_another_order_than_the_table_is_not_used() {
    let _alone = alone(1);
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, half INT, late INT, same INT, most_null INT, some_null INT,
             moved INT, tenant INT, email INT, at INT);
         INSERT INTO t SELECT i,
             CASE WHEN i <= 10000 THEN 0 ELSE i * 7919 % 20011 END,
             CASE WHEN i <= 15000 THEN i ELSE 20000 + i * 7919 % 20011 END,
             i / 9,
             CASE WHEN i % 10 = 0 THEN i END,
             CASE WHEN i % 1000 > 0 THEN i END,
             CASE WHEN i % 100 = 0 THEN 1 + i * 7919 % 20011 ELSE i END,
             i % 3, i * 7919 % 20011, i
         FROM generate_series(1, 20000) i;
         CREATE INDEX t_half ON t (half); CREATE INDEX t_late ON t (late); CREATE INDEX t_same ON t (same);
         CREATE INDEX t_most ON t (most_null); CREATE INDEX t_some ON t (some_null); CREATE INDEX t_moved ON t (moved);
         CREATE INDEX t_tenant ON t (tenant); CREATE INDEX t_email ON t (tenant, email);
         CREATE INDEX t_at ON t (tenant, at);
         CREATE TABLE u (id INT PRIMARY KEY, tenant INT, email INT);
         INSERT INTO u SELECT id, tenant, email FROM t; CREATE INDEX u_email ON u (tenant, email);
         CREATE TABLE v (id INT PRIMARY KEY, tenant INT, at INT);
         INSERT INTO v SELECT id, tenant, at FROM t; CREATE INDEX v_tenant ON v (tenant)",
    );
    let mut wrong = Vec::new();
    for (sql, want_parts) in [
        ("SELECT * FROM t ORDER BY same", true),
        ("SELECT * FROM t ORDER BY same DESC", true),
        ("SELECT * FROM t ORDER BY some_null", true),
        ("SELECT * FROM t ORDER BY moved", true),
        // Random after the first half.
        ("SELECT * FROM t ORDER BY half", false),
        ("SELECT * FROM t ORDER BY half DESC", false),
        ("SELECT * FROM t ORDER BY half NULLS FIRST", false),
        // Random in the last quarter.
        ("SELECT * FROM t ORDER BY late", false),
        ("SELECT * FROM t ORDER BY late DESC", false),
        // A third of the table: that is read instead of an index.
        ("SELECT * FROM t WHERE tenant = 1", true),
        // The planner looks these up in an index with more columns.
        ("SELECT * FROM t WHERE tenant = 1 ORDER BY at", true),
        ("SELECT * FROM t WHERE tenant = 1 ORDER BY email", false),
        (
            "SELECT * FROM t WHERE tenant = 1 ORDER BY email DESC",
            false,
        ),
        // With one index only, all rows are read in its order in any case.
        ("SELECT * FROM u WHERE tenant = 1 ORDER BY email", true),
        ("SELECT * FROM v WHERE tenant = 1", true),
    ] {
        let stmt = parse_one(sql).unwrap();
        let want = at_once(&mut s, &stmt, &[]);
        let (got, is_parted) = in_parts(&mut s, &stmt, &[]);
        assert!(text(&got) == text(&want), "{sql}");
        if is_parted != want_parts {
            wrong.push(sql);
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn all_sort_keys_are_computed() {
    let _alone = alone(1);
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, v INT); CREATE SEQUENCE q;
         INSERT INTO t SELECT i, i FROM generate_series(1, 50) i",
    );
    let stmt = parse_one("SELECT id FROM t ORDER BY id, nextval('q')").unwrap();
    let (got, is_parted) = in_parts(&mut s, &stmt, &[]);
    assert_eq!((got.unwrap().1.len(), is_parted), (50, false));
    let stmt = parse_one("SELECT nextval('q')").unwrap();
    let next = at_once(&mut s, &stmt, &[]).unwrap().1;
    assert_eq!(format!("{next:?}"), "[[Int64(51)]]");
    for (sql, want) in [
        ("SELECT id FROM t ORDER BY id, 1 / (v - 7)", "22012"),
        ("SELECT id FROM t ORDER BY id, nothing", "42703"),
        ("SELECT id FROM t ORDER BY id, 2", "42P10"),
    ] {
        let stmt = parse_one(sql).unwrap();
        for run_parts in [in_parts, offered] {
            let res = run_parts(&mut s, &stmt, &[]).0;
            assert_eq!(res.unwrap_err().sqlstate(), want, "{sql}");
        }
    }
}

#[test]
fn statements_that_cannot_run_in_parts() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, v INT); CREATE SEQUENCE q;
         CREATE FUNCTION f(n INT) RETURNS INT LANGUAGE sql AS 'SELECT n';
         CREATE FUNCTION g(n INT) RETURNS INT LANGUAGE plpgsql AS 'BEGIN RETURN n; END'",
    );
    let can = |s: &Session, sql: &str| s.can_stream(&parse_one(sql).unwrap());
    for sql in [
        "SELECT * FROM t",
        "SELECT id, v::text FROM t WHERE abs(v) > 3 ORDER BY id LIMIT 10 OFFSET 5",
        "SELECT * FROM t WHERE v < extract(epoch FROM now())",
        "SELECT id AS x, v FROM t ORDER BY 1, t.v DESC, x",
        "SELECT * FROM t WHERE v > (SELECT avg(v) FROM t) - 1 AND id > 5",
        "SELECT v * 2 + 1, lower(v::text) || 'x', CASE WHEN v IN (1, 2) THEN now() END FROM t",
        "SELECT * FROM t a JOIN t b ON a.id = b.id LEFT JOIN t c ON c.v = b.v",
        "SELECT a.id FROM t a, t b WHERE a.id = b.v ORDER BY a.id",
    ] {
        assert!(can(&s, sql), "{sql}");
    }
    for sql in [
        "SELECT * FROM t FOR UPDATE",
        "SELECT * FROM t WHERE f(v) > 0",
        "SELECT * FROM t WHERE g(v) > 0",
        "SELECT f(v) FROM t",
        "SELECT abs(f(v)) FROM t",
        "SELECT CASE WHEN v > 3 THEN g(v) END FROM t",
        "SELECT nextval('q') FROM t",
        "SELECT v + currval('q') FROM t",
        "SELECT random() FROM t",
        "SELECT v * random() FROM t",
        "SELECT clock_timestamp() FROM t",
        "SELECT gen_random_uuid() FROM t",
        "SELECT current_setting('a.b') || v FROM t",
        "SELECT set_config('a.b', 'x', false) FROM t",
        "SELECT ARRAY[v] FROM t",
        "SELECT v = ANY (ARRAY[1, 2]) FROM t",
        "SELECT concat(max(v), 'x') FROM t",
        "SELECT v - lag(v) OVER () FROM t",
        "SELECT lower(unnest(ARRAY['A'])) FROM t",
        "SELECT * FROM t WHERE nextval('q') > v",
        "SELECT * FROM t WHERE setval('q', 5) > v",
        "SELECT * FROM t WHERE currval('q') > v",
        "SELECT * FROM t WHERE random() > v",
        "SELECT * FROM t WHERE current_setting('a.b') = 'x'",
        "SELECT * FROM t WHERE pg_advisory_lock(v) IS NULL",
        "SELECT * FROM t LIMIT nextval('q')",
        "SELECT * FROM t LIMIT (SELECT 1)",
        "SELECT * FROM t OFFSET (SELECT 1)",
        "SELECT * FROM t ORDER BY (SELECT 1)",
        "SELECT * FROM t ORDER BY (SELECT count(*) FROM t o WHERE o.v = t.id) DESC LIMIT 10",
        "SELECT * FROM t ORDER BY id, nextval('q')",
        "SELECT * FROM t ORDER BY id, f(id)",
        "SELECT * FROM t ORDER BY id, random()",
        "SELECT * FROM t ORDER BY id, CASE WHEN EXISTS (SELECT 1 FROM t) THEN 1 END",
        "SELECT * FROM t ORDER BY abs(id)",
        "SELECT (SELECT 1) FROM t",
        "SELECT v IN (SELECT 1) FROM t",
        "SELECT coalesce(v, (SELECT 1)) FROM t",
        "SELECT * FROM t WHERE EXISTS (SELECT 1 FROM t)",
        "SELECT * FROM t WHERE CASE WHEN v = (SELECT 1) THEN true ELSE false END",
        "SELECT * FROM t WHERE v IN (SELECT 1)",
        "SELECT * FROM t WHERE v = ANY (SELECT 1)",
        "SELECT * FROM t WHERE v = (SELECT 1) AND random() > v",
        "SELECT DISTINCT v FROM t",
        "SELECT v FROM t GROUP BY v",
        "SELECT max(v) FROM t",
        "SELECT row_number() OVER () FROM t",
        "SELECT generate_series(1, v) FROM t",
        "SELECT * FROM t UNION ALL SELECT * FROM t",
        "WITH x AS (SELECT 1) SELECT * FROM t",
        "SELECT * FROM t a RIGHT JOIN t b ON a.id = b.id",
        "SELECT * FROM t a FULL JOIN t b ON a.id = b.id",
        "SELECT * FROM t a JOIN t b USING (id)",
        "SELECT * FROM t a JOIN t b ON a.id = b.id AND f(a.v) > 0",
        "SELECT * FROM t a JOIN t b ON a.id = (SELECT max(id) FROM t)",
        "SELECT * FROM t a JOIN (SELECT * FROM t) b ON a.id = b.id",
        "SELECT * FROM t a, LATERAL (SELECT * FROM t WHERE id = a.v) b",
        "SELECT * FROM t a, generate_series(1, a.v) b",
        "SELECT max(a.v) FROM t a JOIN t b ON a.id = b.id",
        "SELECT * FROM t a JOIN t b ON a.id = b.id FOR UPDATE",
        "SELECT * FROM (SELECT * FROM t) x",
        "SELECT * FROM generate_series(1, 3)",
        "VALUES (1)",
        "INSERT INTO t VALUES (1, 1) RETURNING *",
    ] {
        assert!(!can(&s, sql), "{sql}");
    }
    run(&mut s, "SET kvist.track_reads = on");
    assert!(!can(&s, "SELECT * FROM t"));
    run(
        &mut s,
        "SET kvist.track_reads = off; BEGIN ISOLATION LEVEL SERIALIZABLE",
    );
    assert!(!can(&s, "SELECT * FROM t"));
    assert!(!can(&s, "SELECT * FROM t a JOIN t b ON a.id = b.id"));
}

/// A statement that hands over to a stream runs again if that cannot start. So it must not have run a
/// subquery that writes or locks before.
#[test]
fn a_subquery_with_effects_runs_once() {
    let _alone = alone(1);
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, v INT); CREATE TABLE log (n INT); CREATE SEQUENCE q;
         CREATE FUNCTION f(n INT) RETURNS INT LANGUAGE plpgsql AS
             'BEGIN INSERT INTO log VALUES (n); RETURN n; END';
         INSERT INTO t SELECT i, i FROM generate_series(1, 2000) i",
    );
    for (i, subquery) in (1..).zip([
        "(SELECT f(nextval('q')::int) * 0)",
        "(SELECT f(nextval('q')::int) * 0 FROM t WHERE id = 1 FOR UPDATE)",
    ]) {
        let sql = format!("SELECT * FROM t WHERE v > {subquery}");
        let (result, was_large) = in_parts(&mut s, &parse_one(&sql).unwrap(), &[]);
        assert_eq!((result.unwrap().1.len(), was_large), (2000, false), "{sql}");
        let done = parse_one("SELECT last_value, (SELECT count(*) FROM log) FROM q").unwrap();
        assert_eq!(
            at_once(&mut s, &done, &[]).unwrap().1,
            [[Value::Int64(i), Value::Int64(i)]],
            "{sql}"
        );
    }
    let sql = "SELECT * FROM t WHERE v > (SELECT id FROM t WHERE id = 1 FOR UPDATE)";
    let (result, was_large) = in_parts(&mut s, &parse_one(sql).unwrap(), &[]);
    assert_eq!((result.unwrap().1.len(), was_large), (1999, false));
}

/// Only parts of a large table match. Several threads look for them, unless they are many.
#[test]
fn few_rows_of_a_large_table_come_at_once() {
    let _alone = alone(4096);
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, name TEXT, body TEXT);
         INSERT INTO t SELECT i, 'Name ' || i, repeat('b', 200) FROM generate_series(1, 3000) i",
    );
    for (condition, is_large) in [
        ("name ILIKE '%99'", false),
        ("name ILIKE '%99' ORDER BY id DESC", false),
        ("name ILIKE 'name%'", true),
        ("name ILIKE 'name%' ORDER BY id DESC", true),
    ] {
        let stmt = parse_one(&format!("SELECT * FROM t WHERE {condition}")).unwrap();
        let (parts, was_large) = in_parts(&mut s, &stmt, &[]);
        assert_eq!(
            text(&parts),
            text(&at_once(&mut s, &stmt, &[])),
            "{condition}"
        );
        assert_eq!(was_large, is_large, "{condition}");
    }
}

/// Only the columns of the condition are read of a row that it leaves out. So a damaged value in one of
/// the others does not matter there, as in a scan that is not sent in parts.
#[test]
fn rows_that_do_not_match_are_not_decoded() {
    let _alone = alone(4096);
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, body TEXT, k INT, more TEXT);
         INSERT INTO t SELECT i, CASE i WHEN 2000 THEN 'damaged' ELSE repeat('b', 200) END, i % 10, 'm' || i
           FROM generate_series(1, 3000) i;
         CREATE TABLE names (u INT PRIMARY KEY, name TEXT);
         INSERT INTO names SELECT i, 'n' || i FROM generate_series(0, 9) i",
    );
    let is_it = |row: &Vec<u8>| row.windows(7).position(|w| w == b"damaged");
    let all = st.read_branch("main").unwrap().scan_prefix(b"").unwrap();
    let mut batch = WriteBatch::new("main");
    for (key, mut row) in all {
        if let Some(at) = is_it(&row) {
            row[at] = 0xFF; // Not UTF-8.
            batch.put(key, row);
        }
    }
    st.commit(batch).unwrap();
    let mut wrong = Vec::new();
    for from in ["t", "t JOIN names n ON n.u = t.k"] {
        for (condition, want) in [
            ("k <> 0", Some(2700)),
            ("k <> 0 AND more <> 'm7'", Some(2699)),
            ("k + t.id % 10 > 0", Some(2700)),
            ("k <> 1", None),
            ("t.id > 0", None),
            ("k <> 0 AND body <> ''", None),
        ] {
            let stmt = parse_one(&format!("SELECT * FROM {from} WHERE {condition}")).unwrap();
            let (result, was_large) = in_parts(&mut s, &stmt, &[]);
            let found = result.map(|(_, rows)| rows.len()).ok();
            // An error in the first part comes before the others.
            if found != want || want.is_some() && !was_large {
                wrong.push(format!(
                    "{from}, {condition}: {found:?}, in parts: {was_large}"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}
