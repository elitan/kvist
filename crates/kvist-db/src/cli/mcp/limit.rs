//! Keeps answers small enough for the context of an agent, and says what was left out.

use serde_json::{Map, Value, json};

use crate::{BranchDiff, RowSample, SchemaDiffSql, WireQueryResult};

/// Most bytes of a result, counted by [`cost`]. The rest of an answer of 32 KB is for its frame.
pub const BUDGET: usize = 31 << 10;
/// Longest value of a row, in bytes.
const MAX_CELL: usize = 1024;
/// Longest error message or definition, in bytes.
pub const MAX_TEXT: usize = 4096;
pub const MAX_NAME: usize = 256;

const ROWS_HINT: &str = "Not everything is shown. Select only the columns you need, add LIMIT and \
                         OFFSET, or read a long value in parts with substr().";
/// The bytes that a value adds to an answer, with a comma. It is there twice: as JSON, and as text
/// with that JSON, for clients that only know one of them.
pub fn cost(value: &Value) -> usize {
    let json = value.to_string();
    json.len() + Value::String(json).to_string().len()
}

/// Cut off a text that is longer than `max` bytes. A control character counts for the six bytes that
/// it takes in JSON.
pub fn cut(text: String, max: usize) -> String {
    let mut size = 0;
    let end = text.char_indices().find(|(_, c)| {
        size += match c {
            '\n' | '\r' | '\t' => 1,
            c if c.is_ascii_control() => 6,
            c => c.len_utf8(),
        };
        size > max
    });
    let Some((end, _)) = end else {
        return text;
    };
    let kept = &text[..end];
    format!("{kept}… [truncated, {} chars total]", text.chars().count())
}

/// Make the lists of an object shorter until it is within `budget`, each time the one that takes the
/// most. A list `x` that is not whole gets its length as `x_total`.
pub fn fit(object: &mut Value, budget: usize, hint: &str) {
    let mut size = cost(object);
    let Some(fields) = object.as_object_mut().filter(|_| size > budget) else {
        return;
    };
    // For what is added below.
    let budget = budget.saturating_sub(1024);
    let mut lists: Vec<(String, Vec<usize>, usize)> = fields
        .iter()
        .filter_map(|(name, list)| {
            let costs: Vec<usize> = list.as_array()?.iter().map(cost).collect();
            let sum = costs.iter().sum();
            Some((name.clone(), costs, sum))
        })
        .collect();
    while size > budget
        && let Some((_, costs, sum)) = lists.iter_mut().max_by_key(|(_, _, sum)| *sum)
        && let Some(last) = costs.pop()
    {
        *sum -= last;
        size -= last;
    }
    for (name, costs, _) in lists {
        if let Some(list) = fields[&name].as_array_mut()
            && list.len() > costs.len()
        {
            let total = list.len();
            list.truncate(costs.len());
            fields
                .entry(format!("{name}_total"))
                .or_insert(json!(total));
        }
    }
    fields.insert("truncated".into(), json!(true));
    fields.insert("hint".into(), json!(hint));
}

/// The rows of a query, at most `max_rows` and as many as fit.
pub fn query_reply(result: WireQueryResult, max_rows: usize, budget: usize) -> Value {
    let found = result.rows.len();
    let mut truncated = result.truncated || found > max_rows;
    let mut reply = Map::from_iter([
        ("rowCount".to_string(), json!(result.row_count)),
        ("command".to_string(), json!(result.command)),
    ]);
    let mut left = budget.saturating_sub(1024);

    // The first columns if there are too many, so that rows still fit.
    let all_columns = result.columns.len();
    let mut columns = Vec::new();
    let mut columns_left = left / 2;
    for name in result.columns {
        let name = json!(cut(name, MAX_NAME));
        let Some(rest) = columns_left.checked_sub(cost(&name)) else {
            break;
        };
        columns_left = rest;
        columns.push(name);
    }
    left = left.saturating_sub(columns.iter().map(cost).sum());
    if columns.len() < all_columns {
        truncated = true;
        reply.insert("total_columns".into(), json!(all_columns));
    }

    let mut rows = Vec::new();
    // Shorter values if not even one row fits.
    for max_cell in [MAX_CELL, 256, 64, 16] {
        for row in result.rows.iter().take(max_rows) {
            let mut is_cut = false;
            let cells = row.iter().take(columns.len()).map(|cell| {
                let text = cell.as_ref()?;
                is_cut |= text.len() > max_cell;
                Some(cut(text.clone(), max_cell))
            });
            let row = json!(cells.collect::<Vec<_>>());
            let Some(rest) = left.checked_sub(cost(&row)) else {
                truncated = true;
                break;
            };
            left = rest;
            truncated |= is_cut;
            rows.push(row);
        }
        if !rows.is_empty() {
            break;
        }
    }
    if truncated {
        reply.insert("returned_rows".into(), json!(rows.len()));
        // The server stops at some point, and does not say how many there are.
        if !result.truncated {
            reply.insert("total_rows".into(), json!(found));
        }
        reply.insert("hint".into(), json!(ROWS_HINT));
    }
    reply.insert("columns".into(), columns.into());
    reply.insert("rows".into(), rows.into());
    reply.insert("truncated".into(), json!(truncated));
    reply.into()
}

/// A diff with all counts, and as much of the definitions and rows as fits.
pub fn diff_reply(mut diff: BranchDiff, budget: usize, hint: &str) -> Value {
    let whole = json!(diff);
    if cost(&whole) <= budget {
        return whole;
    }
    let texts: Vec<String> = (diff.schema.iter_mut())
        .map(|change| std::mem::take(&mut change.diff))
        .collect();
    let samples: Vec<Vec<RowSample>> = (diff.tables.iter_mut())
        .map(|table| std::mem::take(&mut table.samples))
        .collect();
    diff.truncated = true;
    let mut reply = json!(diff);
    reply["hint"] = json!(hint);
    let left = budget.saturating_sub(cost(&reply));

    // Rows go first, as the definitions say more. In the end there is neither.
    let cut_all = |max| -> Vec<Value> {
        let texts = texts.iter().map(|text| json!(cut(text.clone(), max)));
        texts.collect()
    };
    let sum = |values: &[Value]| values.iter().map(cost).sum::<usize>();
    let mut max_text = 8 << 10;
    let mut definitions = cut_all(max_text);
    while sum(&definitions) > left && max_text > 0 {
        max_text = if max_text > 64 { max_text / 2 } else { 0 };
        definitions = cut_all(max_text);
    }
    // The first row of each table, then the second, for as long as all of them fit.
    let mut left = left.saturating_sub(sum(&definitions));
    let mut max_rows = 0;
    while samples.iter().any(|rows| rows.len() > max_rows) {
        let next = samples.iter().filter_map(|rows| rows.get(max_rows));
        let Some(rest) = left.checked_sub(next.map(|row| cost(&json!(row))).sum()) else {
            break;
        };
        left = rest;
        max_rows += 1;
    }
    for (i, text) in definitions.into_iter().enumerate() {
        reply["schema"][i]["diff"] = text;
    }
    for (i, rows) in samples.iter().enumerate() {
        reply["tables"][i]["samples"] = json!(rows[..rows.len().min(max_rows)]);
    }
    fit(&mut reply, budget, hint);
    reply
}

/// Runnable SQL diff bounded to stay under `budget` (32 KB MCP response cap).
pub fn diff_sql_reply(mut diff: SchemaDiffSql, budget: usize, hint: &str) -> Value {
    let whole = json!(diff);
    if cost(&whole) <= budget {
        return whole;
    }
    let total = diff.statements.len();
    let all = std::mem::take(&mut diff.statements);
    diff.sql.clear();
    // Cap long individual warnings first so warnings cannot blow past `budget`.
    for w in &mut diff.warnings {
        *w = cut(std::mem::take(w), MAX_TEXT / 4);
    }
    let mut reply = json!(diff);
    reply["truncated"] = json!(true);
    reply["statements_total"] = json!(total);
    reply["hint"] = json!(hint);
    // Reserve at least half the budget for statements if warnings are large.
    if cost(&reply) > budget / 2 {
        fit(&mut reply, budget / 2, hint);
    }
    let mut kept: Vec<String> = Vec::new();
    for stmt in all {
        let mut candidate = reply.clone();
        let mut next = kept.clone();
        next.push(stmt.clone());
        candidate["sql"] = json!(next.join("\n\n"));
        candidate["statements"] = json!(next);
        if cost(&candidate) <= budget {
            kept = next;
        } else {
            if kept.is_empty() {
                // Even a single statement exceeds the budget: keep a truncated prefix of it.
                let mut max_len = MAX_TEXT;
                while max_len >= 32 {
                    let cut_stmt = cut(stmt.clone(), max_len);
                    let mut c = reply.clone();
                    c["sql"] = json!(cut_stmt);
                    c["statements"] = json!([cut_stmt]);
                    if cost(&c) <= budget {
                        kept.push(cut_stmt);
                        break;
                    }
                    max_len /= 2;
                }
            }
            break;
        }
    }
    reply["sql"] = json!(kept.join("\n\n"));
    reply["statements"] = json!(kept);
    fit(&mut reply, budget, hint);
    reply
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Change, SchemaChange, TableDiff};

    #[test]
    fn cuts_text_between_characters() {
        assert_eq!(cut("abc".into(), 3), "abc");
        assert_eq!(cut("åäö".into(), 3), "å… [truncated, 3 chars total]");
        assert_eq!(
            cut("\n\u{1}\u{1}".into(), 7),
            "\n\u{1}… [truncated, 3 chars total]"
        );
    }

    #[test]
    fn shortens_the_list_that_takes_the_most() {
        let mut small = json!({ "a": [1, 2] });
        fit(&mut small, 1000, "less");
        assert_eq!(small, json!({ "a": [1, 2] }));

        let mut big = json!({ "a": vec!["x".repeat(50); 1000], "b": [1, 2], "c": "d" });
        fit(&mut big, 10_000, "less");
        assert!(cost(&big) <= 10_000);
        assert!(big["a"].as_array().unwrap().len() > 50);
        assert_eq!(
            (&big["a_total"], &big["b"], &big["hint"], &big["truncated"]),
            (&json!(1000), &json!([1, 2]), &json!("less"), &json!(true))
        );
        assert!(big.get("b_total").is_none());
    }

    #[test]
    fn rows_fit_whatever_is_in_them() {
        let result = |columns: usize, rows: usize, cell: &str| WireQueryResult {
            columns: (0..columns).map(|i| format!("column_{i}")).collect(),
            rows: vec![vec![Some(cell.to_string()); columns]; rows],
            row_count: rows,
            truncated: false,
            command: format!("SELECT {rows}"),
            duration_ms: 0.0,
        };
        // Quotes and control characters take the most room, as they are escaped twice.
        for cell in ["x", "\"\\", "\u{1}", "€"] {
            for (columns, rows) in [(1, 20), (30, 20), (1600, 3), (100_000, 1)] {
                let cell = cell.repeat(3000);
                let reply = query_reply(result(columns, rows, &cell), 100, BUDGET);
                assert!(cost(&reply) <= BUDGET, "{columns} x {rows} of {:.2}", cell);
                assert_eq!(reply["truncated"], true);
                assert_eq!(reply["total_rows"], rows);
                let shown = reply["rows"].as_array().unwrap();
                assert_eq!(reply["returned_rows"], shown.len());
                assert!(columns > 30 || !shown.is_empty());
                for row in shown {
                    let width = row.as_array().unwrap().len();
                    assert_eq!(width, reply["columns"].as_array().unwrap().len());
                }
            }
        }
        let whole = query_reply(result(2, 3, "x"), 3, BUDGET);
        assert_eq!(whole["truncated"], false);
        assert!(whole.get("hint").is_none() && whole.get("returned_rows").is_none());
        // Without the end of the rows their number is not known.
        let cut_off = WireQueryResult {
            truncated: true,
            ..result(1, 3, "x")
        };
        let reply = query_reply(cut_off, 100, BUDGET);
        assert_eq!(reply["returned_rows"], 3);
        assert!(reply.get("total_rows").is_none());
    }

    #[test]
    fn a_large_diff_keeps_its_counts() {
        let diff = |items: usize, text: usize| BranchDiff {
            branch: "dev".into(),
            base: "main".into(),
            branch_commit: 2,
            base_commit: 1,
            identical: false,
            truncated: false,
            schema: (0..items)
                .map(|i| SchemaChange {
                    database: "postgres".into(),
                    kind: "function".into(),
                    name: format!("f{i}"),
                    change: Change::Added,
                    diff: "+\"line\"\n".repeat(text / 8),
                })
                .collect(),
            tables: (0..items)
                .map(|i| TableDiff {
                    database: "postgres".into(),
                    name: format!("t{i}"),
                    added: 1_000,
                    removed: 0,
                    modified: 0,
                    truncated: false,
                    not_compared: Vec::new(),
                    samples: vec![
                        RowSample {
                            change: Change::Added,
                            before: None,
                            after: Some([("id".to_string(), Some("1".repeat(100)))].into()),
                        };
                        if items > 100 { 3 } else { 100 }
                    ],
                })
                .collect(),
        };
        for (items, text) in [(1, 100_000), (20, 2_000), (50, 100), (5_000, 10)] {
            let reply = diff_reply(diff(items, text), BUDGET, "less");
            assert!(cost(&reply) <= BUDGET, "{items} of {text}");
            assert_eq!(
                (&reply["truncated"], &reply["hint"]),
                (&json!(true), &json!("less"))
            );
            let tables = reply["tables"].as_array().unwrap();
            assert!(!tables.is_empty() && tables.iter().all(|t| t["added"] == 1_000));
            if items <= 50 {
                assert_eq!(tables.len(), items);
                assert_eq!(reply["schema"].as_array().unwrap().len(), items);
            } else {
                assert_eq!(reply["tables_total"], items);
                assert_eq!(reply["schema_total"], items);
            }
        }
        // Rows make room for definitions.
        let reply = diff_reply(diff(14, 400), BUDGET, "less");
        for change in reply["schema"].as_array().unwrap() {
            assert_eq!(change["diff"].as_str().unwrap().len(), 400);
        }
        let one = diff_reply(diff(1, 100_000), BUDGET, "less");
        let shown = one["schema"][0]["diff"].as_str().unwrap();
        assert!(
            shown.len() > 1000 && shown.ends_with("chars total]"),
            "{shown}"
        );
        assert!(!one["tables"][0]["samples"].as_array().unwrap().is_empty());
    }

    #[test]
    fn large_sql_diff_stays_within_budget() {
        let make = |n: usize, body: usize| {
            let statements: Vec<String> = (0..n)
                .map(|i| format!("CREATE TABLE t{i} (x TEXT DEFAULT '{}');", "a".repeat(body)))
                .collect();
            let sql = statements.join("\n\n");
            SchemaDiffSql {
                branch: "feat".into(),
                base: "main".into(),
                branch_commit: 2,
                base_commit: 1,
                three_way: true,
                identical: false,
                statements,
                sql,
                warnings: Vec::new(),
            }
        };
        let small = diff_sql_reply(make(2, 10), BUDGET, "more");
        assert!(small.get("truncated").is_none());
        assert_eq!(small["statements"].as_array().unwrap().len(), 2);

        for (n, body) in [(200, 200), (1, 40_000)] {
            let reply = diff_sql_reply(make(n, body), BUDGET, "more");
            assert!(cost(&reply) <= BUDGET, "{n} x {body}: {}", cost(&reply));
            assert_eq!(reply["truncated"], true);
            assert_eq!(reply["statements_total"], n);
            assert_eq!(reply["hint"], "more");
            assert!(!reply["statements"].as_array().unwrap().is_empty());
        }

        // Huge warnings must also be bounded under `BUDGET`.
        let mut noisy = make(3, 50);
        noisy.warnings = (0..200)
            .map(|i| format!("warning {i}: {}", "w".repeat(200)))
            .collect();
        let reply = diff_sql_reply(noisy, BUDGET, "more");
        assert!(
            cost(&reply) <= BUDGET,
            "warnings blew budget: {}",
            cost(&reply)
        );
        assert_eq!(reply["truncated"], true);
    }
}
