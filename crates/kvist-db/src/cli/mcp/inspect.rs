//! `inspect_schema`: what is in a database, from `pg_catalog` alone, so it works on every server.

use serde_json::{Map, Value, json};

use super::super::Backend;
use super::limit::{BUDGET, MAX_NAME, MAX_TEXT, cut, fit};
use crate::WireQueryResult;

/// Most names of each kind.
const MAX_NAMES: usize = 200;
/// Most foreign keys to show in each direction.
const MAX_NEIGHBORS: usize = 20;
const MAX_LABELS: usize = 100;

const LIST_HINT: &str =
    "Not everything is shown. Use search with a part of a name, or of a schema.";
const TABLE_HINT: &str = "Not everything is shown. Read the rest from pg_catalog with query_sql.";

/// Tables, views, enums and functions with their schema, unless that is `public`.
const LIST: &str = "
WITH object AS (
  SELECT CASE WHEN c.relkind IN ('v', 'm') THEN 'views' ELSE 'tables' END AS kind,
         n.nspname::text AS schema, c.relname::text AS name, c.relname::text AS shown
  FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
  WHERE c.relkind IN ('r', 'p', 'f', 'v', 'm')
  UNION ALL
  SELECT 'enums', n.nspname::text, t.typname::text, t.typname::text
  FROM pg_catalog.pg_type t JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace
  WHERE t.typtype = 'e'
  UNION ALL
  SELECT 'functions', n.nspname::text, p.proname::text,
         p.proname || '(' || pg_get_function_identity_arguments(p.oid) || ')'
  FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
), found AS (
  SELECT * FROM object
  WHERE schema <> 'information_schema' AND left(schema, 3) <> 'pg_'
    AND strpos(lower(schema || '.' || name), lower($search)) > 0
), ranked AS (
  SELECT kind, schema, shown,
         row_number() OVER (PARTITION BY kind ORDER BY schema <> 'public', schema, shown) AS n,
         count(*) OVER (PARTITION BY kind) AS total
  FROM found
)
SELECT kind, CASE schema WHEN 'public' THEN shown ELSE schema || '.' || shown END, total
FROM ranked WHERE n <= $max ORDER BY kind, n";

/// Tables and views that `$name` could mean, without looking at quotes and case.
const FIND: &str = "
SELECT c.oid::text, n.nspname::text, c.relname::text,
       CASE WHEN c.relkind IN ('v', 'm') THEN 'view' ELSE 'table' END,
       CASE WHEN c.relkind IN ('v', 'm') THEN pg_get_viewdef(c.oid) END
FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind IN ('r', 'p', 'f', 'v', 'm')
  AND lower($name) IN (lower(replace(c.relname::text, '\"', '')),
                       lower(replace(n.nspname::text || '.' || c.relname::text, '\"', '')))
ORDER BY 2, 3";

/// Every part of the table with the id `$oid`, as rows of (part, position, name, ...).
const DESCRIBE: &str = "
SELECT 'column' AS part, a.attnum::float8 AS n, a.attname::text AS name,
       format_type(a.atttypid, a.atttypmod) AS b, a.attnotnull::text AS c,
       a.attidentity::text AS d, a.attgenerated::text AS e, pg_get_expr(d.adbin, d.adrelid) AS f
FROM pg_catalog.pg_attribute a
LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
WHERE a.attrelid = $oid AND a.attnum > 0 AND NOT a.attisdropped
UNION ALL
SELECT 'constraint', 0, conname::text, pg_get_constraintdef(oid), NULL, NULL, NULL, NULL
FROM pg_catalog.pg_constraint WHERE conrelid = $oid AND contype IN ('p', 'u', 'c', 'x')
UNION ALL
SELECT 'index', 0, i.relname::text, pg_get_indexdef(x.indexrelid), x.indisunique::text,
       NULL, NULL, NULL
FROM pg_catalog.pg_index x JOIN pg_catalog.pg_class i ON i.oid = x.indexrelid
WHERE x.indrelid = $oid
UNION ALL
SELECT 'trigger', 0, tgname::text, pg_get_triggerdef(oid), tgenabled::text, NULL, NULL, NULL
FROM pg_catalog.pg_trigger WHERE tgrelid = $oid AND NOT tgisinternal
UNION ALL
SELECT 'enum', l.n, l.name, l.label, l.total::text, NULL, NULL, NULL
FROM (
  SELECT format_type(e.enumtypid, NULL) AS name, e.enumlabel::text AS label,
         row_number() OVER (ORDER BY e.enumtypid, e.enumsortorder)::float8 AS n,
         row_number() OVER (PARTITION BY e.enumtypid ORDER BY e.enumsortorder) AS nth,
         count(*) OVER (PARTITION BY e.enumtypid) AS total
  FROM pg_catalog.pg_enum e
  WHERE e.enumtypid IN (
    SELECT t.oid FROM pg_catalog.pg_attribute a
    JOIN pg_catalog.pg_type c ON c.oid = a.atttypid
    JOIN pg_catalog.pg_type t ON t.oid IN (c.oid, c.typelem)
    WHERE a.attrelid = $oid AND a.attnum > 0 AND NOT a.attisdropped
  )
) l WHERE l.nth <= $labels
UNION ALL
SELECT 'outbound_fk_total', 0, count(*)::text, NULL, NULL, NULL, NULL, NULL
FROM pg_catalog.pg_constraint WHERE conrelid = $oid AND contype = 'f'
UNION ALL
SELECT 'inbound_fk_total', 0, count(*)::text, NULL, NULL, NULL, NULL, NULL
FROM pg_catalog.pg_constraint WHERE confrelid = $oid AND contype = 'f'
UNION ALL
(SELECT 'outbound_fk', 0, k.conname::text, pg_get_constraintdef(k.oid),
        n.nspname::text, c.relname::text, NULL, NULL
 FROM pg_catalog.pg_constraint k JOIN pg_catalog.pg_class c ON c.oid = k.confrelid
 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
 WHERE k.conrelid = $oid AND k.contype = 'f' ORDER BY 5, 6, 3 LIMIT $max)
UNION ALL
(SELECT 'inbound_fk', 0, k.conname::text, pg_get_constraintdef(k.oid),
        n.nspname::text, c.relname::text, NULL, NULL
 FROM pg_catalog.pg_constraint k JOIN pg_catalog.pg_class c ON c.oid = k.conrelid
 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
 WHERE k.confrelid = $oid AND k.contype = 'f' ORDER BY 5, 6, 3 LIMIT $max)
ORDER BY 1, 2, 5, 6, 3";

fn literal(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

/// A name as `inspect_schema` takes it.
fn label(schema: &str, name: &str) -> String {
    match schema {
        "public" => name.into(),
        _ => format!("{schema}.{name}"),
    }
}

/// The cells of a row, with an empty text for NULL.
fn cells<const N: usize>(row: &[Option<String>]) -> [&str; N] {
    std::array::from_fn(|i| row.get(i).and_then(|c| c.as_deref()).unwrap_or_default())
}

fn read(backend: &dyn Backend, branch: &str, sql: &str) -> Result<WireQueryResult, String> {
    let result = backend.query(branch, sql, true)?;
    match result.truncated {
        true => Err("the schema is too large to read".into()),
        false => Ok(result),
    }
}

/// The names of all objects with `search` in their name.
pub fn list(backend: &dyn Backend, branch: &str, search: &str) -> Result<Value, String> {
    let sql = LIST
        .replace("$max", &MAX_NAMES.to_string())
        .replace("$search", &literal(search));
    let result = read(backend, branch, &sql)?;
    let mut reply = json!({ "tables": [], "views": [], "enums": [], "functions": [] });
    let mut is_cut = false;
    for row in &result.rows {
        let [kind, name, total] = cells(row);
        let Some(names) = reply[kind].as_array_mut() else {
            continue;
        };
        names.push(json!(cut(name.into(), MAX_TEXT)));
        let total: usize = total.parse().unwrap_or_default();
        if total > MAX_NAMES {
            is_cut = true;
            reply[format!("{kind}_total")] = json!(total);
        }
    }
    if is_cut {
        reply["truncated"] = json!(true);
        reply["hint"] = json!(LIST_HINT);
    }
    fit(&mut reply, BUDGET, LIST_HINT);
    Ok(reply)
}

/// Everything about one table or view.
pub fn describe(backend: &dyn Backend, branch: &str, table: &str) -> Result<Value, String> {
    let plain = table.trim().replace('"', "");
    let found = read(backend, branch, &FIND.replace("$name", &literal(&plain)))?;
    // Like PostgreSQL: a schema that is named, then `public`. Another schema will do if it is clear
    // which one, and so will another case.
    let rank = |row: &&Vec<Option<String>>| {
        let [_, schema, name] = cells(row);
        let name = name.replace('"', "");
        let full = format!("{}.{name}", schema.replace('"', ""));
        let place = match schema {
            _ if full.eq_ignore_ascii_case(&plain) => 0,
            "public" => 1,
            _ => 2,
        };
        (plain != full && plain != name, place)
    };
    let best = found.rows.iter().map(|row| rank(&row)).min();
    let best: Vec<_> = (found.rows.iter())
        .filter(|row| Some(rank(row)) == best)
        .collect();
    let [row] = best[..] else {
        let table = cut(table.into(), 100);
        if best.is_empty() {
            return Err(format!(
                "there is no table or view {table}; leave out table to list all, or use search"
            ));
        }
        let names = best.iter().take(MAX_NEIGHBORS).map(|row| {
            let [_, schema, name] = cells(row);
            label(schema, name)
        });
        let names = names.collect::<Vec<_>>().join(", ");
        return Err(format!("{table} can be any of these: {names}"));
    };
    let [oid, schema, name, kind, view] = cells(row);

    let sql = DESCRIBE
        .replace("$max", &MAX_NEIGHBORS.to_string())
        .replace("$labels", &MAX_LABELS.to_string())
        .replace("$oid", oid);
    let mut parts: Map<String, Value> = Map::new();
    let mut enums: Vec<Value> = Vec::new();
    for row in &read(backend, branch, &sql)?.rows {
        let [part, _, name, b, c, d, e, f] = cells(row);
        let text = |text: &str| json!(cut(text.into(), MAX_TEXT));
        let (list, item) = match part {
            "column" => {
                let mut column = json!({ "name": name, "type": b, "nullable": c != "true" });
                if !f.is_empty() {
                    let key = if e.is_empty() { "default" } else { "generated" };
                    column[key] = text(f);
                }
                match d {
                    "a" => column["identity"] = json!("always"),
                    "d" => column["identity"] = json!("by default"),
                    _ => {}
                }
                ("columns", column)
            }
            "constraint" => (
                "constraints",
                json!({ "name": name, "definition": text(b) }),
            ),
            "index" => {
                let unique = c == "true";
                // `pg_am` has no hnsw.
                let method = (b.replacen(name, "", 1).split_once(" USING "))
                    .and_then(|(_, rest)| Some(rest.split_once(' ')?.0.to_string()));
                let index = json!({ "name": name, "method": method, "unique": unique, "definition": text(b) });
                ("indexes", index)
            }
            "trigger" => {
                let mut trigger = json!({ "name": name, "definition": text(b) });
                if c == "D" {
                    trigger["enabled"] = json!(false);
                }
                ("triggers", trigger)
            }
            "outbound_fk" | "inbound_fk" => {
                let list = if part == "inbound_fk" {
                    "inbound_fks"
                } else {
                    "outbound_fks"
                };
                let fk = json!({ "name": name, "table": label(c, d), "definition": text(b) });
                (list, fk)
            }
            "enum" => {
                if enums.last().is_none_or(|e| e["name"] != name) {
                    enums.push(json!({ "name": name, "labels": [] }));
                }
                let Some(one) = enums.last_mut() else {
                    continue;
                };
                let total: usize = c.parse().unwrap_or_default();
                if total > MAX_LABELS {
                    one["labels_total"] = json!(total);
                }
                if let Some(labels) = one["labels"].as_array_mut() {
                    labels.push(json!(b));
                }
                continue;
            }
            // The totals.
            _ => {
                let total: u64 = name.parse().unwrap_or_default();
                parts.insert(part.into(), json!(total));
                continue;
            }
        };
        let list = parts.entry(list).or_insert_with(|| json!([]));
        list.as_array_mut()
            .into_iter()
            .for_each(|l| l.push(item.clone()));
    }
    let mut reply = json!({
        "schema": cut(schema.into(), MAX_NAME),
        "name": cut(name.into(), MAX_NAME),
        "kind": kind,
        "columns": [],
        "constraints": [],
        "indexes": [],
        "triggers": [],
        "enums": enums,
        "outbound_fks": [],
        "inbound_fks": [],
    });
    if !view.is_empty() {
        reply["definition"] = json!(cut(view.trim().into(), MAX_TEXT));
    }
    for (key, value) in parts {
        reply[key] = value;
    }
    fit(&mut reply, BUDGET, TABLE_HINT);
    Ok(reply)
}
