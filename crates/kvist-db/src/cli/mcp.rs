//! `kvistdb mcp`: branch and SQL tools for AI agents, over the Model Context Protocol.
//!
//! Messages are JSON-RPC 2.0, one per line on standard input and output. Protected branches (`main`
//! of a local server, and whatever is protected on a remote one) can be read and copied, but not
//! changed or deleted.

mod inspect;
mod limit;

use std::io::{BufRead, Read, Write};
use std::time::Duration;

use kvist_core::naming::branch_slug;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use limit::{BUDGET, MAX_TEXT, cost, cut, diff_reply, diff_sql_reply, fit, query_reply};

use super::{Backend, Branch, parse_ttl};
use crate::{DiffOptions, MAX_SAMPLES};

/// Newest first.
const PROTOCOL_VERSIONS: [&str; 4] = ["2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"];
const DEFAULT_ROWS: usize = 100;
const MAX_ROWS: usize = 1000;
/// Longest message, in bytes.
const MAX_MESSAGE: usize = 16 << 20;
/// Most messages in one batch.
const MAX_BATCH: usize = 1000;

const PARSE_ERROR: i32 = -32700;
const INVALID_REQUEST: i32 = -32600;
const METHOD_NOT_FOUND: i32 = -32601;
const INVALID_PARAMS: i32 = -32602;

/// The branch of `try_sql` is deleted when it is done, and after this time if that did not happen.
const TRY_TTL: Duration = Duration::from_secs(10 * 60);

/// Some clients cut this off after 512 characters.
const INSTRUCTIONS: &str = "\
Kvist is a PostgreSQL-compatible database with instant branches: full copies that you can change \
without affecting any other. `main` is read-only here. Find tables, columns and keys with \
`inspect_schema`. Test a write or migration with `try_sql`: it runs on a throwaway branch and \
returns the diff. For work in several steps, use `create_branch` with a `ttl`, run `query_sql` on \
it, check it with `branch_diff`, then use `delete_branch`.";

pub struct McpServer {
    backend: Box<dyn Backend>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NoArgs {}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NameArgs {
    name: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateArgs {
    name: String,
    from: Option<String>,
    at: Option<String>,
    ttl: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ResetArgs {
    name: String,
    from: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct QueryArgs {
    branch: String,
    sql: String,
    #[serde(default)]
    read_only: bool,
    max_rows: Option<usize>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DiffArgs {
    branch: String,
    base: Option<String>,
    samples: Option<usize>,
    #[serde(default)]
    sql: bool,
    #[serde(default)]
    two_way: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InspectArgs {
    branch: String,
    table: Option<String>,
    search: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TryArgs {
    sql: String,
    from: Option<String>,
}

struct RpcError {
    code: i32,
    message: String,
}

impl RpcError {
    fn new(code: i32, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

/// The description of a tool. Properties are (name, JSON type, description), with `*` after the
/// name if required.
fn tool(
    name: &str,
    title: &str,
    description: &str,
    properties: &[(&str, &str, &str)],
    read_only: bool,
    destructive: bool,
) -> Value {
    let mut fields = serde_json::Map::new();
    let mut required = Vec::new();
    for (name, kind, description) in properties {
        let key = name.trim_end_matches('*');
        if key != *name {
            required.push(key);
        }
        let mut field = json!({ "type": kind, "description": description });
        if *kind == "integer" {
            let (min, max, default) = match key {
                "samples" => (0, MAX_SAMPLES, DiffOptions::default().samples),
                _ => (1, MAX_ROWS, DEFAULT_ROWS),
            };
            field["minimum"] = json!(min);
            field["maximum"] = json!(max);
            field["default"] = json!(default);
        }
        fields.insert(key.into(), field);
    }
    json!({
        "name": name,
        "title": title,
        "description": description,
        "inputSchema": {
            "type": "object",
            "properties": fields,
            "required": required,
            "additionalProperties": false,
        },
        "annotations": {
            "readOnlyHint": read_only,
            "destructiveHint": destructive,
            "openWorldHint": false,
        },
    })
}

fn tools() -> Value {
    json!([
        tool(
            "list_branches",
            "List branches",
            "List all branches with their creation and expiry times.",
            &[],
            true,
            false,
        ),
        tool(
            "create_branch",
            "Create branch",
            "Create a branch: a full, isolated copy of another branch, ready at once whatever its size. Returns its connection string.",
            &[
                (
                    "name*",
                    "string",
                    "Name of the new branch: letters, numbers, - and _"
                ),
                ("from", "string", "Branch to copy. Default: main"),
                (
                    "at",
                    "string",
                    "Copy the branch as it was at this time: -5m, -2h or an RFC 3339 timestamp"
                ),
                (
                    "ttl",
                    "string",
                    "Delete the branch after this time: 30m, 2h or 1d. Set this for temporary work. Default: keep it"
                ),
            ],
            false,
            false,
        ),
        tool(
            "delete_branch",
            "Delete branch",
            "Delete a branch and its data. Refused for main and protected branches.",
            &[("name*", "string", "Branch to delete")],
            false,
            true,
        ),
        tool(
            "reset_branch",
            "Reset branch",
            "Throw away all changes on a branch and make it a fresh copy again. Its connection string stays the same. Refused for main and protected branches.",
            &[
                ("name*", "string", "Branch to reset"),
                (
                    "from",
                    "string",
                    "Branch to copy. Default: main, or the parent on a remote server"
                ),
            ],
            false,
            true,
        ),
        tool(
            "branch_info",
            "Branch details",
            "Get one branch, with its connection string unless it is protected.",
            &[("name*", "string", "Branch to look up")],
            true,
            false,
        ),
        tool(
            "inspect_schema",
            "Inspect schema",
            "Without table: list tables, views, enums and functions. With table: its columns, keys, constraints, indexes, triggers, enum labels, and the foreign keys from and to it.",
            &[
                ("branch*", "string", "Branch to look at"),
                (
                    "table",
                    "string",
                    "Table or view to describe: name or schema.name. Default schema: public"
                ),
                (
                    "search",
                    "string",
                    "List only what has this text in its name or schema. Not with table"
                ),
            ],
            true,
            false,
        ),
        tool(
            "try_sql",
            "Try SQL",
            "Run SQL on a throwaway copy of a branch and see what it would do: its result or error, every changed definition, and the changed rows of each table. The copy is then deleted, so nothing is kept, also after a COMMIT. A transaction that is left open is rolled back.",
            &[
                ("sql*", "string", "One or more SQL statements"),
                (
                    "from",
                    "string",
                    "Branch to copy. Default: main. The copy is called <from>-try-..., so if your API key only allows some names, use a branch of your own"
                ),
            ],
            false,
            false,
        ),
        tool(
            "query_sql",
            "Run SQL",
            "Run PostgreSQL SQL on a branch and get the rows of the last statement that returns any. On main and protected branches only plain reads are allowed; create a branch to change data.",
            &[
                ("branch*", "string", "Branch to run on"),
                ("sql*", "string", "One or more SQL statements"),
                (
                    "read_only",
                    "boolean",
                    "Refuse SQL that could change something. Default: false"
                ),
                ("max_rows", "integer", "Most rows to return"),
            ],
            false,
            true,
        ),
        tool(
            "branch_diff",
            "Compare branches",
            "Show what a branch changed compared to another one: every changed definition as a line diff and changed row counts, or runnable PostgreSQL DDL when sql is true (using 3-way merge_base by default).",
            &[
                ("branch*", "string", "Branch with the changes"),
                (
                    "base",
                    "string",
                    "Branch to compare with. Default: main, or the parent on a remote server"
                ),
                ("samples", "integer", "Most rows to show of each table"),
                (
                    "sql",
                    "boolean",
                    "Emit runnable PostgreSQL DDL for schema changes only (3-way from merge_base by default). Default: false"
                ),
                (
                    "two_way",
                    "boolean",
                    "With sql: compare directly against base head instead of merge_base. Default: false"
                ),
            ],
            true,
            false,
        ),
    ])
}

fn args<T: DeserializeOwned>(value: Value) -> Result<T, String> {
    let value = if value.is_null() { json!({}) } else { value };
    // Serde would take the fields of a struct from a list as well.
    if !value.is_object() {
        return Err("invalid arguments: not an object".into());
    }
    serde_json::from_value(value).map_err(|e| format!("invalid arguments: {e}"))
}

impl McpServer {
    pub fn new(backend: Box<dyn Backend>) -> Self {
        Self { backend }
    }

    /// Answer messages until the input ends.
    pub fn serve(&self, mut input: impl BufRead, mut output: impl Write) -> std::io::Result<()> {
        let mut line = Vec::new();
        while let Some(whole) = read_message(&mut input, &mut line)? {
            if line.trim_ascii().is_empty() {
                continue;
            }
            let answer = match whole {
                true => self.handle(&line),
                false => Some(refuse(format!("longer than {MAX_MESSAGE} bytes"))),
            };
            if let Some(answer) = answer {
                // Serialized JSON has no line breaks, which would end the message.
                writeln!(output, "{answer}")?;
                output.flush()?;
            }
        }
        Ok(())
    }

    /// Handle one line: a message or a batch of them. Notifications have no answer.
    pub fn handle(&self, line: &[u8]) -> Option<Value> {
        match serde_json::from_slice(line) {
            Ok(Value::Array(batch)) if batch.len() > MAX_BATCH => {
                Some(refuse(format!("more than {MAX_BATCH} messages in a batch")))
            }
            Ok(Value::Array(batch)) if !batch.is_empty() => {
                let answers: Vec<Value> =
                    batch.into_iter().filter_map(|m| self.message(m)).collect();
                (!answers.is_empty()).then_some(Value::Array(answers))
            }
            Ok(message) => self.message(message),
            Err(e) => Some(answer(
                Value::Null,
                Err(RpcError::new(PARSE_ERROR, format!("parse error: {e}"))),
            )),
        }
    }

    fn message(&self, mut message: Value) -> Option<Value> {
        let invalid = |id: Value, why: &str| {
            let error = RpcError::new(INVALID_REQUEST, format!("invalid request: {why}"));
            Some(answer(id, Err(error)))
        };
        let Some(fields) = message.as_object_mut() else {
            return invalid(Value::Null, "not an object");
        };
        let id = fields.remove("id");
        let usable_id = match &id {
            Some(Value::String(_) | Value::Number(_)) => id.clone().unwrap_or_default(),
            _ => Value::Null,
        };
        if fields.get("jsonrpc") != Some(&json!("2.0")) {
            return invalid(usable_id, "jsonrpc must be \"2.0\"");
        }
        let method = match fields.remove("method") {
            Some(Value::String(method)) => method,
            // An answer to a request. This server sends none.
            None if fields.contains_key("result") || fields.contains_key("error") => return None,
            _ => return invalid(usable_id, "method must be a string"),
        };
        // Without an id it is a notification.
        id.as_ref()?;
        if usable_id.is_null() {
            return invalid(Value::Null, "id must be a string or a number");
        }
        let params = fields.remove("params").unwrap_or_default();
        Some(answer(usable_id, self.request(&method, params)))
    }

    fn request(&self, method: &str, mut params: Value) -> Result<Value, RpcError> {
        match method {
            "initialize" => {
                let wanted = params["protocolVersion"].as_str().unwrap_or_default();
                let version = PROTOCOL_VERSIONS
                    .into_iter()
                    .find(|v| *v == wanted)
                    .unwrap_or(PROTOCOL_VERSIONS[0]);
                Ok(json!({
                    "protocolVersion": version,
                    "capabilities": { "tools": {} },
                    "serverInfo": {
                        "name": "kvistdb",
                        "title": "Kvist",
                        "version": env!("CARGO_PKG_VERSION"),
                    },
                    "instructions": INSTRUCTIONS,
                }))
            }
            "ping" => Ok(json!({})),
            "tools/list" => Ok(json!({ "tools": tools() })),
            "tools/call" => {
                let name = params["name"]
                    .as_str()
                    .ok_or_else(|| RpcError::new(INVALID_PARAMS, "the tool name is missing"))?
                    .to_string();
                let arguments = params
                    .get_mut("arguments")
                    .map(Value::take)
                    .unwrap_or_default();
                let known = tools();
                let known = known.as_array().into_iter().flatten();
                if !known.into_iter().any(|t| t["name"] == name.as_str()) {
                    return Err(RpcError::new(
                        INVALID_PARAMS,
                        format!("unknown tool: {name}"),
                    ));
                }
                // The agent can read and act on these errors, unlike protocol errors.
                Ok(match self.call(&name, arguments) {
                    Err(Value::String(message)) => json!({
                        "content": [{ "type": "text", "text": cut(message, MAX_TEXT) }],
                        "isError": true,
                    }),
                    result => {
                        let is_error = result.is_err();
                        let value = result.unwrap_or_else(|e| e);
                        json!({
                            "content": [{ "type": "text", "text": value.to_string() }],
                            "structuredContent": value,
                            "isError": is_error,
                        })
                    }
                })
            }
            _ => Err(RpcError::new(
                METHOD_NOT_FOUND,
                format!("method not found: {method}"),
            )),
        }
    }

    /// The branch, if it may be changed.
    fn changeable(&self, name: &str, action: &str) -> Result<Branch, String> {
        let branch = self.backend.info(name)?;
        if branch.protected {
            return Err(format!(
                "{} is protected, so this tool does not {action} it. Create a branch from it instead.",
                branch.name
            ));
        }
        Ok(branch)
    }

    /// Run SQL on a copy of `from`, and tell what it changed.
    fn try_sql(&self, sql: &str, from: Option<&str>) -> Result<Value, Value> {
        let backend = self.backend.as_ref();
        if sql.trim().is_empty() {
            return Err("sql is empty".into());
        }
        // A key that is limited to a prefix may use this name if it may create `from`.
        let slug = branch_slug(from.unwrap_or("main")).map_err(|e| e.to_string())?;
        let start = &slug[..slug.len().min(50)];
        let name = format!("{start}-try-{:08x}", rand::random::<u32>());
        let branch = backend
            .create(&name, from, None, Some(TRY_TTL))
            .inspect_err(|_| {
                // It can exist all the same, for example if only the answer got lost.
                let _ = backend.delete(&name, None);
            })?;
        // From here on, nothing may return before the branch is deleted.
        let before = backend.diff(&branch.name, from, Some(0));
        let ran = backend.query(&branch.name, sql, false);
        let diff = backend.diff(&branch.name, from, None);
        let deleted = backend.delete(&branch.name, Some(&branch.id));

        let mut reply = json!({});
        if let Err(e) = deleted {
            let e = cut(e, MAX_TEXT / 4);
            let left = json!({ "name": branch.name, "expires_at": branch.expires_at, "error": e });
            reply["not_deleted"] = left;
        }
        // Writes to `from` in the meantime look like changes of this SQL.
        if let (Ok(before), Ok(diff)) = (&before, &diff)
            && (!before.identical || before.base_commit != diff.base_commit)
        {
            reply["from_changed"] = json!(format!(
                "{} was changed by others in the meantime. The diff has these changes too, the other way around.",
                diff.base
            ));
        }
        let failed = ran.is_err();
        match ran {
            Ok(result) => reply["result"] = query_reply(result, DEFAULT_ROWS, BUDGET / 2),
            Err(mut e) => {
                e.message = cut(e.message, MAX_TEXT / 4);
                e.detail = e.detail.map(|text| cut(text, MAX_TEXT / 4));
                e.hint = e.hint.map(|text| cut(text, MAX_TEXT / 4));
                reply["error"] = json!(e);
            }
        }
        match diff {
            // What was committed before the error.
            Ok(diff) if !failed || !diff.identical => {
                let hint = "Not everything is shown. Try fewer statements at a time, or run them on a branch of your own to look closer.";
                let mut diff = diff_reply(diff, BUDGET.saturating_sub(cost(&reply)), hint);
                // Of a branch that is gone.
                for key in ["branch", "branchCommit", "baseCommit"] {
                    diff.as_object_mut().and_then(|fields| fields.remove(key));
                }
                reply["diff"] = diff;
            }
            Err(e) => reply["diff_error"] = json!(cut(e, MAX_TEXT / 4)),
            _ => {}
        }
        if failed { Err(reply) } else { Ok(reply) }
    }

    /// An error is a message, or an object for `structuredContent`.
    fn call(&self, tool: &str, arguments: Value) -> Result<Value, Value> {
        let backend = self.backend.as_ref();
        match tool {
            "list_branches" => {
                let NoArgs {} = args(arguments)?;
                let mut reply = json!({ "branches": backend.list()? });
                let hint = "Not all branches are shown. Look up others by name with branch_info.";
                fit(&mut reply, BUDGET, hint);
                Ok(reply)
            }
            "create_branch" => {
                let a: CreateArgs = args(arguments)?;
                let ttl = a.ttl.as_deref().map(parse_ttl).transpose()?;
                let branch = backend.create(&a.name, a.from.as_deref(), a.at.as_deref(), ttl)?;
                Ok(json!(branch))
            }
            "delete_branch" => {
                let a: NameArgs = args(arguments)?;
                let branch = self.changeable(&a.name, "delete")?;
                backend.delete(&branch.name, Some(&branch.id))?;
                Ok(json!({ "name": branch.name, "deleted": true }))
            }
            "reset_branch" => {
                let a: ResetArgs = args(arguments)?;
                let branch = self.changeable(&a.name, "reset")?;
                Ok(json!(backend.reset(&branch.name, a.from.as_deref())?))
            }
            "branch_info" => {
                let a: NameArgs = args(arguments)?;
                let mut branch = backend.info(&a.name)?;
                if branch.protected {
                    // It would allow the writes that `query_sql` refuses.
                    branch.url = None;
                }
                Ok(json!(branch))
            }
            "query_sql" => {
                let a: QueryArgs = args(arguments)?;
                let max_rows = a.max_rows.unwrap_or(DEFAULT_ROWS);
                if !(1..=MAX_ROWS).contains(&max_rows) {
                    return Err(format!("max_rows must be from 1 to {MAX_ROWS}").into());
                }
                let branch = backend.info(&a.branch)?;
                let read_only = a.read_only || branch.protected;
                if read_only && crate::is_mutating_sql(&a.sql) {
                    crate::check_syntax(&a.sql).map_err(|e| e.to_string())?;
                    let why = if a.read_only {
                        "read_only is set".to_string()
                    } else {
                        format!(
                            "{} is protected; create a branch to change data",
                            branch.name
                        )
                    };
                    return Err(format!("this SQL is not a plain read, and {why}").into());
                }
                let result = backend
                    .query(&branch.name, &a.sql, read_only)
                    .map_err(String::from)?;
                Ok(query_reply(result, max_rows, BUDGET))
            }
            "inspect_schema" => {
                let a: InspectArgs = args(arguments)?;
                Ok(match (&a.table, &a.search) {
                    (Some(_), Some(_)) => return Err("use either table or search".into()),
                    (Some(table), None) => inspect::describe(backend, &a.branch, table)?,
                    (None, search) => {
                        inspect::list(backend, &a.branch, search.as_deref().unwrap_or_default())?
                    }
                })
            }
            "try_sql" => {
                let a: TryArgs = args(arguments)?;
                self.try_sql(&a.sql, a.from.as_deref())
            }
            "branch_diff" => {
                let a: DiffArgs = args(arguments)?;
                if a.two_way && !a.sql {
                    return Err("two_way only works with sql: true".into());
                }
                if a.sql && a.samples.is_some() {
                    return Err("samples does not work with sql: true".into());
                }
                if a.sql {
                    let diff = backend.diff_sql(&a.branch, a.base.as_deref(), a.two_way)?;
                    let hint = "Not all SQL statements are shown. Run `kvistdb branch diff --sql` directly to get the complete script.";
                    Ok(diff_sql_reply(diff, BUDGET, hint))
                } else {
                    let diff = backend.diff(&a.branch, a.base.as_deref(), a.samples)?;
                    let hint = "Not everything is shown. Look closer at the branch with query_sql and inspect_schema.";
                    Ok(diff_reply(diff, BUDGET, hint))
                }
            }
            _ => Err(format!("unknown tool: {tool}").into()),
        }
    }
}

/// Read the next line into `line`. Returns whether it is all of it, or `None` when the input ended.
/// The rest of a line that is too long is thrown away.
fn read_message(input: &mut impl BufRead, line: &mut Vec<u8>) -> std::io::Result<Option<bool>> {
    line.clear();
    let limit = MAX_MESSAGE as u64 + 1;
    if input.by_ref().take(limit).read_until(b'\n', line)? == 0 {
        return Ok(None);
    }
    if line.ends_with(b"\n") || line.len() <= MAX_MESSAGE {
        return Ok(Some(true));
    }
    input.skip_until(b'\n')?;
    Ok(Some(false))
}

/// The answer to a message that was not looked at, so its id is not known.
fn refuse(why: String) -> Value {
    let error = RpcError::new(INVALID_REQUEST, format!("invalid request: {why}"));
    answer(Value::Null, Err(error))
}

fn answer(id: Value, result: Result<Value, RpcError>) -> Value {
    match result {
        Ok(result) => json!({ "jsonrpc": "2.0", "id": id, "result": result }),
        Err(e) => json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": { "code": e.code, "message": e.message },
        }),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use super::super::Local;
    use super::*;
    use crate::{BranchDiff, PgError, SchemaDiffSql, WireQueryResult};

    fn server() -> McpServer {
        // No server runs here, so tools fail but the protocol works.
        McpServer::new(Box::new(Local::new("/nonexistent/kvistdb".into())))
    }

    fn ask(message: Value) -> Option<Value> {
        server().handle(message.to_string().as_bytes())
    }

    #[test]
    fn follows_json_rpc() {
        let code = |raw: &[u8]| server().handle(raw).unwrap()["error"]["code"].clone();
        assert_eq!(code(b"{nope"), PARSE_ERROR);
        assert_eq!(code(b"\xff"), PARSE_ERROR);
        for invalid in [
            "[]",
            "1",
            r#"{"id":1,"method":"ping"}"#,
            r#"{"jsonrpc":"2.0","id":1}"#,
            r#"{"jsonrpc":"2.0","id":null,"method":"ping"}"#,
        ] {
            assert_eq!(code(invalid.as_bytes()), INVALID_REQUEST, "{invalid}");
        }
        let unknown = ask(json!({ "jsonrpc": "2.0", "id": "a", "method": "nope" })).unwrap();
        assert_eq!(unknown["id"], "a");
        assert_eq!(unknown["error"]["code"], METHOD_NOT_FOUND);

        // Notifications and answers are not answered, whatever they say.
        for silent in [
            json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
            json!({ "jsonrpc": "2.0", "method": "nope" }),
            json!({ "jsonrpc": "2.0", "id": 1, "result": {} }),
            json!([{ "jsonrpc": "2.0", "method": "nope" }]),
        ] {
            assert_eq!(ask(silent), None);
        }
        let batch = ask(json!([
            { "jsonrpc": "2.0", "id": 1, "method": "ping" },
            { "jsonrpc": "2.0", "method": "nope" },
            { "jsonrpc": "2.0", "id": 2, "method": "ping" },
        ]));
        assert_eq!(
            batch.unwrap(),
            json!([
                { "jsonrpc": "2.0", "id": 1, "result": {} },
                { "jsonrpc": "2.0", "id": 2, "result": {} },
            ])
        );
    }

    #[test]
    fn instructions_are_short() {
        let hello = ask(json!({ "jsonrpc": "2.0", "id": 0, "method": "initialize" })).unwrap();
        let text = hello["result"]["instructions"].as_str().unwrap();
        assert!(text.len() <= 512, "{} bytes", text.len());
        let list = ask(json!({ "jsonrpc": "2.0", "id": 0, "method": "tools/list" })).unwrap();
        let tools = list["result"]["tools"].as_array().unwrap();
        for name in text.split('`').skip(1).step_by(2) {
            let is_tool = tools.iter().any(|t| t["name"] == name);
            assert!(is_tool || ["main", "ttl"].contains(&name), "{name}");
        }
    }

    /// A server where some calls fail, and where others may write to `main`.
    #[derive(Clone, Default)]
    struct Fake {
        fails: Vec<&'static str>,
        main_moves: bool,
        calls: Arc<Mutex<Vec<String>>>,
    }

    impl Fake {
        fn call(&self, name: &str, what: &str) -> Result<(), String> {
            self.calls.lock().unwrap().push(format!("{name} {what}"));
            match self.fails.contains(&name) {
                true => Err(format!("{name} failed")),
                false => Ok(()),
            }
        }

        /// The names of the calls that `try_sql` made, and its answer.
        fn try_sql(self) -> (Vec<String>, Value) {
            let calls = Arc::clone(&self.calls);
            let params = json!({ "name": "try_sql", "arguments": { "sql": "DELETE FROM t" } });
            let call =
                json!({ "jsonrpc": "2.0", "id": 0, "method": "tools/call", "params": params });
            let answer = McpServer::new(Box::new(self)).handle(call.to_string().as_bytes());
            let calls = calls.lock().unwrap().clone();
            (calls, answer.unwrap()["result"].take())
        }
    }

    impl Backend for Fake {
        fn find(&self, _: &str) -> Result<Option<Branch>, String> {
            unreachable!()
        }
        fn list(&self) -> Result<Vec<Branch>, String> {
            unreachable!()
        }
        fn create(
            &self,
            name: &str,
            from: Option<&str>,
            at: Option<&str>,
            ttl: Option<Duration>,
        ) -> Result<Branch, String> {
            assert_eq!((from, at), (None, None));
            // Without a time limit it would stay if this process is killed.
            let ttl = ttl.unwrap().as_secs();
            assert!((300..=600).contains(&ttl), "{ttl}");
            assert!(name.starts_with("main-try-"), "{name}");
            self.call("create", "")?;
            Ok(Branch {
                name: name.into(),
                id: "7".into(),
                parent: None,
                created_at: String::new(),
                expires_at: Some("soon".into()),
                protected: false,
                url: None,
            })
        }
        fn set_ttl(&self, _: &str, _: Duration) -> Result<Branch, String> {
            unreachable!()
        }
        fn url(&self, _: &str) -> Result<String, String> {
            unreachable!()
        }
        fn reset(&self, _: &str, _: Option<&str>) -> Result<Branch, String> {
            unreachable!()
        }
        fn delete(&self, name: &str, id: Option<&str>) -> Result<(), String> {
            assert!(name.starts_with("main-try-"), "{name}");
            self.call("delete", id.unwrap_or_default())
        }
        fn diff(
            &self,
            name: &str,
            _: Option<&str>,
            _: Option<usize>,
        ) -> Result<BranchDiff, String> {
            self.call("diff", "")?;
            let commits = self.calls.lock().unwrap().len() as u64;
            Ok(BranchDiff {
                branch: name.into(),
                base: "main".into(),
                branch_commit: 1,
                base_commit: if self.main_moves { commits } else { 1 },
                identical: true,
                truncated: false,
                schema: Vec::new(),
                tables: Vec::new(),
            })
        }
        fn diff_sql(
            &self,
            name: &str,
            base: Option<&str>,
            two_way: bool,
        ) -> Result<SchemaDiffSql, String> {
            self.call("diff_sql", "")?;
            Ok(SchemaDiffSql {
                branch: name.into(),
                base: base.unwrap_or("main").into(),
                branch_commit: 2,
                base_commit: 1,
                three_way: !two_way,
                identical: true,
                statements: Vec::new(),
                sql: String::new(),
                warnings: Vec::new(),
            })
        }
        fn query(&self, name: &str, _: &str, read_only: bool) -> Result<WireQueryResult, PgError> {
            assert!(name.starts_with("main-try-") && !read_only, "{name}");
            self.call("query", "").map_err(|message| PgError {
                code: Some("23505".into()),
                message,
                ..PgError::default()
            })?;
            Ok(WireQueryResult {
                columns: Vec::new(),
                rows: Vec::new(),
                row_count: 3,
                truncated: false,
                command: "3 rows affected".into(),
                duration_ms: 0.0,
            })
        }
    }

    #[test]
    fn try_sql_always_deletes_its_branch() {
        let fails = |fails: &[&'static str]| Fake {
            fails: fails.to_vec(),
            ..Fake::default()
        };
        let all = ["create ", "diff ", "query ", "diff ", "delete 7"];
        let (calls, good) = fails(&[]).try_sql();
        assert_eq!(calls, all);
        assert_eq!(good["isError"], false);
        let value = &good["structuredContent"];
        assert_eq!(value["result"]["rowCount"], 3);
        assert_eq!(
            value["diff"],
            json!({
                "base": "main", "identical": true, "schema": [], "tables": [], "truncated": false,
            })
        );
        assert_eq!(value.as_object().unwrap().len(), 2);

        let (calls, bad) = fails(&["query"]).try_sql();
        assert_eq!(calls, all);
        assert_eq!(bad["isError"], true);
        let error = json!({ "code": "23505", "message": "query failed" });
        assert_eq!(bad["structuredContent"], json!({ "error": error }));
        let text = bad["content"][0]["text"].as_str().unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(text).unwrap(),
            bad["structuredContent"]
        );

        // A branch that is left does not hide what happened, and a diff that fails neither.
        let (calls, both) = fails(&["query", "diff", "delete"]).try_sql();
        assert_eq!(calls, all);
        assert_eq!(both["structuredContent"]["error"], error);
        assert_eq!(both["structuredContent"]["diff_error"], "diff failed");
        let left = &both["structuredContent"]["not_deleted"];
        assert_eq!(
            (&left["error"], &left["expires_at"]),
            (&json!("delete failed"), &json!("soon"))
        );
        let (calls, no_diff) = fails(&["diff"]).try_sql();
        assert_eq!(calls, all);
        assert_eq!(no_diff["isError"], false);
        assert_eq!(no_diff["structuredContent"]["diff_error"], "diff failed");
        assert_eq!(no_diff["structuredContent"]["result"]["rowCount"], 3);

        let (calls, none) = fails(&["create"]).try_sql();
        assert_eq!(calls, ["create ", "delete "]);
        assert_eq!(none["content"][0]["text"], "create failed");
    }

    #[test]
    fn try_sql_tells_about_writes_of_others() {
        let fake = Fake {
            main_moves: true,
            ..Fake::default()
        };
        let (_, answer) = fake.try_sql();
        let note = answer["structuredContent"]["from_changed"]
            .as_str()
            .unwrap();
        assert!(note.starts_with("main was changed by others"), "{note}");
    }

    #[test]
    fn negotiates_the_version_and_describes_tools() {
        for (wanted, got) in [("2024-11-05", "2024-11-05"), ("1999-01-01", "2025-11-25")] {
            let params = json!({ "protocolVersion": wanted });
            let hello =
                ask(json!({ "jsonrpc": "2.0", "id": 0, "method": "initialize", "params": params }));
            assert_eq!(hello.unwrap()["result"]["protocolVersion"], got);
        }
        let list = ask(json!({ "jsonrpc": "2.0", "id": 0, "method": "tools/list" })).unwrap();
        for tool in list["result"]["tools"].as_array().unwrap() {
            let schema = &tool["inputSchema"];
            assert_eq!(schema["additionalProperties"], false);
            for name in schema["required"].as_array().unwrap() {
                assert!(schema["properties"][name.as_str().unwrap()].is_object());
            }
            // Every tool that is listed can be called.
            let params = json!({ "name": tool["name"], "arguments": { "nope": 1 } });
            let call =
                ask(json!({ "jsonrpc": "2.0", "id": 0, "method": "tools/call", "params": params }));
            let result = &call.unwrap()["result"];
            assert_eq!(result["isError"], true);
            let text = result["content"][0]["text"].as_str().unwrap();
            assert!(text.starts_with("invalid arguments"), "{text}");
        }
        for params in [json!({}), json!({ "name": "nope" })] {
            let call =
                ask(json!({ "jsonrpc": "2.0", "id": 0, "method": "tools/call", "params": params }));
            assert_eq!(call.unwrap()["error"]["code"], INVALID_PARAMS);
        }
    }
}
