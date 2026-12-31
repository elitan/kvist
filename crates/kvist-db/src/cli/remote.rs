//! Branch commands against the `/api/v1` REST API of a Kvist server.

use std::time::Duration;

use kvist_core::naming::branch_slug;
use kvist_sql::types::parse_as_of_timestamp_ms;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use super::{Backend, Branch, rfc3339, without_secrets};
use crate::http;
use crate::{BranchDiff, PgError, SchemaDiffSql, WireQueryResult};

/// Longer than the server's own limit for a query.
const TIMEOUT: Duration = Duration::from_secs(60);
const MAX_RESPONSE: u64 = 64 << 20;

pub struct Remote {
    tls: bool,
    /// `host:port`
    authority: String,
    /// Path of the API, without a slash at the end.
    base: String,
    api_key: Option<String>,
    project: Option<String>,
}

#[derive(Debug)]
struct Failure {
    /// `None` when there was no answer.
    status: Option<u16>,
    message: String,
    /// Why SQL failed. Older servers only send the message.
    postgres: Option<Box<PgError>>,
}

impl From<Failure> for String {
    fn from(f: Failure) -> Self {
        f.message
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ViewReply {
    branch: View,
}

#[derive(Deserialize)]
struct ProjectsReply {
    projects: Vec<ProjectRow>,
}

#[derive(Deserialize)]
struct ProjectRow {
    slug: String,
}

#[derive(Deserialize)]
struct ListReply {
    branches: Vec<View>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct View {
    branch: Row,
    parent_slug: Option<String>,
    connection: Connection,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Row {
    id: String,
    slug: String,
    created_at: String,
    expires_at: Option<String>,
    protected: bool,
}

#[derive(Deserialize)]
struct Connection {
    uri: String,
}

impl From<View> for Branch {
    fn from(v: View) -> Self {
        Self {
            name: v.branch.slug,
            id: v.branch.id,
            parent: v.parent_slug,
            created_at: v.branch.created_at,
            expires_at: v.branch.expires_at,
            protected: v.branch.protected,
            url: Some(v.connection.uri),
        }
    }
}

#[derive(Deserialize)]
struct QueryReply {
    result: WireQueryResult,
}

/// Percent-encode everything that has a meaning in a URL.
fn encode(raw: &str) -> String {
    raw.bytes()
        .map(|b| match b {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'-' | b'_' | b'~' => {
                char::from(b).to_string()
            }
            // Also the dot, so `..` stays a name.
            _ => format!("%{b:02X}"),
        })
        .collect()
}

/// The name the server gives a branch created as `name`.
fn slug(name: &str) -> String {
    branch_slug(name).unwrap_or_else(|_| name.to_string())
}

fn ttl_hours(ttl: Duration) -> f64 {
    ttl.as_secs() as f64 / 3600.0
}

impl Remote {
    pub fn new(
        url: &str,
        api_key: Option<String>,
        project: Option<String>,
    ) -> Result<Self, String> {
        let bad = |why: &str| format!("invalid server URL {}: {why}", without_secrets(url));
        let (tls, rest) = if let Some(rest) = url.strip_prefix("https://") {
            (true, rest)
        } else if let Some(rest) = url.strip_prefix("http://") {
            (false, rest)
        } else {
            return Err(bad("it must start with https:// or http://"));
        };
        let printable = |s: &str| s.bytes().all(|b| b.is_ascii_graphic());
        if !printable(rest) || rest.contains(['?', '#', '@', '\\']) {
            return Err(bad("use only a host, port and path"));
        }
        let (host, path) = rest.split_once('/').unwrap_or((rest, ""));
        let after_brackets = host.rsplit(']').next().unwrap_or(host);
        let authority = match after_brackets.split_once(':') {
            Some((_, port)) if port.parse::<u16>().is_err() => return Err(bad("invalid port")),
            Some(_) => host.to_string(),
            None => format!("{host}:{}", if tls { 443 } else { 80 }),
        };
        if authority.starts_with(':') {
            return Err(bad("the host is missing"));
        }
        // Accept the address of the API as well as that of the server.
        let path = format!("/{}", path.trim_end_matches('/'));
        let path = path.strip_suffix("/api/v1").unwrap_or(&path);
        let base = format!("{}/api/v1", path.trim_end_matches('/'));
        if api_key.as_deref().is_some_and(|k| !printable(k)) {
            return Err("the API key has characters that no API key has".into());
        }
        Ok(Self {
            tls,
            authority,
            base,
            api_key,
            project,
        })
    }

    fn call<T: DeserializeOwned>(
        &self,
        method: &str,
        path: &str,
        body: Option<Value>,
    ) -> Result<T, Failure> {
        let body = body.map(|b| b.to_string()).unwrap_or_default();
        let bearer = self.api_key.as_ref().map(|k| format!("Bearer {k}"));
        let mut headers = vec![("Accept", "application/json"), ("User-Agent", "kvistdb")];
        if !body.is_empty() {
            headers.push(("Content-Type", "application/json"));
        }
        if let Some(bearer) = &bearer {
            headers.push(("Authorization", bearer));
        }
        let (status, answer) = http::send(&http::Request {
            authority: &self.authority,
            tls: self.tls,
            method,
            target: &format!("{}{path}", self.base),
            headers: &headers,
            body: body.as_bytes(),
            timeout: TIMEOUT,
            max_response: MAX_RESPONSE,
        })
        .map_err(|e| Failure {
            status: None,
            message: format!("cannot reach the Kvist server at {}: {e}", self.authority),
            postgres: None,
        })?;
        let fail = |message: String| Failure {
            status: Some(status),
            message,
            postgres: None,
        };
        if !(200..300).contains(&status) {
            let mut body: Value = serde_json::from_slice(&answer).unwrap_or_default();
            let reason = body["error"].as_str().map(str::to_string);
            let postgres = body.get_mut("postgres").map(Value::take);
            let failure = fail(reason.unwrap_or_else(|| match status {
                // Not followed: the key would go to a server the user did not name.
                300..400 => format!(
                    "{} answered with a redirect (HTTP {status}). Use the address it redirects to.",
                    self.authority
                ),
                _ => format!("{} answered HTTP {status}", self.authority),
            }));
            return Err(Failure {
                postgres: postgres.and_then(|v| serde_json::from_value(v).ok()),
                ..failure
            });
        }
        serde_json::from_slice(&answer).map_err(|e| {
            fail(format!(
                "unexpected answer from {}, is it a Kvist server? {e}",
                self.authority
            ))
        })
    }

    fn all(&self) -> String {
        match &self.project {
            Some(project) => format!("/projects/{}/branches", encode(project)),
            None => "/branches".into(),
        }
    }

    fn one(&self, name: &str, action: &str) -> String {
        format!("{}/{}{action}", self.all(), encode(&slug(name)))
    }

    fn diff_sql_path(&self, name: &str, base: Option<&str>, two_way: bool) -> String {
        let base = base.map(|b| format!("base={}", encode(&slug(b))));
        let two_way = two_way.then(|| "twoWay=true".to_string());
        let query: Vec<String> = base.into_iter().chain(two_way).collect();
        if query.is_empty() {
            self.one(name, "/diff/sql")
        } else {
            format!("{}?{}", self.one(name, "/diff/sql"), query.join("&"))
        }
    }
}

impl Backend for Remote {
    fn find(&self, name: &str) -> Result<Option<Branch>, String> {
        match self.call::<ViewReply>("GET", &self.one(name, ""), None) {
            Ok(reply) => Ok(Some(reply.branch.into())),
            Err(f) if f.status == Some(404) => Ok(None),
            Err(f) => Err(f.into()),
        }
    }

    fn info(&self, name: &str) -> Result<Branch, String> {
        // The server's message also tells if the project is what does not exist.
        let reply: ViewReply = self.call("GET", &self.one(name, ""), None)?;
        Ok(reply.branch.into())
    }

    fn list(&self) -> Result<Vec<Branch>, String> {
        // Without a project, `/branches` lists those of all projects. The other commands use the
        // default one, which is the first.
        let path = match &self.project {
            Some(_) => self.all(),
            None => {
                let reply: ProjectsReply = self.call("GET", "/projects", None)?;
                match reply.projects.first() {
                    Some(p) => format!("/projects/{}/branches", encode(&p.slug)),
                    None => return Ok(Vec::new()),
                }
            }
        };
        let reply: ListReply = self.call("GET", &path, None)?;
        Ok(reply
            .branches
            .into_iter()
            .map(|v| Branch {
                url: None,
                ..v.into()
            })
            .collect())
    }

    fn create(
        &self,
        name: &str,
        from: Option<&str>,
        at: Option<&str>,
        ttl: Option<Duration>,
    ) -> Result<Branch, String> {
        let at = match at {
            Some(at) => {
                let now = chrono::Utc::now().timestamp_millis().max(0) as u64;
                let ms = parse_as_of_timestamp_ms(at, now).map_err(|e| e.to_string())?;
                Some(rfc3339(ms))
            }
            None => None,
        };
        let body = json!({
            "name": name,
            "parent": from.map(slug),
            "atTimestamp": at,
            "ttlHours": ttl.map(ttl_hours),
        });
        let reply: ViewReply = self.call("POST", &self.all(), Some(body))?;
        Ok(reply.branch.into())
    }

    fn set_ttl(&self, name: &str, ttl: Duration) -> Result<Branch, String> {
        let body = json!({ "ttlHours": ttl_hours(ttl) });
        let reply: ViewReply = self.call("PATCH", &self.one(name, ""), Some(body))?;
        Ok(reply.branch.into())
    }

    fn url(&self, name: &str) -> Result<String, String> {
        // Unlike the branch itself, this fails for a key that may not see the password.
        let reply: Connection = self.call("GET", &self.one(name, "/connection"), None)?;
        Ok(reply.uri)
    }

    fn reset(&self, name: &str, from: Option<&str>) -> Result<Branch, String> {
        if let Some(from) = from {
            let parent = self.info(name)?.parent;
            if parent.as_deref() != Some(slug(from).as_str()) {
                return Err(format!(
                    "a Kvist server resets a branch to its parent, which is {} for {name}",
                    parent.as_deref().unwrap_or("not set")
                ));
            }
        }
        let reply: ViewReply = self.call("POST", &self.one(name, "/reset"), None)?;
        Ok(reply.branch.into())
    }

    fn delete(&self, name: &str, id: Option<&str>) -> Result<(), String> {
        let query = id.map(|id| format!("?expectedId={}", encode(id)));
        let path = self.one(name, "") + &query.unwrap_or_default();
        self.call::<Value>("DELETE", &path, None)?;
        Ok(())
    }

    fn diff(
        &self,
        name: &str,
        base: Option<&str>,
        samples: Option<usize>,
    ) -> Result<BranchDiff, String> {
        let base = base.map(|b| format!("base={}", encode(&slug(b))));
        let samples = samples.map(|n| format!("samples={n}"));
        let query: Vec<String> = base.into_iter().chain(samples).collect();
        let path = self.one(name, "/diff?") + &query.join("&");
        Ok(self.call("GET", &path, None)?)
    }

    fn diff_sql(
        &self,
        name: &str,
        base: Option<&str>,
        two_way: bool,
    ) -> Result<SchemaDiffSql, String> {
        let path = self.diff_sql_path(name, base, two_way);
        Ok(self.call("GET", &path, None)?)
    }

    fn query(&self, name: &str, sql: &str, read_only: bool) -> Result<WireQueryResult, PgError> {
        let body = json!({ "sql": sql, "readOnly": read_only });
        match self.call::<QueryReply>("POST", &self.one(name, "/query"), Some(body)) {
            Ok(reply) => Ok(reply.result),
            Err(f) => Err(f.postgres.map_or_else(|| f.message.into(), |e| *e)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_server_addresses_and_rejects_others() {
        for (url, authority, base) in [
            ("http://localhost:3000", "localhost:3000", "/api/v1"),
            ("https://db.example.com/", "db.example.com:443", "/api/v1"),
            ("http://h/kvist//", "h:80", "/kvist/api/v1"),
            ("http://h:1/api/v1/", "h:1", "/api/v1"),
            ("http://[::1]:3000", "[::1]:3000", "/api/v1"),
            ("http://[::1]", "[::1]:80", "/api/v1"),
        ] {
            let r = Remote::new(url, None, None).unwrap();
            assert_eq!((r.authority.as_str(), r.base.as_str()), (authority, base));
            assert_eq!(r.tls, url.starts_with("https"));
        }
        for bad in [
            "localhost:3000",
            "ftp://h",
            "http://",
            "http://:3000",
            "http://h:port",
            "http://user:pw@h",
            "http://h/?a=b",
            "http://h/a b",
            "http://h/\r\nX: y",
        ] {
            assert!(Remote::new(bad, None, None).is_err(), "{bad:?}");
        }
        assert!(Remote::new("http://h", Some("k\r\nX: y".into()), None).is_err());
    }

    #[test]
    fn names_cannot_change_the_path() {
        let r = Remote::new("http://h", None, Some("../x".into())).unwrap();
        assert_eq!(
            r.one("../b?c#d", ""),
            "/projects/%2E%2E%2Fx/branches/%2E%2E%2Fb%3Fc%23d"
        );
        assert_eq!(
            r.one("Feature/Login", "/reset"),
            "/projects/%2E%2E%2Fx/branches/feature-login/reset"
        );
    }

    #[test]
    fn diff_sql_path_builds_query_and_encodes_names() {
        let default_proj = Remote::new("http://h", None, None).unwrap();
        assert_eq!(
            default_proj.diff_sql_path("Feature/Login", None, false),
            "/branches/feature-login/diff/sql"
        );
        assert_eq!(
            default_proj.diff_sql_path("Feature/Login", Some("Main"), false),
            "/branches/feature-login/diff/sql?base=main"
        );
        assert_eq!(
            default_proj.diff_sql_path("Feature/Login", None, true),
            "/branches/feature-login/diff/sql?twoWay=true"
        );
        assert_eq!(
            default_proj.diff_sql_path("Feature/Login", Some("Dev/1"), true),
            "/branches/feature-login/diff/sql?base=dev-1&twoWay=true"
        );
        assert_eq!(
            default_proj.diff_sql_path("agent-1", Some("../b?c#d"), true),
            "/branches/agent-1/diff/sql?base=%2E%2E%2Fb%3Fc%23d&twoWay=true"
        );

        let scoped_proj = Remote::new("http://h", None, Some("my-app".into())).unwrap();
        assert_eq!(
            scoped_proj.diff_sql_path("agent-1", Some("Main"), true),
            "/projects/my-app/branches/agent-1/diff/sql?base=main&twoWay=true"
        );
    }

    #[test]
    fn diff_sql_calls_endpoint_and_deserializes_schema_diff_sql() {
        use std::io::{BufRead, BufReader, Write};
        use std::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        let server = std::thread::spawn(move || {
            let mut requests = Vec::new();
            for (status, body) in [
                (
                    "200 OK",
                    json!({
                        "branch": "feature-1",
                        "base": "main",
                        "branchCommit": 12,
                        "baseCommit": 7,
                        "threeWay": true,
                        "identical": false,
                        "statements": ["CREATE TABLE items (id integer PRIMARY KEY);"],
                        "sql": "CREATE TABLE items (id integer PRIMARY KEY);"
                    })
                    .to_string(),
                ),
                (
                    "200 OK",
                    json!({
                        "branch": "feature-1",
                        "base": "dev-1",
                        "branchCommit": 12,
                        "baseCommit": 10,
                        "threeWay": false,
                        "identical": true,
                        "statements": [],
                        "sql": "",
                        "warnings": ["schema changes in database 'other' are omitted"]
                    })
                    .to_string(),
                ),
            ] {
                let (mut stream, _) = listener.accept().unwrap();
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut req_line = String::new();
                reader.read_line(&mut req_line).unwrap();
                let mut auth = None;
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    if line == "\r\n" || line.is_empty() {
                        break;
                    }
                    if let Some((k, v)) = line.split_once(':')
                        && k.eq_ignore_ascii_case("authorization")
                    {
                        auth = Some(v.trim().to_string());
                    }
                }
                requests.push((req_line.trim().to_string(), auth));
                write!(
                    stream,
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .unwrap();
                stream.flush().unwrap();
            }
            requests
        });

        let remote = Remote::new(
            &format!("http://{addr}"),
            Some("kvist_secret".into()),
            Some("prod".into()),
        )
        .unwrap();

        let first = remote.diff_sql("Feature/1", None, false).unwrap();
        assert_eq!(first.branch, "feature-1");
        assert_eq!(first.base, "main");
        assert_eq!(first.branch_commit, 12);
        assert_eq!(first.base_commit, 7);
        assert!(first.three_way);
        assert!(!first.identical);
        assert_eq!(
            first.statements,
            vec!["CREATE TABLE items (id integer PRIMARY KEY);"]
        );
        assert_eq!(first.sql, "CREATE TABLE items (id integer PRIMARY KEY);");
        assert!(first.warnings.is_empty());

        let second = remote.diff_sql("Feature/1", Some("Dev/1"), true).unwrap();
        assert_eq!(second.base, "dev-1");
        assert!(!second.three_way);
        assert!(second.identical);
        assert!(second.statements.is_empty());
        assert_eq!(
            second.warnings,
            vec!["schema changes in database 'other' are omitted"]
        );

        let requests = server.join().unwrap();
        assert_eq!(
            requests,
            vec![
                (
                    "GET /api/v1/projects/prod/branches/feature-1/diff/sql HTTP/1.1".to_string(),
                    Some("Bearer kvist_secret".to_string()),
                ),
                (
                    "GET /api/v1/projects/prod/branches/feature-1/diff/sql?base=dev-1&twoWay=true HTTP/1.1"
                        .to_string(),
                    Some("Bearer kvist_secret".to_string()),
                ),
            ]
        );
    }
}
