//! CLI client for `kvistdb ha status | step-down | promote`.

use std::fmt::Write as _;
use std::io::Write;
use std::time::Duration;

use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use super::{HaAction, HaCommand, without_secrets};
use crate::ha_coordinator::{HaRole, HaStatus};
use crate::http;

const STATUS_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_STEP_DOWN_SECS: u64 = 10;
const MAX_SERVER_ACTION_TIMEOUT: Duration = Duration::from_secs(60);
const HTTP_TIMEOUT_SLACK: Duration = Duration::from_secs(15);
const MAX_RESPONSE: u64 = 1 << 20;

/// Blocking HTTP/1.1 client for a `kvistdb` node's `--http-listen` HA endpoints.
pub struct HaClient {
    tls: bool,
    /// `host:port` (or `[ipv6]:port`)
    authority: String,
    /// Optional reverse-proxy path prefix, without a trailing slash.
    base: String,
    token: Option<String>,
}

// Written by hand so admin Bearer tokens never appear in debug logs.
impl std::fmt::Debug for HaClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HaClient")
            .field("tls", &self.tls)
            .field("authority", &self.authority)
            .field("base", &self.base)
            .field("has_token", &self.token.is_some())
            .finish()
    }
}

#[derive(Debug, Deserialize)]
pub struct StepDownReply {
    pub ok: bool,
    pub handed_off_lsn: u64,
    pub status: HaStatus,
}

#[derive(Debug, Deserialize)]
pub struct PromoteReply {
    pub ok: bool,
    pub term: u64,
    pub status: HaStatus,
}

impl HaClient {
    pub fn new(url: &str, token: Option<String>) -> Result<Self, String> {
        let bad = |why: &str| format!("invalid HA URL {}: {why}", without_secrets(url));
        let (tls, rest) = if let Some(rest) = url.strip_prefix("https://") {
            (true, rest)
        } else if let Some(rest) = url.strip_prefix("http://") {
            (false, rest)
        } else {
            return Err(bad("it must start with http:// or https://"));
        };
        let printable = |s: &str| s.bytes().all(|b| b.is_ascii_graphic());
        if !printable(rest) || rest.contains(['?', '#', '@', '\\']) {
            return Err(bad("use only a host, port and optional path"));
        }
        let (host_port, raw_path) = rest.split_once('/').unwrap_or((rest, ""));
        if host_port.is_empty() {
            return Err(bad("the host is missing"));
        }
        let default_port: u16 = if tls { 443 } else { 80 };
        let authority = if let Some(after_open) = host_port.strip_prefix('[') {
            let (ipv6, after_close) = after_open
                .split_once(']')
                .ok_or_else(|| bad("unclosed IPv6 bracket"))?;
            if ipv6.is_empty() || ipv6.contains(['[', ']']) {
                return Err(bad("invalid IPv6 host"));
            }
            if after_close.is_empty() {
                format!("[{ipv6}]:{default_port}")
            } else if let Some(port_str) = after_close.strip_prefix(':') {
                let port: u16 = port_str.parse().map_err(|_| bad("invalid port"))?;
                if port == 0 {
                    return Err(bad("port must be greater than zero"));
                }
                format!("[{ipv6}]:{port}")
            } else {
                return Err(bad("invalid host/port syntax"));
            }
        } else {
            if host_port.contains(['[', ']']) {
                return Err(bad("invalid bracket in host"));
            }
            match host_port.split_once(':') {
                Some((host, port_str)) => {
                    if host.is_empty() {
                        return Err(bad("the host is missing"));
                    }
                    let port: u16 = port_str.parse().map_err(|_| bad("invalid port"))?;
                    if port == 0 {
                        return Err(bad("port must be greater than zero"));
                    }
                    format!("{host}:{port}")
                }
                None => format!("{host_port}:{default_port}"),
            }
        };

        // Allow passing either the listener root (`http://host:8080`) or a pasted endpoint path
        // (`http://host:8080/ha/status`) while preserving any reverse-proxy prefix.
        let path = raw_path.trim_matches('/');
        let path = path
            .strip_suffix("/ha/status")
            .or_else(|| path.strip_suffix("/ha/step-down"))
            .or_else(|| path.strip_suffix("/ha/promote"))
            .or_else(|| path.strip_suffix("/ha"))
            .or_else(|| {
                matches!(path, "ha/status" | "ha/step-down" | "ha/promote" | "ha").then_some("")
            })
            .unwrap_or(path)
            .trim_end_matches('/');
        let base = if path.is_empty() {
            String::new()
        } else {
            format!("/{path}")
        };

        if let Some(tok) = &token
            && (tok.is_empty() || !printable(tok))
        {
            return Err(
                "invalid admin token: token must contain only printable non-whitespace ASCII characters"
                    .into(),
            );
        }

        Ok(Self {
            tls,
            authority,
            base,
            token,
        })
    }

    pub fn status(&self) -> Result<(HaStatus, String), String> {
        self.call("GET", "/ha/status", None, STATUS_TIMEOUT, false)
    }

    pub fn step_down(&self, timeout: Option<Duration>) -> Result<(StepDownReply, String), String> {
        let body = match timeout {
            Some(d) => {
                let ms = d.as_millis().clamp(1, u64::MAX as u128) as u64;
                Some(json!({ "timeout_ms": ms }))
            }
            None => Some(json!({})),
        };
        let wait = timeout
            .unwrap_or(Duration::from_secs(DEFAULT_STEP_DOWN_SECS))
            .min(MAX_SERVER_ACTION_TIMEOUT)
            + HTTP_TIMEOUT_SLACK;
        let (reply, raw): (StepDownReply, String) =
            self.call("POST", "/ha/step-down", body, wait, true)?;
        if !reply.ok {
            return Err("step-down response reported ok=false".into());
        }
        Ok((reply, raw))
    }

    pub fn promote(&self, force: bool) -> Result<(PromoteReply, String), String> {
        let body = Some(json!({ "force": force }));
        let wait = MAX_SERVER_ACTION_TIMEOUT + HTTP_TIMEOUT_SLACK;
        let (reply, raw): (PromoteReply, String) =
            self.call("POST", "/ha/promote", body, wait, true)?;
        if !reply.ok {
            return Err("promote response reported ok=false".into());
        }
        Ok((reply, raw))
    }

    fn call<T: DeserializeOwned>(
        &self,
        method: &str,
        endpoint: &str,
        body: Option<Value>,
        timeout: Duration,
        accepts_token: bool,
    ) -> Result<(T, String), String> {
        let body_bytes = body.map(|b| b.to_string()).unwrap_or_default();
        let bearer = self.token.as_ref().map(|t| format!("Bearer {t}"));
        let mut headers = vec![("Accept", "application/json"), ("User-Agent", "kvistdb")];
        if !body_bytes.is_empty() {
            headers.push(("Content-Type", "application/json"));
        }
        if let Some(bearer) = &bearer {
            headers.push(("Authorization", bearer.as_str()));
        }
        let target = format!("{}{endpoint}", self.base);
        let (status, answer) = http::send(&http::Request {
            authority: &self.authority,
            tls: self.tls,
            method,
            target: &target,
            headers: &headers,
            body: body_bytes.as_bytes(),
            timeout,
            max_response: MAX_RESPONSE,
        })
        .map_err(|e| format!("cannot reach HA endpoint at {}: {e}", self.authority))?;

        if !(200..300).contains(&status) {
            return Err(format_http_error(
                &self.authority,
                status,
                &answer,
                accepts_token,
            ));
        }

        let parsed: T = serde_json::from_slice(&answer).map_err(|e| {
            format!(
                "unexpected JSON response from {} ({endpoint}): {e}",
                self.authority
            )
        })?;
        let raw = String::from_utf8(answer)
            .map_err(|_| format!("non-UTF-8 response from {}", self.authority))?;
        Ok((parsed, raw.trim().to_string()))
    }
}

fn format_http_error(authority: &str, status: u16, body: &[u8], accepts_token: bool) -> String {
    let reason = serde_json::from_slice::<Value>(body).ok().and_then(|v| {
        v.get("error")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
    });

    match status {
        300..=399 => format!(
            "HTTP {status}: {authority} answered with a redirect; use the target URL directly"
        ),
        400 => match reason {
            Some(msg) => format!("HTTP 400 Bad Request: {msg}"),
            None => format!("HTTP 400 Bad Request from {authority}"),
        },
        401 => {
            let hint = if accepts_token {
                " (pass --token or set KVIST_ADMIN_TOKEN)"
            } else {
                ""
            };
            match reason {
                Some(msg) => format!("HTTP 401 Unauthorized: {msg}{hint}"),
                None => format!("HTTP 401 Unauthorized from {authority}{hint}"),
            }
        }
        403 => match reason {
            Some(msg) => format!("HTTP 403 Forbidden: {msg}"),
            None => format!("HTTP 403 Forbidden from {authority}"),
        },
        404 => match reason {
            Some(msg) => format!("HTTP 404 Not Found: {msg}"),
            None => format!("HTTP 404 Not Found from {authority}"),
        },
        409 => match reason {
            Some(msg) => format!("HTTP 409 Conflict: {msg}"),
            None => format!("HTTP 409 Conflict from {authority}"),
        },
        _ => match reason {
            Some(msg) => format!("HTTP {status}: {msg}"),
            None => format!("HTTP {status} from {authority}"),
        },
    }
}

/// Execute `kvistdb ha <status|step-down|promote>`.
pub fn run_ha(cmd: &HaCommand, out: &mut dyn Write) -> Result<u8, String> {
    let token = match &cmd.action {
        HaAction::Status => None,
        HaAction::StepDown { token, .. } | HaAction::Promote { token, .. } => token.clone(),
    };
    let client = HaClient::new(&cmd.url, token)?;
    let output = match &cmd.action {
        HaAction::Status => {
            let (status, raw) = client.status()?;
            if cmd.json {
                raw
            } else {
                describe_status(&status)
            }
        }
        HaAction::StepDown { timeout, .. } => {
            let (reply, raw) = client.step_down(*timeout)?;
            if cmd.json {
                raw
            } else {
                describe_step_down(&reply)
            }
        }
        HaAction::Promote { force, .. } => {
            let (reply, raw) = client.promote(*force)?;
            if cmd.json {
                raw
            } else {
                describe_promote(&reply)
            }
        }
    };
    writeln!(out, "{output}").map_err(|e| e.to_string())?;
    Ok(0)
}

fn role_label(role: HaRole) -> &'static str {
    match role {
        HaRole::Starting => "starting",
        HaRole::Primary => "primary",
        HaRole::Standby => "standby",
        HaRole::Fenced => "fenced",
        HaRole::Stopped => "stopped",
    }
}

pub fn describe_status(s: &HaStatus) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "node_id:               {}", s.node_id);
    let _ = writeln!(out, "cluster_id:            {}", s.cluster_id);
    let _ = writeln!(out, "role:                  {}", role_label(s.role));
    let _ = writeln!(out, "term:                  {}", s.term);
    let _ = writeln!(
        out,
        "primary_id:            {}",
        s.primary_id.as_deref().unwrap_or("none")
    );
    let _ = writeln!(
        out,
        "primary_pg_addr:       {}",
        s.primary_pg_addr.as_deref().unwrap_or("none")
    );
    let _ = writeln!(
        out,
        "primary_repl_addr:     {}",
        s.primary_repl_addr.as_deref().unwrap_or("none")
    );
    let _ = writeln!(out, "local_lsn:             {}", s.local_lsn);
    let _ = writeln!(out, "standby_caught_up_lsn: {}", s.standby_caught_up_lsn);
    let _ = writeln!(out, "s3_wal_durable_lsn:    {}", s.s3_wal_durable_lsn);
    let _ = writeln!(out, "degraded_s3_wal:       {}", s.degraded_s3_wal);
    let _ = writeln!(out, "lease_remaining_ms:    {}", s.lease_remaining_ms);
    let _ = write!(
        out,
        "last_error:            {}",
        s.last_error.as_deref().unwrap_or("none")
    );
    out
}

fn describe_step_down(reply: &StepDownReply) -> String {
    format!(
        "Stepped down {} (handed_off_lsn: {})\n{}",
        reply.status.node_id,
        reply.handed_off_lsn,
        describe_status(&reply.status)
    )
}

fn describe_promote(reply: &PromoteReply) -> String {
    format!(
        "Promoted {} to primary (term: {})\n{}",
        reply.status.node_id,
        reply.term,
        describe_status(&reply.status)
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_ha_urls_and_strips_endpoint_suffixes() {
        for (url, authority, base, tls) in [
            ("http://127.0.0.1:8080", "127.0.0.1:8080", "", false),
            ("http://127.0.0.1:8080/", "127.0.0.1:8080", "", false),
            (
                "http://127.0.0.1:8080/ha/status",
                "127.0.0.1:8080",
                "",
                false,
            ),
            ("http://127.0.0.1:8080/ha/", "127.0.0.1:8080", "", false),
            ("https://ha.example.com", "ha.example.com:443", "", true),
            (
                "https://ha.example.com/node-a/ha/status",
                "ha.example.com:443",
                "/node-a",
                true,
            ),
            (
                "http://127.0.0.1:8080/proxy//ha/status",
                "127.0.0.1:8080",
                "/proxy",
                false,
            ),
            ("http://[::1]:8080", "[::1]:8080", "", false),
            ("http://[::1]", "[::1]:80", "", false),
            ("https://[::1]/cluster/ha", "[::1]:443", "/cluster", true),
        ] {
            let client = HaClient::new(url, None).unwrap();
            assert_eq!(client.authority, authority, "{url}");
            assert_eq!(client.base, base, "{url}");
            assert_eq!(client.tls, tls, "{url}");
        }

        for bad in [
            "127.0.0.1:8080",
            "ftp://127.0.0.1:8080",
            "http://",
            "http://:8080",
            "http://127.0.0.1:0",
            "http://127.0.0.1:notaport",
            "http://[::1",
            "http://[[::1]:8080",
            "http://[]",
            "http://[::1]:0",
            "http://user:pass@127.0.0.1:8080",
            "http://127.0.0.1:8080/?a=b",
            "http://127.0.0.1:8080/#frag",
            "http://127.0.0.1:8080/a b",
            "http://127.0.0.1:8080/\r\nX-Inject: 1",
        ] {
            let err = HaClient::new(bad, None).unwrap_err();
            assert!(
                !err.contains("pass"),
                "error leaked credentials for {bad:?}: {err}"
            );
        }
    }

    #[test]
    fn token_is_validated_and_never_leaked_in_debug_or_errors() {
        let secret = "super-secret-admin-token-42";
        let client = HaClient::new("http://127.0.0.1:8080", Some(secret.into())).unwrap();
        let dbg = format!("{client:?}");
        assert!(!dbg.contains(secret), "Debug leaked token: {dbg}");
        assert!(dbg.contains("has_token: true"), "{dbg}");

        let bad_secret = "tok-with\r\nnewline";
        let err = HaClient::new("http://127.0.0.1:8080", Some(bad_secret.into())).unwrap_err();
        assert!(!err.contains("tok-with"), "error leaked token: {err}");
    }

    #[test]
    fn formats_http_errors_with_status_codes() {
        let e401_admin =
            format_http_error("127.0.0.1:8080", 401, br#"{"error":"unauthorized"}"#, true);
        assert!(e401_admin.contains("401") && e401_admin.contains("KVIST_ADMIN_TOKEN"));

        let e401_status = format_http_error(
            "127.0.0.1:8080",
            401,
            br#"{"error":"proxy auth required"}"#,
            false,
        );
        assert!(e401_status.contains("401") && e401_status.contains("proxy auth required"));
        assert!(!e401_status.contains("--token") && !e401_status.contains("KVIST_ADMIN_TOKEN"));

        let e403 = format_http_error(
            "127.0.0.1:8080",
            403,
            br#"{"error":"HA admin actions are disabled; configure KVIST_ADMIN_TOKEN to enable them"}"#,
            true,
        );
        assert!(e403.contains("403") && e403.contains("KVIST_ADMIN_TOKEN"));

        let e409 = format_http_error(
            "127.0.0.1:8080",
            409,
            br#"{"error":"primary lease has not expired (4200 ms remaining)"}"#,
            true,
        );
        assert!(e409.contains("409") && e409.contains("primary lease has not expired"));

        let e503_empty = format_http_error("127.0.0.1:8080", 503, br#"{"error":""}"#, true);
        assert_eq!(e503_empty, "HTTP 503 from 127.0.0.1:8080");

        let e302 = format_http_error("127.0.0.1:8080", 302, b"", true);
        assert!(e302.contains("302") && e302.contains("redirect"));
    }

    #[test]
    fn describes_status_with_all_expected_fields() {
        let status = HaStatus {
            node_id: "node-a".into(),
            cluster_id: "prod".into(),
            role: HaRole::Primary,
            term: 2,
            primary_id: Some("node-a".into()),
            primary_pg_addr: Some("10.0.0.1:5432".into()),
            primary_repl_addr: Some("10.0.0.1:5433".into()),
            local_lsn: 120,
            standby_caught_up_lsn: 118,
            s3_wal_durable_lsn: 0,
            degraded_s3_wal: false,
            lease_remaining_ms: 6500,
            last_error: None,
        };
        let text = describe_status(&status);
        for needle in [
            "role:                  primary",
            "term:                  2",
            "primary_id:            node-a",
            "primary_pg_addr:       10.0.0.1:5432",
            "primary_repl_addr:     10.0.0.1:5433",
            "local_lsn:             120",
            "standby_caught_up_lsn: 118",
            "s3_wal_durable_lsn:    0",
            "degraded_s3_wal:       false",
            "lease_remaining_ms:    6500",
            "last_error:            none",
        ] {
            assert!(text.contains(needle), "missing {needle:?} in:\n{text}");
        }
    }
}
