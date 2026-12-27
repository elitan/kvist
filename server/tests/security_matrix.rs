//! Every RPC procedure and every REST endpoint against every kind of credential. The lists come
//! from the router and the OpenAPI document, so new endpoints are covered without a change here.

use serde_json::{Value, json};
use uuid::Uuid;

mod common;
use common::{Server, Target, send};

/// Procedures that work without a login: signing in, whether there is an admin yet, and creating
/// the first one.
fn is_public(name: &str) -> bool {
    name.starts_with("auth.") || ["system.authStatus", "system.setupAdmin"].contains(&name)
}

/// Input that every procedure can read.
fn any_input(project: &Target, branch: &Target) -> Value {
    json!({
        "id": branch.id, "projectId": project.project_id, "branchId": branch.id,
        "sourceBranchId": branch.id, "targetBranchId": project.id, "baseBranchId": project.id,
        "backupId": branch.id, "snapshotId": branch.id,
        "name": "stolen",
        "sql": "SELECT 1", "database": "postgres", "schema": "public", "table": "t", "pid": 1,
        "protected": false, "durable": true, "pinned": true, "walLevel": "replica",
        "mode": "new_branch", "targetTime": "2090-01-01T00:00:00Z",
        "at": "2090-01-01T00:00:00Z", "bucket": "minute",
        "pitrRetentionHours": 1, "backupRetentionDays": 1, "scheduleIntervalHours": 1,
    })
}

/// Everything that must not change when a request is refused.
async fn fingerprint(srv: &Server) -> Vec<String> {
    let mut all = Vec::new();
    for sql in [
        "SELECT id || slug || protected || password_version || status || COALESCE(expires_at, '')
         FROM branches ORDER BY id",
        "SELECT id || slug || wal_level FROM projects ORDER BY id",
        "SELECT id || slot_id FROM snapshots ORDER BY id",
        "SELECT id || role || COALESCE(revoked_at, '') FROM api_keys ORDER BY id",
        "SELECT project_id || pitr_retention_hours FROM backup_policies ORDER BY project_id",
        "SELECT id || '' FROM backups ORDER BY id",
        "SELECT email FROM northstack_users ORDER BY email",
    ] {
        // Ids are blobs, which `||` does not turn into text that has to be valid UTF-8.
        let sql = format!(
            "SELECT hex(CAST(x AS BLOB)) FROM ({})",
            sql.replacen(" FROM", " AS x FROM", 1)
        );
        let rows: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
            .fetch_all(&*srv.db)
            .await
            .unwrap();
        all.extend(rows);
    }
    all
}

struct Setup {
    srv: Server,
    alpha: Target,
    beta: Target,
    dev: Target,
}

/// Projects `alpha` (with the branches `dev` and `agent-1`) and `beta` (with `dev`).
async fn setup() -> Setup {
    let srv = Server::start().await;
    let alpha = srv.project("Alpha").await;
    let beta = srv.project("Beta").await;
    let dev = srv.branch(&alpha, "dev").await;
    srv.branch(&alpha, "agent-1").await;
    srv.branch(&beta, "dev").await;
    srv.call("snapshots.create", json!({ "branchId": dev.id }))
        .await;
    Setup {
        srv,
        alpha,
        beta,
        dev,
    }
}

/// Keys that are not good any more.
async fn dead_keys(srv: &Server) -> Vec<String> {
    let expired = srv.key(json!({ "name": "expired" })).await;
    sqlx::query("UPDATE api_keys SET expires_at = $1 WHERE name = 'expired'")
        .bind(chrono::Utc::now() - chrono::Duration::seconds(1))
        .execute(&*srv.db)
        .await
        .unwrap();
    let revoked = srv.key(json!({ "name": "revoked" })).await;
    let id: Uuid = sqlx::query_scalar("SELECT id FROM api_keys WHERE name = 'revoked'")
        .fetch_one(&*srv.db)
        .await
        .unwrap();
    srv.call("apiKeys.revoke", json!({ "id": id })).await;
    vec![expired, revoked]
}

/// `Authorization` headers that must never be accepted.
async fn bad_headers(srv: &Server) -> Vec<Vec<u8>> {
    let good = srv.key(json!({ "name": "good" })).await;
    let mut headers: Vec<Vec<u8>> = [
        "",
        " ",
        "Bearer",
        "Bearer ",
        "Bearer kvist_",
        "Bearer kvist_nope",
        "Bearer kvist_' OR 1=1 --",
        "Bearer kvist_%",
        "Basic a3Zpc3Q6a3Zpc3Q=",
    ]
    .iter()
    .map(|h| h.as_bytes().to_vec())
    .collect();
    headers.push(good.clone().into_bytes());
    headers.push(format!("Basic {good}").into_bytes());
    headers.push(format!("Bearer {}", &good[..good.len() - 1]).into_bytes());
    headers.push(format!("Bearer {good}x").into_bytes());
    headers.push(format!("Bearer {good},{good}").into_bytes());
    headers.push(format!("Bearer {}", good.to_uppercase()).into_bytes());
    headers.push(format!("Bearer kvist_{}", "a".repeat(100_000)).into_bytes());
    headers.push(b"Bearer kvist_\xff\xfe\x80".to_vec());
    headers.push("Bearer kvist_\u{202e}\u{1f980}".as_bytes().to_vec());
    for dead in dead_keys(srv).await {
        headers.push(format!("Bearer {dead}").into_bytes());
    }
    headers
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_procedure_needs_full_access() {
    let Setup {
        srv, alpha, dev, ..
    } = setup().await;
    let closed = srv.router_with(|c| c.auth_required = true);
    let input = any_input(&alpha, &dev);
    let bad = bad_headers(&srv).await;
    let project = json!({ "projectId": alpha.project_id });
    let mut limited = Vec::new();
    for options in [
        json!({ "role": "read" }),
        json!({ "role": "write" }),
        project,
        json!({ "branchPrefix": "dev" }),
    ] {
        limited.push(format!("Bearer {}", srv.key(options).await));
    }
    let before = fingerprint(&srv).await;

    let app = server::build();
    let mut names = app.rpc_ref().names();
    names.retain(|name| !is_public(name));
    assert!(names.len() > 50, "{names:?}");
    for name in names {
        let path = format!("/rpc/{name}");
        let listed = json!({});
        // Procedures without fields take `null`.
        let mut inputs = vec![&input, &Value::Null, &listed];
        let mut decided = false;
        for auth in std::iter::once(None).chain(bad.iter().map(|h| Some(&h[..]))) {
            let mut status = 0;
            for &i in &inputs {
                let answer = send(&closed, "POST", &path, auth, Some(i)).await;
                status = answer.0;
                if answer.1["message"]
                    .as_str()
                    .is_none_or(|m| !m.contains("invalid input"))
                {
                    inputs = vec![i];
                    decided = true;
                    break;
                }
            }
            let auth = auth.map(String::from_utf8_lossy);
            assert_eq!(status, 401, "{name} with {auth:.80?}");
        }
        assert!(decided, "{name}: no input was read");
        // With authentication turned off as well: a key that is sent has to be good enough.
        for auth in &limited {
            for router in [&closed, &srv.router] {
                let (status, out) = send(
                    router,
                    "POST",
                    &path,
                    Some(auth.as_bytes()),
                    Some(inputs[0]),
                )
                .await;
                assert_eq!(status, 403, "{name}: {out}");
            }
        }
    }
    assert_eq!(fingerprint(&srv).await, before);
    srv.settle("refused requests").await;
}

/// Also when the server has a dashboard, which answers every other path.
#[tokio::test]
async fn unknown_endpoints_are_not_found() {
    let srv = Server::start().await;
    let key = srv.key(json!({})).await;
    for path in [
        "/nope",
        "/branches/a/../b/query",
        "/branches/a/nope",
        "/projects/",
    ] {
        for method in ["GET", "POST", "DELETE"] {
            let (status, out) = srv.rest(method, path, &key, None).await;
            assert_eq!(status, 404, "{method} {path}: {out}");
            assert!(out["error"].is_string(), "{method} {path}: {out}");
        }
    }
}

/// All endpoints of the OpenAPI document as (method, path), for a branch of a project.
async fn endpoints(srv: &Server, project: &str, branch: &str) -> Vec<(String, String)> {
    let (_, spec) = srv.rest("GET", "/openapi.json", "", None).await;
    let mut out = Vec::new();
    for (path, ops) in spec["paths"].as_object().unwrap() {
        let path = if path.starts_with("/branches/") {
            format!("{}?project={project}", path.replace("{slug}", branch))
        } else {
            path.replace("{slug}", project).replace("{branch}", branch)
        };
        for method in ops.as_object().unwrap().keys() {
            out.push((method.to_uppercase(), path.clone()));
        }
    }
    assert!(out.len() > 35);
    out
}

/// A body that `method path` accepts.
fn body(method: &str, path: &str) -> Option<Value> {
    let path = path.split('?').next().unwrap();
    match (method, path.rsplit('/').next().unwrap()) {
        ("POST", "query") => Some(json!({ "sql": "SELECT 1" })),
        ("POST", "branches") => Some(json!({ "name": "new", "project": "alpha" })),
        ("POST", "projects") => Some(json!({ "name": "new" })),
        ("PATCH", _) => Some(json!({ "ttlHours": 1 })),
        _ => None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_endpoint_needs_the_right_key() {
    let Setup { srv, beta, .. } = setup().await;
    let all = endpoints(&srv, "alpha", "dev").await;
    let is_public = |path: &str| ["/health", "/openapi.json"].contains(&path);

    // Without any key the API is closed, unless it was opened on purpose.
    for (method, path) in &all {
        let body = body(method, path);
        let (status, _) = srv.rest(method, path, "", body.as_ref()).await;
        assert_eq!(status == 401, !is_public(path), "{method} {path}: {status}");
    }
    let open = srv.router_with(|c| c.allow_open_api = true);
    let (status, _) = send(&open, "GET", "/api/v1/projects", None, None).await;
    assert_eq!(status, 200);

    let before = fingerprint(&srv).await;
    let bad = bad_headers(&srv).await;
    let with_keys = fingerprint(&srv).await;
    assert_ne!(before, with_keys);
    for (method, path) in all.iter().filter(|(_, p)| !is_public(p)) {
        let body = body(method, path);
        let full = format!("/api/v1{path}");
        for auth in std::iter::once(None).chain(bad.iter().map(|h| Some(&h[..]))) {
            // Neither does an open API accept a wrong key, once there is a key.
            for router in [&srv.router, &open] {
                let (status, out) = send(router, method, &full, auth, body.as_ref()).await;
                let auth = auth.map(String::from_utf8_lossy);
                assert_eq!(status, 401, "{method} {path} with {auth:.80?}: {out}");
            }
        }
        // Wrong methods do not end up in another handler.
        let (status, _) = send(&srv.router, "PUT", &full, None, None).await;
        assert_eq!(status, 405, "{path}");
    }
    assert_eq!(fingerprint(&srv).await, with_keys);

    let read = srv.key(json!({ "role": "read" })).await;
    let other_project = srv.key(json!({ "projectId": beta.project_id })).await;
    let other_branches = srv.key(json!({ "branchPrefix": "agent-" })).await;
    let both = json!({ "projectId": beta.project_id, "branchPrefix": "dev" });
    let both = srv.key(both).await;
    let before = fingerprint(&srv).await;
    for (method, path) in all.iter().filter(|(_, p)| !is_public(p)) {
        let body = body(method, path);
        let call = async |key: &str| srv.rest(method, path, key, body.as_ref()).await;
        let (status, out) = call(&read).await;
        let reads = method == "GET" && !path.contains("/connection") || path.contains("/query");
        assert_eq!(
            status,
            if reads { 200 } else { 403 },
            "{method} {path}: {out}"
        );
        assert!(
            !out.to_string().contains("secret"),
            "{method} {path}: {out}"
        );

        for key in [&other_project, &other_branches, &both] {
            let (status, out) = call(key).await;
            match path.as_str() {
                // Lists only have what the key may see.
                "/projects" | "/branches" if method == "GET" => assert_eq!(status, 200),
                "/projects/alpha" | "/projects/alpha/branches"
                    if method == "GET" && key == &other_branches =>
                {
                    assert_eq!(status, 200, "{path}");
                    let out = out.to_string();
                    assert!(!out.contains("\"slug\":\"dev\""), "{out}");
                }
                _ => {
                    assert_eq!(status, 403, "{method} {path}: {out}");
                    assert!(!out.to_string().contains("postgresql://"), "{out}");
                }
            }
        }
    }
    assert_eq!(fingerprint(&srv).await, before);

    // The right key reaches a handler everywhere: nothing in the document is missing.
    let admin = srv.key(json!({})).await;
    for (method, path) in all.iter().filter(|(m, _)| m != "DELETE") {
        let body = body(method, path);
        let (status, out) = srv.rest(method, path, &admin, body.as_ref()).await;
        assert!(
            !matches!(status, 404 | 405 | 500..),
            "{method} {path}: {status} {out}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_branch_prefix_cannot_be_tricked() {
    let Setup { srv, dev, .. } = setup().await;
    srv.call(
        "branches.setProtected",
        json!({ "id": dev.id, "protected": true }),
    )
    .await;
    for (slug, value) in [("dev", "hunter2"), ("agent-1", "mine")] {
        let id: Uuid = sqlx::query_scalar(
            "SELECT b.id FROM branches b JOIN projects p ON p.id = b.project_id
             WHERE b.slug = $1 AND p.slug = 'alpha'",
        )
        .bind(slug)
        .fetch_one(&*srv.db)
        .await
        .unwrap();
        let sql = format!("CREATE TABLE t (v TEXT); INSERT INTO t VALUES ('{value}')");
        let input = json!({ "branchId": id, "sql": sql, "confirmProtectedWrite": true });
        srv.call("explorer.runSql", input).await;
    }
    let key = srv.key(json!({ "branchPrefix": "agent-" })).await;
    let exact = srv.key(json!({ "branchPrefix": "agent-1" })).await;
    let query = json!({ "sql": "SELECT v FROM t" });
    for slug in [
        "dev",
        "main",
        "DEV",
        "agent",
        "agent-",
        "agent-2",
        "agent-1%2F..%2Fdev",
        "agent-1/../dev",
        "agent-1%00",
        "agent-1%20",
        "agent-1%0A",
        "agent-1;dev",
        "agent-1%3Bdev",
        "agent-1@dev",
        "..%2Fdev",
        "%2e%2e/dev",
        "agent-%25",
        "agent-_",
        "agent-1%27%20OR%201=1--",
        "%61gent-2",
        "\u{ff41}gent-1",
        "%EF%BD%81gent-1",
        "%ff",
        "agent-1%F0%9F%A6%80",
    ] {
        let slug = slug.replace('\u{ff41}', "%EF%BD%81");
        for base in ["/branches", "/projects/alpha/branches"] {
            for path in [format!("{base}/{slug}/query"), format!("{base}/{slug}")] {
                let method = if path.ends_with("query") {
                    "POST"
                } else {
                    "GET"
                };
                for key in [&key, &exact] {
                    let (status, out) = srv.rest(method, &path, key, Some(&query)).await;
                    assert!((400..500).contains(&status), "{path}: {status} {out}");
                    assert!(!out.to_string().contains("hunter2"), "{path}: {out}");
                }
            }
        }
    }
    for slug in ["agent-1", "%61gent-1", "agent-%31"] {
        let (status, out) = srv
            .rest(
                "POST",
                &format!("/branches/{slug}/query"),
                &key,
                Some(&query),
            )
            .await;
        assert_eq!(status, 200, "{out}");
        assert_eq!(out["result"]["rows"], json!([["mine"]]));
    }
    // SQL does not lead out of the branch either.
    for sql in [
        "SET kvist.branch = 'dev'; SELECT v FROM t",
        "SELECT set_config('kvist.branch', 'dev', false); SELECT v FROM t",
        "SELECT v FROM t AS OF BRANCH 'dev'",
        "SELECT v FROM dev.t",
        "SELECT v FROM \"dev\".public.t",
    ] {
        let body = json!({ "sql": sql });
        let (_, out) = srv
            .rest("POST", "/branches/agent-1/query", &key, Some(&body))
            .await;
        assert!(!out.to_string().contains("hunter2"), "{sql}: {out}");
    }

    // Names that turn into another slug than they look like.
    for (name, slug) in [
        ("Agent 7", Some("agent-7")),
        ("agent-../dev", None),
        ("../agent-8", None),
        ("agent-\u{0}9", None),
        ("dev", None),
        ("\u{ff41}gent-9", None),
        ("", None),
        ("agent-\u{202e}", None),
    ] {
        let body = json!({ "name": name, "project": "alpha" });
        let (status, out) = srv.rest("POST", "/branches", &key, Some(&body)).await;
        let got = out["branch"]["branch"]["slug"].as_str();
        match slug {
            Some(slug) => assert_eq!((status, got), (201, Some(slug)), "{out}"),
            None => assert!(
                got.map_or((400..500).contains(&status), |s| s.starts_with("agent-")),
                "{name:?}: {status} {out}"
            ),
        }
    }
    srv.settle("odd names").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn snapshots_and_backups_of_other_projects_are_out_of_reach() {
    let Setup {
        srv,
        alpha,
        beta,
        dev,
    } = setup().await;
    let snaps = srv
        .call("snapshots.list", json!({ "branchId": dev.id }))
        .await;
    let snap = &snaps["snapshots"][0]["id"];
    let input = json!({ "projectId": alpha.project_id, "name": "b" });
    let backup = srv.call("backups.create", input).await;
    let backup = &backup["backup"]["id"];
    let unprotect = json!({ "id": beta.id, "protected": false });
    srv.call("branches.setProtected", unprotect).await;

    // Also with full access, a mix of two projects is a mistake.
    for (name, input) in [
        (
            "snapshots.rollback",
            json!({ "snapshotId": snap, "branchId": beta.id }),
        ),
        (
            "branches.create",
            json!({ "projectId": beta.project_id, "name": "x", "fromSnapshotId": snap }),
        ),
        (
            "branches.create",
            json!({ "projectId": beta.project_id, "name": "x", "parentBranchId": dev.id }),
        ),
        (
            "branches.diff",
            json!({ "branchId": dev.id, "baseBranchId": beta.id }),
        ),
        (
            "branches.diffCommits",
            json!({ "branchId": dev.id, "baseBranchId": beta.id }),
        ),
        (
            "backups.create",
            json!({ "projectId": beta.project_id, "branchId": dev.id, "name": "x" }),
        ),
        (
            "backups.recoverFromBackup",
            json!({ "backupId": backup, "mode": "restore_in_place", "targetBranchId": beta.id }),
        ),
        (
            "backups.recoverPitr",
            json!({
                "projectId": alpha.project_id, "mode": "restore_in_place", "targetBranchId": beta.id,
                "targetTime": chrono::Utc::now(),
            }),
        ),
    ] {
        let e = srv.error(name, input.clone()).await;
        assert!(
            e.starts_with("NotFound") || e.starts_with("BadRequest"),
            "{name} {input}: {e}"
        );
        assert!(!e.contains("invalid input"), "{name}: {e}");
    }

    let key = srv.key(json!({ "projectId": beta.project_id })).await;
    let body = json!({ "name": "x", "snapshotId": snap });
    let (status, _) = srv.rest("POST", "/branches", &key, Some(&body)).await;
    assert_eq!(status, 404);
    srv.settle("the mixes").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_endpoints_are_closed_too() {
    let Setup { srv, beta, .. } = setup().await;
    let closed = srv.router_with(|c| {
        c.auth_required = true;
        c.metrics_token = Some("scrape".into());
    });
    let scoped = srv.key(json!({ "projectId": beta.project_id })).await;
    let prefix = srv.key(json!({ "branchPrefix": "dev" })).await;
    let full = srv.key(json!({})).await;
    let mut bad = bad_headers(&srv).await;
    bad.push(b"Bearer scrap".to_vec());
    bad.push(format!("Bearer {scoped}").into_bytes());
    bad.push(format!("Bearer {prefix}").into_bytes());
    for auth in std::iter::once(None).chain(bad.iter().map(|h| Some(&h[..]))) {
        for path in ["/metrics", "/events"] {
            let (status, out) = send(&closed, "GET", path, auth, None).await;
            let auth = auth.map(String::from_utf8_lossy);
            assert!(
                matches!(status, 401 | 403),
                "{path} {auth:.80?}: {status} {out}"
            );
        }
    }
    for token in ["scrape", &full] {
        let auth = format!("Bearer {token}");
        let (status, _) = send(&closed, "GET", "/metrics", Some(auth.as_bytes()), None).await;
        assert_eq!(status, 200);
    }
    // The health check is open, and so has no names in it.
    let (status, health) = send(&closed, "GET", "/api/v1/health", None, None).await;
    assert_eq!(status, 200);
    let health = health.to_string();
    for name in ["alpha", "Alpha", "agent-1", "postgresql://"] {
        assert!(!health.contains(name), "{health}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn odd_names_are_data() {
    let srv = Server::start().await;
    let main = srv.project("Alpha").await;
    let odd = [
        "'; DROP TABLE branches; --",
        "../../../etc/passwd",
        "\u{1f980} crab \u{202e}",
        "%s%n${jndi:ldap://x}",
        "<script>alert(1)</script>",
    ];
    for (i, name) in odd.iter().enumerate() {
        let snap = json!({ "branchId": main.id, "name": name });
        let snap = srv.call("snapshots.create", snap).await;
        assert_eq!(snap["snapshot"]["name"], *name);
        let key = srv.call("apiKeys.create", json!({ "name": name })).await;
        assert_eq!(key["key"]["name"], *name);
        let project = json!({ "name": name, "slug": format!("odd-{i}") });
        srv.call("projects.create", project).await;
        let input = json!({ "search": name, "action": name });
        srv.call("system.auditLogs", input).await;
        srv.call("branches.events", json!({ "search": name })).await;
    }
    for name in ["a\u{0}b", "a\nb", &"x".repeat(10_000)] {
        for (procedure, input) in [
            (
                "snapshots.create",
                json!({ "branchId": main.id, "name": name }),
            ),
            ("apiKeys.create", json!({ "name": name })),
            ("projects.create", json!({ "name": name })),
            (
                "branches.create",
                json!({ "projectId": main.project_id, "name": name }),
            ),
        ] {
            let e = match srv.try_call(procedure, input).await {
                // A name can also be cleaned up.
                Ok(out) => {
                    let out = out.to_string();
                    assert!(!out.contains("\\n") && !out.contains("\\u0000"), "{out}");
                    assert!(name.len() < 100, "{procedure} keeps {} bytes", name.len());
                    continue;
                }
                Err(e) => e,
            };
            assert_eq!(
                e.code,
                northstack::ErrorCode::BadRequest,
                "{procedure}: {e:?}"
            );
        }
    }
    srv.settle("odd names").await;
}

/// With `KVIST_ALLOW_OPEN_API=1` and zero API keys configured, cross-origin mutating requests to
/// EVERY `/api/v1/*` endpoint and EVERY `/rpc/*` procedure must be rejected (`403`) even with no
/// body and no CORS preflight (#269).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn open_mode_blocks_cross_origin_mutations_on_rest_and_rpc() {
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    let srv = Server::start_with(|c| {
        c.allow_open_api = true;
        c.auth_required = false;
    })
    .await;
    let alpha = srv.project("Alpha").await;
    srv.branch(&alpha, "dev").await;

    // Confirm zero API keys exist so open mode is truly active.
    let key_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM api_keys")
        .fetch_one(&*srv.db)
        .await
        .unwrap();
    assert_eq!(key_count, 0);

    let before = fingerprint(&srv).await;

    let send_cross_origin = async |method: &str, uri: &str, origin: &str| {
        let req = Request::builder()
            .method(method)
            .uri(uri)
            .header("host", "localhost:8080")
            .header("origin", origin)
            .body(Body::empty())
            .unwrap();
        let resp = srv.router.clone().oneshot(req).await.unwrap();
        let status = resp.status().as_u16();
        let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20)
            .await
            .unwrap();
        (status, String::from_utf8_lossy(&bytes).into_owned())
    };

    // 1. Every mutating REST endpoint from OpenAPI.
    let mutating_rest: Vec<(String, String)> = endpoints(&srv, "alpha", "dev")
        .await
        .into_iter()
        .filter(|(m, _)| !matches!(m.as_str(), "GET" | "HEAD" | "OPTIONS"))
        .collect();
    assert!(
        mutating_rest.len() >= 15,
        "expected >= 15 mutating REST endpoints, got {}",
        mutating_rest.len()
    );
    for (method, path) in &mutating_rest {
        let uri = format!("/api/v1{path}");
        for origin in ["https://evil.example", "null"] {
            let (status, body) = send_cross_origin(method, &uri, origin).await;
            assert_eq!(
                status, 403,
                "open-mode CSRF must block {method} {uri} from Origin={origin:?}: {body}"
            );
        }
    }

    // 2. Every RPC procedure from the router (POST /rpc/* with empty body / no preflight).
    let rpc_names = server::build().rpc_ref().names();
    assert!(rpc_names.len() > 50, "{rpc_names:?}");
    for name in &rpc_names {
        let uri = format!("/rpc/{name}");
        for origin in ["https://evil.example", "null"] {
            let (status, body) = send_cross_origin("POST", &uri, origin).await;
            assert_eq!(
                status, 403,
                "open-mode CSRF must block POST {uri} from Origin={origin:?}: {body}"
            );
        }
    }

    // Zero state changed despite hitting every mutating REST and RPC route.
    assert_eq!(fingerprint(&srv).await, before);

    // Positive control: same-origin requests are NOT blocked by CSRF.
    let (rest_status, rest_body) = send_cross_origin(
        "POST",
        "/api/v1/projects/alpha/branches/main/snapshots",
        "http://localhost:8080",
    )
    .await;
    assert_eq!(
        rest_status, 201,
        "same-origin REST mutation should succeed: {rest_body}"
    );
    let req = Request::builder()
        .method("POST")
        .uri("/rpc/system.overview")
        .header("host", "localhost:8080")
        .header("origin", "http://localhost:8080")
        .header("content-type", "application/json")
        .body(Body::from("null"))
        .unwrap();
    let rpc_resp = srv.router.clone().oneshot(req).await.unwrap();
    assert_eq!(
        rpc_resp.status().as_u16(),
        200,
        "same-origin RPC should succeed"
    );

    srv.settle("open-mode csrf").await;
}

/// Unique canary secrets (DB password, API key, S3 keys, webhook URL/secret, metrics token) must
/// NEVER leak in HTTP error bodies, read-only endpoints, failed S3 ops, debug formatting, or PG
/// wire error messages (#198).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn canary_secrets_never_leak_in_http_or_pg_errors() {
    use axum::body::Body;
    use axum::http::Request;
    use tokio_postgres::NoTls;
    use tower::ServiceExt;

    let s3_key_id = "CANARY_S3_ACCESS_ID_9f8e7d6c";
    let s3_secret = "CANARY_S3_SECRET_KEY_4b3a2c1d";
    let webhook_token = "CANARY_WEBHOOK_TOKEN_7e6d5c4b";
    let webhook_url = format!("https://hooks.invalid/{webhook_token}");
    let webhook_secret = "CANARY_WEBHOOK_HMAC_3a2b1c0d";
    let metrics_tok = "CANARY_METRICS_TOKEN_8c7b6a5f";

    let srv = Server::start_with(|c| {
        c.s3_access_key_id = Some(s3_key_id.into());
        c.s3_secret_access_key = Some(s3_secret.into());
        c.alert_webhook_url = Some(webhook_url.clone());
        c.alert_webhook_secret = Some(webhook_secret.into());
        c.metrics_token = Some(metrics_tok.into());
    })
    .await;

    let alpha = srv.project("Alpha").await;
    // Extract the generated branch DB password from its connection URI.
    let db_password = alpha
        .uri
        .split("://")
        .nth(1)
        .and_then(|s| s.split('@').next())
        .and_then(|u| u.split(':').nth(1))
        .expect("password in connection URI")
        .to_string();
    assert!(db_password.len() >= 12);

    let admin_key = srv.key(json!({ "name": "canary-admin" })).await;
    let read_key = srv
        .key(json!({ "name": "canary-read", "role": "read" }))
        .await;

    let canaries: Vec<(&str, String)> = vec![
        ("s3_access_key_id", s3_key_id.into()),
        ("s3_secret_access_key", s3_secret.into()),
        ("alert_webhook_url", webhook_url.clone()),
        ("webhook_token", webhook_token.into()),
        ("alert_webhook_secret", webhook_secret.into()),
        ("metrics_token", metrics_tok.into()),
        ("db_password", db_password.clone()),
        ("admin_api_key", admin_key.clone()),
        ("read_api_key", read_key.clone()),
    ];

    let assert_no_leak = |context: &str, text: &str| {
        for (label, secret) in &canaries {
            assert!(
                !text.contains(secret.as_str()),
                "canary secret `{label}` leaked in {context}: {text}"
            );
        }
    };

    // 1. Debug representation of KvistRuntimeConfig must never print secrets.
    assert_no_leak(
        "KvistRuntimeConfig::Debug",
        &format!("{:?}", srv.state.config),
    );

    // 2. Public & read-only HTTP / RPC surfaces must never expose secrets.
    for (method, path, key) in [
        ("GET", "/health", ""),
        ("GET", "/projects", &read_key),
        ("GET", "/branches", &read_key),
        ("GET", "/branches/main/connection", &read_key),
        ("GET", "/nope", &read_key),
        ("POST", "/branches/main/query", &read_key),
    ] {
        let body = (method == "POST").then(|| json!({ "sql": "SELECT 1 / 0" }));
        let (_, out) = srv.rest(method, path, key, body.as_ref()).await;
        assert_no_leak(&format!("{method} /api/v1{path}"), &out.to_string());
    }

    // 3. Invalid auth headers & malformed bodies must never reflect secrets.
    for raw_auth in [
        format!("Bearer {admin_key}x"),
        format!("Bearer {read_key}x"),
        format!("Bearer {metrics_tok}x"),
    ] {
        let req = Request::builder()
            .method("GET")
            .uri("/api/v1/projects")
            .header("authorization", &raw_auth)
            .body(Body::empty())
            .unwrap();
        let resp = srv.router.clone().oneshot(req).await.unwrap();
        let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20)
            .await
            .unwrap();
        assert_no_leak("invalid auth response", &String::from_utf8_lossy(&bytes));
    }

    // 4. System overview & bad SQL via RPC.
    let ov = srv.call("system.overview", json!(null)).await;
    assert_no_leak("system.overview", &ov.to_string());
    for bad_sql in [
        "SELECT * FROM does_not_exist",
        "SELECT 1 / 0",
        "THIS IS NOT SQL",
        "SHOW ALL",
    ] {
        let res = srv
            .try_call(
                "explorer.runSql",
                json!({ "branchId": alpha.id, "sql": bad_sql }),
            )
            .await;
        assert_no_leak(&format!("explorer.runSql({bad_sql})"), &format!("{res:?}"));
    }

    // 5. Failed S3 operations (closed loopback port -> immediate ECONNREFUSED) must never leak S3 credentials.
    let closed_port = {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        l.local_addr().unwrap().port()
    };
    srv.call(
        "backups.updatePolicy",
        json!({
            "projectId": alpha.project_id,
            "pitrRetentionHours": 24,
            "backupRetentionDays": 7,
            "scheduleIntervalHours": 0,
            "s3Enabled": true,
            "s3Bucket": "canary-bucket",
            "s3Region": "us-east-1",
            "s3Endpoint": format!("http://127.0.0.1:{closed_port}"),
            "s3Prefix": "kvist-test"
        }),
    )
    .await;
    let s3_test = srv
        .try_call("backups.testS3", json!({ "projectId": alpha.project_id }))
        .await;
    assert!(
        s3_test.is_err() || s3_test.as_ref().is_ok_and(|v| v["ok"] == json!(false)),
        "expected S3 test against unreachable endpoint to fail: {s3_test:?}"
    );
    assert_no_leak("backups.testS3", &format!("{s3_test:?}"));

    // 6. Failed PG wire connections & SQL errors through the proxy must never leak secrets.
    let port = srv.state.config.proxy_port;
    for bad_uri in [
        format!(
            "postgresql://postgres%40alpha%2Fmain:wrong-pw@127.0.0.1:{port}/postgres?sslmode=disable"
        ),
        format!(
            "postgresql://postgres%40no-such-branch:wrong-pw@127.0.0.1:{port}/postgres?sslmode=disable"
        ),
        format!(
            "postgresql://postgres%40alpha%2Fmain:{db_password}@127.0.0.1:{port}/postgres?sslmode=disable&options=-c%20bogus_param%3D1"
        ),
    ] {
        let err = tokio_postgres::connect(&bad_uri, NoTls)
            .await
            .err()
            .expect("expected PG connection failure");
        assert_no_leak("PG connect error", &format!("{err} {err:?}"));
    }
    let pg = alpha.connect().await;
    for bad_sql in ["SELECT 1/0", "SELECT * FROM nope", "BAD SYNTAX"] {
        let err = pg.batch_execute(bad_sql).await.unwrap_err();
        assert_no_leak(
            &format!("PG query error ({bad_sql})"),
            &format!("{err} {err:?}"),
        );
    }

    srv.settle("canary secrets").await;
}

/// Unknown `/api/v1/*` routes must ALWAYS return JSON `404`, never the SPA fallback HTML (#181).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unknown_api_v1_paths_always_return_json_404_never_spa_html() {
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    let srv = Server::start().await;
    srv.project("Alpha").await;
    let open = srv.router_with(|c| c.allow_open_api = true);
    let key = srv.key(json!({})).await;
    let auth = format!("Bearer {key}");

    for path in [
        "/api/v1",
        "/api/v1/",
        "/api/v1/nope",
        "/api/v1/does/not/exist",
        "/api/v1/branches/main/unknown",
        "/api/v1/projects/alpha/nope",
    ] {
        for method in ["GET", "POST", "PUT", "PATCH", "DELETE"] {
            for (label, router, header) in [
                ("with key", &srv.router, Some(auth.as_str())),
                ("closed no key", &srv.router, None),
                ("open mode", &open, None),
            ] {
                let mut req = Request::builder().method(method).uri(path);
                if let Some(h) = header {
                    req = req.header("authorization", h);
                }
                let resp = router
                    .clone()
                    .oneshot(req.body(Body::empty()).unwrap())
                    .await
                    .unwrap();
                let status = resp.status().as_u16();
                let ct = resp
                    .headers()
                    .get("content-type")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .to_string();
                let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20)
                    .await
                    .unwrap();
                let body = String::from_utf8_lossy(&bytes);
                let lower = body.to_ascii_lowercase();

                assert_eq!(
                    status, 404,
                    "{label}: {method} {path} must return 404 (not SPA 200): status={status} body={body}"
                );
                assert!(
                    ct.contains("application/json"),
                    "{label}: {method} {path} must return JSON content-type, got {ct:?}"
                );
                assert!(
                    !lower.contains("<!doctype")
                        && !lower.contains("<html")
                        && !lower.contains("<script"),
                    "{label}: {method} {path} served HTML instead of JSON 404: {body}"
                );
                let parsed: Value = serde_json::from_str(&body).unwrap_or_else(|e| {
                    panic!("{label}: {method} {path} invalid JSON: {e}: {body}")
                });
                assert!(
                    parsed["error"].is_string(),
                    "{label}: {method} {path} missing error field: {parsed}"
                );
            }
        }
    }
}

/// Startup/auth failure responses from the PostgreSQL wire proxy must NOT reveal whether a branch
/// or project exists (#208, #212).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn proxy_does_not_enumerate_branches_on_auth_failure() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;
    use tokio_postgres::NoTls;

    let srv = Server::start().await;
    let alpha = srv.project("Alpha").await;
    srv.branch(&alpha, "secret-branch").await;
    let port = srv.state.config.proxy_port;

    // 1. Compare high-level `tokio_postgres` SCRAM failure across known vs nonexistent targets.
    let probe_pg = async |user: &str| {
        let encoded_user = user.replace('@', "%40").replace('/', "%2F");
        let uri = format!(
            "postgresql://{encoded_user}:definitely-wrong-pw@127.0.0.1:{port}/postgres?sslmode=disable"
        );
        let err = tokio_postgres::connect(&uri, NoTls)
            .await
            .err()
            .expect("expected PG auth rejection");
        let db = err.as_db_error().expect("expected PG ErrorResponse");
        (
            db.code().code().to_string(),
            db.message().to_string(),
            db.detail().map(str::to_string),
            db.hint().map(str::to_string),
        )
    };

    let existing_main = probe_pg("postgres@alpha/main").await;
    let existing_branch = probe_pg("postgres@alpha/secret-branch").await;
    let missing_branch = probe_pg("postgres@alpha/does-not-exist-999").await;
    let missing_project = probe_pg("postgres@no-such-project-999/main").await;

    assert_eq!(existing_main.0, "28P01");
    assert_eq!(
        existing_main, existing_branch,
        "known branches should return identical auth failures"
    );
    assert_eq!(
        existing_main, missing_branch,
        "missing branch must be indistinguishable from known branch with wrong password"
    );
    assert_eq!(
        existing_main, missing_project,
        "missing project must be indistinguishable from known branch with wrong password"
    );
    for forbidden in [
        "alpha",
        "secret-branch",
        "does-not-exist",
        "no-such-project",
        "not found",
    ] {
        assert!(
            !missing_branch.1.to_ascii_lowercase().contains(forbidden)
                && !missing_project.1.to_ascii_lowercase().contains(forbidden),
            "auth error leaked `{forbidden}`: {missing_branch:?} / {missing_project:?}"
        );
    }

    // 2. Compare raw wire initial challenge (StartupMessage -> first backend frame).
    // Both existing and nonexistent branches MUST challenge with AuthenticationSASL (tag 'R', code 10, SCRAM-SHA-256).
    let probe_initial_frame = async |user: &str| -> (u8, Vec<u8>) {
        let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        let mut body = (3u32 << 16).to_be_bytes().to_vec();
        body.extend_from_slice(format!("user\0{user}\0database\0postgres\0\0").as_bytes());
        let len = (body.len() as u32 + 4).to_be_bytes();
        stream.write_all(&len).await.unwrap();
        stream.write_all(&body).await.unwrap();
        let kind = stream.read_u8().await.unwrap();
        let frame_len = stream.read_u32().await.unwrap() as usize;
        let mut payload = vec![0u8; frame_len - 4];
        stream.read_exact(&mut payload).await.unwrap();
        (kind, payload)
    };

    let known_frame = probe_initial_frame("postgres@alpha/main").await;
    let unknown_frame = probe_initial_frame("postgres@alpha/nonexistent-branch-xyz").await;
    assert_eq!(
        known_frame, unknown_frame,
        "initial SASL auth challenge frame must be byte-for-byte identical for known vs unknown branches"
    );
    assert_eq!(known_frame.0, b'R');
    assert_eq!(
        i32::from_be_bytes(known_frame.1[..4].try_into().unwrap()),
        10,
        "expected AuthenticationSASL (10)"
    );
}
