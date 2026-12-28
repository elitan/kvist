use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use kvist_db::{
    BootstrapParams, CasOutcome, CasPutOutcome, ClusterState, ConfigStore,
    FallbackTransitionOutcome, HaSyncMode, InMemoryObjectStore, LeaseRenewalOutcome,
    LocalLeaseGuard, LocalObjectStore, NodeEndpoint, ObjectStore, PromotionOutcome,
    PromotionParams, S3CasConfigStore, S3Config, S3HttpObjectStore, TermHistoryEntry,
    bootstrap_primary, renew_primary_lease, sign_s3_sigv4_with_headers,
    transition_to_s3_wal_fallback, try_promote_standby,
};

fn node(id: &str) -> NodeEndpoint {
    NodeEndpoint {
        node_id: id.to_string(),
        pg_addr: format!("{id}.internal:5432"),
        repl_addr: format!("{id}.internal:5433"),
    }
}

#[derive(Debug)]
struct FakeS3Request {
    method: String,
    path: String,
    headers: HashMap<String, String>,
    body: Vec<u8>,
}

fn read_http_request(
    reader: &mut BufReader<&mut std::net::TcpStream>,
) -> std::io::Result<Option<FakeS3Request>> {
    let mut req_line = String::new();
    let n = reader.read_line(&mut req_line)?;
    if n == 0 {
        return Ok(None);
    }
    let mut parts = req_line.split_whitespace();
    let method = parts.next().unwrap_or_default().to_string();
    let path = parts.next().unwrap_or_default().to_string();

    let mut headers = HashMap::new();
    let mut content_len = 0usize;
    loop {
        let mut line = String::new();
        reader.read_line(&mut line)?;
        if line == "\r\n" || line == "\n" || line.is_empty() {
            break;
        }
        if let Some((k, v)) = line.split_once(':') {
            let key = k.trim().to_ascii_lowercase();
            let val = v.trim().to_string();
            if key == "content-length" {
                content_len = val.parse().unwrap_or(0);
            }
            headers.insert(key, val);
        }
    }
    let mut body = vec![0u8; content_len];
    if content_len > 0 {
        reader.read_exact(&mut body)?;
    }
    Ok(Some(FakeS3Request {
        method,
        path,
        headers,
        body,
    }))
}

#[test]
fn s3_http_conditional_writes_sigv4_412_no_retry_503_retry_and_keep_alive() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let cfg = S3Config::new(
        addr.to_string(),
        "kvist-ha",
        "us-east-1",
        "AKIAHATEST",
        "supersecretkey",
    );
    let cfg_srv = cfg.clone();

    let accepts = Arc::new(AtomicUsize::new(0));
    let total_requests = Arc::new(AtomicUsize::new(0));
    let inject_next_503 = Arc::new(AtomicBool::new(false));
    let inject_next_409 = Arc::new(AtomicBool::new(false));
    let inject_next_no_such_bucket = Arc::new(AtomicBool::new(false));
    let shutdown = Arc::new(AtomicBool::new(false));

    let accepts_srv = Arc::clone(&accepts);
    let total_requests_srv = Arc::clone(&total_requests);
    let inject_503_srv = Arc::clone(&inject_next_503);
    let inject_409_srv = Arc::clone(&inject_next_409);
    let inject_nsb_srv = Arc::clone(&inject_next_no_such_bucket);
    let shutdown_srv = Arc::clone(&shutdown);

    type ObjectMap = HashMap<String, (Vec<u8>, String)>;
    let objects: Arc<Mutex<ObjectMap>> = Arc::new(Mutex::new(HashMap::new()));
    let objects_srv = Arc::clone(&objects);

    let server = thread::spawn(move || {
        listener.set_nonblocking(false).unwrap();
        let mut seq = 0u64;
        while !shutdown_srv.load(Ordering::SeqCst) {
            let Ok((mut stream, _)) = listener.accept() else {
                break;
            };
            if shutdown_srv.load(Ordering::SeqCst) {
                break;
            }
            accepts_srv.fetch_add(1, Ordering::SeqCst);
            let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));

            loop {
                let req = {
                    let mut reader = BufReader::new(&mut stream);
                    match read_http_request(&mut reader) {
                        Ok(Some(r)) => r,
                        Ok(None) => break,
                        Err(_) => break,
                    }
                };
                total_requests_srv.fetch_add(1, Ordering::SeqCst);

                // Cryptographically verify AWS SigV4 Authorization header including conditional headers!
                let amz_date = req
                    .headers
                    .get("x-amz-date")
                    .expect("missing x-amz-date")
                    .clone();
                let auth = req
                    .headers
                    .get("authorization")
                    .expect("missing Authorization")
                    .clone();
                let mut extra_signed: Vec<(&str, &str)> = Vec::new();
                if let Some(v) = req.headers.get("if-none-match") {
                    extra_signed.push(("If-None-Match", v.as_str()));
                    assert!(
                        auth.contains(
                            "SignedHeaders=host;if-none-match;x-amz-content-sha256;x-amz-date"
                        ),
                        "unexpected SignedHeaders for If-None-Match: {auth}"
                    );
                }
                if let Some(v) = req.headers.get("if-match") {
                    extra_signed.push(("If-Match", v.as_str()));
                    assert!(
                        auth.contains(
                            "SignedHeaders=host;if-match;x-amz-content-sha256;x-amz-date"
                        ),
                        "unexpected SignedHeaders for If-Match: {auth}"
                    );
                }
                let (expected_auth, expected_sha) = sign_s3_sigv4_with_headers(
                    &cfg_srv,
                    &req.method,
                    &req.path,
                    &req.body,
                    &amz_date,
                    &extra_signed,
                );
                assert_eq!(auth, expected_auth, "SigV4 signature mismatch");
                assert_eq!(
                    req.headers.get("x-amz-content-sha256").map(String::as_str),
                    Some(expected_sha.as_str())
                );

                if inject_503_srv.swap(false, Ordering::SeqCst) {
                    let body = b"<Error><Code>SlowDown</Code></Error>";
                    let resp = format!(
                        "HTTP/1.1 503 Service Unavailable\r\nContent-Length: {}\r\n\r\n",
                        body.len()
                    );
                    stream.write_all(resp.as_bytes()).unwrap();
                    stream.write_all(body).unwrap();
                    stream.flush().unwrap();
                    continue;
                }

                if inject_409_srv.swap(false, Ordering::SeqCst) {
                    let body = b"<Error><Code>ConditionalRequestConflict</Code></Error>";
                    let resp = format!(
                        "HTTP/1.1 409 Conflict\r\nContent-Length: {}\r\n\r\n",
                        body.len()
                    );
                    stream.write_all(resp.as_bytes()).unwrap();
                    stream.write_all(body).unwrap();
                    stream.flush().unwrap();
                    continue;
                }

                if inject_nsb_srv.swap(false, Ordering::SeqCst) {
                    let body = b"<Error><Code>NoSuchBucket</Code></Error>";
                    let resp = format!(
                        "HTTP/1.1 404 Not Found\r\nContent-Length: {}\r\n\r\n",
                        body.len()
                    );
                    stream.write_all(resp.as_bytes()).unwrap();
                    stream.write_all(body).unwrap();
                    stream.flush().unwrap();
                    continue;
                }

                let mut map = objects_srv.lock().unwrap();
                match req.method.as_str() {
                    "GET" => {
                        if let Some((data, etag)) = map.get(&req.path) {
                            let resp = format!(
                                "HTTP/1.1 200 OK\r\nETag: {etag}\r\nContent-Length: {}\r\n\r\n",
                                data.len()
                            );
                            stream.write_all(resp.as_bytes()).unwrap();
                            stream.write_all(data).unwrap();
                        } else {
                            let body = b"<Error><Code>NoSuchKey</Code></Error>";
                            let resp = format!(
                                "HTTP/1.1 404 Not Found\r\nContent-Length: {}\r\n\r\n",
                                body.len()
                            );
                            stream.write_all(resp.as_bytes()).unwrap();
                            stream.write_all(body).unwrap();
                        }
                    }
                    "PUT" => {
                        if let Some(inm) = req.headers.get("if-none-match") {
                            assert_eq!(inm, "*");
                            if map.contains_key(&req.path) {
                                let body = b"<Error><Code>PreconditionFailed</Code></Error>";
                                let resp = format!(
                                    "HTTP/1.1 412 Precondition Failed\r\nContent-Length: {}\r\n\r\n",
                                    body.len()
                                );
                                stream.write_all(resp.as_bytes()).unwrap();
                                stream.write_all(body).unwrap();
                                stream.flush().unwrap();
                                continue;
                            }
                        } else if let Some(im) = req.headers.get("if-match") {
                            match map.get(&req.path) {
                                None => {
                                    // AWS S3 returns 404 NoSuchKey when If-Match targets a missing object.
                                    let body = b"<Error><Code>NoSuchKey</Code></Error>";
                                    let resp = format!(
                                        "HTTP/1.1 404 Not Found\r\nContent-Length: {}\r\n\r\n",
                                        body.len()
                                    );
                                    stream.write_all(resp.as_bytes()).unwrap();
                                    stream.write_all(body).unwrap();
                                    stream.flush().unwrap();
                                    continue;
                                }
                                Some((_, existing_etag)) if existing_etag != im => {
                                    let body = b"<Error><Code>PreconditionFailed</Code></Error>";
                                    let resp = format!(
                                        "HTTP/1.1 412 Precondition Failed\r\nContent-Length: {}\r\n\r\n",
                                        body.len()
                                    );
                                    stream.write_all(resp.as_bytes()).unwrap();
                                    stream.write_all(body).unwrap();
                                    stream.flush().unwrap();
                                    continue;
                                }
                                Some(_) => {}
                            }
                        }
                        seq += 1;
                        let etag = format!("\"etag-{seq}\"");
                        map.insert(req.path.clone(), (req.body.clone(), etag.clone()));
                        let resp =
                            format!("HTTP/1.1 200 OK\r\nETag: {etag}\r\nContent-Length: 0\r\n\r\n");
                        stream.write_all(resp.as_bytes()).unwrap();
                    }
                    other => panic!("unexpected HTTP method: {other}"),
                }
                stream.flush().unwrap();
            }
        }
    });

    let client = Arc::new(S3HttpObjectStore::new(cfg));

    // 1. Missing object -> Ok(None)
    assert_eq!(
        client
            .get_object_with_etag("cluster/ha/state.json")
            .unwrap(),
        None
    );
    assert_eq!(total_requests.load(Ordering::SeqCst), 1);

    // 2. If-None-Match: * succeeds -> ETag "etag-1"
    let res = client
        .put_object_if_none_match("cluster/ha/state.json", b"v1")
        .unwrap();
    assert_eq!(
        res,
        CasPutOutcome::Written {
            etag: "\"etag-1\"".to_string()
        }
    );
    assert_eq!(total_requests.load(Ordering::SeqCst), 2);

    // 3. Second If-None-Match: * gets 412 Precondition Failed with ZERO retries!
    let before = total_requests.load(Ordering::SeqCst);
    let conflict = client
        .put_object_if_none_match("cluster/ha/state.json", b"v1-dup")
        .unwrap();
    assert_eq!(conflict, CasPutOutcome::PreconditionFailed);
    assert_eq!(
        total_requests.load(Ordering::SeqCst),
        before + 1,
        "412 must never be retried"
    );

    // 4. 409 Conflict is also mapped cleanly to PreconditionFailed with ZERO retries!
    inject_next_409.store(true, Ordering::SeqCst);
    let before = total_requests.load(Ordering::SeqCst);
    let conflict_409 = client
        .put_object_if_match("cluster/ha/state.json", b"v2", "\"etag-1\"")
        .unwrap();
    assert_eq!(conflict_409, CasPutOutcome::PreconditionFailed);
    assert_eq!(
        total_requests.load(Ordering::SeqCst),
        before + 1,
        "409 must never be retried"
    );

    // 5. If-Match with matching ETag succeeds (even across a transient 503 retry!) -> "etag-2"
    inject_next_503.store(true, Ordering::SeqCst);
    let before = total_requests.load(Ordering::SeqCst);
    let updated = client
        .put_object_if_match("cluster/ha/state.json", b"v2", "\"etag-1\"")
        .unwrap();
    assert_eq!(
        updated,
        CasPutOutcome::Written {
            etag: "\"etag-2\"".to_string()
        }
    );
    assert_eq!(
        total_requests.load(Ordering::SeqCst),
        before + 2,
        "503 should be retried once and succeed"
    );

    // 6. Stale If-Match: "etag-1" gets 412 with ZERO retries!
    let before = total_requests.load(Ordering::SeqCst);
    let stale = client
        .put_object_if_match("cluster/ha/state.json", b"stale", "\"etag-1\"")
        .unwrap();
    assert_eq!(stale, CasPutOutcome::PreconditionFailed);
    assert_eq!(total_requests.load(Ordering::SeqCst), before + 1);

    // 6b. If-Match on a missing key gets AWS S3's 404 NoSuchKey -> PreconditionFailed with 0 retries!
    let before = total_requests.load(Ordering::SeqCst);
    let missing_if_match = client
        .put_object_if_match("cluster/ha/missing.json", b"nope", "\"etag-1\"")
        .unwrap();
    assert_eq!(missing_if_match, CasPutOutcome::PreconditionFailed);
    assert_eq!(
        total_requests.load(Ordering::SeqCst),
        before + 1,
        "404 NoSuchKey on If-Match must not be retried"
    );

    // 6c. 404 NoSuchBucket on GET surfaces as an error (not Ok(None)) with 0 retries!
    inject_next_no_such_bucket.store(true, Ordering::SeqCst);
    let before = total_requests.load(Ordering::SeqCst);
    assert!(
        client
            .get_object_with_etag("cluster/ha/state.json")
            .is_err()
    );
    assert_eq!(total_requests.load(Ordering::SeqCst), before + 1);

    // 7. GET returns exact bytes and ETag "etag-2"
    assert_eq!(
        client
            .get_object_with_etag("cluster/ha/state.json")
            .unwrap(),
        Some((b"v2".to_vec(), "\"etag-2\"".to_string()))
    );

    // 8. End-to-end S3CasConfigStore over S3HttpObjectStore on a fresh prefix
    let config_store = S3CasConfigStore::new(client.clone(), "prod-http");
    assert_eq!(config_store.state_key(), "prod-http/ha/state.json");
    let CasOutcome::Committed(boot) = bootstrap_primary(
        &config_store,
        BootstrapParams {
            cluster_id: "prod".into(),
            primary: node("n1"),
            sync_standbys: vec!["n2".into()],
            mode: HaSyncMode::Strict,
            start_lsn: 100,
            now_ms: 1_000,
            lease_ttl_ms: 5_000,
        },
    )
    .unwrap() else {
        panic!("expected initial bootstrap commit");
    };
    assert_eq!(boot.version, "\"etag-3\"");
    let fetched = config_store.get_state().unwrap().unwrap();
    assert_eq!(fetched, boot);

    // All 9 HTTP requests (including 412, 409, and 503 retry) reused a single keep-alive TCP socket!
    assert_eq!(
        accepts.load(Ordering::SeqCst),
        1,
        "expected HTTP/1.1 keep-alive connection reuse across all conditional requests"
    );

    // Shut down local mock server cleanly.
    shutdown.store(true, Ordering::SeqCst);
    let _ = std::net::TcpStream::connect(addr);
    server.join().unwrap();
}

fn run_split_brain_race(obj_store: Arc<dyn ObjectStore>, prefix: &str) {
    let config_store = Arc::new(S3CasConfigStore::new(obj_store, prefix));
    let threads = 8usize;

    // 1. 8 concurrent threads racing `bootstrap_primary` -> strictly 1 wins!
    let start_barrier = Arc::new(Barrier::new(threads));
    let mut handles = Vec::with_capacity(threads);
    for i in 0..threads {
        let store = Arc::clone(&config_store);
        let barrier = Arc::clone(&start_barrier);
        handles.push(thread::spawn(move || {
            barrier.wait();
            bootstrap_primary(
                store.as_ref(),
                BootstrapParams {
                    cluster_id: "race-cluster".into(),
                    primary: node(&format!("primary-{i}")),
                    sync_standbys: vec!["standby-0".into()],
                    mode: HaSyncMode::Strict,
                    start_lsn: 0,
                    now_ms: 10_000,
                    lease_ttl_ms: 5_000,
                },
            )
            .unwrap()
        }));
    }

    let mut winners = Vec::new();
    let mut conflicts = 0usize;
    for h in handles {
        match h.join().unwrap() {
            CasOutcome::Committed(v) => winners.push(v),
            CasOutcome::Conflict => conflicts += 1,
        }
    }
    assert_eq!(winners.len(), 1, "strictly 1 node may win bootstrap");
    assert_eq!(conflicts, threads - 1);
    let epoch1 = winners.pop().unwrap();
    assert_eq!(epoch1.state.epoch, 1);
    assert_eq!(config_store.get_state().unwrap().unwrap(), epoch1);

    // 2. 8 concurrent standbys racing `try_promote_standby` on an expired lease -> strictly 1 wins epoch 2!
    let promote_barrier = Arc::new(Barrier::new(threads));
    let mut promote_handles = Vec::with_capacity(threads);
    for i in 0..threads {
        let store = Arc::clone(&config_store);
        let barrier = Arc::clone(&promote_barrier);
        let snapshot = epoch1.clone();
        promote_handles.push(thread::spawn(move || {
            barrier.wait();
            try_promote_standby(
                store.as_ref(),
                &snapshot,
                PromotionParams {
                    candidate: node(&format!("standby-{i}")),
                    sync_standbys: vec![],
                    mode: HaSyncMode::S3WalFallback,
                    standby_flush_lsn: 500 + i as u64,
                    now_ms: snapshot.state.lease_until_ms + 1,
                    lease_ttl_ms: 5_000,
                    force: false,
                },
            )
            .unwrap()
        }));
    }

    let mut promoted = Vec::new();
    let mut promote_conflicts = 0usize;
    for h in promote_handles {
        match h.join().unwrap() {
            PromotionOutcome::Promoted(v) => promoted.push(v),
            PromotionOutcome::Conflict => promote_conflicts += 1,
            other => panic!("unexpected promotion outcome: {other:?}"),
        }
    }
    assert_eq!(promoted.len(), 1, "strictly 1 standby may win epoch 2");
    assert_eq!(promote_conflicts, threads - 1);
    let epoch2 = promoted.pop().unwrap();
    assert_eq!(epoch2.state.epoch, 2);
    assert_eq!(epoch2.state.term_history.len(), 2);
    assert_eq!(epoch2.state.term_history[0].epoch, 1);
    assert_eq!(epoch2.state.term_history[1].epoch, 2);
    assert_eq!(config_store.get_state().unwrap().unwrap(), epoch2);
}

#[test]
fn split_brain_race_in_memory_and_local_fs() {
    run_split_brain_race(Arc::new(InMemoryObjectStore::new()), "cluster-mem");

    let dir = tempfile::tempdir().unwrap();
    let local = Arc::new(LocalObjectStore::new(dir.path()).unwrap());
    run_split_brain_race(local, "cluster-fs");
}

#[test]
fn split_brain_race_across_separate_local_object_store_instances() {
    let dir = tempfile::tempdir().unwrap();
    let shared_root = dir.path().to_path_buf();

    let init_store = S3CasConfigStore::new(
        Arc::new(LocalObjectStore::new(&shared_root).unwrap()),
        "multi-inst",
    );
    let CasOutcome::Committed(epoch1) = bootstrap_primary(
        &init_store,
        BootstrapParams {
            cluster_id: "multi-inst".into(),
            primary: node("n1"),
            sync_standbys: vec!["n2".into()],
            mode: HaSyncMode::Strict,
            start_lsn: 10,
            now_ms: 1_000,
            lease_ttl_ms: 5_000,
        },
    )
    .unwrap() else {
        panic!("expected bootstrap commit");
    };

    let threads = 8usize;
    let barrier = Arc::new(Barrier::new(threads));
    let mut handles = Vec::with_capacity(threads);
    for i in 0..threads {
        let root = shared_root.clone();
        let barrier = Arc::clone(&barrier);
        let snapshot = epoch1.clone();
        handles.push(thread::spawn(move || {
            // Each node opens its own independent LocalObjectStore handle to the same directory.
            let local = Arc::new(LocalObjectStore::new(&root).unwrap());
            let store = S3CasConfigStore::new(local, "multi-inst");
            barrier.wait();
            try_promote_standby(
                &store,
                &snapshot,
                PromotionParams {
                    candidate: node(&format!("standby-{i}")),
                    sync_standbys: vec![],
                    mode: HaSyncMode::S3WalFallback,
                    standby_flush_lsn: 100 + i as u64,
                    now_ms: snapshot.state.lease_until_ms + 1,
                    lease_ttl_ms: 5_000,
                    force: false,
                },
            )
            .unwrap()
        }));
    }

    let mut winners = 0usize;
    let mut conflicts = 0usize;
    for h in handles {
        match h.join().unwrap() {
            PromotionOutcome::Promoted(v) => {
                assert_eq!(v.state.epoch, 2);
                winners += 1;
            }
            PromotionOutcome::Conflict => conflicts += 1,
            other => panic!("unexpected promotion outcome: {other:?}"),
        }
    }
    assert_eq!(
        winners, 1,
        "strictly 1 separate LocalObjectStore instance may win CAS promotion"
    );
    assert_eq!(conflicts, threads - 1);
}

#[test]
fn zombie_primary_fencing_blocks_renewal_and_s3_wal_fallback() {
    let mem = Arc::new(InMemoryObjectStore::new());
    let store = S3CasConfigStore::new(mem, "prod");

    // Primary n1 bootstraps epoch 1.
    let CasOutcome::Committed(epoch1) = bootstrap_primary(
        &store,
        BootstrapParams {
            cluster_id: "prod".into(),
            primary: node("n1"),
            sync_standbys: vec!["n2".into()],
            mode: HaSyncMode::Strict,
            start_lsn: 64,
            now_ms: 1_000,
            lease_ttl_ms: 5_000,
        },
    )
    .unwrap() else {
        panic!("expected bootstrap commit");
    };

    // Primary n1 renews once cleanly in epoch 1.
    let LeaseRenewalOutcome::Renewed(epoch1_renewed) =
        renew_primary_lease(&store, &epoch1, "n1", 3_000, 5_000).unwrap()
    else {
        panic!("expected primary renewal to succeed");
    };
    assert_eq!(epoch1_renewed.state.epoch, 1);
    assert_eq!(epoch1_renewed.state.lease_until_ms, 8_000);
    assert_ne!(epoch1_renewed.version, epoch1.version);

    // Lease expires; standby n2 promotes to epoch 2.
    let PromotionOutcome::Promoted(epoch2) = try_promote_standby(
        &store,
        &epoch1_renewed,
        PromotionParams {
            candidate: node("n2"),
            sync_standbys: vec!["n3".into()],
            mode: HaSyncMode::Strict,
            standby_flush_lsn: 256,
            now_ms: 8_000,
            lease_ttl_ms: 5_000,
            force: false,
        },
    )
    .unwrap() else {
        panic!("expected standby promotion to succeed");
    };
    assert_eq!(epoch2.state.epoch, 2);
    assert_eq!(epoch2.state.primary.node_id, "n2");
    assert_eq!(
        epoch2.state.term_history,
        vec![
            TermHistoryEntry {
                epoch: 1,
                start_lsn: 64
            },
            TermHistoryEntry {
                epoch: 2,
                start_lsn: 256
            },
        ]
    );

    // Zombie primary n1 holding stale epoch 1 version attempts renewal -> Fenced!
    assert_eq!(
        renew_primary_lease(&store, &epoch1_renewed, "n1", 8_500, 5_000).unwrap(),
        LeaseRenewalOutcome::Fenced
    );
    // Zombie primary n1 holding stale epoch 1 version attempts S3 WAL fallback -> Fenced!
    assert_eq!(
        transition_to_s3_wal_fallback(&store, &epoch1_renewed, "n1", 300, 8_500, 5_000).unwrap(),
        FallbackTransitionOutcome::Fenced
    );
    // Cluster state remains untouched at n2's epoch 2!
    assert_eq!(store.get_state().unwrap().unwrap(), epoch2);

    // Active primary n2 drops dead sync standby n3 and transitions to S3WalFallback -> epoch 3!
    let FallbackTransitionOutcome::Transitioned(epoch3) =
        transition_to_s3_wal_fallback(&store, &epoch2, "n2", 512, 9_000, 5_000).unwrap()
    else {
        panic!("expected active primary fallback transition");
    };
    assert_eq!(epoch3.state.epoch, 3);
    assert_eq!(epoch3.state.mode, HaSyncMode::S3WalFallback);
    assert!(epoch3.state.sync_standbys.is_empty());
    assert_eq!(
        epoch3.state.term_history,
        vec![
            TermHistoryEntry {
                epoch: 1,
                start_lsn: 64
            },
            TermHistoryEntry {
                epoch: 2,
                start_lsn: 256
            },
            TermHistoryEntry {
                epoch: 3,
                start_lsn: 512
            },
        ]
    );
    assert_eq!(store.get_state().unwrap().unwrap(), epoch3);
}

#[test]
fn promotion_guard_enforces_lease_expiry_force_override_and_invariants() {
    let mem = Arc::new(InMemoryObjectStore::new());
    let store = S3CasConfigStore::new(mem, "/staging/");
    assert_eq!(store.state_key(), "staging/ha/state.json");

    let CasOutcome::Committed(epoch1) = bootstrap_primary(
        &store,
        BootstrapParams {
            cluster_id: "staging".into(),
            primary: node("n1"),
            sync_standbys: vec!["n2".into()],
            mode: HaSyncMode::Strict,
            start_lsn: 100,
            now_ms: 10_000,
            lease_ttl_ms: 4_000, // lease_until_ms = 14_000
        },
    )
    .unwrap() else {
        panic!("expected bootstrap commit");
    };

    // 1. Automatic promotion while now_ms < lease_until_ms is refused without touching state.
    let refused = try_promote_standby(
        &store,
        &epoch1,
        PromotionParams {
            candidate: node("n2"),
            sync_standbys: vec![],
            mode: HaSyncMode::S3WalFallback,
            standby_flush_lsn: 120,
            now_ms: 13_999,
            lease_ttl_ms: 4_000,
            force: false,
        },
    )
    .unwrap();
    assert_eq!(
        refused,
        PromotionOutcome::LeaseNotExpired {
            lease_until_ms: 14_000,
            remaining_ms: 1,
        }
    );
    assert_eq!(store.get_state().unwrap().unwrap(), epoch1);

    // 2. Manual operator promotion (force = true) succeeds even while lease is active!
    let PromotionOutcome::Promoted(epoch2) = try_promote_standby(
        &store,
        &epoch1,
        PromotionParams {
            candidate: node("n2"),
            sync_standbys: vec!["n3".into()],
            mode: HaSyncMode::Strict,
            standby_flush_lsn: 120,
            now_ms: 13_500,
            lease_ttl_ms: 4_000, // lease_until_ms = 17_500
            force: true,
        },
    )
    .unwrap() else {
        panic!("expected forced promotion to succeed");
    };
    assert_eq!(epoch2.state.epoch, 2);
    assert_eq!(
        epoch2.state.term_history,
        vec![
            TermHistoryEntry {
                epoch: 1,
                start_lsn: 100
            },
            TermHistoryEntry {
                epoch: 2,
                start_lsn: 120
            },
        ]
    );

    // 3. Automatic promotion succeeds at exact expiry boundary now_ms == lease_until_ms!
    let PromotionOutcome::Promoted(epoch3) = try_promote_standby(
        &store,
        &epoch2,
        PromotionParams {
            candidate: node("n3"),
            sync_standbys: vec![],
            mode: HaSyncMode::Async,
            standby_flush_lsn: 120, // equal LSN is valid (no new writes during epoch 2)
            now_ms: 17_500,
            lease_ttl_ms: 4_000,
            force: false,
        },
    )
    .unwrap() else {
        panic!("expected automatic promotion at exact lease expiry boundary");
    };
    assert_eq!(epoch3.state.epoch, 3);
    assert_eq!(epoch3.state.term_history.len(), 3);

    // 4. Reject regressing epoch or rewriting term_history on cas_state!
    let mut regressed_epoch = epoch3.state.clone();
    regressed_epoch.epoch = 2;
    regressed_epoch.term_history.pop();
    assert_eq!(
        store
            .cas_state(&epoch3.version, &regressed_epoch)
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::InvalidInput
    );

    let mut rewritten_history = epoch3.state.clone();
    rewritten_history.epoch = 4;
    rewritten_history.term_history[0].start_lsn = 999;
    rewritten_history.term_history.push(TermHistoryEntry {
        epoch: 4,
        start_lsn: 1_000,
    });
    assert_eq!(
        store
            .cas_state(&epoch3.version, &rewritten_history)
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::InvalidInput
    );

    // 5. Reject decreasing standby_flush_lsn.
    let err = try_promote_standby(
        &store,
        &epoch3,
        PromotionParams {
            candidate: node("n4"),
            sync_standbys: vec![],
            mode: HaSyncMode::Async,
            standby_flush_lsn: 119,
            now_ms: 25_000,
            lease_ttl_ms: 4_000,
            force: false,
        },
    )
    .unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);

    // 6. Reject same-epoch topology/mode/cluster_id mutations via direct cas_state!
    let mut changed_mode = epoch3.state.clone();
    changed_mode.mode = HaSyncMode::Strict;
    assert_eq!(
        store
            .cas_state(&epoch3.version, &changed_mode)
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::InvalidInput
    );

    let mut changed_standbys = epoch3.state.clone();
    changed_standbys.sync_standbys = vec!["n9".into()];
    assert_eq!(
        store
            .cas_state(&epoch3.version, &changed_standbys)
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::InvalidInput
    );

    let mut changed_cluster = epoch3.state.clone();
    changed_cluster.cluster_id = "other-cluster".into();
    assert_eq!(
        store
            .cas_state(&epoch3.version, &changed_cluster)
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::InvalidInput
    );

    // 7. Reject duplicate sync_standbys and untrimmed primary/standby overlap.
    let dup_standbys = ClusterState {
        sync_standbys: vec!["n5".into(), " n5 ".into()],
        ..epoch3.state.clone()
    };
    assert_eq!(
        dup_standbys.validate().unwrap_err().kind(),
        std::io::ErrorKind::InvalidInput
    );

    let self_standby = ClusterState {
        sync_standbys: vec![" n3 ".into()],
        ..epoch3.state.clone()
    };
    assert_eq!(
        self_standby.validate().unwrap_err().kind(),
        std::io::ErrorKind::InvalidInput
    );

    // 8. Reject header injection in expected_version and invalid ClusterState.
    let bad_ver = store.cas_state("\"etag\"\r\nX-Injected: 1", &epoch3.state);
    assert_eq!(
        bad_ver.unwrap_err().kind(),
        std::io::ErrorKind::InvalidInput
    );

    let bad_state = ClusterState {
        epoch: 0,
        ..epoch3.state.clone()
    };
    assert_eq!(
        bad_state.validate().unwrap_err().kind(),
        std::io::ErrorKind::InvalidInput
    );
}

#[test]
fn local_lease_guard_enforces_monotonic_ttl_and_safety_margin() {
    let t0 = Instant::now();
    let ttl = Duration::from_secs(10);
    let margin = Duration::from_secs(2);
    let mut guard = LocalLeaseGuard::new(t0, ttl, margin);

    // Valid right at creation and 1ms before effective deadline (t0 + 8s).
    assert!(guard.is_lease_valid(t0));
    assert!(guard.is_lease_valid(t0 + Duration::from_millis(7_999)));
    assert_eq!(
        guard.remaining_safe_duration(t0 + Duration::from_millis(7_999)),
        Duration::from_millis(1)
    );

    // Self-fences at exact effective deadline (lease_ttl - safety_margin) and after.
    assert!(!guard.is_lease_valid(t0 + Duration::from_secs(8)));
    assert_eq!(
        guard.remaining_safe_duration(t0 + Duration::from_secs(8)),
        Duration::ZERO
    );
    assert!(!guard.is_lease_valid(t0 + Duration::from_secs(12)));

    // Recording a newer pre-RPC monotonic timestamp extends validity.
    let t1 = t0 + Duration::from_secs(4);
    guard.record_renewal(t1);
    assert_eq!(guard.last_renewed_mono(), t1);
    assert!(guard.is_lease_valid(t0 + Duration::from_secs(11)));
    assert!(!guard.is_lease_valid(t0 + Duration::from_secs(12)));

    // Older timestamps cannot rewind last_renewed_mono.
    guard.record_renewal(t0);
    assert_eq!(guard.last_renewed_mono(), t1);

    // Explicit fencing permanently invalidates the guard even within TTL and after renewal attempts.
    guard.mark_fenced();
    assert!(guard.is_fenced());
    assert!(!guard.is_lease_valid(t1));
    assert_eq!(guard.remaining_safe_duration(t1), Duration::ZERO);
    guard.record_renewal(t1 + Duration::from_secs(1));
    assert!(!guard.is_lease_valid(t1 + Duration::from_secs(1)));

    // Fail-closed when safety_margin >= lease_ttl.
    let zero_window = LocalLeaseGuard::new(t0, Duration::from_secs(5), Duration::from_secs(5));
    assert!(!zero_window.is_lease_valid(t0));
    assert_eq!(zero_window.remaining_safe_duration(t0), Duration::ZERO);

    let oversized_margin = LocalLeaseGuard::new(t0, Duration::from_secs(5), Duration::from_secs(6));
    assert!(!oversized_margin.is_lease_valid(t0));
}
