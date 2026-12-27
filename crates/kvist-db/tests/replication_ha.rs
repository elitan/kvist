use std::fs;
use std::io::ErrorKind;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Duration;

use kvist_db::{
    KvistDb, PAGE_SIZE, ReplicationClientTls, ReplicationPrimary, ReplicationReplica,
    ReplicationServerTls, Session, Value,
};
use sha2::{Digest, Sha256};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

// ---------------------------------------------------------------------------
// Minimal wire helpers for forging / corrupting KACK frames in security tests
// ---------------------------------------------------------------------------

fn test_hmac_sha256(key: &[u8], msg: &[u8]) -> [u8; 32] {
    const BLOCK: usize = 64;
    let mut k = [0u8; BLOCK];
    if key.len() > BLOCK {
        k[..32].copy_from_slice(&Sha256::digest(key));
    } else {
        k[..key.len()].copy_from_slice(key);
    }
    let mut ipad = [0x36u8; BLOCK];
    let mut opad = [0x5cu8; BLOCK];
    for i in 0..BLOCK {
        ipad[i] ^= k[i];
        opad[i] ^= k[i];
    }
    let mut inner = Sha256::new();
    inner.update(ipad);
    inner.update(msg);
    let inner_hash = inner.finalize();

    let mut outer = Sha256::new();
    outer.update(opad);
    outer.update(inner_hash);
    outer.finalize().into()
}

fn test_handshake_mac(secret: &str, role: &[u8], server: &[u8; 32], client: &[u8; 32]) -> [u8; 32] {
    test_hmac_sha256(secret.as_bytes(), &[role, server, client].concat())
}

fn test_ack_mac(secret: &str, server: &[u8; 32], client: &[u8; 32], generation: u64) -> [u8; 32] {
    test_hmac_sha256(
        secret.as_bytes(),
        &[
            b"ack".as_slice(),
            server.as_slice(),
            client.as_slice(),
            &generation.to_be_bytes(),
        ]
        .concat(),
    )
}

/// Complete a raw plaintext replication handshake and receive the entire page stream + MAC,
/// returning the still-open socket along with `(server_nonce, client_nonce, generation)`.
async fn raw_sync_until_before_ack(
    addr: SocketAddr,
    secret: &str,
) -> (TcpStream, [u8; 32], [u8; 32], u64) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let mut server_nonce = [0u8; 32];
    stream.read_exact(&mut server_nonce).await.unwrap();

    let client_nonce = [0x42u8; 32];
    let mac = test_handshake_mac(secret, b"replica", &server_nonce, &client_nonce);
    let hello = [b"KREP".as_slice(), &client_nonce, &mac].concat();
    stream.write_all(&hello).await.unwrap();
    stream.flush().await.unwrap();

    let mut proof = [0u8; 32];
    stream.read_exact(&mut proof).await.unwrap();
    assert_eq!(
        proof,
        test_handshake_mac(secret, b"primary", &server_nonce, &client_nonce)
    );

    // Advertise 0 known pages.
    stream.write_u32(0).await.unwrap();
    stream.flush().await.unwrap();

    // Read response header + all delta pages + 32-byte stream MAC.
    let mut header = [0u8; 24];
    stream.read_exact(&mut header).await.unwrap();
    assert_eq!(&header[..4], b"KREP");
    let generation = u64::from_be_bytes(header[4..12].try_into().unwrap());
    let delta_count = u32::from_be_bytes(header[20..24].try_into().unwrap());

    let mut frame = vec![0u8; 8 + PAGE_SIZE];
    for _ in 0..delta_count {
        stream.read_exact(&mut frame).await.unwrap();
    }
    let mut stream_tag = [0u8; 32];
    stream.read_exact(&mut stream_tag).await.unwrap();

    (stream, server_nonce, client_nonce, generation)
}

// ---------------------------------------------------------------------------
// Minimal OpenSSL helpers for TLS / mTLS HA tests
// ---------------------------------------------------------------------------

struct CaBundle {
    cert: PathBuf,
    key: PathBuf,
}

struct Identity {
    cert: PathBuf,
    key: PathBuf,
}

fn run_openssl(args: &[&str]) {
    let out = Command::new("openssl")
        .args(args)
        .output()
        .expect("openssl is required for replication TLS tests");
    assert!(
        out.status.success(),
        "openssl {:?} failed:\nstdout: {}\nstderr: {}",
        args,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );
}

fn make_ca(dir: &Path, name: &str) -> CaBundle {
    let key = dir.join(format!("{name}-ca.key"));
    let cert = dir.join(format!("{name}-ca.crt"));
    let cnf = dir.join(format!("{name}-ca.cnf"));
    fs::write(
        &cnf,
        "[req]\n\
         distinguished_name = dn\n\
         x509_extensions = v3_ca\n\
         prompt = no\n\
         [dn]\n\
         CN = kvist-ha-test-ca\n\
         [v3_ca]\n\
         basicConstraints = critical,CA:TRUE\n\
         keyUsage = critical,keyCertSign,cRLSign\n\
         subjectKeyIdentifier = hash\n",
    )
    .unwrap();
    run_openssl(&[
        "req",
        "-x509",
        "-sha256",
        "-newkey",
        "ec",
        "-pkeyopt",
        "ec_paramgen_curve:prime256v1",
        "-nodes",
        "-days",
        "1",
        "-config",
        cnf.to_str().unwrap(),
        "-extensions",
        "v3_ca",
        "-keyout",
        key.to_str().unwrap(),
        "-out",
        cert.to_str().unwrap(),
    ]);
    CaBundle { cert, key }
}

fn sign_leaf(dir: &Path, ca: &CaBundle, name: &str, cn: &str, ext_contents: &str) -> Identity {
    let key = dir.join(format!("{name}.key"));
    let csr = dir.join(format!("{name}.csr"));
    let cert = dir.join(format!("{name}.crt"));
    let ext = dir.join(format!("{name}.ext"));
    fs::write(&ext, ext_contents).unwrap();
    run_openssl(&[
        "req",
        "-new",
        "-newkey",
        "ec",
        "-pkeyopt",
        "ec_paramgen_curve:prime256v1",
        "-nodes",
        "-subj",
        &format!("/CN={cn}"),
        "-keyout",
        key.to_str().unwrap(),
        "-out",
        csr.to_str().unwrap(),
    ]);
    run_openssl(&[
        "x509",
        "-req",
        "-sha256",
        "-in",
        csr.to_str().unwrap(),
        "-CA",
        ca.cert.to_str().unwrap(),
        "-CAkey",
        ca.key.to_str().unwrap(),
        "-CAcreateserial",
        "-days",
        "1",
        "-extfile",
        ext.to_str().unwrap(),
        "-out",
        cert.to_str().unwrap(),
    ]);
    Identity { cert, key }
}

fn make_server_cert(dir: &Path, ca: &CaBundle, name: &str) -> Identity {
    sign_leaf(
        dir,
        ca,
        name,
        "primary.kvist.local",
        "basicConstraints = critical,CA:FALSE\n\
         keyUsage = critical,digitalSignature\n\
         extendedKeyUsage = serverAuth\n\
         subjectAltName = DNS:primary.kvist.local,IP:127.0.0.1\n",
    )
}

fn make_client_cert(dir: &Path, ca: &CaBundle, name: &str) -> Identity {
    sign_leaf(
        dir,
        ca,
        name,
        "replica.kvist.local",
        "basicConstraints = critical,CA:FALSE\n\
         keyUsage = critical,digitalSignature\n\
         extendedKeyUsage = clientAuth\n\
         subjectAltName = DNS:replica.kvist.local\n",
    )
}

// ---------------------------------------------------------------------------
// 1. Continuous follower + multi-branch writes + read-your-writes watermark
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn continuous_follower_read_your_writes_across_writes_and_branches() {
    let tmp = TempDir::new().unwrap();
    let prim_db = KvistDb::open(tmp.path().join("primary")).unwrap();
    prim_db
        .execute(
            "CREATE TABLE accounts (id INT PRIMARY KEY, owner TEXT, balance INT);
             INSERT INTO accounts VALUES (1, 'alice', 100), (2, 'bob', 200);",
        )
        .unwrap();
    let cid1 = prim_db.store().branch_head("main").unwrap().0;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (prim_stop_tx, prim_stop_rx) = watch::channel(false);
    let primary = ReplicationPrimary::new(prim_db.store().clone()).with_secret("ha-secret");
    tokio::spawn(async move {
        let _ = primary.serve(listener, prim_stop_rx).await;
    });

    let (fol_stop_tx, fol_stop_rx) = watch::channel(false);
    let follower = ReplicationReplica::new(addr, tmp.path().join("replica"))
        .with_secret("ha-secret")
        .spawn_follower(Duration::from_millis(20), fol_stop_rx);
    let handle = follower.handle();

    // Initial catch-up provides immediate read-your-writes visibility.
    let reached1 = handle
        .wait_for_commit(cid1, Duration::from_secs(5))
        .await
        .unwrap();
    assert!(reached1 >= cid1);
    assert!(handle.latest_generation() >= 1);
    let mut sess = Session::new((*handle.store().unwrap()).clone(), "main");
    let rows = sess
        .execute_sql("SELECT owner, balance FROM accounts ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows[0].rows,
        vec![
            vec![Value::Text("alice".into()), Value::Int64(100)],
            vec![Value::Text("bob".into()), Value::Int64(200)],
        ]
    );

    // Create a new branch and commit on it while the follower is running continuously.
    prim_db.create_branch("feature", "main").unwrap();
    prim_db
        .execute_on(
            "feature",
            "INSERT INTO accounts VALUES (3, 'carol', 300);
             UPDATE accounts SET balance = 999 WHERE id = 1;",
        )
        .unwrap();
    let cid2 = prim_db.store().branch_head("feature").unwrap().0;
    assert!(cid2 > cid1);

    let reached2 = follower
        .wait_for_commit(cid2, Duration::from_secs(5))
        .await
        .unwrap();
    assert!(reached2 >= cid2);

    let snap = handle.store().unwrap();
    let mut s_feat = Session::new((*snap).clone(), "feature");
    let feat_rows = s_feat
        .execute_sql("SELECT id, balance FROM accounts ORDER BY id;")
        .unwrap();
    assert_eq!(
        feat_rows[0].rows,
        vec![
            vec![Value::Int64(1), Value::Int64(999)],
            vec![Value::Int64(2), Value::Int64(200)],
            vec![Value::Int64(3), Value::Int64(300)],
        ]
    );
    // `main` remains isolated at its own state.
    let mut s_main = Session::new((*snap).clone(), "main");
    let main_rows = s_main
        .execute_sql("SELECT balance FROM accounts WHERE id = 1;")
        .unwrap();
    assert_eq!(main_rows[0].rows, vec![vec![Value::Int64(100)]]);

    // Subsequent write on `main` is caught up automatically.
    prim_db
        .execute("UPDATE accounts SET balance = 555 WHERE id = 2;")
        .unwrap();
    let cid3 = prim_db.store().branch_head("main").unwrap().0;
    assert!(cid3 > cid2);

    let reached3 = handle
        .wait_for_commit(cid3, Duration::from_secs(5))
        .await
        .unwrap();
    assert!(reached3 >= cid3);

    let mut s_main2 = Session::new((*handle.store().unwrap()).clone(), "main");
    let main_rows2 = s_main2
        .execute_sql("SELECT balance FROM accounts WHERE id = 2;")
        .unwrap();
    assert_eq!(main_rows2[0].rows, vec![vec![Value::Int64(555)]]);

    let status = handle.status();
    assert!(status.sync_count >= 1);
    assert_eq!(status.consecutive_errors, 0);
    assert!(status.last_error.is_none());
    assert!(status.latest_commit_id >= cid3);

    let _ = fol_stop_tx.send(true);
    follower.join().await.unwrap();
    let _ = prim_stop_tx.send(true);
}

// ---------------------------------------------------------------------------
// 2. wait_for_commit / wait_for_generation timeout semantics
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wait_for_commit_times_out_cleanly_when_target_not_reached() {
    let tmp = TempDir::new().unwrap();
    let prim_db = KvistDb::open(tmp.path().join("primary")).unwrap();
    prim_db
        .execute("CREATE TABLE t (id INT PRIMARY KEY); INSERT INTO t VALUES (1);")
        .unwrap();
    let current_cid = prim_db.store().branch_head("main").unwrap().0;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (prim_stop_tx, prim_stop_rx) = watch::channel(false);
    let primary = ReplicationPrimary::new(prim_db.store().clone()).with_secret("timeout-secret");
    let watermark = primary.standby_watermark();
    tokio::spawn(async move {
        let _ = primary.serve(listener, prim_stop_rx).await;
    });

    // Primary watermark times out before any standby syncs.
    let err = watermark
        .wait_for_commit(current_cid, Duration::from_millis(80))
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::TimedOut);

    let (fol_stop_tx, fol_stop_rx) = watch::channel(false);
    let follower = ReplicationReplica::new(addr, tmp.path().join("replica"))
        .with_secret("timeout-secret")
        .spawn_follower(Duration::from_millis(20), fol_stop_rx);

    // Wait for current commit to sync.
    assert!(
        follower
            .wait_for_commit(current_cid, Duration::from_secs(5))
            .await
            .unwrap()
            >= current_cid
    );

    // Asking for a commit that has never been written times out cleanly on both replica & primary.
    let future_cid = current_cid + 50;
    let rep_err = follower
        .wait_for_commit(future_cid, Duration::from_millis(100))
        .await
        .unwrap_err();
    assert_eq!(rep_err.kind(), ErrorKind::TimedOut);

    let prim_err = watermark
        .wait_for_commit(future_cid, Duration::from_millis(100))
        .await
        .unwrap_err();
    assert_eq!(prim_err.kind(), ErrorKind::TimedOut);

    let gen_err = watermark
        .wait_for_generation(
            watermark.durable_generation() + 50,
            Duration::from_millis(100),
        )
        .await
        .unwrap_err();
    assert_eq!(gen_err.kind(), ErrorKind::TimedOut);

    let _ = fol_stop_tx.send(true);
    follower.join().await.unwrap();
    let _ = prim_stop_tx.send(true);
}

// ---------------------------------------------------------------------------
// 3. Zero-RPO sync-standby acknowledgement (StandbyWatermark)
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn zero_rpo_standby_watermark_waits_for_durable_kack() {
    let tmp = TempDir::new().unwrap();
    let prim_db = KvistDb::open(tmp.path().join("primary")).unwrap();
    prim_db
        .execute("CREATE TABLE orders (id INT PRIMARY KEY, state TEXT);")
        .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (prim_stop_tx, prim_stop_rx) = watch::channel(false);
    let primary = ReplicationPrimary::new(prim_db.store().clone()).with_secret("rpo0-secret");
    let watermark = primary.standby_watermark();
    assert_eq!(watermark.durable_generation(), 0);
    assert_eq!(watermark.durable_commit_id(), 0);
    assert_eq!(watermark.confirmed_syncs(), 0);

    tokio::spawn(async move {
        let _ = primary.serve(listener, prim_stop_rx).await;
    });

    // Write commit N1 before any standby is running.
    prim_db
        .execute("INSERT INTO orders VALUES (1, 'pending');")
        .unwrap();
    let n1 = prim_db.store().branch_head("main").unwrap().0;
    assert_eq!(
        watermark
            .wait_for_commit(n1, Duration::from_millis(80))
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::TimedOut
    );

    // Start standby follower -> KACK arrives after fsync + open check + rename + dir fsync.
    let (fol_stop_tx, fol_stop_rx) = watch::channel(false);
    let follower = ReplicationReplica::new(addr, tmp.path().join("standby"))
        .with_secret("rpo0-secret")
        .spawn_follower(Duration::from_millis(20), fol_stop_rx);

    let durable1 = watermark
        .wait_for_commit(n1, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(durable1, n1);
    assert!(watermark.confirmed_syncs() >= 1);
    let gen1 = watermark.durable_generation();
    assert!(gen1 >= 1);
    assert_eq!(
        watermark
            .wait_for_generation(gen1, Duration::from_secs(1))
            .await
            .unwrap(),
        gen1
    );

    // Once primary watermark confirms N1, the standby snapshot already has N1 durably installed.
    let mut s1 = Session::new((*follower.store().unwrap()).clone(), "main");
    let rows1 = s1
        .execute_sql("SELECT state FROM orders WHERE id = 1;")
        .unwrap();
    assert_eq!(rows1[0].rows, vec![vec![Value::Text("pending".into())]]);

    // Write commit N2 on primary and block on `watermark.wait_for_commit(N2)` (zero-RPO).
    prim_db
        .execute("UPDATE orders SET state = 'confirmed' WHERE id = 1;")
        .unwrap();
    let n2 = prim_db.store().branch_head("main").unwrap().0;
    assert!(n2 > n1);

    let durable2 = watermark
        .wait_for_commit(n2, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(durable2, n2);
    assert!(watermark.durable_generation() > gen1);

    let mut s2 = Session::new((*follower.store().unwrap()).clone(), "main");
    let rows2 = s2
        .execute_sql("SELECT state FROM orders WHERE id = 1;")
        .unwrap();
    assert_eq!(rows2[0].rows, vec![vec![Value::Text("confirmed".into())]]);

    let _ = fol_stop_tx.send(true);
    follower.join().await.unwrap();
    let _ = prim_stop_tx.send(true);
}

// ---------------------------------------------------------------------------
// 4a. Security invariants: legacy EOF, forged MAC, bad magic, wrong generation
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn forged_corrupted_and_legacy_kack_never_advance_standby_watermark() {
    let tmp = TempDir::new().unwrap();
    let prim_db = KvistDb::open(tmp.path().join("primary")).unwrap();
    prim_db
        .execute("CREATE TABLE kv (k INT PRIMARY KEY, v TEXT); INSERT INTO kv VALUES (1, 'v1');")
        .unwrap();
    let cid = prim_db.store().branch_head("main").unwrap().0;

    let secret = "auth-secret";
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop_tx, stop_rx) = watch::channel(false);
    let primary = ReplicationPrimary::new(prim_db.store().clone())
        .with_secret(secret)
        .with_ack_timeout(Duration::from_secs(2));
    let watermark = primary.standby_watermark();
    tokio::spawn(async move {
        let _ = primary.serve(listener, stop_rx).await;
    });

    // (a) Legacy replica: closes cleanly (EOF) after receiving pages without sending KACK.
    {
        let (mut stream, _, _, _) = raw_sync_until_before_ack(addr, secret).await;
        stream.shutdown().await.unwrap();
        drop(stream);
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert_eq!(watermark.durable_generation(), 0);
        assert_eq!(watermark.durable_commit_id(), 0);
        assert_eq!(watermark.confirmed_syncs(), 0);
    }

    // (b) Forged / corrupted KACK MAC (flipped bit in MAC) must be rejected.
    {
        let (mut stream, s_nonce, c_nonce, generation) =
            raw_sync_until_before_ack(addr, secret).await;
        let mut bad_mac = test_ack_mac(secret, &s_nonce, &c_nonce, generation);
        bad_mac[0] ^= 0xff;
        let mut frame = [0u8; 44];
        frame[0..4].copy_from_slice(b"KACK");
        frame[4..12].copy_from_slice(&generation.to_be_bytes());
        frame[12..44].copy_from_slice(&bad_mac);
        stream.write_all(&frame).await.unwrap();
        stream.flush().await.unwrap();
        let _ = stream.shutdown().await;
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert_eq!(watermark.durable_generation(), 0);
        assert_eq!(watermark.durable_commit_id(), 0);
        assert_eq!(watermark.confirmed_syncs(), 0);
    }

    // (c) Wrong KACK magic must be rejected.
    {
        let (mut stream, s_nonce, c_nonce, generation) =
            raw_sync_until_before_ack(addr, secret).await;
        let mac = test_ack_mac(secret, &s_nonce, &c_nonce, generation);
        let mut frame = [0u8; 44];
        frame[0..4].copy_from_slice(b"FAKE");
        frame[4..12].copy_from_slice(&generation.to_be_bytes());
        frame[12..44].copy_from_slice(&mac);
        stream.write_all(&frame).await.unwrap();
        stream.flush().await.unwrap();
        let _ = stream.shutdown().await;
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert_eq!(watermark.durable_generation(), 0);
        assert_eq!(watermark.durable_commit_id(), 0);
        assert_eq!(watermark.confirmed_syncs(), 0);
    }

    // (d) Valid MAC for a DIFFERENT generation (generation + 1) must be rejected.
    {
        let (mut stream, s_nonce, c_nonce, generation) =
            raw_sync_until_before_ack(addr, secret).await;
        let wrong_gen = generation + 1;
        let mac = test_ack_mac(secret, &s_nonce, &c_nonce, wrong_gen);
        let mut frame = [0u8; 44];
        frame[0..4].copy_from_slice(b"KACK");
        frame[4..12].copy_from_slice(&wrong_gen.to_be_bytes());
        frame[12..44].copy_from_slice(&mac);
        stream.write_all(&frame).await.unwrap();
        stream.flush().await.unwrap();
        let _ = stream.shutdown().await;
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert_eq!(watermark.durable_generation(), 0);
        assert_eq!(watermark.durable_commit_id(), 0);
        assert_eq!(watermark.confirmed_syncs(), 0);
    }

    // (e) Truncated KACK frame must be rejected.
    {
        let (mut stream, _, _, generation) = raw_sync_until_before_ack(addr, secret).await;
        let mut partial = [0u8; 12];
        partial[0..4].copy_from_slice(b"KACK");
        partial[4..12].copy_from_slice(&generation.to_be_bytes());
        stream.write_all(&partial).await.unwrap();
        stream.flush().await.unwrap();
        let _ = stream.shutdown().await;
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert_eq!(watermark.durable_generation(), 0);
        assert_eq!(watermark.durable_commit_id(), 0);
        assert_eq!(watermark.confirmed_syncs(), 0);
    }

    // (f) Finally, a real replica sync sends a valid KACK and advances StandbyWatermark cleanly!
    let mut replica =
        ReplicationReplica::new(addr, tmp.path().join("valid-replica")).with_secret(secret);
    let report = replica.sync_once().await.unwrap();
    assert_eq!(report.commit_id, cid);
    let durable = watermark
        .wait_for_commit(cid, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(durable, cid);
    assert_eq!(watermark.durable_generation(), report.generation);
    assert_eq!(watermark.confirmed_syncs(), 1);

    let _ = stop_tx.send(true);
}

// ---------------------------------------------------------------------------
// 4b. Dropped replica before rename + follower backoff recovery
// ---------------------------------------------------------------------------

const PROXY_DROP_MIDSTREAM: u8 = 0;
const PROXY_REFUSE: u8 = 1;
const PROXY_PASS_THROUGH: u8 = 2;

/// Fault-injecting TCP proxy used to test mid-stream drops, outages, and follower recovery.
async fn start_fault_proxy(target: SocketAddr, mode: Arc<AtomicU8>) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((mut client, _)) = listener.accept().await {
            let current_mode = mode.load(Ordering::Acquire);
            if current_mode == PROXY_REFUSE {
                drop(client);
                continue;
            }
            let Ok(mut server) = TcpStream::connect(target).await else {
                drop(client);
                continue;
            };
            tokio::spawn(async move {
                if current_mode == PROXY_DROP_MIDSTREAM {
                    // Forward handshake + first 512 bytes of response, then drop BEFORE
                    // stream_mac / atomic rename / KACK can ever happen.
                    let (mut c_rx, mut c_tx) = client.into_split();
                    let (mut s_rx, mut s_tx) = server.into_split();
                    let up = tokio::spawn(async move {
                        let _ = tokio::io::copy(&mut c_rx, &mut s_tx).await;
                    });
                    let mut buf = [0u8; 256];
                    let mut forwarded = 0usize;
                    while let Ok(n @ 1..) = s_rx.read(&mut buf).await {
                        let take = n.min(512usize.saturating_sub(forwarded));
                        if take > 0 && c_tx.write_all(&buf[..take]).await.is_err() {
                            break;
                        }
                        forwarded += take;
                        if forwarded >= 512 {
                            break;
                        }
                    }
                    up.abort();
                } else {
                    let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
                }
            });
        }
    });
    addr
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropped_replica_does_not_advance_watermark_and_follower_recovers_from_backoff() {
    let tmp = TempDir::new().unwrap();
    let prim_db = KvistDb::open(tmp.path().join("primary")).unwrap();
    prim_db
        .execute(
            "CREATE TABLE events (id INT PRIMARY KEY, payload TEXT);
             INSERT INTO events SELECT i, 'evt-' || i FROM generate_series(1, 50) AS i;",
        )
        .unwrap();
    let cid1 = prim_db.store().branch_head("main").unwrap().0;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let prim_addr = listener.local_addr().unwrap();
    let (prim_stop_tx, prim_stop_rx) = watch::channel(false);
    let primary = ReplicationPrimary::new(prim_db.store().clone())
        .with_secret("fault-secret")
        .with_ack_timeout(Duration::from_secs(2));
    let watermark = primary.standby_watermark();
    tokio::spawn(async move {
        let _ = primary.serve(listener, prim_stop_rx).await;
    });

    // Proxy initially drops connections mid-stream before the replica can verify/rename/ACK.
    let mode = Arc::new(AtomicU8::new(PROXY_DROP_MIDSTREAM));
    let proxy_addr = start_fault_proxy(prim_addr, Arc::clone(&mode)).await;

    let (fol_stop_tx, fol_stop_rx) = watch::channel(false);
    let follower = ReplicationReplica::new(proxy_addr, tmp.path().join("replica"))
        .with_secret("fault-secret")
        .with_timeout(Duration::from_secs(2))
        .spawn_follower(Duration::from_millis(20), fol_stop_rx);
    let handle = follower.handle();

    // Wait until the follower has hit at least 2 consecutive errors.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while handle.status().consecutive_errors < 2 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "expected follower to record consecutive errors under mid-stream drop"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Watermark must NOT have advanced, and wait_for_commit must time out cleanly.
    assert_eq!(watermark.durable_generation(), 0);
    assert_eq!(watermark.durable_commit_id(), 0);
    assert_eq!(watermark.confirmed_syncs(), 0);
    assert!(handle.store().is_none());
    assert!(handle.status().last_error.is_some());
    assert_eq!(
        watermark
            .wait_for_commit(cid1, Duration::from_millis(120))
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::TimedOut
    );

    // Also verify new writes while proxy refuses connections stay unconfirmed.
    mode.store(PROXY_REFUSE, Ordering::Release);
    prim_db
        .execute("INSERT INTO events VALUES (999, 'during-outage');")
        .unwrap();
    let cid2 = prim_db.store().branch_head("main").unwrap().0;
    assert_eq!(
        watermark
            .wait_for_commit(cid2, Duration::from_millis(120))
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::TimedOut
    );

    // Heal the network: follower recovers from exponential backoff, catches up, resets error
    // counters, and advances StandbyWatermark to cid2!
    mode.store(PROXY_PASS_THROUGH, Ordering::Release);

    let durable = watermark
        .wait_for_commit(cid2, Duration::from_secs(10))
        .await
        .unwrap();
    assert!(durable >= cid2);
    assert!(
        handle
            .wait_for_commit(cid2, Duration::from_secs(5))
            .await
            .unwrap()
            >= cid2
    );

    let status = handle.status();
    assert_eq!(status.consecutive_errors, 0);
    assert!(status.last_error.is_none());
    assert!(status.sync_count >= 1);

    let mut sess = Session::new((*handle.store().unwrap()).clone(), "main");
    let rows = sess
        .execute_sql("SELECT payload FROM events WHERE id = 999;")
        .unwrap();
    assert_eq!(
        rows[0].rows,
        vec![vec![Value::Text("during-outage".into())]]
    );

    let _ = fol_stop_tx.send(true);
    follower.join().await.unwrap();
    let _ = prim_stop_tx.send(true);
}

// ---------------------------------------------------------------------------
// 5. End-to-end TLS & mTLS continuous follower + KACK + StandbyWatermark
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tls_and_mtls_continuous_follower_with_kack_and_standby_watermark() {
    let tmp = TempDir::new().unwrap();
    let server_ca = make_ca(tmp.path(), "server");
    let client_ca = make_ca(tmp.path(), "client");
    let server_id = make_server_cert(tmp.path(), &server_ca, "primary");
    let client_id = make_client_cert(tmp.path(), &client_ca, "replica");

    // --- Part A: Server-authenticated TLS ---
    {
        let prim_db = KvistDb::open(tmp.path().join("tls-primary")).unwrap();
        prim_db
            .execute("CREATE TABLE notes (id INT PRIMARY KEY, body TEXT); INSERT INTO notes VALUES (1, 'tls-init');")
            .unwrap();
        let cid1 = prim_db.store().branch_head("main").unwrap().0;

        let server_tls = ReplicationServerTls::new(&server_id.cert, &server_id.key);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (prim_stop_tx, prim_stop_rx) = watch::channel(false);
        let primary = ReplicationPrimary::new(prim_db.store().clone())
            .with_secret("tls-ha-secret")
            .with_tls(&server_tls)
            .unwrap();
        let watermark = primary.standby_watermark();
        tokio::spawn(async move {
            let _ = primary.serve(listener, prim_stop_rx).await;
        });

        let client_tls = ReplicationClientTls::new()
            .with_ca_cert(&server_ca.cert)
            .with_server_name("primary.kvist.local");
        let (fol_stop_tx, fol_stop_rx) = watch::channel(false);
        let follower = ReplicationReplica::new(addr, tmp.path().join("tls-replica"))
            .with_secret("tls-ha-secret")
            .with_tls(&client_tls)
            .unwrap()
            .spawn_follower(Duration::from_millis(20), fol_stop_rx);

        assert!(
            watermark
                .wait_for_commit(cid1, Duration::from_secs(5))
                .await
                .unwrap()
                >= cid1
        );
        assert!(
            follower
                .wait_for_commit(cid1, Duration::from_secs(5))
                .await
                .unwrap()
                >= cid1
        );

        // Write a second commit over a live TLS follower and verify KACK advances watermark.
        prim_db
            .execute("INSERT INTO notes VALUES (2, 'tls-live');")
            .unwrap();
        let cid2 = prim_db.store().branch_head("main").unwrap().0;
        assert!(
            watermark
                .wait_for_commit(cid2, Duration::from_secs(5))
                .await
                .unwrap()
                >= cid2
        );
        assert!(
            follower
                .wait_for_commit(cid2, Duration::from_secs(5))
                .await
                .unwrap()
                >= cid2
        );

        let mut sess = Session::new((*follower.store().unwrap()).clone(), "main");
        let rows = sess
            .execute_sql("SELECT body FROM notes ORDER BY id;")
            .unwrap();
        assert_eq!(
            rows[0].rows,
            vec![
                vec![Value::Text("tls-init".into())],
                vec![Value::Text("tls-live".into())],
            ]
        );

        let _ = fol_stop_tx.send(true);
        follower.join().await.unwrap();
        let _ = prim_stop_tx.send(true);
    }

    // --- Part B: Mutual TLS (mTLS) ---
    {
        let prim_db = KvistDb::open(tmp.path().join("mtls-primary")).unwrap();
        prim_db
            .execute("CREATE TABLE secrets (id INT PRIMARY KEY, tag TEXT); INSERT INTO secrets VALUES (1, 'alpha');")
            .unwrap();
        let cid1 = prim_db.store().branch_head("main").unwrap().0;

        let server_tls = ReplicationServerTls::new(&server_id.cert, &server_id.key)
            .with_client_ca(&client_ca.cert);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (prim_stop_tx, prim_stop_rx) = watch::channel(false);
        let primary = ReplicationPrimary::new(prim_db.store().clone())
            .with_secret("mtls-ha-secret")
            .with_tls(&server_tls)
            .unwrap();
        let watermark = primary.standby_watermark();
        tokio::spawn(async move {
            let _ = primary.serve(listener, prim_stop_rx).await;
        });

        let client_tls = ReplicationClientTls::new()
            .with_ca_cert(&server_ca.cert)
            .with_server_name("primary.kvist.local")
            .with_client_identity(&client_id.cert, &client_id.key);
        let (fol_stop_tx, fol_stop_rx) = watch::channel(false);
        let follower = ReplicationReplica::new(addr, tmp.path().join("mtls-replica"))
            .with_secret("mtls-ha-secret")
            .with_tls(&client_tls)
            .unwrap()
            .spawn_follower(Duration::from_millis(20), fol_stop_rx);

        assert!(
            watermark
                .wait_for_commit(cid1, Duration::from_secs(5))
                .await
                .unwrap()
                >= cid1
        );

        // Write on a new branch over mTLS and wait for zero-RPO standby ack + replica read-your-writes.
        prim_db.create_branch("canary", "main").unwrap();
        prim_db
            .execute_on("canary", "INSERT INTO secrets VALUES (2, 'beta');")
            .unwrap();
        let cid2 = prim_db.store().branch_head("canary").unwrap().0;
        assert!(cid2 > cid1);

        let durable = watermark
            .wait_for_commit(cid2, Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(durable, cid2);
        assert!(watermark.confirmed_syncs() >= 2);
        assert!(
            follower
                .wait_for_commit(cid2, Duration::from_secs(5))
                .await
                .unwrap()
                >= cid2
        );

        let mut sess = Session::new((*follower.store().unwrap()).clone(), "canary");
        let rows = sess
            .execute_sql("SELECT tag FROM secrets ORDER BY id;")
            .unwrap();
        assert_eq!(
            rows[0].rows,
            vec![
                vec![Value::Text("alpha".into())],
                vec![Value::Text("beta".into())],
            ]
        );

        let _ = fol_stop_tx.send(true);
        follower.join().await.unwrap();
        let _ = prim_stop_tx.send(true);
    }
}

// ---------------------------------------------------------------------------
// 6. Regression tests for review findings:
//    - Standby promotion after follower.join() (DirLock quiescence)
//    - Orphan branch commit watermark accuracy on primary
//    - Pre-synced replica -> spawn_follower() after delete_branch + vacuum
//    - Abrupt TLS drop without close_notify (legacy TLS peer)
//    - Concurrent standbys + spurious shutdown=false + zero poll_interval
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn standby_promotion_after_graceful_join_never_races_dir_lock() {
    let tmp = TempDir::new().unwrap();
    let prim_db = KvistDb::open(tmp.path().join("primary")).unwrap();
    prim_db
        .execute("CREATE TABLE t (id INT PRIMARY KEY, v INT); INSERT INTO t VALUES (1, 0);")
        .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (prim_stop_tx, prim_stop_rx) = watch::channel(false);
    let primary = ReplicationPrimary::new(prim_db.store().clone()).with_secret("promo-secret");
    tokio::spawn(async move {
        let _ = primary.serve(listener, prim_stop_rx).await;
    });

    // Repeatedly run a zero-delay continuous follower, send spurious `false`, then shut down and
    // immediately promote the replica directory to a writable KvistDb (acquiring DirLock).
    for round in 1..=6 {
        prim_db
            .execute(&format!("UPDATE t SET v = {round} WHERE id = 1;"))
            .unwrap();
        let cid = prim_db.store().branch_head("main").unwrap().0;
        let repl_dir = tmp.path().join(format!("standby-{round}"));

        let (fol_stop_tx, fol_stop_rx) = watch::channel(false);
        let follower = ReplicationReplica::new(addr, &repl_dir)
            .with_secret("promo-secret")
            .spawn_follower(Duration::ZERO, fol_stop_rx);

        // Spurious `false` must not stop the follower.
        let _ = fol_stop_tx.send(false);
        follower
            .wait_for_commit(cid, Duration::from_secs(5))
            .await
            .unwrap();

        // Trigger graceful shutdown while the tight loop is actively cycling.
        let _ = fol_stop_tx.send(true);
        follower.join().await.unwrap();

        // Immediate promotion must never fail with StoreError::Locked!
        let promoted = KvistDb::open(&repl_dir).expect("promoted standby must acquire DirLock");
        let rows = promoted.execute("SELECT v FROM t WHERE id = 1;").unwrap();
        assert_eq!(rows[0].rows, vec![vec![Value::Int64(round)]]);
    }

    let _ = prim_stop_tx.send(true);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn orphan_branch_and_presynced_vacuum_watermarks_and_concurrent_standbys() {
    let tmp = TempDir::new().unwrap();
    let cfg = kvist_db::StoreConfig {
        history_retention: Some(Duration::ZERO),
        ..kvist_db::StoreConfig::default()
    };
    let prim_db = KvistDb::open_with_config(tmp.path().join("primary"), cfg).unwrap();
    prim_db
        .execute("CREATE TABLE items (id INT PRIMARY KEY); INSERT INTO items VALUES (1);")
        .unwrap();

    // Create an orphan branch (from CommitId(0)) which mints a new CommitId without updating
    // `superblock.commit_seq` directly.
    let orphan_cid = prim_db
        .store()
        .create_branch_at_commit("orphan", kvist_db::CommitId(0), 0)
        .unwrap()
        .0;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (prim_stop_tx, prim_stop_rx) = watch::channel(false);
    let primary = ReplicationPrimary::new(prim_db.store().clone()).with_secret("wm-secret");
    let watermark = primary.standby_watermark();
    tokio::spawn(async move {
        let _ = primary.serve(listener, prim_stop_rx).await;
    });

    // Two concurrent standbys catch up and confirm the orphan commit ID on StandbyWatermark.
    let (stop_a_tx, stop_a_rx) = watch::channel(false);
    let (stop_b_tx, stop_b_rx) = watch::channel(false);
    let follower_a = ReplicationReplica::new(addr, tmp.path().join("standby-a"))
        .with_secret("wm-secret")
        .spawn_follower(Duration::from_millis(20), stop_a_rx);
    let follower_b = ReplicationReplica::new(addr, tmp.path().join("standby-b"))
        .with_secret("wm-secret")
        .spawn_follower(Duration::from_millis(20), stop_b_rx);

    assert!(
        watermark
            .wait_for_commit(orphan_cid, Duration::from_secs(5))
            .await
            .unwrap()
            >= orphan_cid
    );
    assert!(
        follower_a
            .wait_for_commit(orphan_cid, Duration::from_secs(5))
            .await
            .unwrap()
            >= orphan_cid
    );
    assert!(
        follower_b
            .wait_for_commit(orphan_cid, Duration::from_secs(5))
            .await
            .unwrap()
            >= orphan_cid
    );

    let _ = stop_a_tx.send(true);
    let _ = stop_b_tx.send(true);
    follower_a.join().await.unwrap();
    follower_b.join().await.unwrap();

    // Create a branch, commit on it, delete the branch, and vacuum so the pruned commit ID lives
    // only in `superblock.commit_seq` (higher than `latest_commits(1)`).
    prim_db.create_branch("ephemeral", "main").unwrap();
    prim_db
        .execute_on("ephemeral", "INSERT INTO items VALUES (2);")
        .unwrap();
    let pruned_cid = prim_db.store().branch_head("ephemeral").unwrap().0;
    prim_db.delete_branch("ephemeral").unwrap();
    prim_db.vacuum().unwrap();

    // Pre-sync a replica via `sync_once()`, then upgrade it to `spawn_follower()`. Its initial
    // `latest_commit_id()` must NOT regress below `pruned_cid`.
    let mut presynced =
        ReplicationReplica::new(addr, tmp.path().join("presynced")).with_secret("wm-secret");
    let report = presynced.sync_once().await.unwrap();
    assert!(report.commit_id >= pruned_cid);

    let (stop_p_tx, stop_p_rx) = watch::channel(false);
    let follower_p = presynced.spawn_follower(Duration::from_secs(60), stop_p_rx);
    assert!(
        follower_p.latest_commit_id() >= pruned_cid,
        "pre-synced follower commit_id regressed: {} < {}",
        follower_p.latest_commit_id(),
        pruned_cid
    );

    let _ = stop_p_tx.send(true);
    follower_p.join().await.unwrap();
    let _ = prim_stop_tx.send(true);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tls_peer_dropping_without_close_notify_leaves_watermark_unchanged() {
    let tmp = TempDir::new().unwrap();
    let ca = make_ca(tmp.path(), "tls-eof");
    let server = make_server_cert(tmp.path(), &ca, "primary");

    let prim_db = KvistDb::open(tmp.path().join("primary")).unwrap();
    prim_db
        .execute("CREATE TABLE t (id INT PRIMARY KEY); INSERT INTO t VALUES (1);")
        .unwrap();
    let cid = prim_db.store().branch_head("main").unwrap().0;

    let secret = "tls-eof-secret";
    let server_tls = ReplicationServerTls::new(&server.cert, &server.key);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop_tx, stop_rx) = watch::channel(false);
    let primary = ReplicationPrimary::new(prim_db.store().clone())
        .with_secret(secret)
        .with_tls(&server_tls)
        .unwrap()
        .with_ack_timeout(Duration::from_secs(2));
    let watermark = primary.standby_watermark();
    tokio::spawn(async move {
        let _ = primary.serve(listener, stop_rx).await;
    });

    // Connect over TLS, read the full stream + MAC, and abruptly drop the TLS stream without
    // sending `KACK` or TLS `close_notify`.
    {
        let client_cfg = ReplicationClientTls::new()
            .with_ca_cert(&ca.cert)
            .build_config()
            .unwrap();
        let connector = tokio_rustls::TlsConnector::from(client_cfg);
        let tcp = TcpStream::connect(addr).await.unwrap();
        let sni = rustls::pki_types::ServerName::try_from("primary.kvist.local").unwrap();
        let mut tls = connector.connect(sni, tcp).await.unwrap();

        let mut server_nonce = [0u8; 32];
        tls.read_exact(&mut server_nonce).await.unwrap();
        let client_nonce = [0x99u8; 32];
        let mac = test_handshake_mac(secret, b"replica", &server_nonce, &client_nonce);
        tls.write_all(&[b"KREP".as_slice(), &client_nonce, &mac].concat())
            .await
            .unwrap();
        tls.flush().await.unwrap();

        let mut proof = [0u8; 32];
        tls.read_exact(&mut proof).await.unwrap();
        tls.write_u32(0).await.unwrap();
        tls.flush().await.unwrap();

        let mut header = [0u8; 24];
        tls.read_exact(&mut header).await.unwrap();
        let delta_count = u32::from_be_bytes(header[20..24].try_into().unwrap());
        let mut frame = vec![0u8; 8 + PAGE_SIZE];
        for _ in 0..delta_count {
            tls.read_exact(&mut frame).await.unwrap();
        }
        let mut stream_tag = [0u8; 32];
        tls.read_exact(&mut stream_tag).await.unwrap();
        // Drop abruptly without shutdown() / close_notify / KACK.
        drop(tls);
    }

    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(watermark.durable_generation(), 0);
    assert_eq!(watermark.durable_commit_id(), 0);
    assert_eq!(watermark.confirmed_syncs(), 0);

    // Primary remains healthy and advances watermark for a real TLS replica.
    let mut replica = ReplicationReplica::new(addr, tmp.path().join("good-tls-replica"))
        .with_secret(secret)
        .with_tls(
            &ReplicationClientTls::new()
                .with_ca_cert(&ca.cert)
                .with_server_name("primary.kvist.local"),
        )
        .unwrap();
    replica.sync_once().await.unwrap();
    assert_eq!(
        watermark
            .wait_for_commit(cid, Duration::from_secs(5))
            .await
            .unwrap(),
        cid
    );

    let _ = stop_tx.send(true);
}
