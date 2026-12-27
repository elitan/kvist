use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use kvist_db::{
    KvistDb, ReplicationClientTls, ReplicationPrimary, ReplicationReplica, ReplicationServerTls,
    Session, Value,
};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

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
         CN = kvist-test-ca\n\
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tls_replication_initial_incremental_and_branch_sync() {
    let tmp = TempDir::new().unwrap();
    let ca = make_ca(tmp.path(), "server");
    let server = make_server_cert(tmp.path(), &ca, "primary");

    let prim_db = KvistDb::open(tmp.path().join("primary")).unwrap();
    prim_db
        .execute(
            "CREATE TABLE ledger (id INT PRIMARY KEY, note TEXT, amt INT);
             INSERT INTO ledger SELECT i, 'row-' || i, i * 10 FROM generate_series(1, 400) AS i;",
        )
        .unwrap();
    prim_db.create_branch("staging", "main").unwrap();
    prim_db
        .execute_on("staging", "UPDATE ledger SET amt = 88888 WHERE id = 1;")
        .unwrap();

    let server_tls = ReplicationServerTls::new(&server.cert, &server.key);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop_tx, stop_rx) = watch::channel(false);
    let primary = ReplicationPrimary::new(prim_db.store().clone())
        .with_secret("tls-secret")
        .with_tls(&server_tls)
        .unwrap();
    tokio::spawn(async move {
        let _ = primary.serve(listener, stop_rx).await;
    });

    // 1. Initial sync over TLS with explicit SNI override.
    let client_tls = ReplicationClientTls::new()
        .with_ca_cert(&ca.cert)
        .with_server_name("primary.kvist.local");
    let mut replica = ReplicationReplica::new(addr, tmp.path().join("replica-sni"))
        .with_secret("tls-secret")
        .with_tls(&client_tls)
        .unwrap();
    let r1 = replica.sync_once().await.unwrap();
    assert!(r1.pages_received >= 5);

    let mut s_main = Session::new(replica.store().unwrap().clone(), "main");
    let v_main = s_main
        .execute_sql("SELECT amt FROM ledger WHERE id = 1;")
        .unwrap();
    assert_eq!(v_main[0].rows, vec![vec![Value::Int64(10)]]);

    let mut s_stg = Session::new(replica.store().unwrap().clone(), "staging");
    let v_stg = s_stg
        .execute_sql("SELECT amt FROM ledger WHERE id = 1;")
        .unwrap();
    assert_eq!(v_stg[0].rows, vec![vec![Value::Int64(88888)]]);

    // 2. Incremental update + new branch replication over TLS.
    prim_db
        .execute("UPDATE ledger SET amt = 54321 WHERE id = 200;")
        .unwrap();
    prim_db.create_branch("feature", "main").unwrap();
    prim_db
        .execute_on(
            "feature",
            "INSERT INTO ledger VALUES (999, 'feature-row', 777);",
        )
        .unwrap();

    let r2 = replica.sync_once().await.unwrap();
    assert!(
        r2.pages_received < r1.pages_received,
        "incremental TLS sync should transfer fewer pages: delta={} initial={}",
        r2.pages_received,
        r1.pages_received
    );

    let mut s_main2 = Session::new(replica.store().unwrap().clone(), "main");
    let v_200 = s_main2
        .execute_sql("SELECT amt FROM ledger WHERE id = 200;")
        .unwrap();
    assert_eq!(v_200[0].rows, vec![vec![Value::Int64(54321)]]);

    let mut s_feat = Session::new(replica.store().unwrap().clone(), "feature");
    let v_feat = s_feat
        .execute_sql("SELECT note, amt FROM ledger WHERE id = 999;")
        .unwrap();
    assert_eq!(
        v_feat[0].rows,
        vec![vec![Value::Text("feature-row".into()), Value::Int64(777)]]
    );

    // 3. Replica via `tls://` URL defaulting server name to the dial IP SAN (127.0.0.1).
    let url = format!("tls://127.0.0.1:{}", addr.port());
    let mut ip_replica = ReplicationReplica::from_url(&url, tmp.path().join("replica-ip"))
        .unwrap()
        .with_secret("tls-secret")
        .with_tls(&ReplicationClientTls::new().with_ca_cert(&ca.cert))
        .unwrap();
    ip_replica.sync_once().await.unwrap();
    let mut s_ip = Session::new(ip_replica.store().unwrap().clone(), "feature");
    let v_ip = s_ip
        .execute_sql("SELECT amt FROM ledger WHERE id = 999;")
        .unwrap();
    assert_eq!(v_ip[0].rows, vec![vec![Value::Int64(777)]]);

    // 4. Direct Arc<rustls::ClientConfig> + with_server_name wiring also works.
    let client_cfg = ReplicationClientTls::new()
        .with_ca_cert(&ca.cert)
        .build_config()
        .unwrap();
    let mut cfg_replica = ReplicationReplica::new(addr, tmp.path().join("replica-cfg"))
        .with_secret("tls-secret")
        .with_tls_config(client_cfg)
        .with_server_name("primary.kvist.local")
        .unwrap();
    cfg_replica.sync_once().await.unwrap();
    let mut s_cfg = Session::new(cfg_replica.store().unwrap().clone(), "staging");
    let v_cfg = s_cfg
        .execute_sql("SELECT amt FROM ledger WHERE id = 1;")
        .unwrap();
    assert_eq!(v_cfg[0].rows, vec![vec![Value::Int64(88888)]]);

    let _ = stop_tx.send(true);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tls_rejects_untrusted_certs_wrong_sni_and_plaintext_downgrades() {
    let tmp = TempDir::new().unwrap();
    let good_ca = make_ca(tmp.path(), "good");
    let wrong_ca = make_ca(tmp.path(), "wrong");
    let server = make_server_cert(tmp.path(), &good_ca, "primary");

    let prim_db = KvistDb::open(tmp.path().join("primary")).unwrap();
    prim_db
        .execute("CREATE TABLE t (id INT PRIMARY KEY); INSERT INTO t VALUES (1);")
        .unwrap();

    // Start TLS primary.
    let server_cfg = ReplicationServerTls::new(&server.cert, &server.key)
        .build_config()
        .unwrap();
    let tls_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tls_addr = tls_listener.local_addr().unwrap();
    let (tls_stop_tx, tls_stop_rx) = watch::channel(false);
    let tls_primary = ReplicationPrimary::new(prim_db.store().clone())
        .with_secret("s3cret")
        .with_tls_config(server_cfg);
    tokio::spawn(async move {
        let _ = tls_primary.serve(tls_listener, tls_stop_rx).await;
    });

    // 1. Replica trusting a different CA fails (no silent downgrade).
    let mut wrong_ca_replica = ReplicationReplica::new(tls_addr, tmp.path().join("wrong-ca"))
        .with_secret("s3cret")
        .with_tls(
            &ReplicationClientTls::new()
                .with_ca_cert(&wrong_ca.cert)
                .with_server_name("primary.kvist.local"),
        )
        .unwrap();
    assert!(wrong_ca_replica.sync_once().await.is_err());
    assert!(wrong_ca_replica.store().is_none());

    // 2. Replica using default webpki-roots (`tls://` with no custom CA) rejects self-signed CA.
    let mut webpki_replica = ReplicationReplica::from_url(
        &format!("tls://127.0.0.1:{}", tls_addr.port()),
        tmp.path().join("webpki-default"),
    )
    .unwrap()
    .with_secret("s3cret")
    .with_server_name("primary.kvist.local")
    .unwrap();
    assert!(webpki_replica.sync_once().await.is_err());
    assert!(webpki_replica.store().is_none());

    // 3. Replica with wrong SNI fails even when trusting the right CA.
    let mut wrong_sni_replica = ReplicationReplica::new(tls_addr, tmp.path().join("wrong-sni"))
        .with_secret("s3cret")
        .with_tls(
            &ReplicationClientTls::new()
                .with_ca_cert(&good_ca.cert)
                .with_server_name("other-host.kvist.local"),
        )
        .unwrap();
    assert!(wrong_sni_replica.sync_once().await.is_err());
    assert!(wrong_sni_replica.store().is_none());

    // 3b. Wrong replication secret over TLS still fails with PermissionDenied.
    let mut wrong_secret = ReplicationReplica::new(tls_addr, tmp.path().join("wrong-secret"))
        .with_secret("not-the-secret")
        .with_tls(
            &ReplicationClientTls::new()
                .with_ca_cert(&good_ca.cert)
                .with_server_name("primary.kvist.local"),
        )
        .unwrap();
    let secret_err = wrong_secret.sync_once().await.unwrap_err();
    assert_eq!(secret_err.kind(), std::io::ErrorKind::PermissionDenied);
    assert!(wrong_secret.store().is_none());

    // 3c. Setting server_name without enabling TLS fails closed before touching disk.
    let missing_tls_dir = tmp.path().join("sni-without-tls");
    let mut sni_without_tls = ReplicationReplica::new(tls_addr, &missing_tls_dir)
        .with_secret("s3cret")
        .with_server_name("primary.kvist.local")
        .unwrap();
    let cfg_err = sni_without_tls.sync_once().await.unwrap_err();
    assert_eq!(cfg_err.kind(), std::io::ErrorKind::InvalidInput);
    assert!(!missing_tls_dir.exists());

    // 4. Plaintext client sending raw KREP bytes is rejected immediately by the TLS primary.
    let mut raw = TcpStream::connect(tls_addr).await.unwrap();
    raw.write_all(b"KREPplaintext-client-attempt-0123456789012345678901234567890123456789")
        .await
        .unwrap();
    let mut reply = [0u8; 64];
    let n = tokio::time::timeout(Duration::from_secs(5), raw.read(&mut reply))
        .await
        .expect("TLS primary should promptly reject plaintext bytes");
    // Either EOF (0 bytes), reset error, or a TLS fatal alert record (0x15), never a plaintext nonce.
    match n {
        Ok(0) | Err(_) => {}
        Ok(len) => assert_eq!(
            reply[0], 0x15,
            "expected TLS alert (0x15) when rejecting plaintext, got {len} bytes starting with 0x{:02x}",
            reply[0]
        ),
    }

    // 5. Plaintext ReplicationReplica cannot sync against a TLS primary.
    let mut plain_replica = ReplicationReplica::new(tls_addr, tmp.path().join("plain-vs-tls"))
        .with_secret("s3cret")
        .with_timeout(Duration::from_millis(200));
    assert!(plain_replica.sync_once().await.is_err());
    assert!(plain_replica.store().is_none());

    // 6. TLS primary remains healthy and serves valid TLS replicas after rejected clients.
    let mut valid_replica = ReplicationReplica::new(tls_addr, tmp.path().join("valid-after"))
        .with_secret("s3cret")
        .with_tls(&ReplicationClientTls::new().with_ca_cert(&good_ca.cert))
        .unwrap();
    valid_replica.sync_once().await.unwrap();
    let mut sess = Session::new(valid_replica.store().unwrap().clone(), "main");
    let rows = sess.execute_sql("SELECT id FROM t;").unwrap();
    assert_eq!(rows[0].rows, vec![vec![Value::Int64(1)]]);

    // 7. TLS replica refuses to sync against a plaintext primary (no silent downgrade).
    let plain_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let plain_addr = plain_listener.local_addr().unwrap();
    let (plain_stop_tx, plain_stop_rx) = watch::channel(false);
    let plain_primary = ReplicationPrimary::new(prim_db.store().clone()).with_secret("s3cret");
    tokio::spawn(async move {
        let _ = plain_primary.serve(plain_listener, plain_stop_rx).await;
    });

    let mut tls_vs_plain = ReplicationReplica::new(plain_addr, tmp.path().join("tls-vs-plain"))
        .with_secret("s3cret")
        .with_timeout(Duration::from_secs(5))
        .with_tls(&ReplicationClientTls::new().with_ca_cert(&good_ca.cert))
        .unwrap();
    assert!(tls_vs_plain.sync_once().await.is_err());
    assert!(tls_vs_plain.store().is_none());

    let _ = tls_stop_tx.send(true);
    let _ = plain_stop_tx.send(true);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mtls_replication_requires_trusted_client_certificate() {
    let tmp = TempDir::new().unwrap();
    let server_ca = make_ca(tmp.path(), "server");
    let client_ca = make_ca(tmp.path(), "client");
    let untrusted_client_ca = make_ca(tmp.path(), "untrusted-client");

    let server = make_server_cert(tmp.path(), &server_ca, "primary");
    let good_client = make_client_cert(tmp.path(), &client_ca, "good-replica");
    let bad_client = make_client_cert(tmp.path(), &untrusted_client_ca, "bad-replica");

    let prim_db = KvistDb::open(tmp.path().join("primary")).unwrap();
    prim_db
        .execute("CREATE TABLE items (id INT PRIMARY KEY, name TEXT); INSERT INTO items VALUES (1, 'a');")
        .unwrap();

    let server_tls =
        ReplicationServerTls::new(&server.cert, &server.key).with_client_ca(&client_ca.cert);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop_tx, stop_rx) = watch::channel(false);
    let primary = ReplicationPrimary::new(prim_db.store().clone())
        .with_secret("mtls-secret")
        .with_tls(&server_tls)
        .unwrap();
    tokio::spawn(async move {
        let _ = primary.serve(listener, stop_rx).await;
    });

    // 1. Replica without a client cert is rejected.
    let mut no_cert = ReplicationReplica::new(addr, tmp.path().join("no-client-cert"))
        .with_secret("mtls-secret")
        .with_tls(
            &ReplicationClientTls::new()
                .with_ca_cert(&server_ca.cert)
                .with_server_name("primary.kvist.local"),
        )
        .unwrap();
    assert!(no_cert.sync_once().await.is_err());
    assert!(no_cert.store().is_none());

    // 2. Replica with a client cert signed by an untrusted CA is rejected.
    let mut bad_cert = ReplicationReplica::new(addr, tmp.path().join("bad-client-cert"))
        .with_secret("mtls-secret")
        .with_tls(
            &ReplicationClientTls::new()
                .with_ca_cert(&server_ca.cert)
                .with_server_name("primary.kvist.local")
                .with_client_identity(&bad_client.cert, &bad_client.key),
        )
        .unwrap();
    assert!(bad_cert.sync_once().await.is_err());
    assert!(bad_cert.store().is_none());

    // 3. Replica with a trusted client cert syncs initial + incremental deltas over mTLS.
    let mut good = ReplicationReplica::new(addr, tmp.path().join("good-client-cert"))
        .with_secret("mtls-secret")
        .with_tls(
            &ReplicationClientTls::new()
                .with_ca_cert(&server_ca.cert)
                .with_server_name("primary.kvist.local")
                .with_client_identity(&good_client.cert, &good_client.key),
        )
        .unwrap();
    good.sync_once().await.unwrap();
    let mut s1 = Session::new(good.store().unwrap().clone(), "main");
    assert_eq!(
        s1.execute_sql("SELECT name FROM items WHERE id = 1;")
            .unwrap()[0]
            .rows,
        vec![vec![Value::Text("a".into())]]
    );

    prim_db
        .execute("UPDATE items SET name = 'b' WHERE id = 1;")
        .unwrap();
    good.sync_once().await.unwrap();
    let mut s2 = Session::new(good.store().unwrap().clone(), "main");
    assert_eq!(
        s2.execute_sql("SELECT name FROM items WHERE id = 1;")
            .unwrap()[0]
            .rows,
        vec![vec![Value::Text("b".into())]]
    );

    let _ = stop_tx.send(true);
}

#[test]
fn tls_config_builders_reject_missing_empty_and_mismatched_pem_files() {
    let tmp = TempDir::new().unwrap();
    let ca = make_ca(tmp.path(), "pem-err");
    let server = make_server_cert(tmp.path(), &ca, "server");
    let other_server = make_server_cert(tmp.path(), &ca, "other");

    let missing = tmp.path().join("does-not-exist.pem");
    let empty = tmp.path().join("empty.pem");
    fs::write(&empty, "").unwrap();

    // Missing cert/key/CA files.
    assert!(
        ReplicationServerTls::new(&missing, &server.key)
            .build_config()
            .is_err()
    );
    assert!(
        ReplicationServerTls::new(&server.cert, &missing)
            .build_config()
            .is_err()
    );
    assert!(
        ReplicationServerTls::new(&server.cert, &server.key)
            .with_client_ca(&missing)
            .build_config()
            .is_err()
    );
    assert!(
        ReplicationClientTls::new()
            .with_ca_cert(&missing)
            .build_config()
            .is_err()
    );

    // Empty PEM files.
    assert!(
        ReplicationServerTls::new(&empty, &server.key)
            .build_config()
            .is_err()
    );
    assert!(
        ReplicationServerTls::new(&server.cert, &empty)
            .build_config()
            .is_err()
    );
    assert!(
        ReplicationClientTls::new()
            .with_ca_cert(&empty)
            .build_config()
            .is_err()
    );

    // Mismatched certificate and private key.
    assert!(
        ReplicationServerTls::new(&server.cert, &other_server.key)
            .build_config()
            .is_err()
    );
    assert!(
        ReplicationClientTls::new()
            .with_ca_cert(&ca.cert)
            .with_client_identity(&server.cert, &other_server.key)
            .build_config()
            .is_err()
    );
}
