//! End-to-end tests of the `kvistdb` binary: branch commands and per-branch passwords.

use std::io::{BufRead, BufReader, Read, Write};
use std::os::fd::{FromRawFd, OwnedFd};
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use kvist_db::admin::{BranchCommand, BranchEntry, CommitEntry, MAX_COMMITS, send_command};
use tokio_postgres::{AsyncMessage, NoTls};

mod common;
use common::{BIN, Server, connect, count, spawn};

/// Newest first.
fn commits(srv: &Server, name: &str) -> Vec<CommitEntry> {
    commit_page(srv, name, 50, None, [None, None])
}

fn commit_page(
    srv: &Server,
    name: &str,
    limit: usize,
    before_commit: Option<u64>,
    [before, since]: [Option<&str>; 2],
) -> Vec<CommitEntry> {
    let cmd = BranchCommand::Commits {
        name: name.into(),
        limit,
        before_commit,
        before: before.map(Into::into),
        since: since.map(Into::into),
    };
    serde_json::from_value(send_command(&srv.dir, &cmd).unwrap()).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_branch_has_its_own_password() {
    let mut srv = Server::start("pw", &[]);
    let main_url = srv.branch(&["url", "main"]);
    let main = connect(&main_url).await.unwrap();
    main.batch_execute("CREATE TABLE t (id INT PRIMARY KEY); INSERT INTO t VALUES (1), (2);")
        .await
        .unwrap();

    let a_url = srv.branch(&["create", "agent_a"]);
    let b_url = srv.branch(&["create", "agent_b"]);
    assert_eq!(srv.branch(&["list"]), "agent_a\nagent_b\nmain");
    let a = connect(&a_url).await.unwrap();
    a.batch_execute("DELETE FROM t").await.unwrap();
    assert_eq!(count(&a).await, 0);
    assert_eq!(count(&main).await, 2);
    assert_eq!(count(&connect(&b_url).await.unwrap()).await, 2);

    // Agent A's password opens nothing else, whichever way it asks for another branch.
    let no_user = a_url.replace("postgres%40agent_a:", "postgres:");
    for url in [
        no_user.clone(),
        a_url.replace("%40agent_a:", "%40main:"),
        a_url.replace("%40agent_a:", "%40agent_b:"),
        a_url.replace("%40agent_a:", "%40missing:"),
        format!("{no_user}?options=endpoint%3Dmain"),
        format!("{no_user}?options=kvist.branch%3Dagent_b"),
    ] {
        let Err(err) = connect(&url).await else {
            panic!("{url} must be rejected");
        };
        assert_eq!(err.code().map(|c| c.code()), Some("28P01"), "{url}");
    }
    assert!(a.batch_execute("SET kvist.branch = main").await.is_err());

    // Passwords and data survive a crash.
    srv.restart_after_kill();
    let port = |url: &str| url.rsplit_once(':').unwrap().1.to_string();
    let new_main = srv.branch(&["url", "main"]);
    assert_eq!(
        new_main,
        main_url.replace(&port(&main_url), &port(&new_main))
    );
    let new_a = srv.branch(&["url", "agent_a"]);
    assert_eq!(new_a, a_url.replace(&port(&a_url), &port(&new_a)));
    assert_eq!(count(&connect(&new_a).await.unwrap()).await, 0);

    // Reset gives a fresh copy under the same connection string.
    srv.branch(&["reset", "agent_a"]);
    assert_eq!(count(&connect(&new_a).await.unwrap()).await, 2);

    // A new branch with an old name gets a new password, and open connections don't carry over.
    let still_open = connect(&new_a).await.unwrap();
    assert_eq!(count(&still_open).await, 2);
    srv.branch(&["delete", "agent_a"]);
    assert!(connect(&new_a).await.is_err());
    assert_ne!(srv.branch(&["create", "agent_a"]), new_a);
    assert!(still_open.query("SELECT * FROM t", &[]).await.is_err());
    assert!(connect(&new_a).await.is_err());

    for bad in [
        &["create", "agent_a"][..],
        &["create", "../x"],
        &["create", "x", "--from", "missing"],
        &["url", "missing"],
        &["reset", "main"],
        &["delete", "main"],
        &["delete", "missing"],
    ] {
        assert!(!srv.try_branch(bad).status.success(), "{bad:?}");
    }

    // Other users must not get around the passwords by reading the files.
    let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode(&srv.dir), 0o700);
    for entry in std::fs::read_dir(&srv.dir).unwrap() {
        let path = entry.unwrap().path();
        assert_eq!(mode(&path), 0o600, "{}", path.display());
    }

    // A second server must not open the same files.
    let second = Command::new(BIN)
        .args(["--listen", "127.0.0.1:0", "--data-dir"])
        .arg(&srv.dir)
        .output()
        .unwrap();
    assert!(!second.status.success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn branch_from_the_past_and_no_password_mode() {
    let srv = Server::start("np", &["--no-password"]);
    let main_url = srv.branch(&["url", "main"]);
    assert!(main_url.starts_with("postgresql://postgres@127.0.0.1:"));
    let main = connect(&main_url).await.unwrap();
    main.batch_execute("CREATE TABLE t (id INT PRIMARY KEY);")
        .await
        .unwrap();
    main.batch_execute("INSERT INTO t VALUES (1);")
        .await
        .unwrap();
    // The exact time of the INSERT, and a DELETE that is certainly later than that.
    let inserted_ms = commits(&srv, "main")[0].timestamp_ms;
    while chrono::Utc::now().timestamp_millis() as u64 <= inserted_ms {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    main.batch_execute("DELETE FROM t").await.unwrap();
    assert!(commits(&srv, "main")[0].timestamp_ms > inserted_ms);

    let too_early = srv.try_branch(&["create", "x", "--at", "-30d"]);
    assert!(!too_early.status.success());
    assert!(String::from_utf8_lossy(&too_early.stderr).contains("no history that far back"));
    let before = srv.branch(&["create", "before", "--at", &inserted_ms.to_string()]);
    assert_eq!(count(&connect(&before).await.unwrap()).await, 1);
    srv.branch(&["reset", "main", "--from", "before"]);
    assert_eq!(count(&main).await, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn notifications_stay_on_their_branch() {
    let srv = Server::start("nt", &[]);
    let agent = connect(&srv.branch(&["create", "agent"])).await.unwrap();
    let main_url = srv.branch(&["url", "main"]);
    let (listener, mut conn) = tokio_postgres::connect(&main_url, NoTls).await.unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Some(Ok(msg)) = std::future::poll_fn(|cx| conn.poll_message(cx)).await {
            if let AsyncMessage::Notification(n) = msg {
                let _ = tx.send(n.payload().to_string());
            }
        }
    });
    listener.batch_execute("LISTEN jobs").await.unwrap();

    agent.batch_execute("NOTIFY jobs, 'agent'").await.unwrap();
    let main = connect(&main_url).await.unwrap();
    main.batch_execute("NOTIFY jobs, 'main'").await.unwrap();
    let got = tokio::time::timeout(Duration::from_secs(5), rx.recv()).await;
    assert_eq!(got.unwrap().unwrap(), "main");
}

/// There used to be no way past the newest 500 commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_whole_history_can_be_listed_in_pages() {
    let srv = Server::start("cp", &[]);
    let main = connect(&srv.branch(&["url", "main"])).await.unwrap();
    main.batch_execute("CREATE TABLE t (id INT PRIMARY KEY)")
        .await
        .unwrap();
    for id in 0..620 {
        let sql = format!("INSERT INTO t VALUES ({id})");
        main.batch_execute(&sql).await.unwrap();
    }
    let always = [None, None];
    let first = commit_page(&srv, "main", 10_000, None, always);
    assert_eq!(first.len(), MAX_COMMITS);
    let last = first.last().unwrap();
    let rest = commit_page(&srv, "main", 10_000, Some(last.commit_id), always);
    // The table, and the commit that every store starts with.
    assert_eq!(first.len() + rest.len(), 622);
    assert_eq!(last.parent_id, Some(rest[0].commit_id));
    let ddl: Vec<_> = rest.iter().filter(|c| c.is_ddl).collect();
    assert_eq!(ddl.len(), 1);
    let start = rest.last().unwrap().commit_id;
    assert_eq!(commit_page(&srv, "main", 5, Some(start), always), []);

    let one = &rest[7];
    let time = |ms: u64| {
        let time = chrono::DateTime::from_timestamp_millis(ms as i64).unwrap();
        time.to_rfc3339()
    };
    let (from, to) = (time(one.timestamp_ms), time(one.timestamp_ms + 1));
    let then = commit_page(&srv, "main", 50, None, [Some(&to), Some(&from)]);
    assert!(then.contains(one), "{one:?} is not in {then:?}");
    assert!(then.iter().all(|c| c.timestamp_ms == one.timestamp_ms));
    let recent = commit_page(&srv, "main", 5, None, [None, Some("-1h")]);
    assert_eq!(recent, first[..5]);
    let old = commit_page(&srv, "main", 5, None, [Some("-1h"), None]);
    assert_eq!(old, []);

    // What the TypeScript package sent before there were pages.
    let old: BranchCommand =
        serde_json::from_str(r#"{"op":"commits","name":"main","limit":3}"#).unwrap();
    let old: Vec<CommitEntry> =
        serde_json::from_value(send_command(&srv.dir, &old).unwrap()).unwrap();
    assert_eq!(old, first[..3]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn branch_from_a_commit_and_list_history() {
    let srv = Server::start("cm", &[]);
    let main = connect(&srv.branch(&["url", "main"])).await.unwrap();
    main.batch_execute("CREATE TABLE t (id INT PRIMARY KEY);")
        .await
        .unwrap();
    main.batch_execute("INSERT INTO t VALUES (1);")
        .await
        .unwrap();
    let commits = |name: &str| commits(&srv, name);
    let create = |name: &str, from: &str, commit: u64| {
        let cmd = BranchCommand::Create {
            name: name.into(),
            from: from.into(),
            at: None,
            at_commit: Some(commit),
            ttl_secs: None,
            mask_sql: None,
        };
        send_command(&srv.dir, &cmd)
    };

    let one_row = commits("main")[0].clone();
    assert!(!one_row.is_ddl);
    assert!(commits("main")[1].is_ddl);
    main.batch_execute("DELETE FROM t").await.unwrap();
    let empty = commits("main")[0].clone();
    assert_eq!(empty.parent_id, Some(one_row.commit_id));

    let url = create("before", "main", one_row.commit_id).unwrap();
    let before = connect(url.as_str().unwrap()).await.unwrap();
    assert_eq!(count(&before).await, 1);
    assert_eq!(commits("before")[0], one_row);

    // A commit is only reachable through a branch that has it in its history.
    assert!(create("x", "before", empty.commit_id).is_err());
    assert!(create("x", "main", 999_999).is_err());
    let pin = format!("SET kvist.as_of_commit = {}", empty.commit_id);
    assert!(before.batch_execute(&pin).await.is_err());
    main.batch_execute(&pin).await.unwrap();

    let list = send_command(&srv.dir, &BranchCommand::List).unwrap();
    let list: Vec<BranchEntry> = serde_json::from_value(list).unwrap();
    let heads: Vec<_> = list
        .iter()
        .map(|b| (b.name.as_str(), b.head_commit))
        .collect();
    assert_eq!(
        heads,
        [("before", one_row.commit_id), ("main", empty.commit_id)]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_query_events_stay_on_their_branch() {
    let srv = Server::start("lq", &[]);
    let main_url = srv.branch(&["url", "main"]);
    let main = connect(&main_url).await.unwrap();
    main.batch_execute("CREATE TABLE t (id INT PRIMARY KEY);")
        .await
        .unwrap();
    main.batch_execute("INSERT INTO t VALUES (1);")
        .await
        .unwrap();
    let agent = connect(&srv.branch(&["create", "agent"])).await.unwrap();

    // Both branches use the same subscription id.
    for client in [&main, &agent] {
        client
            .batch_execute(
                "BEGIN; SET LOCAL kvist.track_reads = on; SELECT * FROM t;
                 SELECT kvist_register_read_set('same_id'); COMMIT;",
            )
            .await
            .unwrap();
    }

    let (listener, mut conn) = tokio_postgres::connect(&main_url, NoTls).await.unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Some(Ok(msg)) = std::future::poll_fn(|cx| conn.poll_message(cx)).await {
            if let AsyncMessage::Notification(n) = msg {
                let _ = tx.send(n.payload().to_string());
            }
        }
    });
    listener
        .batch_execute("LISTEN kvist_reactive; LISTEN kvist_branch_agent;")
        .await
        .unwrap();

    // An idle listener is disconnected as soon as its branch is deleted.
    let doomed = srv.branch(&["create", "Doomed"]);
    let (doomed, conn) = tokio_postgres::connect(&doomed, NoTls).await.unwrap();
    let conn = tokio::spawn(conn);
    doomed.batch_execute("LISTEN kvist_reactive").await.unwrap();
    srv.branch(&["delete", "Doomed"]);
    let ended = tokio::time::timeout(Duration::from_secs(5), conn).await;
    assert!(ended.unwrap().unwrap().is_err());

    agent
        .batch_execute("INSERT INTO t VALUES (2)")
        .await
        .unwrap();
    // The agent dropping its subscriptions leaves main's in place.
    agent
        .batch_execute("SELECT kvist_unregister_read_sets_by_prefix('same_id')")
        .await
        .unwrap();
    main.batch_execute("INSERT INTO t VALUES (3)")
        .await
        .unwrap();
    let got = tokio::time::timeout(Duration::from_secs(5), rx.recv()).await;
    let event: serde_json::Value = serde_json::from_str(&got.unwrap().unwrap()).unwrap();
    assert_eq!(event["branch"], "main");
    assert_eq!(event["invalidated"], serde_json::json!(["same_id"]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn long_data_dir_paths_work_and_stay_isolated() {
    let root = std::env::temp_dir().join(format!("kv-long-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let make_long = |tag: &str| {
        root.join(format!("worktree-{tag}-{}", "a".repeat(45)))
            .join(format!("nested-project-path-{}", "b".repeat(45)))
            .join("data")
    };
    let dir_a = make_long("alpha");
    let dir_b = make_long("beta");
    assert!(
        dir_a.as_os_str().len() > 120,
        "dir_a len = {}",
        dir_a.as_os_str().len()
    );
    assert!(
        dir_b.as_os_str().len() > 120,
        "dir_b len = {}",
        dir_b.as_os_str().len()
    );

    let mut srv_a = Server {
        child: spawn(&dir_a, &[]),
        dir: dir_a.clone(),
    };
    let srv_b = Server {
        child: spawn(&dir_b, &[]),
        dir: dir_b.clone(),
    };

    // Both instances operate independently despite sharing the same leaf dir name ("data").
    let main_a = connect(&srv_a.branch(&["url", "main"])).await.unwrap();
    let main_b = connect(&srv_b.branch(&["url", "main"])).await.unwrap();
    main_a
        .batch_execute("CREATE TABLE t (id INT PRIMARY KEY); INSERT INTO t VALUES (1), (2);")
        .await
        .unwrap();
    main_b
        .batch_execute("CREATE TABLE t (id INT PRIMARY KEY); INSERT INTO t VALUES (99);")
        .await
        .unwrap();

    let agent_a_url = srv_a.branch(&["create", "only_in_a"]);
    let agent_b_url = srv_b.branch(&["create", "only_in_b"]);
    assert_eq!(srv_a.branch(&["list"]), "main\nonly_in_a");
    assert_eq!(srv_b.branch(&["list"]), "main\nonly_in_b");

    let agent_a = connect(&agent_a_url).await.unwrap();
    let agent_b = connect(&agent_b_url).await.unwrap();
    assert_eq!(count(&agent_a).await, 2);
    assert_eq!(count(&agent_b).await, 1);

    // Direct Rust admin client works on >120-char paths.
    let list_a: Vec<BranchEntry> =
        serde_json::from_value(send_command(&dir_a, &BranchCommand::List).unwrap()).unwrap();
    assert_eq!(list_a.len(), 2);

    // Short relative `--data-dir .` connects to a server started with a >120-char absolute path.
    let rel_out = Command::new(BIN)
        .current_dir(&dir_a)
        .args(["branch", "list", "--data-dir", "."])
        .output()
        .unwrap();
    assert!(
        rel_out.status.success(),
        "{}",
        String::from_utf8_lossy(&rel_out.stderr)
    );
    assert_eq!(
        String::from_utf8(rel_out.stdout).unwrap().trim(),
        "main\nonly_in_a"
    );

    // Permissions remain owner-only on the data dir and every file inside it.
    let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode(&dir_a), 0o700);
    for entry in std::fs::read_dir(&dir_a).unwrap() {
        let path = entry.unwrap().path();
        assert_eq!(mode(&path), 0o600, "{}", path.display());
    }

    // Crash recovery, reset, and delete work on >120-char paths.
    agent_a.batch_execute("DELETE FROM t").await.unwrap();
    srv_a.restart_after_kill();
    let agent_a_restarted = connect(&srv_a.branch(&["url", "only_in_a"])).await.unwrap();
    assert_eq!(count(&agent_a_restarted).await, 0);
    srv_a.branch(&["reset", "only_in_a"]);
    assert_eq!(count(&agent_a_restarted).await, 2);
    srv_a.branch(&["delete", "only_in_a"]);
    assert_eq!(srv_a.branch(&["list"]), "main");

    // Concurrent commands on a >120-char path all succeed without temp-dir collisions.
    let handles: Vec<_> = (0..6)
        .map(|_| {
            let d = dir_a.clone();
            std::thread::spawn(move || send_command(&d, &BranchCommand::List).unwrap())
        })
        .collect();
    for h in handles {
        let entries: Vec<BranchEntry> = serde_json::from_value(h.join().unwrap()).unwrap();
        assert_eq!(entries.len(), 1);
    }

    // Isolated private TMPDIR has zero leaked `kv-*` dirs after both success and error.
    let priv_tmp = PathBuf::from(format!("/tmp/kv-p-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&priv_tmp);
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&priv_tmp)
        .unwrap();
    let ok_out = Command::new(BIN)
        .env("TMPDIR", &priv_tmp)
        .env_remove("XDG_RUNTIME_DIR")
        .args(["branch", "list", "--data-dir"])
        .arg(&dir_a)
        .output()
        .unwrap();
    assert!(ok_out.status.success());
    let missing_long = dir_a.join("missing");
    let err_out = Command::new(BIN)
        .env("TMPDIR", &priv_tmp)
        .env_remove("XDG_RUNTIME_DIR")
        .args(["branch", "list", "--data-dir"])
        .arg(&missing_long)
        .output()
        .unwrap();
    assert!(!err_out.status.success());
    assert_eq!(std::fs::read_dir(&priv_tmp).unwrap().count(), 0);
    let _ = std::fs::remove_dir_all(&priv_tmp);

    // An unsafe non-sticky 0777 TMPDIR is refused; the client falls back safely to /tmp.
    let unsafe_tmp = PathBuf::from(format!("/tmp/kv-u-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&unsafe_tmp);
    std::fs::create_dir(&unsafe_tmp).unwrap();
    std::fs::set_permissions(&unsafe_tmp, std::fs::Permissions::from_mode(0o777)).unwrap();
    let fallback_out = Command::new(BIN)
        .env("TMPDIR", &unsafe_tmp)
        .env_remove("XDG_RUNTIME_DIR")
        .args(["branch", "list", "--data-dir"])
        .arg(&dir_a)
        .output()
        .unwrap();
    assert!(
        fallback_out.status.success(),
        "{}",
        String::from_utf8_lossy(&fallback_out.stderr)
    );
    assert_eq!(std::fs::read_dir(&unsafe_tmp).unwrap().count(), 0);
    let _ = std::fs::remove_dir_all(&unsafe_tmp);

    // Multibyte UTF-8 path (fewer than 100 chars, more than 107 UTF-8 bytes) works too.
    let utf8_dir = PathBuf::from(format!(
        "/tmp/kv-utf8-{}-{}",
        std::process::id(),
        "åäö".repeat(18)
    ));
    let _ = std::fs::remove_dir_all(&utf8_dir);
    assert!(
        utf8_dir.to_str().unwrap().chars().count() < 100,
        "chars = {}",
        utf8_dir.to_str().unwrap().chars().count()
    );
    assert!(
        utf8_dir.as_os_str().len() > 107,
        "bytes = {}",
        utf8_dir.as_os_str().len()
    );
    let srv_utf8 = Server {
        child: spawn(&utf8_dir, &[]),
        dir: utf8_dir,
    };
    assert_eq!(srv_utf8.branch(&["list"]), "main");

    drop(srv_utf8);
    drop(srv_a);
    drop(srv_b);
    let _ = std::fs::remove_dir_all(&root);
}

/// What `--at` accepts.
#[test]
fn times_in_the_past() {
    let parse = |at: &str| kvist_sql::types::parse_as_of_timestamp_ms(at, 100_000_000).ok();
    assert_eq!(parse("-1s"), Some(99_999_000));
    assert_eq!(parse("-2m"), Some(99_880_000));
    assert_eq!(parse("-1d"), Some(13_600_000));
    assert_eq!(parse("1970-01-01T00:00:01.234Z"), Some(1_234));
    for bad in ["", "-", "-1", "-1y", "--1s", "-s", "yesterday"] {
        assert_eq!(parse(bad), None, "{bad}");
    }
}

/// Whatever arrives on the socket gets an answer, not a closed connection.
#[test]
fn bad_requests_get_an_answer() {
    let srv = Server::start("badreq", &[]);
    let socket = srv.dir.join("kvistdb.sock");
    for (request, problem) in [
        (b"nonsense\n".to_vec(), "invalid request"),
        (b"\"\xff\"\n".to_vec(), "not UTF-8"),
        (vec![b'x'; 1 << 20], "longer than"),
    ] {
        let mut stream = UnixStream::connect(&socket).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(20)))
            .unwrap();
        stream.write_all(&request).unwrap();
        let mut answer = String::new();
        BufReader::new(stream).read_line(&mut answer).unwrap();
        assert!(answer.contains(problem), "{problem}: {answer:?}");
    }
}

/// What `kvistdb branch` prints when its standard output is a terminal.
fn on_terminal(srv: &Server, args: &[&str]) -> String {
    let (mut ours, mut theirs) = (-1, -1);
    let none = std::ptr::null_mut();
    // SAFETY: both descriptors are valid to write to, and the other arguments may be null.
    let made = unsafe { libc::openpty(&mut ours, &mut theirs, none, none.cast(), none.cast()) };
    assert_eq!(made, 0, "{}", std::io::Error::last_os_error());
    // SAFETY: `openpty` just opened them, and nothing else has them.
    let (ours, theirs) = unsafe { (OwnedFd::from_raw_fd(ours), OwnedFd::from_raw_fd(theirs)) };
    let mut child = Command::new(BIN)
        .arg("branch")
        .args(args)
        .arg("--data-dir")
        .arg(&srv.dir)
        .stdout(theirs)
        .spawn()
        .unwrap();
    let mut out = Vec::new();
    // Linux ends with an error instead of an empty read once the other side is closed.
    let _ = std::fs::File::from(ours).read_to_end(&mut out);
    assert!(child.wait().unwrap().success(), "{args:?}");
    String::from_utf8(out).unwrap().replace("\r\n", "\n")
}

#[test]
fn list_is_a_table_only_on_a_terminal() {
    let srv = Server::start("list-tty", &[]);
    srv.branch(&["create", "agent_1", "--ttl", "90m"]);

    let table = on_terminal(&srv, &["list"]);
    let rows: Vec<Vec<&str>> = (table.lines())
        .map(|line| line.split_whitespace().collect())
        .collect();
    assert_eq!(rows.len(), 3, "{table}");
    assert_eq!(rows[0], ["NAME", "EXPIRES", "PROTECTED"]);
    assert_eq!(rows[1][..3], ["agent_1", "in", "1h"], "{table}");
    assert_eq!(rows[1].last(), Some(&"no"));
    assert_eq!(rows[2], ["main", "never", "yes"]);

    // Scripts get the bare names, byte for byte, and JSON does not depend on the terminal.
    let piped = srv.try_branch(&["list"]);
    assert_eq!(piped.stdout, b"agent_1\nmain\n");
    let json = srv.try_branch(&["list", "--json"]);
    assert_eq!(
        on_terminal(&srv, &["list", "--json"]),
        String::from_utf8(json.stdout).unwrap()
    );
}
