//! What the server says about itself and its settings, and values in binary, compared with what
//! PostgreSQL 18 sends.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use kvist_store::{KvistStore, SimIo, StoreConfig, SystemClock};
use kvist_wire::PgWireServer;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

const V3_0: u32 = 3 << 16;
const V3_2: u32 = V3_0 + 2;

struct Server {
    port: u16,
    _stop: watch::Sender<bool>,
}

async fn start() -> Server {
    let store = KvistStore::open_with_io(
        Arc::new(SimIo::new()),
        Arc::new(SimIo::new()),
        Arc::new(SystemClock),
        StoreConfig::default(),
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (stop, mut stopped) = watch::channel(false);
    let server = PgWireServer::new(store);
    tokio::spawn(async move { server.serve_listener(listener, &mut stopped).await });
    Server { port, _stop: stop }
}

type Message = (u8, Vec<u8>);

struct Client {
    stream: TcpStream,
    /// The settings it was told, with their latest values.
    settings: BTreeMap<String, String>,
}

fn strings(body: &[u8]) -> Vec<String> {
    (body.split(|&b| b == 0))
        .map(|s| String::from_utf8(s.to_vec()).unwrap())
        .collect()
}

/// SQLSTATE and message.
fn error(body: &[u8]) -> (String, String) {
    let fields = strings(body);
    let field = |kind: char| {
        let found = fields.iter().find_map(|f| f.strip_prefix(kind));
        found.unwrap_or_default().to_string()
    };
    (field('C'), field('M'))
}

fn int(bytes: &[u8]) -> i32 {
    i32::from_be_bytes(bytes[..4].try_into().unwrap())
}

fn sized(bytes: &[u8]) -> Vec<u8> {
    [&(bytes.len() as i32).to_be_bytes()[..], bytes].concat()
}

/// The fields of a DataRow.
fn fields(row: &[u8]) -> Vec<Option<Vec<u8>>> {
    let mut rest = &row[2..];
    let mut out = Vec::new();
    while !rest.is_empty() {
        let len = int(rest);
        rest = &rest[4..];
        out.push(usize::try_from(len).ok().map(|len| {
            let (field, after) = rest.split_at(len);
            rest = after;
            field.to_vec()
        }));
    }
    out
}

impl Server {
    /// Send a startup packet, and read up to the end of the login or of the connection.
    async fn startup(&self, version: u32, params: &[(&str, &str)]) -> (Client, Vec<Message>) {
        let mut body = version.to_be_bytes().to_vec();
        for (name, value) in [("user", "postgres")].iter().chain(params) {
            body.extend(format!("{name}\0{value}\0").as_bytes());
        }
        body.push(0);
        let mut stream = TcpStream::connect(("127.0.0.1", self.port)).await.unwrap();
        let packet = [&(body.len() as u32 + 4).to_be_bytes()[..], &body].concat();
        stream.write_all(&packet).await.unwrap();
        let settings = BTreeMap::new();
        let mut client = Client { stream, settings };
        let messages = client.ready().await;
        (client, messages)
    }

    async fn connect(&self, params: &[(&str, &str)]) -> Client {
        let (client, messages) = self.startup(V3_0, params).await;
        assert_eq!(messages.last().unwrap().0, b'Z', "{params:?}: {messages:?}");
        client
    }

    /// The error that a client gets instead of a session.
    async fn refused(&self, params: &[(&str, &str)]) -> (String, String) {
        let (_, messages) = self.startup(V3_0, params).await;
        let [(b'E', body)] = &messages[..] else {
            panic!("{params:?}: {messages:?}");
        };
        assert!(body.starts_with(b"SFATAL\0VFATAL\0"), "{params:?}");
        error(body)
    }
}

impl Client {
    /// All messages up to ReadyForQuery, or up to the end of the connection.
    async fn ready(&mut self) -> Vec<Message> {
        let mut messages = Vec::new();
        loop {
            let read = async {
                let kind = self.stream.read_u8().await.ok()?;
                let len = self.stream.read_u32().await.ok()? as usize;
                let mut body = vec![0; len - 4];
                self.stream.read_exact(&mut body).await.ok()?;
                Some((kind, body))
            };
            let read = tokio::time::timeout(Duration::from_secs(20), read);
            let Some((kind, body)) = read.await.expect("no answer") else {
                return messages;
            };
            if kind == b'S' {
                let [name, value, _] = &strings(&body)[..] else {
                    panic!("{body:?}");
                };
                self.settings.insert(name.clone(), value.clone());
            }
            messages.push((kind, body));
            if kind == b'Z' {
                return messages;
            }
        }
    }

    async fn send(&mut self, kind: u8, body: &[u8]) {
        let message = [&[kind][..], &(body.len() as u32 + 4).to_be_bytes(), body].concat();
        self.stream.write_all(&message).await.unwrap();
    }

    async fn query(&mut self, sql: &str) -> Vec<Message> {
        self.send(b'Q', format!("{sql}\0").as_bytes()).await;
        self.ready().await
    }

    async fn run(&mut self, sql: &str) {
        let messages = self.query(sql).await;
        let failed = messages.iter().find(|m| m.0 == b'E');
        assert!(failed.is_none(), "{sql}: {:?}", failed.map(|m| error(&m.1)));
    }

    /// The first field of the first row.
    async fn show(&mut self, sql: &str) -> String {
        let messages = self.query(sql).await;
        let row = messages.iter().find(|m| m.0 == b'D');
        let row = row.unwrap_or_else(|| panic!("{sql}: {messages:?}"));
        String::from_utf8(fields(&row.1)[0].clone().unwrap()).unwrap()
    }

    /// The settings that the client is told about after `sql`.
    async fn reported(&mut self, sql: &str) -> Vec<(String, String)> {
        let messages = self.query(sql).await;
        let ready = messages.iter().position(|m| m.0 == b'Z').unwrap();
        assert_eq!(ready, messages.len() - 1);
        let told = messages.iter().filter(|m| m.0 == b'S');
        told.map(|m| {
            let mut s = strings(&m.1).into_iter();
            (s.next().unwrap(), s.next().unwrap())
        })
        .collect()
    }

    /// Prepare, describe, bind and execute a statement, with parameters and results in binary.
    /// `oids` are the types that the client gives, if any.
    async fn extended(&mut self, sql: &str, oids: &[i32], params: &[&[u8]]) -> Vec<Message> {
        self.extended_as(1, sql, oids, params).await
    }

    /// The same with parameters and results in this format.
    async fn extended_as(
        &mut self,
        format: u8,
        sql: &str,
        oids: &[i32],
        params: &[&[u8]],
    ) -> Vec<Message> {
        let mut parse = format!("\0{sql}\0").into_bytes();
        parse.extend((oids.len() as u16).to_be_bytes());
        parse.extend(oids.iter().flat_map(|oid| oid.to_be_bytes()));
        let mut bind = vec![0, 0, 0, 1, 0, format];
        bind.extend((params.len() as u16).to_be_bytes());
        bind.extend(params.iter().flat_map(|param| sized(param)));
        bind.extend([0, 1, 0, format]);
        for (kind, body) in [
            (b'P', &parse[..]),
            (b'D', b"S\0"),
            (b'B', &bind),
            (b'E', b"\0\0\0\0\0"),
            (b'S', b""),
        ] {
            self.send(kind, body).await;
        }
        self.ready().await
    }

    /// The first field of the only row.
    async fn binary(&mut self, sql: &str, params: &[&[u8]]) -> Vec<u8> {
        let messages = self.extended(sql, &[], params).await;
        match messages.iter().find(|m| matches!(m.0, b'D' | b'E')) {
            Some((b'D', row)) => fields(row)[0].clone().unwrap(),
            Some((_, body)) => panic!("{sql}: {:?}", error(body)),
            None => panic!("{sql}: {messages:?}"),
        }
    }

    /// The SQLSTATE and message for a statement that fails.
    async fn fails(&mut self, sql: &str, params: &[&[u8]]) -> (String, String) {
        let messages = self.extended(sql, &[], params).await;
        let failed = messages.iter().find(|m| m.0 == b'E');
        error(&failed.unwrap_or_else(|| panic!("{sql}: {messages:?}")).1)
    }
}

fn kinds(messages: &[Message]) -> String {
    messages.iter().map(|m| m.0 as char).collect()
}

fn pairs(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
    let owned = |(a, b): &(&str, &str)| (a.to_string(), b.to_string());
    pairs.iter().map(owned).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_settings_are_in_force() {
    let server = start().await;
    for (params, name, value) in [
        // Case does not matter, and neither does `-` instead of `_`.
        (&[("DATESTYLE", "iso")][..], "DateStyle", "ISO, MDY"),
        (
            &[("TimeZone", "europe/stockholm")],
            "TimeZone",
            "Europe/Stockholm",
        ),
        (&[("client_encoding", "'utf-8'")], "client_encoding", "UTF8"),
        (&[("extra_float_digits", "2")], "extra_float_digits", "2"),
        (
            &[("IntervalStyle", "postgres")],
            "IntervalStyle",
            "postgres",
        ),
        (&[("work_mem", "64MB")], "work_mem", "64MB"),
        (&[("app.tenant", "7")], "app.tenant", "7"),
        (&[("options", "-c search_path=a,b")], "search_path", "a,b"),
        (&[("options", "--search-path=a")], "search_path", "a"),
        (
            &[("options", "-cstatement_timeout=7s")],
            "statement_timeout",
            "7s",
        ),
        (
            &[(
                "options",
                r"-c default_transaction_isolation=repeatable\ read",
            )],
            "default_transaction_isolation",
            "repeatable read",
        ),
        // Those in `options` come first, wherever they are.
        (
            &[
                ("application_name", "b"),
                ("options", "-c application_name=a"),
            ],
            "application_name",
            "b",
        ),
        (
            &[("replication", "false"), ("work_mem", "1MB")],
            "work_mem",
            "1MB",
        ),
    ] {
        let mut c = server.connect(params).await;
        assert_eq!(c.show(&format!("SHOW {name}")).await, value, "{params:?}");
        // It is what the session goes back to.
        c.run("SELECT set_config('application_name', 'x', false)")
            .await;
        c.run("RESET ALL").await;
        assert_eq!(c.show(&format!("SHOW {name}")).await, value, "{params:?}");
    }

    let read_only = [("options", "-c default_transaction_read_only=on")];
    let mut c = server.connect(&read_only).await;
    let messages = c.query("CREATE TABLE t (a int)").await;
    assert_eq!(error(&messages[0].1).0, "25006");
    assert_eq!(c.settings["default_transaction_read_only"], "on");
}

/// The codes and messages are those of PostgreSQL, except for `0A000`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_settings_that_cannot_be_are_refused() {
    let server = start().await;
    for (params, code, message) in [
        (
            &[("foo", "1")][..],
            "42704",
            r#"unrecognized configuration parameter "foo""#,
        ),
        (
            &[("options", "-c statement_timeout=5 -c foo=1")],
            "42704",
            r#"unrecognized configuration parameter "foo""#,
        ),
        (&[("options", "-c foo")], "42601", "-c foo requires a value"),
        (
            &[("options", "bogus")],
            "42601",
            "invalid command-line argument for server process: bogus",
        ),
        (
            &[("TimeZone", "Mars/Base")],
            "22023",
            r#"invalid value for parameter "TimeZone": "Mars/Base""#,
        ),
        (
            &[("options", "--DateStyle=nonsense")],
            "22023",
            r#"invalid value for parameter "DateStyle": "nonsense""#,
        ),
        (
            &[("default_transaction_read_only", "maybe")],
            "22023",
            r#"parameter "default_transaction_read_only" requires a Boolean value"#,
        ),
        (
            &[("server_version", "9")],
            "55P02",
            r#"parameter "server_version" cannot be changed"#,
        ),
        (
            &[("DateStyle", "German")],
            "0A000",
            r#"parameter "DateStyle" cannot be "German" here"#,
        ),
        (
            &[("IntervalStyle", "iso_8601")],
            "0A000",
            r#"parameter "IntervalStyle" cannot be "iso_8601" here"#,
        ),
        (
            &[("bytea_output", "escape")],
            "0A000",
            r#"parameter "bytea_output" cannot be "escape" here"#,
        ),
        (
            &[("client_encoding", "LATIN1")],
            "0A000",
            r#"parameter "client_encoding" cannot be "LATIN1" here"#,
        ),
        (
            &[("options", "-c work_mem=foo")],
            "22023",
            r#"invalid value for parameter "work_mem": "foo""#,
        ),
        (
            &[("jit", "maybe")],
            "22023",
            r#"parameter "jit" requires a Boolean value"#,
        ),
        (
            &[("idle_session_timeout", "5s")],
            "0A000",
            r#"parameter "idle_session_timeout" is not supported"#,
        ),
        (
            &[("replication", "database")],
            "0A000",
            "replication connections are not supported",
        ),
    ] {
        let refused = server.refused(params).await;
        assert_eq!(refused, (code.into(), message.into()), "{params:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn newer_minor_versions_are_negotiated_down() {
    let server = start().await;
    for (version, params, unknown) in [
        (V3_2, &[][..], &b"\0\0\0\0"[..]),
        (V3_0 + 9999, &[], b"\0\0\0\0"),
        (V3_2, &[("_pq_.x", "1")], b"\0\0\0\x01_pq_.x\0"),
        (V3_0, &[("_pq_.x", "1")], b"\0\0\0\x01_pq_.x\0"),
    ] {
        let (_, messages) = server.startup(version, params).await;
        // The whole version, 3.0, as libpq expects it.
        assert_eq!(messages[0], (b'v', [b"\0\x03\0\0", unknown].concat()));
        assert_eq!(messages.last().unwrap().0, b'Z', "{version:x}");
    }
    let (_, messages) = server.startup(V3_0, &[]).await;
    assert_eq!(messages[0].0, b'R');
    for version in [2 << 16, 4 << 16] {
        let (_, messages) = server.startup(version, &[]).await;
        assert_eq!(kinds(&messages), "E");
        assert_eq!(error(&messages[0].1).0, "0A000");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn clients_hear_of_every_change_of_a_reported_setting() {
    let server = start().await;
    let mut c = server.connect(&[("application_name", "first")]).await;
    let told = pairs(&[
        ("DateStyle", "ISO, MDY"),
        ("IntervalStyle", "postgres"),
        ("TimeZone", "UTC"),
        ("application_name", "first"),
        ("client_encoding", "UTF8"),
        ("default_transaction_read_only", "off"),
        ("in_hot_standby", "off"),
        ("integer_datetimes", "on"),
        ("is_superuser", "on"),
        ("kvist.branch", "main"),
        ("search_path", "public"),
        ("server_encoding", "UTF8"),
        ("server_version", "17.0 (KvistDB)"),
        ("session_authorization", "postgres"),
        ("standard_conforming_strings", "on"),
    ]);
    assert_eq!(c.settings, told.into_iter().collect());

    for (sql, told) in [
        (
            "SET application_name = 'x'",
            &[("application_name", "x")][..],
        ),
        ("SET application_name = 'x'", &[]),
        ("SET statement_timeout = 5000", &[]),
        (
            "SET TimeZone = 'europe/stockholm'",
            &[("TimeZone", "Europe/Stockholm")],
        ),
        ("SET TIME ZONE 'UTC'", &[("TimeZone", "UTC")]),
        ("SET search_path = a, b", &[("search_path", "a, b")]),
        (
            "SELECT set_config('search_path', 'c', false)",
            &[("search_path", "c")],
        ),
        (
            "SET default_transaction_read_only = on",
            &[("default_transaction_read_only", "on")],
        ),
        (
            "SET default_transaction_read_only = off",
            &[("default_transaction_read_only", "off")],
        ),
        // Only once the client may send something again, and only what is left of it.
        (
            "SET application_name = 'y'; SET application_name = 'x'",
            &[],
        ),
        ("SET application_name = 'y'; SELECT 1/0", &[]),
        (
            "BEGIN; SET LOCAL application_name = 'z'",
            &[("application_name", "z")],
        ),
        ("COMMIT", &[("application_name", "x")]),
        (
            "BEGIN; SET application_name = 'z'",
            &[("application_name", "z")],
        ),
        ("ROLLBACK", &[("application_name", "x")]),
        (
            "BEGIN; SAVEPOINT s; SET application_name = 'z'",
            &[("application_name", "z")],
        ),
        ("ROLLBACK TO s", &[("application_name", "x")]),
        ("COMMIT", &[]),
        (
            "CREATE FUNCTION public.rename(name text) RETURNS void LANGUAGE plpgsql AS
             'BEGIN PERFORM set_config(''application_name'', name, false); END'",
            &[],
        ),
        ("SELECT public.rename('f')", &[("application_name", "f")]),
        ("SELECT public.rename('g'), 1/0", &[]),
        (
            "SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY",
            &[("default_transaction_read_only", "on")],
        ),
        (
            "RESET ALL",
            &[
                ("application_name", "first"),
                ("default_transaction_read_only", "off"),
                ("search_path", "public"),
            ],
        ),
        ("SET search_path = c", &[("search_path", "c")]),
        // Rails asks every connection for another one.
        ("SET intervalstyle = iso_8601", &[]),
        ("RESET TIME ZONE", &[]),
        (
            "SET application_name = 'x'; SET TIME ZONE 'zulu'",
            &[("application_name", "x"), ("TimeZone", "Zulu")],
        ),
        ("RESET TIME ZONE", &[("TimeZone", "UTC")]),
        ("RESET application_name", &[("application_name", "first")]),
        ("SET DateStyle = 'nonsense'", &[]),
        ("SET application_name = 'x'", &[("application_name", "x")]),
        (
            "DISCARD ALL",
            &[("application_name", "first"), ("search_path", "public")],
        ),
    ] {
        assert_eq!(c.reported(sql).await, pairs(told), "{sql}");
    }

    let warned = c.query("SET intervalstyle = iso_8601").await;
    assert_eq!(kinds(&warned), "NCZ");
    assert_eq!(c.show("SHOW intervalstyle").await, "postgres");

    // Drivers can use the extended protocol for it.
    let messages = c.extended("SET application_name = 'x'", &[], &[]).await;
    assert_eq!(kinds(&messages), "1tn2CSZ");
}

/// The first column of all rows, as text.
fn first_values(messages: &[Message]) -> Vec<String> {
    let rows = messages.iter().filter(|m| m.0 == b'D');
    rows.map(|m| String::from_utf8(fields(&m.1)[0].clone().unwrap()).unwrap())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn times_are_in_the_time_zone_of_the_session() {
    let server = start().await;
    for params in [
        [("TimeZone", "Europe/Stockholm")],
        [("options", "-c TimeZone=Europe/Stockholm")],
    ] {
        let mut c = server.connect(&params).await;
        c.run("DROP TABLE IF EXISTS t, u; CREATE TABLE t (id int PRIMARY KEY, z timestamptz);")
            .await;
        // Text parameters are read in the zone, too.
        let insert = "INSERT INTO t VALUES (1, $1::timestamptz) RETURNING z";
        let noon = &b"2026-07-01 12:00"[..];
        let messages = c.extended_as(0, insert, &[], &[noon]).await;
        assert_eq!(first_values(&messages), ["2026-07-01 12:00:00+02"]);

        // Tables with and without a fast path, and what was planned for another zone.
        let by_key = "SELECT z FROM t WHERE id = 1";
        for (zone, at, epoch) in [
            ("Europe/Stockholm", "2026-07-01 12:00:00+02", "1782900000"),
            ("America/New_York", "2026-07-01 06:00:00-04", "1782921600"),
            ("UTC", "2026-07-01 10:00:00+00", "1782907200"),
        ] {
            c.run(&format!("SET TimeZone = '{zone}'")).await;
            assert_eq!(first_values(&c.query(by_key).await), [at]);
            assert_eq!(
                first_values(&c.extended_as(0, by_key, &[], &[]).await),
                [at]
            );
            assert_eq!(first_values(&c.query("SELECT z FROM t").await), [at]);
            let sql = "SELECT extract(epoch FROM '2026-07-01 12:00:00'::timestamptz)::int";
            assert_eq!(
                first_values(&c.extended_as(0, sql, &[], &[]).await),
                [epoch]
            );
            let sql = "SELECT extract(epoch FROM $1::timestamptz)::int";
            assert_eq!(
                first_values(&c.extended_as(0, sql, &[], &[noon]).await),
                [epoch]
            );
        }

        c.run("RESET TimeZone").await;
        c.run("CREATE TABLE u (id int, l timestamp, z timestamptz)")
            .await;
        for _ in 0..3 {
            let insert = "INSERT INTO u VALUES ($1, now(), now())";
            c.extended_as(0, insert, &[], &[b"1"]).await;
        }
        c.run("INSERT INTO u VALUES (1, now(), now())").await;
        let same = "SELECT count(*) FROM u WHERE l = z AND l::text || '+0' || extract(timezone_hour FROM z) = z::text";
        assert_eq!(first_values(&c.query(same).await), ["4"]);
        c.run("DISCARD ALL").await;
        assert_eq!(c.show("SHOW TimeZone").await, "Europe/Stockholm");
    }
}

/// The rows of a large result are read and sent in parts, with other statements in between.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn all_parts_of_a_result_have_the_same_time_zone() {
    let server = start().await;
    let mut c = server.connect(&[("TimeZone", "Asia/Tokyo")]).await;
    c.run("CREATE TABLE t (id int PRIMARY KEY, z timestamptz, pad text)")
        .await;
    c.run(
        "INSERT INTO t SELECT i, '2026-07-01 08:00', repeat('x', 100)
         FROM generate_series(1, 20000) i",
    )
    .await;
    for sql in [
        "SELECT z, pad FROM t",
        "SELECT z::text, pad FROM t",
        "SELECT to_char(z, 'YYYY-MM-DD HH24:MI:SSOF'), pad FROM t",
    ] {
        let values = first_values(&c.query(sql).await);
        assert_eq!(values.len(), 20_000);
        assert!(values.iter().all(|v| v == "2026-07-01 08:00:00+09"));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_without_columns_are_described() {
    let server = start().await;
    let mut c = server.connect(&[]).await;
    c.run("CREATE TABLE t (a int); INSERT INTO t VALUES (1), (2)")
        .await;
    let none = b"\0\0".to_vec();
    let with_cte = "WITH x AS (INSERT INTO t VALUES (3) RETURNING a) SELECT FROM x";
    for (sql, rows) in [
        ("SELECT FROM t", "DD"),
        ("SELECT FROM t WHERE a > 5", ""),
        ("SELECT", "D"),
        (with_cte, "D"),
    ] {
        let messages = c.query(sql).await;
        assert_eq!(kinds(&messages), format!("T{rows}CZ"), "{sql}");
        assert!((messages.iter()).all(|m| !matches!(m.0, b'T' | b'D') || m.1 == none));
        let messages = c.extended(sql, &[], &[]).await;
        assert_eq!(kinds(&messages), format!("1tT2{rows}CZ"), "{sql}");
        assert!((messages.iter()).all(|m| !matches!(m.0, b'T' | b'D') || m.1 == none));
    }
    for sql in [
        "INSERT INTO t VALUES (3)",
        "CREATE TABLE u (a int)",
        "SET application_name = ''",
    ] {
        let messages = c.extended(sql, &[], &[]).await;
        assert_eq!(kinds(&messages), "1tn2CZ", "{sql}");
    }

    // It has a result, so a failed transaction does not describe it.
    c.run("BEGIN").await;
    c.send(b'P', b"s\0SELECT FROM t\0\0\0").await;
    c.send(b'S', b"").await;
    c.ready().await;
    c.query("SELECT 1/0").await;
    c.send(b'D', b"Ss\0").await;
    c.send(b'S', b"").await;
    assert_eq!(error(&c.ready().await[0].1).0, "25P02");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn oids_have_no_sign() {
    let server = start().await;
    let mut c = server.connect(&[]).await;
    let most = u32::MAX.to_be_bytes();
    for oids in [&[][..], &[26]] {
        let messages = c.extended("SELECT $1::oid", oids, &[&most]).await;
        assert_eq!(kinds(&messages), "1tT2DCZ");
        assert_eq!(
            messages[1].1, b"\0\x01\0\0\0\x1a",
            "the parameter is an oid"
        );
        // Name, table, column, type, size, modifier, format.
        assert_eq!(
            messages[2].1[2..],
            *b"oid\0\0\0\0\0\0\0\0\0\0\x1a\0\x04\xff\xff\xff\xff\0\0"
        );
        assert_eq!(fields(&messages[4].1), [Some(most.to_vec())]);
    }
    for (sql, expected) in [
        ("SELECT $1::oid::text", "4294967295"),
        ("SELECT ($1::oid = 4294967295::oid)::text", "true"),
        ("SELECT ($1::oid > 5::oid)::text", "true"),
        ("SELECT ($1::oid::int8 + 1)::text", "4294967296"),
        ("SELECT ($1::oid = (-1)::oid)::text", "true"),
    ] {
        let text = c.binary(sql, &[&most]).await;
        assert_eq!(String::from_utf8(text).unwrap(), expected, "{sql}");
    }
    assert_eq!(c.show("SELECT 4294967295::oid").await, "4294967295");
    let (code, message) = c.fails("SELECT 4294967296::oid", &[]).await;
    assert_eq!(
        (code.as_str(), message.as_str()),
        ("22003", "OID out of range")
    );

    c.run("CREATE TABLE o (id oid PRIMARY KEY)").await;
    let insert = "INSERT INTO o VALUES ($1) RETURNING id";
    assert_eq!(c.binary(insert, &[&most]).await, most);
    assert_eq!(
        c.binary("SELECT id FROM o WHERE id = $1", &[&most]).await,
        most
    );

    // {4294967295}
    let array = [1, 0, 26, 1, 1, 4, -1].map(i32::to_be_bytes).concat();
    assert_eq!(c.binary("SELECT $1::oid[]", &[&array]).await, array);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn binary_rows_can_be_sent_back() {
    let server = start().await;
    let mut c = server.connect(&[]).await;
    c.run(
        "CREATE TYPE mood AS ENUM ('ok', 'sad');
         CREATE TYPE pair AS (a int, b text);
         CREATE TYPE nested AS (p pair, ps pair[], m mood, n numeric(6, 2), at timestamptz, j jsonb);
         CREATE TYPE with_tsvector AS (v tsvector);
         CREATE TYPE others AS (e vector(3), es vector(2)[], g geometry(Point, 4326), gs geometry[],
                                ms mood[], c varchar(3), cs varchar[], o oid, u uuid);
         CREATE TABLE t (p pair, ps pair[])",
    )
    .await;
    for (value, ty, text) in [
        ("ROW(1, 'x')", "pair", "(1,x)"),
        ("ROW(NULL, '')", "pair", r#"(,"")"#),
        ("ROW(-7, 'å, \"b\"')", "pair", r#"(-7,"å, ""b""")"#),
        (
            "ARRAY[ROW(1, 'x')::pair, NULL]",
            "pair[]",
            r#"{"(1,x)",NULL}"#,
        ),
        ("ARRAY[]", "pair[]", "{}"),
        (
            "ROW(ROW(1, 'x'), ARRAY[ROW(2, NULL)::pair], 'sad', 1.5, '2024-01-02 03:04:05+00', '[1]')",
            "nested",
            r#"("(1,x)","{""(2,)""}",sad,1.50,"2024-01-02 03:04:05+00",[1])"#,
        ),
        (
            "ROW('[1,2,3]', ARRAY['[1,2]'::vector], 'SRID=4326;POINT(1 2)', \
             ARRAY['POINT(1 2)'::geometry], ARRAY['ok'], 'abc', ARRAY['x', NULL], 4294967295, \
             '00000000-0000-0000-0000-000000000001')",
            "others",
            "",
        ),
    ] {
        let sent = c.binary(&format!("SELECT {value}::{ty}"), &[]).await;
        let back = c.binary(&format!("SELECT $1::{ty}"), &[&sent]).await;
        assert_eq!(back, sent, "{value}");
        let back = c.binary(&format!("SELECT $1::{ty}::text"), &[&sent]).await;
        if !text.is_empty() {
            assert_eq!(String::from_utf8(back).unwrap(), text, "{value}");
        }
    }

    // What `record_send` of PostgreSQL has for `ROW(1, 'x')::pair`.
    let pair = [
        &[2, 23, 4, 1, 25, 1].map(i32::to_be_bytes).concat()[..],
        b"x",
    ]
    .concat();
    assert_eq!(c.binary("SELECT ROW(1, 'x')::pair", &[]).await, pair);
    assert_eq!(c.binary("SELECT ($1::pair).b", &[&pair]).await, b"x");
    let insert = "INSERT INTO t (p) VALUES ($1) RETURNING (p).b";
    assert_eq!(c.binary(insert, &[&pair]).await, b"x");
    // The client can also say which type it is.
    let oid = c.show("SELECT 'pair'::regtype::oid").await.parse().unwrap();
    let messages = c.extended("SELECT $1", &[oid], &[&pair]).await;
    assert_eq!(kinds(&messages), "1tT2DCZ", "{messages:?}");
    assert_eq!(fields(&messages[4].1), [Some(pair.clone())]);

    let ints = |ints: &[i32]| -> Vec<u8> { ints.iter().flat_map(|n| n.to_be_bytes()).collect() };
    let vector = [&ints(&[1, 3614, 4])[..], &ints(&[0])].concat();
    for (ty, raw, code) in [
        ("pair", ints(&[1, 23, 4, 1]), "42804"),
        ("pair", ints(&[3, 23, -1, 25, -1, 25, -1]), "42804"),
        ("pair", ints(&[2, 20, -1, 25, -1]), "42804"),
        ("pair", ints(&[2, 23, -1, 25, 9]), "08P01"),
        ("pair", ints(&[2, 23, -1, 25, -2]), "22P03"),
        ("pair", ints(&[2, 23, -1, 25, -1, 0]), "22P03"),
        ("pair", ints(&[-1]), "42804"),
        ("pair", Vec::new(), "08P01"),
        ("with_tsvector", vector, "0A000"),
    ] {
        let failed = c.fails(&format!("SELECT $1::{ty}"), &[&raw]).await;
        assert_eq!(failed.0, code, "{ty} {raw:?}: {}", failed.1);
    }
    // Nobody knows what is in a `record`.
    let messages = c.extended("SELECT $1", &[2249], &[&ints(&[0])]).await;
    let failed = messages.iter().find(|m| m.0 == b'E').unwrap();
    assert_eq!(error(&failed.1).0, "0A000");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn items_of_binary_arrays_are_encoded_like_single_values() {
    let server = start().await;
    let mut c = server.connect(&[]).await;
    for (item, oid) in [
        ("'a:1 b'::tsvector", 3614),
        ("'a & !b'::tsquery", 3615),
        ("'5'::oid", 26),
        ("'2024-01-02'::date", 1082),
        ("1.5::numeric", 1700),
    ] {
        let single = c.binary(&format!("SELECT {item}"), &[]).await;
        let array = c.binary(&format!("SELECT ARRAY[{item}, NULL]"), &[]).await;
        let header = [1, 1, oid, 2, 1].map(i32::to_be_bytes).concat();
        let expected = [&header, &sized(&single)[..], &[0xff; 4]].concat();
        assert_eq!(array, expected, "{item}");
    }
    // `tsvector_send`: how many words, and each with its positions.
    let vector = c.binary("SELECT 'a:1 b'::tsvector", &[]).await;
    assert_eq!(vector, b"\0\0\0\x02a\0\0\x01\0\x01b\0\0\0");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn binary_infinity_is_the_first_or_last_number() {
    let server = start().await;
    let mut c = server.connect(&[]).await;
    let day = |n: i32| n.to_be_bytes().to_vec();
    let us = |n: i64| n.to_be_bytes().to_vec();
    for (raw, ty, text) in [
        (day(i32::MAX), "date", "infinity"),
        (day(i32::MIN), "date", "-infinity"),
        (us(i64::MAX), "timestamp", "infinity"),
        (us(i64::MIN), "timestamptz", "-infinity"),
    ] {
        assert_eq!(c.show(&format!("SELECT '{text}'::{ty}")).await, text);
        assert_eq!(c.binary(&format!("SELECT '{text}'::{ty}"), &[]).await, raw);
        let back = c.binary(&format!("SELECT $1::{ty}"), &[&raw]).await;
        assert_eq!(back, raw, "{text} {ty}");
    }
    for (raw, ty) in [
        (day(i32::MAX - 1), "date"),
        (us(i64::MAX - 1), "timestamp"),
        (us(i64::MIN + 1), "timestamptz"),
    ] {
        let failed = c.fails(&format!("SELECT $1::{ty}"), &[&raw]).await;
        assert_eq!(failed.0, "22008", "{ty}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn binary_arrays_say_the_type_of_their_items() {
    let server = start().await;
    let mut c = server.connect(&[]).await;
    c.run(
        "CREATE TYPE mood AS ENUM ('sad', 'ok');
         CREATE TABLE t (id int PRIMARY KEY, ms mood[], vs varchar(5)[]);
         INSERT INTO t VALUES (1, '{ok}', '{a}')",
    )
    .await;
    let mood = c.show("SELECT 'mood'::regtype::oid").await.parse().unwrap();
    for (column, oid, text) in [("ms", mood, "ok"), ("vs", 1043, "a")] {
        let header = [1, 0, oid, 1, 1].map(i32::to_be_bytes).concat();
        let array = [header, sized(text.as_bytes())].concat();
        // The second one goes past the general executor.
        for sql in [
            format!("SELECT {column} FROM t"),
            format!("SELECT {column} FROM t WHERE id = $1"),
        ] {
            let one = 1i32.to_be_bytes();
            let params: &[&[u8]] = if sql.contains('$') { &[&one] } else { &[] };
            assert_eq!(c.binary(&sql, params).await, array, "{sql}");
        }
    }
}

/// `int2vector` and `oidvector` are arrays that count from 0.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn binary_catalog_vectors_count_from_zero() {
    let server = start().await;
    let mut c = server.connect(&[]).await;
    c.run("CREATE TABLE t (a int, b int); CREATE INDEX i ON t (b, a)")
        .await;
    let head = |item: i32| [1, 0, item, 2, 0].map(i32::to_be_bytes).concat();
    let indkey = [
        head(21),
        sized(&2i16.to_be_bytes()),
        sized(&1i16.to_be_bytes()),
    ]
    .concat();
    let class = sized(&1978i32.to_be_bytes());
    let indclass = [head(26), class.clone(), class].concat();
    for (column, raw) in [("indkey", indkey), ("indclass", indclass)] {
        let sql = format!("SELECT {column} FROM pg_index WHERE indexrelid = 'i'::regclass");
        assert_eq!(c.binary(&sql, &[]).await, raw, "{column}");
    }
}

/// SQL-level `PREPARE` and wire-level `Parse`/`Bind`/`Describe`/`Close` share one statement namespace.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sql_prepare_and_wire_protocol_share_namespace() {
    let server = start().await;
    let mut c = server.connect(&[]).await;
    c.run("CREATE TABLE items (id int PRIMARY KEY, label text); INSERT INTO items VALUES (1, 'one'), (2, 'two');")
        .await;

    // 1. SQL PREPARE -> wire Describe + Bind + Execute
    c.run("PREPARE p_sql (int) AS SELECT label FROM items WHERE id = $1")
        .await;

    // Wire Describe('S', "p_sql")
    c.send(b'D', b"Sp_sql\0").await;
    c.send(b'S', &[]).await;
    let desc = c.ready().await;
    assert!(
        desc.iter().any(|m| m.0 == b't') && desc.iter().any(|m| m.0 == b'T'),
        "expected ParameterDescription + RowDescription: {desc:?}"
    );

    // Wire Bind("", "p_sql", ["2"]) + Execute("", 0)
    let mut bind = b"\0p_sql\0".to_vec();
    bind.extend(0i16.to_be_bytes()); // 0 param formats (default text)
    bind.extend(1i16.to_be_bytes()); // 1 param
    bind.extend(1i32.to_be_bytes()); // len 1
    bind.extend(b"2");
    bind.extend(0i16.to_be_bytes()); // 0 result formats (default text)
    c.send(b'B', &bind).await;
    c.send(b'E', b"\0\0\0\0\0").await;
    c.send(b'S', &[]).await;
    let exec = c.ready().await;
    assert_eq!(first_values(&exec), ["two"]);

    // 2. Wire Parse("p_wire", ...) -> SQL EXECUTE + pg_prepared_statements + DEALLOCATE
    let mut parse = b"p_wire\0SELECT id FROM items WHERE label = $1\0".to_vec();
    parse.extend(0i16.to_be_bytes());
    c.send(b'P', &parse).await;
    c.send(b'S', &[]).await;
    let parsed = c.ready().await;
    assert!(parsed.iter().any(|m| m.0 == b'1'), "{parsed:?}");

    assert_eq!(c.show("EXECUTE p_wire('one')").await, "1");
    assert_eq!(
        c.show("SELECT count(*) FROM pg_prepared_statements WHERE name IN ('p_sql', 'p_wire')")
            .await,
        "2"
    );

    // 3. DISCARD PLANS keeps both statements usable
    c.run("DISCARD PLANS").await;
    assert_eq!(c.show("EXECUTE p_sql(1)").await, "one");
    assert_eq!(c.show("EXECUTE p_wire('two')").await, "2");

    // 4. Wire Close('S', "p_sql") removes it from SQL EXECUTE too
    c.send(b'C', b"Sp_sql\0").await;
    c.send(b'S', &[]).await;
    let closed = c.ready().await;
    assert!(closed.iter().any(|m| m.0 == b'3'), "{closed:?}");
    let after_close = c.query("EXECUTE p_sql(1)").await;
    let err = after_close.iter().find(|m| m.0 == b'E').unwrap();
    assert_eq!(error(&err.1).0, "26000");

    // 5. SQL DEALLOCATE removes wire statement so wire Bind fails with 26000
    c.run("DEALLOCATE p_wire").await;
    let mut bind_missing = b"\0p_wire\0".to_vec();
    bind_missing.extend(0i16.to_be_bytes());
    bind_missing.extend(1i16.to_be_bytes());
    bind_missing.extend(3i32.to_be_bytes());
    bind_missing.extend(b"one");
    bind_missing.extend(0i16.to_be_bytes());
    c.send(b'B', &bind_missing).await;
    c.send(b'S', &[]).await;
    let missing = c.ready().await;
    let err = missing.iter().find(|m| m.0 == b'E').unwrap();
    assert_eq!(error(&err.1).0, "26000");
}
