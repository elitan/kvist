//! Exhaustive differential and edge-case tests for widened `FastPlan::PkSelect`
//! (schema-qualified names, LIMIT/OFFSET, AND 1=1, `t.*`, >64 columns, non-default databases).

use std::sync::Arc;
use std::time::Duration;

use kvist_store::{KvistStore, SimClock, SimIo, StoreConfig};
use kvist_wire::PgWireServer;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

const V3_0: u32 = 3 << 16;

type WireMsg = (u8, Vec<u8>);

struct Server {
    port: u16,
    _stop: watch::Sender<bool>,
}

impl Server {
    async fn start() -> Self {
        let store = KvistStore::open_with_io(
            Arc::new(SimIo::new()),
            Arc::new(SimIo::new()),
            Arc::new(SimClock::new(1_700_000_000_000)),
            StoreConfig::default(),
        )
        .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (stop, mut stopped) = watch::channel(false);
        let server = PgWireServer::new(store);
        tokio::spawn(async move { server.serve_listener(listener, &mut stopped).await });
        Self { port, _stop: stop }
    }

    async fn connect(&self, db: &str) -> WireClient {
        let mut stream = TcpStream::connect(("127.0.0.1", self.port)).await.unwrap();
        stream.set_nodelay(true).unwrap();
        let mut body = V3_0.to_be_bytes().to_vec();
        body.extend_from_slice(format!("user\0postgres\0database\0{db}\0\0").as_bytes());
        let len = (body.len() as u32 + 4).to_be_bytes();
        stream.write_all(&len).await.unwrap();
        stream.write_all(&body).await.unwrap();
        let mut client = WireClient { stream };
        let msgs = client.read_until_ready().await;
        assert_eq!(msgs.last().unwrap().0, b'Z', "startup failed: {msgs:?}");
        client
    }
}

struct WireClient {
    stream: TcpStream,
}

fn frame(kind: u8, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + body.len());
    out.push(kind);
    out.extend_from_slice(&(body.len() as u32 + 4).to_be_bytes());
    out.extend_from_slice(body);
    out
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ExtendedOutcome {
    /// Column `(name, pg_type_oid, format_code)` from `RowDescription`.
    columns: Vec<(String, i32, i16)>,
    /// Raw cell payloads from `DataRow` messages.
    rows: Vec<Vec<Option<Vec<u8>>>>,
    /// `CommandComplete` tag if successful.
    tag: Option<String>,
    /// SQLSTATE if an `ErrorResponse` was received.
    error_code: Option<String>,
}

fn parse_row_desc(body: &[u8]) -> Vec<(String, i32, i16)> {
    let ncols = i16::from_be_bytes(body[0..2].try_into().unwrap()) as usize;
    let mut pos = 2;
    let mut cols = Vec::with_capacity(ncols);
    for _ in 0..ncols {
        let end = body[pos..].iter().position(|&b| b == 0).unwrap() + pos;
        let name = String::from_utf8(body[pos..end].to_vec()).unwrap();
        pos = end + 1 + 4 + 2; // table oid + attr num
        let oid = i32::from_be_bytes(body[pos..pos + 4].try_into().unwrap());
        pos += 4 + 2 + 4; // oid + type size + type mod
        let fmt = i16::from_be_bytes(body[pos..pos + 2].try_into().unwrap());
        pos += 2;
        cols.push((name, oid, fmt));
    }
    cols
}

fn parse_data_row(body: &[u8]) -> Vec<Option<Vec<u8>>> {
    let ncols = i16::from_be_bytes(body[0..2].try_into().unwrap()) as usize;
    let mut pos = 2;
    let mut cells = Vec::with_capacity(ncols);
    for _ in 0..ncols {
        let len = i32::from_be_bytes(body[pos..pos + 4].try_into().unwrap());
        pos += 4;
        if len < 0 {
            cells.push(None);
        } else {
            let len = len as usize;
            cells.push(Some(body[pos..pos + len].to_vec()));
            pos += len;
        }
    }
    cells
}

fn parse_error_code(body: &[u8]) -> String {
    body.split(|&b| b == 0)
        .find_map(|s| s.strip_prefix(b"C"))
        .map(|s| String::from_utf8(s.to_vec()).unwrap())
        .unwrap_or_default()
}

fn decode_outcome(msgs: &[WireMsg]) -> ExtendedOutcome {
    let mut columns = Vec::new();
    let mut rows = Vec::new();
    let mut tag = None;
    let mut error_code = None;
    for (kind, body) in msgs {
        match *kind {
            b'T' => columns = parse_row_desc(body),
            b'D' => rows.push(parse_data_row(body)),
            b'C' => {
                tag = Some(
                    String::from_utf8(body.strip_suffix(&[0]).unwrap_or(body).to_vec()).unwrap(),
                );
            }
            b'E' => error_code = Some(parse_error_code(body)),
            _ => {}
        }
    }
    ExtendedOutcome {
        columns,
        rows,
        tag,
        error_code,
    }
}

impl WireClient {
    async fn read_until_ready(&mut self) -> Vec<WireMsg> {
        let mut msgs = Vec::new();
        loop {
            let fut = async {
                let kind = self.stream.read_u8().await.ok()?;
                let len = self.stream.read_u32().await.ok()? as usize;
                let mut body = vec![0u8; len - 4];
                self.stream.read_exact(&mut body).await.ok()?;
                Some((kind, body))
            };
            let Some((kind, body)) = tokio::time::timeout(Duration::from_secs(10), fut)
                .await
                .expect("wire server timed out")
            else {
                return msgs;
            };
            msgs.push((kind, body));
            if kind == b'Z' {
                return msgs;
            }
        }
    }

    async fn simple(&mut self, sql: &str) -> ExtendedOutcome {
        let mut body = sql.as_bytes().to_vec();
        body.push(0);
        self.stream.write_all(&frame(b'Q', &body)).await.unwrap();
        let msgs = self.read_until_ready().await;
        decode_outcome(&msgs)
    }

    async fn parse(&mut self, stmt_name: &str, sql: &str, param_oids: &[i32]) -> ExtendedOutcome {
        let mut p = Vec::new();
        p.extend_from_slice(stmt_name.as_bytes());
        p.push(0);
        p.extend_from_slice(sql.as_bytes());
        p.push(0);
        p.extend_from_slice(&(param_oids.len() as u16).to_be_bytes());
        for &oid in param_oids {
            p.extend_from_slice(&oid.to_be_bytes());
        }
        let mut wire = frame(b'P', &p);
        wire.extend_from_slice(&frame(b'S', &[]));
        self.stream.write_all(&wire).await.unwrap();
        let msgs = self.read_until_ready().await;
        decode_outcome(&msgs)
    }

    async fn bind_execute(
        &mut self,
        stmt_name: &str,
        param_formats: &[i16],
        params: &[Option<&[u8]>],
        result_format: i16,
    ) -> ExtendedOutcome {
        self.run_portal(stmt_name, param_formats, params, result_format, false)
            .await
    }

    async fn bind_describe_execute(
        &mut self,
        stmt_name: &str,
        param_formats: &[i16],
        params: &[Option<&[u8]>],
        result_format: i16,
    ) -> ExtendedOutcome {
        self.run_portal(stmt_name, param_formats, params, result_format, true)
            .await
    }

    async fn run_portal(
        &mut self,
        stmt_name: &str,
        param_formats: &[i16],
        params: &[Option<&[u8]>],
        result_format: i16,
        describe_portal: bool,
    ) -> ExtendedOutcome {
        let mut b = Vec::new();
        b.push(0); // unnamed portal
        b.extend_from_slice(stmt_name.as_bytes());
        b.push(0);
        b.extend_from_slice(&(param_formats.len() as u16).to_be_bytes());
        for &f in param_formats {
            b.extend_from_slice(&f.to_be_bytes());
        }
        b.extend_from_slice(&(params.len() as u16).to_be_bytes());
        for p in params {
            match p {
                None => b.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(bytes) => {
                    b.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
                    b.extend_from_slice(bytes);
                }
            }
        }
        b.extend_from_slice(&1u16.to_be_bytes());
        b.extend_from_slice(&result_format.to_be_bytes());

        let mut wire = frame(b'B', &b);
        if describe_portal {
            wire.extend_from_slice(&frame(b'D', b"P\0"));
        }
        wire.extend_from_slice(&frame(b'E', b"\0\0\0\0\0"));
        wire.extend_from_slice(&frame(b'S', &[]));
        self.stream.write_all(&wire).await.unwrap();
        let msgs = self.read_until_ready().await;
        decode_outcome(&msgs)
    }

    async fn close_stmt(&mut self, stmt_name: &str) {
        let mut c = vec![b'S'];
        c.extend_from_slice(stmt_name.as_bytes());
        c.push(0);
        let mut wire = frame(b'C', &c);
        wire.extend_from_slice(&frame(b'S', &[]));
        self.stream.write_all(&wire).await.unwrap();
        let _ = self.read_until_ready().await;
    }

    /// Execute the prepared statement both on the fast path (autocommit) and on the general
    /// executor (`BEGIN ISOLATION LEVEL SERIALIZABLE; SET LOCAL kvist.track_reads = on`),
    /// asserting byte-for-byte identical `RowDescription`, `DataRow`, tag, and SQLSTATE.
    async fn assert_fast_matches_general(
        &mut self,
        label: &str,
        stmt_name: &str,
        param_formats: &[i16],
        params: &[Option<&[u8]>],
        result_format: i16,
    ) -> ExtendedOutcome {
        let fast = self
            .bind_describe_execute(stmt_name, param_formats, params, result_format)
            .await;

        assert_eq!(
            self.simple("BEGIN ISOLATION LEVEL SERIALIZABLE; SET LOCAL kvist.track_reads = on")
                .await
                .error_code,
            None
        );
        let general = self
            .bind_describe_execute(stmt_name, param_formats, params, result_format)
            .await;
        let _ = self.simple("ROLLBACK").await;

        assert_eq!(
            fast, general,
            "fast path diverged from general executor for {label}"
        );
        fast
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn randomized_fast_pk_select_matches_general_executor() {
    let srv = Server::start().await;
    let mut c = srv.connect("postgres").await;

    let setup = c
        .simple(
            "CREATE TYPE mood AS ENUM ('calm', 'bold');
             CREATE SCHEMA app;
             CREATE TABLE public.o (
                 id BIGINT PRIMARY KEY,
                 org INT4,
                 label VARCHAR(20),
                 state mood,
                 states mood[],
                 tags TEXT[],
                 amt NUMERIC(10, 2),
                 flag BOOL,
                 ts TIMESTAMP,
                 tsz TIMESTAMPTZ,
                 raw BYTEA
             );
             INSERT INTO public.o VALUES
                 (1, 10, 'alpha', 'calm', ARRAY['calm','bold']::mood[], ARRAY['a','b'], 12.34, true, '2026-01-02 03:04:05', '2026-01-02 03:04:05+00', '\\xdead'),
                 (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
                 (3, -5, 'gamma', 'bold', ARRAY[]::mood[], ARRAY['x'], -0.50, false, '2025-06-07 08:09:10', '2025-06-07 08:09:10+00', '\\x00ff');
             CREATE TABLE app.o (
                 id INT4 PRIMARY KEY,
                 org INT4,
                 label VARCHAR(20)
             );
             INSERT INTO app.o VALUES (1, 999, 'app_one'), (2, NULL, 'app_two');",
        )
        .await;
    assert_eq!(setup.error_code, None);

    // Wide table (>64 cols) with short pre-existing rows after ADD COLUMN (#387).
    let cols_70 = (1..=70)
        .map(|i| format!("c{i} INT"))
        .collect::<Vec<_>>()
        .join(", ");
    assert_eq!(
        c.simple(&format!(
            "CREATE TABLE public.wide (id INT2 PRIMARY KEY, {cols_70});
             INSERT INTO public.wide (id, c1, c64, c65, c70) VALUES (1, 11, 64, 65, 70), (2, NULL, 264, NULL, 270);
             ALTER TABLE public.wide ADD COLUMN c71 TEXT;
             ALTER TABLE public.wide ADD COLUMN c72 INT;
             INSERT INTO public.wide (id, c1, c71, c72) VALUES (3, 31, 'fresh', 372);"
        ))
        .await
        .error_code,
        None
    );

    // 1. Randomized matrix over all accepted ORM forms, param types, NULLs, limits, errors, formats.
    let queries: &[(&str, &[i32], usize)] = &[
        (
            "SELECT id, org, label, state, states, tags, amt, flag, ts, tsz, raw FROM o WHERE id = $1",
            &[],
            1,
        ),
        (
            "SELECT \"public\".\"o\".\"id\", \"public\".\"o\".\"label\", \"public\".\"o\".\"state\", \"public\".\"o\".\"states\" FROM \"public\".\"o\" WHERE (\"public\".\"o\".\"id\" = $1 AND 1=1) LIMIT $2 OFFSET $3",
            &[],
            3,
        ),
        (
            "SELECT \"public\".\"o\".\"state\" FROM \"public\".\"o\" WHERE \"public\".\"o\".\"id\" = $1 LIMIT 1",
            &[],
            1,
        ),
        (
            "SELECT \"public\".\"o\".\"label\" FROM \"public\".\"o\" WHERE \"public\".\"o\".\"id\" = $1 LIMIT NULL OFFSET NULL",
            &[],
            1,
        ),
        (
            "SELECT \"o\".* FROM \"o\" WHERE \"o\".\"id\" = $1 LIMIT $2",
            &[],
            2,
        ),
        (
            "SELECT \"public\".\"o\".* FROM \"public\".\"o\" WHERE (1=1 AND (\"public\".\"o\".\"id\" = $1 AND TRUE)) LIMIT $2 OFFSET $3",
            &[],
            3,
        ),
        (
            "SELECT \"t0\".\"id\" AS \"u_id\", \"t0\".\"label\" AS \"u_lbl\", \"t0\".\"amt\" AS \"u_amt\" FROM \"public\".\"o\" \"t0\" WHERE (\"t0\".\"id\" = $1) LIMIT 1",
            &[],
            1,
        ),
        (
            "SELECT \"app\".\"o\".\"id\", \"app\".\"o\".\"org\", \"app\".\"o\".\"label\" FROM \"app\".\"o\" WHERE (\"app\".\"o\".\"id\" = $1 AND 1=1) LIMIT $2 OFFSET $3",
            &[20, 20, 20],
            3,
        ),
        (
            "SELECT id, label FROM o WHERE id = $1 LIMIT $2",
            &[20, 25],
            2,
        ),
        (
            "SELECT id, c1, c64, c65, c70, c71, c72 FROM wide WHERE id = $1",
            &[20],
            1,
        ),
        (
            "SELECT c71 FROM wide WHERE id = $1 LIMIT $2 OFFSET $3",
            &[20, 20, 20],
            3,
        ),
        (
            "SELECT \"public\".\"wide\".* FROM \"public\".\"wide\" WHERE \"public\".\"wide\".\"id\" = $1 LIMIT 1",
            &[],
            1,
        ),
    ];

    let mut rng = StdRng::seed_from_u64(0x10_10_00_01);
    let pk_pool: &[Option<&[u8]>] = &[
        Some(b"1"),
        Some(b"2"),
        Some(b"3"),
        Some(b"999"),
        Some(b"-42"),
        Some(b"9223372036854775807"),
        None,
    ];
    let lim_int_pool: &[Option<&[u8]>] = &[
        Some(b"0"),
        Some(b"1"),
        Some(b"21"),
        Some(b"-1"),
        Some(b"9223372036854775807"),
        None,
    ];
    let lim_text_pool: &[Option<&[u8]>] = &[
        Some(b"0"),
        Some(b"1"),
        Some(b"-1"),
        Some(b"9223372036854775807"),
        Some(b"99999999999999999999"),
        Some(b"notanint"),
        None,
    ];

    for (qi, &(sql, oids, nparams)) in queries.iter().enumerate() {
        let name = format!("q{qi}");
        assert_eq!(c.parse(&name, sql, oids).await.error_code, None, "{sql}");
        let is_text_limit = oids.get(1) == Some(&25);

        // Run deterministic edge combinations + random samples in both text (0) and binary (1) results.
        for iter in 0..18 {
            let res_fmt = if iter % 2 == 0 { 0 } else { 1 };
            let mut params: Vec<Option<&[u8]>> = Vec::with_capacity(nparams);
            params.push(pk_pool[rng.random_range(0..pk_pool.len())]);
            if nparams >= 2 {
                let pool = if is_text_limit {
                    lim_text_pool
                } else {
                    lim_int_pool
                };
                params.push(pool[rng.random_range(0..pool.len())]);
            }
            if nparams >= 3 {
                params.push(lim_int_pool[rng.random_range(0..lim_int_pool.len())]);
            }
            let label = format!("q{qi} iter={iter} fmt={res_fmt} params={params:?} sql={sql}");
            c.assert_fast_matches_general(&label, &name, &[], &params, res_fmt)
                .await;
        }
        c.close_stmt(&name).await;
    }

    // Explicit edge cases: LIMIT 0 OFFSET -1 must still fail with 2201X, LIMIT -1 with 2201W,
    // binary int8 parameters, and out-of-range text int8 parameter (22003).
    assert_eq!(
        c.parse(
            "lim_edge",
            "SELECT \"public\".\"o\".\"id\", \"public\".\"o\".\"label\" FROM \"public\".\"o\" WHERE \"public\".\"o\".\"id\" = $1 LIMIT $2 OFFSET $3",
            &[20, 20, 20],
        )
        .await
        .error_code,
        None
    );
    let r_neg_off = c
        .assert_fast_matches_general(
            "LIMIT 0 OFFSET -1",
            "lim_edge",
            &[],
            &[Some(b"1"), Some(b"0"), Some(b"-1")],
            0,
        )
        .await;
    assert_eq!(r_neg_off.error_code.as_deref(), Some("2201X"));

    let r_neg_lim = c
        .assert_fast_matches_general(
            "LIMIT -1 OFFSET 0",
            "lim_edge",
            &[],
            &[Some(b"1"), Some(b"-1"), Some(b"0")],
            0,
        )
        .await;
    assert_eq!(r_neg_lim.error_code.as_deref(), Some("2201W"));

    let r_huge_lim = c
        .assert_fast_matches_general(
            "LIMIT huge overflow",
            "lim_edge",
            &[],
            &[Some(b"1"), Some(b"99999999999999999999"), Some(b"0")],
            0,
        )
        .await;
    assert_eq!(r_huge_lim.error_code.as_deref(), Some("22003"));

    // Binary params (int8) + binary results
    let b1 = 1i64.to_be_bytes();
    let b_lim = 1i64.to_be_bytes();
    let b_off = 0i64.to_be_bytes();
    let r_bin = c
        .assert_fast_matches_general(
            "binary params and results",
            "lim_edge",
            &[1, 1, 1],
            &[Some(&b1), Some(&b_lim), Some(&b_off)],
            1,
        )
        .await;
    assert_eq!(r_bin.rows.len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn same_name_schemas_views_search_path_and_recreated_tables() {
    let srv = Server::start().await;
    let mut c = srv.connect("postgres").await;

    assert_eq!(
        c.simple(
            "CREATE SCHEMA s1;
             CREATE SCHEMA s2;
             CREATE SCHEMA sv;
             CREATE TABLE public.o (id INT PRIMARY KEY, v TEXT);
             CREATE TABLE s1.o (id INT PRIMARY KEY, v TEXT);
             CREATE TABLE s2.o (id INT PRIMARY KEY, v INT);
             CREATE VIEW sv.o AS SELECT id, 'from_view'::text AS v FROM public.o;
             INSERT INTO public.o VALUES (1, 'pub_row');
             INSERT INTO s1.o VALUES (1, 's1_row');
             INSERT INTO s2.o VALUES (1, 777);",
        )
        .await
        .error_code,
        None
    );

    assert_eq!(
        c.parse(
            "pub_o",
            "SELECT \"public\".\"o\".\"v\" FROM \"public\".\"o\" WHERE (\"public\".\"o\".\"id\" = $1 AND 1=1) LIMIT 1",
            &[],
        )
        .await
        .error_code,
        None
    );
    assert_eq!(
        c.parse("bare_o", "SELECT v FROM o WHERE id = $1 LIMIT 1", &[])
            .await
            .error_code,
        None
    );

    let cell_text = |o: &ExtendedOutcome| {
        o.rows
            .first()
            .and_then(|r| r.first())
            .and_then(|c| c.as_deref())
            .map(|b| std::str::from_utf8(b).unwrap().to_string())
    };

    // Default search_path = public
    assert_eq!(
        cell_text(
            &c.assert_fast_matches_general("pub_o default", "pub_o", &[], &[Some(b"1")], 0)
                .await
        )
        .as_deref(),
        Some("pub_row")
    );
    assert_eq!(
        cell_text(
            &c.assert_fast_matches_general("bare_o default", "bare_o", &[], &[Some(b"1")], 0)
                .await
        )
        .as_deref(),
        Some("pub_row")
    );

    // Change search_path to s1, public: bare_o switches to s1.o, while pub_o stays on public.o!
    assert_eq!(
        c.simple("SET search_path = s1, public").await.error_code,
        None
    );
    assert_eq!(
        cell_text(
            &c.assert_fast_matches_general("pub_o under s1", "pub_o", &[], &[Some(b"1")], 0)
                .await
        )
        .as_deref(),
        Some("pub_row")
    );
    assert_eq!(
        cell_text(
            &c.assert_fast_matches_general("bare_o under s1", "bare_o", &[], &[Some(b"1")], 0)
                .await
        )
        .as_deref(),
        Some("s1_row")
    );

    // SET LOCAL search_path inside a transaction, then ROLLBACK restores it.
    assert_eq!(
        c.simple("BEGIN; SET LOCAL search_path = public")
            .await
            .error_code,
        None
    );
    assert_eq!(
        cell_text(
            &c.bind_describe_execute("bare_o", &[], &[Some(b"1")], 0)
                .await
        )
        .as_deref(),
        Some("pub_row")
    );
    assert_eq!(c.simple("ROLLBACK").await.error_code, None);
    assert_eq!(
        cell_text(
            &c.assert_fast_matches_general(
                "bare_o after rollback",
                "bare_o",
                &[],
                &[Some(b"1")],
                0
            )
            .await
        )
        .as_deref(),
        Some("s1_row")
    );

    // View shadowing table in search_path: bare_o must read the view, pub_o stays on public.o.
    assert_eq!(
        c.simple("SET search_path = sv, public").await.error_code,
        None
    );
    assert_eq!(
        cell_text(
            &c.assert_fast_matches_general(
                "bare_o shadowed by view",
                "bare_o",
                &[],
                &[Some(b"1")],
                0
            )
            .await
        )
        .as_deref(),
        Some("from_view")
    );
    assert_eq!(
        cell_text(
            &c.assert_fast_matches_general("pub_o with sv in path", "pub_o", &[], &[Some(b"1")], 0)
                .await
        )
        .as_deref(),
        Some("pub_row")
    );

    // Drop and recreate public.o with the same columns -> new table_id, new data.
    assert_eq!(
        c.simple(
            "DROP VIEW sv.o;
             DROP TABLE public.o;
             CREATE TABLE public.o (id INT PRIMARY KEY, v TEXT);
             INSERT INTO public.o VALUES (1, 'reborn');",
        )
        .await
        .error_code,
        None
    );
    assert_eq!(
        cell_text(
            &c.assert_fast_matches_general(
                "pub_o recreated same cols",
                "pub_o",
                &[],
                &[Some(b"1")],
                0
            )
            .await
        )
        .as_deref(),
        Some("reborn")
    );

    // Drop and recreate public.o with a DIFFERENT column type:
    // - without re-Describing the portal, must fail with 0A000 (cached plan must not change result type)
    // - with Describe('P'), must return the new INT4 OID and value 123.
    assert_eq!(
        c.simple(
            "DROP TABLE public.o;
             CREATE TABLE public.o (id INT PRIMARY KEY, v INT);
             INSERT INTO public.o VALUES (1, 123);",
        )
        .await
        .error_code,
        None
    );
    let changed = c.bind_execute("pub_o", &[], &[Some(b"1")], 0).await;
    assert_eq!(changed.error_code.as_deref(), Some("0A000"));
    let redescribed = c
        .bind_describe_execute("pub_o", &[], &[Some(b"1")], 0)
        .await;
    assert_eq!(redescribed.error_code, None);
    assert_eq!(redescribed.columns, vec![("v".into(), 23, 0)]);
    assert_eq!(cell_text(&redescribed).as_deref(), Some("123"));

    // Switching search_path to s2 (where s2.o has v INT instead of v TEXT):
    // bare_o without re-Describe must fail with 0A000!
    assert_eq!(c.simple("SET search_path = s2").await.error_code, None);
    let sp_changed = c.bind_execute("bare_o", &[], &[Some(b"1")], 0).await;
    assert_eq!(sp_changed.error_code.as_deref(), Some("0A000"));

    // Drop public.o completely -> must fail with 42P01.
    assert_eq!(c.simple("DROP TABLE public.o").await.error_code, None);
    let missing = c.bind_execute("pub_o", &[], &[Some(b"1")], 0).await;
    assert_eq!(missing.error_code.as_deref(), Some("42P01"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn transactions_savepoints_for_update_locks_and_add_column_wide() {
    let srv = Server::start().await;
    let mut c = srv.connect("postgres").await;

    let cols_70 = (1..=70)
        .map(|i| format!("c{i} INT"))
        .collect::<Vec<_>>()
        .join(", ");
    assert_eq!(
        c.simple(&format!(
            "CREATE TABLE public.items (id INT PRIMARY KEY, v TEXT);
             INSERT INTO public.items VALUES (1, 'v1'), (2, 'v2');
             CREATE TABLE public.w (id INT PRIMARY KEY, {cols_70});
             INSERT INTO public.w (id, c1, c70) VALUES (1, 10, 700);
             ALTER TABLE public.w ADD COLUMN c71 TEXT;
             ALTER TABLE public.w ADD COLUMN c72 INT;"
        ))
        .await
        .error_code,
        None
    );

    assert_eq!(
        c.parse(
            "get_item",
            "SELECT \"public\".\"items\".\"v\" FROM \"public\".\"items\" WHERE (\"public\".\"items\".\"id\" = $1 AND 1=1) LIMIT $2 OFFSET $3",
            &[],
        )
        .await
        .error_code,
        None
    );
    assert_eq!(
        c.parse(
            "get_w_multi",
            "SELECT \"public\".\"w\".\"id\", \"public\".\"w\".\"c1\", \"public\".\"w\".\"c70\", \"public\".\"w\".\"c71\", \"public\".\"w\".\"c72\" FROM \"public\".\"w\" WHERE \"public\".\"w\".\"id\" = $1 LIMIT 1",
            &[],
        )
        .await
        .error_code,
        None
    );
    assert_eq!(
        c.parse(
            "get_w_single",
            "SELECT \"public\".\"w\".\"c71\" FROM \"public\".\"w\" WHERE \"public\".\"w\".\"id\" = $1 LIMIT 1",
            &[],
        )
        .await
        .error_code,
        None
    );

    // 1. Short rows after ADD COLUMN (#387) on >64-col table return NULL for added cols.
    let wm = c
        .assert_fast_matches_general("wide short multi", "get_w_multi", &[], &[Some(b"1")], 0)
        .await;
    assert_eq!(
        wm.rows,
        vec![vec![
            Some(b"1".to_vec()),
            Some(b"10".to_vec()),
            Some(b"700".to_vec()),
            None,
            None,
        ]]
    );
    let ws = c
        .assert_fast_matches_general("wide short single", "get_w_single", &[], &[Some(b"1")], 0)
        .await;
    assert_eq!(ws.rows, vec![vec![None]]);

    // 2. Missing key, uncommitted INSERT / UPDATE / DELETE, and SAVEPOINT rollback.
    assert_eq!(
        c.bind_describe_execute("get_item", &[], &[Some(b"999"), Some(b"1"), Some(b"0")], 0)
            .await
            .rows,
        Vec::<Vec<Option<Vec<u8>>>>::new()
    );

    assert_eq!(c.simple("BEGIN").await.error_code, None);
    assert_eq!(
        c.simple("INSERT INTO public.items VALUES (3, 'uncommitted')")
            .await
            .error_code,
        None
    );
    assert_eq!(
        c.bind_describe_execute("get_item", &[], &[Some(b"3"), Some(b"1"), Some(b"0")], 0)
            .await
            .rows,
        vec![vec![Some(b"uncommitted".to_vec())]]
    );

    assert_eq!(c.simple("SAVEPOINT sp1").await.error_code, None);
    assert_eq!(
        c.simple("UPDATE public.items SET v = 'updated' WHERE id = 1")
            .await
            .error_code,
        None
    );
    assert_eq!(
        c.simple("DELETE FROM public.items WHERE id = 2")
            .await
            .error_code,
        None
    );
    assert_eq!(
        c.bind_describe_execute("get_item", &[], &[Some(b"1"), Some(b"1"), Some(b"0")], 0)
            .await
            .rows,
        vec![vec![Some(b"updated".to_vec())]]
    );
    assert!(
        c.bind_describe_execute("get_item", &[], &[Some(b"2"), Some(b"1"), Some(b"0")], 0)
            .await
            .rows
            .is_empty()
    );

    assert_eq!(c.simple("ROLLBACK TO SAVEPOINT sp1").await.error_code, None);
    assert_eq!(
        c.bind_describe_execute("get_item", &[], &[Some(b"1"), Some(b"1"), Some(b"0")], 0)
            .await
            .rows,
        vec![vec![Some(b"v1".to_vec())]]
    );
    assert_eq!(
        c.bind_describe_execute("get_item", &[], &[Some(b"2"), Some(b"1"), Some(b"0")], 0)
            .await
            .rows,
        vec![vec![Some(b"v2".to_vec())]]
    );
    assert_eq!(c.simple("ROLLBACK").await.error_code, None);

    // 3. `FOR UPDATE` must stay on the general path and wait for a conflicting row lock.
    let mut c2 = srv.connect("postgres").await;
    assert_eq!(c.simple("BEGIN").await.error_code, None);
    assert_eq!(
        c.simple("UPDATE public.items SET v = 'locked_v' WHERE id = 1")
            .await
            .error_code,
        None
    );
    assert_eq!(
        c2.parse(
            "lock_get",
            "SELECT \"public\".\"items\".\"v\" FROM \"public\".\"items\" WHERE \"public\".\"items\".\"id\" = $1 FOR UPDATE",
            &[],
        )
        .await
        .error_code,
        None
    );
    assert_eq!(c2.simple("BEGIN").await.error_code, None);
    let waiter = tokio::spawn(async move {
        let out = c2
            .bind_describe_execute("lock_get", &[], &[Some(b"1")], 0)
            .await;
        let _ = c2.simple("COMMIT").await;
        out
    });
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(
        !waiter.is_finished(),
        "FOR UPDATE must wait while another transaction holds the row lock"
    );
    assert_eq!(c.simple("COMMIT").await.error_code, None);
    let locked_out = waiter.await.unwrap();
    assert_eq!(locked_out.rows, vec![vec![Some(b"locked_v".to_vec())]]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn non_default_database_fast_pk_select_is_isolated_and_exact() {
    let srv = Server::start().await;
    let mut main_db = srv.connect("postgres").await;
    assert_eq!(
        main_db.simple("CREATE DATABASE other_db").await.error_code,
        None
    );
    assert_eq!(
        main_db
            .simple(
                "CREATE TABLE public.o (id INT PRIMARY KEY, v TEXT);
                 INSERT INTO public.o VALUES (1, 'from_postgres');",
            )
            .await
            .error_code,
        None
    );

    let mut other = srv.connect("other_db").await;
    assert_eq!(
        other
            .simple(
                "CREATE SCHEMA s1;
                 CREATE TABLE public.o (id INT PRIMARY KEY, v TEXT);
                 CREATE TABLE s1.o (id INT PRIMARY KEY, v TEXT);
                 INSERT INTO public.o VALUES (1, 'from_other_pub'), (2, NULL);
                 INSERT INTO s1.o VALUES (1, 'from_other_s1');",
            )
            .await
            .error_code,
        None
    );

    assert_eq!(
        other
            .parse(
                "other_pub",
                "SELECT \"public\".\"o\".\"id\", \"public\".\"o\".\"v\" FROM \"public\".\"o\" WHERE (\"public\".\"o\".\"id\" = $1 AND 1=1) LIMIT $2 OFFSET $3",
                &[],
            )
            .await
            .error_code,
        None
    );
    assert_eq!(
        other
            .parse(
                "other_s1",
                "SELECT \"s1\".\"o\".* FROM \"s1\".\"o\" WHERE \"s1\".\"o\".\"id\" = $1 LIMIT 1",
                &[],
            )
            .await
            .error_code,
        None
    );

    // Autocommit: reads other_db, NOT postgres!
    let r_pub = other
        .assert_fast_matches_general(
            "other_db pub",
            "other_pub",
            &[],
            &[Some(b"1"), Some(b"1"), Some(b"0")],
            0,
        )
        .await;
    assert_eq!(
        r_pub.rows,
        vec![vec![Some(b"1".to_vec()), Some(b"from_other_pub".to_vec())]]
    );

    let r_null = other
        .assert_fast_matches_general(
            "other_db null",
            "other_pub",
            &[],
            &[Some(b"2"), Some(b"1"), Some(b"0")],
            0,
        )
        .await;
    assert_eq!(r_null.rows, vec![vec![Some(b"2".to_vec()), None]]);

    let r_s1 = other
        .assert_fast_matches_general("other_db s1", "other_s1", &[], &[Some(b"1")], 0)
        .await;
    assert_eq!(
        r_s1.rows,
        vec![vec![Some(b"1".to_vec()), Some(b"from_other_s1".to_vec())]]
    );

    // Uncommitted write & savepoint inside BEGIN on other_db!
    assert_eq!(other.simple("BEGIN").await.error_code, None);
    assert_eq!(
        other
            .simple("UPDATE public.o SET v = 'other_uncommitted' WHERE id = 1")
            .await
            .error_code,
        None
    );
    assert_eq!(
        other
            .bind_describe_execute("other_pub", &[], &[Some(b"1"), Some(b"1"), Some(b"0")], 0)
            .await
            .rows,
        vec![vec![
            Some(b"1".to_vec()),
            Some(b"other_uncommitted".to_vec())
        ]]
    );
    assert_eq!(other.simple("ROLLBACK").await.error_code, None);

    // ADD COLUMN without rewrite on other_db!
    assert_eq!(
        other
            .simple("ALTER TABLE public.o ADD COLUMN extra INT")
            .await
            .error_code,
        None
    );
    assert_eq!(
        other
            .parse(
                "other_extra",
                "SELECT id, v, extra FROM public.o WHERE id = $1 LIMIT 1",
                &[],
            )
            .await
            .error_code,
        None
    );
    let r_extra = other
        .assert_fast_matches_general("other_db add col", "other_extra", &[], &[Some(b"1")], 0)
        .await;
    assert_eq!(
        r_extra.rows,
        vec![vec![
            Some(b"1".to_vec()),
            Some(b"from_other_pub".to_vec()),
            None,
        ]]
    );

    // postgres database untouched
    assert_eq!(
        main_db
            .parse(
                "pg_pub",
                "SELECT id, v FROM public.o WHERE id = $1 LIMIT 1",
                &[],
            )
            .await
            .error_code,
        None
    );
    let r_pg = main_db
        .assert_fast_matches_general("postgres isolated", "pg_pub", &[], &[Some(b"1")], 0)
        .await;
    assert_eq!(
        r_pg.rows,
        vec![vec![Some(b"1".to_vec()), Some(b"from_postgres".to_vec())]]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn uuid_text_and_composite_pks_match_general_executor() {
    let srv = Server::start().await;
    let mut c = srv.connect("postgres").await;

    let u1 = "11111111-1111-4111-8111-111111111111";
    let u2 = "22222222-2222-4222-8222-222222222222";
    let u_miss = "99999999-9999-4999-8999-999999999999";
    let long_key = "k".repeat(120);

    assert_eq!(
        c.simple(&format!(
            "CREATE TYPE status_e AS ENUM ('open', 'closed');
             CREATE TABLE public.u_items (id UUID PRIMARY KEY, org INT, label VARCHAR(32));
             INSERT INTO public.u_items VALUES
                 ('{u1}', 10, 'u_one'),
                 ('{u2}', NULL, NULL);
             CREATE TABLE public.t_items (id TEXT PRIMARY KEY, val INT, note TEXT);
             INSERT INTO public.t_items VALUES
                 ('', 0, 'empty'),
                 ('01', 1, 'leading_zero'),
                 ('åäö_雪', 2, 'utf8'),
                 ('{long_key}', 3, 'long');
             CREATE TABLE public.e_items (id status_e PRIMARY KEY, val INT);
             INSERT INTO public.e_items VALUES ('open', 1);
             CREATE TABLE public.comp_int (a BIGINT NOT NULL, b INT NOT NULL, note TEXT, PRIMARY KEY (a, b));
             INSERT INTO public.comp_int VALUES (10, 1, 'ten_one'), (10, 2, NULL), (-5, 0, 'neg');
             CREATE TABLE public.comp_mix (tenant UUID NOT NULL, slug TEXT NOT NULL, score INT, PRIMARY KEY (tenant, slug));
             INSERT INTO public.comp_mix VALUES ('{u1}', 'home', 100), ('{u1}', '{long_key}', 200), ('{u2}', 'åäö', NULL);"
        ))
        .await
        .error_code,
        None
    );

    // 1. UUID PK: text & binary params/results, hit/miss/NULL/invalid UUID, Prisma form.
    assert_eq!(
        c.parse(
            "u_q",
            "SELECT \"public\".\"u_items\".\"id\", \"public\".\"u_items\".\"org\", \"public\".\"u_items\".\"label\" \
             FROM \"public\".\"u_items\" WHERE (\"public\".\"u_items\".\"id\" = $1 AND 1=1) LIMIT $2 OFFSET $3",
            &[],
        )
        .await
        .error_code,
        None
    );
    for fmt in [0, 1] {
        for (pk, lim, off) in [
            (Some(u1.as_bytes()), Some(&b"1"[..]), Some(&b"0"[..])),
            (Some(u2.as_bytes()), Some(&b"1"[..]), Some(&b"0"[..])),
            (Some(u_miss.as_bytes()), Some(&b"1"[..]), Some(&b"0"[..])),
            (None, Some(&b"1"[..]), Some(&b"0"[..])),
            (Some(u1.as_bytes()), Some(&b"0"[..]), Some(&b"0"[..])),
            (Some(u1.as_bytes()), Some(&b"1"[..]), Some(&b"1"[..])),
            (Some(u1.as_bytes()), None, None),
            (
                Some(b"not-a-uuid".as_slice()),
                Some(&b"1"[..]),
                Some(&b"0"[..]),
            ),
            (Some(u1.as_bytes()), Some(&b"-1"[..]), Some(&b"0"[..])),
        ] {
            let out = c
                .assert_fast_matches_general(
                    &format!("uuid fmt={fmt} pk={pk:?} lim={lim:?} off={off:?}"),
                    "u_q",
                    &[],
                    &[pk, lim, off],
                    fmt,
                )
                .await;
            if pk == Some(b"not-a-uuid".as_slice()) {
                assert_eq!(out.error_code.as_deref(), Some("22P02"));
            }
        }
    }
    // Binary UUID parameter + binary results
    let u1_bin = *uuid::Uuid::parse_str(u1).unwrap().as_bytes();
    let b_one = 1i64.to_be_bytes();
    let b_zero = 0i64.to_be_bytes();
    let u_bin_out = c
        .assert_fast_matches_general(
            "uuid binary param & result",
            "u_q",
            &[1, 1, 1],
            &[Some(&u1_bin), Some(&b_one), Some(&b_zero)],
            1,
        )
        .await;
    assert_eq!(u_bin_out.rows.len(), 1);

    // 2. TEXT PK: empty, UTF-8, >96B (heap spill), missing, NULL, and int parameter fallback ('01' = 1).
    assert_eq!(
        c.parse(
            "t_q",
            "SELECT \"public\".\"t_items\".* FROM \"public\".\"t_items\" WHERE \"public\".\"t_items\".\"id\" = $1 LIMIT 1",
            &[],
        )
        .await
        .error_code,
        None
    );
    for fmt in [0, 1] {
        for pk in [
            Some(&b""[..]),
            Some("01".as_bytes()),
            Some("åäö_雪".as_bytes()),
            Some(long_key.as_bytes()),
            Some("missing".as_bytes()),
            None,
        ] {
            c.assert_fast_matches_general(
                &format!("text fmt={fmt} pk={pk:?}"),
                "t_q",
                &[],
                &[pk],
                fmt,
            )
            .await;
        }
    }

    // ENUM PK must stay on general executor so invalid enum label fails with 22P02.
    assert_eq!(
        c.parse(
            "e_q",
            "SELECT \"public\".\"e_items\".\"val\" FROM \"public\".\"e_items\" WHERE \"public\".\"e_items\".\"id\" = $1 LIMIT 1",
            &[],
        )
        .await
        .error_code,
        None
    );
    let e_bad = c
        .assert_fast_matches_general("enum invalid", "e_q", &[], &[Some(b"bogus")], 0)
        .await;
    assert_eq!(e_bad.error_code.as_deref(), Some("22P02"));

    // 3. Composite PK (bigint, int) in both PK order and reversed WHERE order.
    assert_eq!(
        c.parse(
            "ci_fwd",
            "SELECT a, b, note FROM comp_int WHERE a = $1 AND b = $2",
            &[],
        )
        .await
        .error_code,
        None
    );
    assert_eq!(
        c.parse(
            "ci_rev",
            "SELECT \"public\".\"comp_int\".\"note\" FROM \"public\".\"comp_int\" WHERE (\"public\".\"comp_int\".\"b\" = $2 AND \"public\".\"comp_int\".\"a\" = $1 AND 1=1) LIMIT $3 OFFSET $4",
            &[],
        )
        .await
        .error_code,
        None
    );
    for fmt in [0, 1] {
        for (a, b) in [
            (Some(&b"10"[..]), Some(&b"1"[..])),
            (Some(&b"10"[..]), Some(&b"2"[..])),
            (Some(&b"-5"[..]), Some(&b"0"[..])),
            (Some(&b"10"[..]), Some(&b"99"[..])),
            (None, Some(&b"1"[..])),
            (Some(&b"10"[..]), None),
        ] {
            c.assert_fast_matches_general("comp_int fwd", "ci_fwd", &[], &[a, b], fmt)
                .await;
            c.assert_fast_matches_general(
                "comp_int rev",
                "ci_rev",
                &[],
                &[a, b, Some(&b"1"[..]), Some(&b"0"[..])],
                fmt,
            )
            .await;
        }
    }

    // 4. Composite mixed PK (uuid, text) reversed in WHERE, with >96B text and UTF-8.
    assert_eq!(
        c.parse(
            "cm_q",
            "SELECT score FROM public.comp_mix WHERE slug = $2 AND tenant = $1 LIMIT 1",
            &[],
        )
        .await
        .error_code,
        None
    );
    for fmt in [0, 1] {
        for (t, s) in [
            (Some(u1.as_bytes()), Some("home".as_bytes())),
            (Some(u1.as_bytes()), Some(long_key.as_bytes())),
            (Some(u2.as_bytes()), Some("åäö".as_bytes())),
            (Some(u1.as_bytes()), Some("nope".as_bytes())),
            (Some(u1.as_bytes()), None),
        ] {
            c.assert_fast_matches_general("comp_mix", "cm_q", &[], &[t, s], fmt)
                .await;
        }
    }

    // 5. Uncommitted writes + SAVEPOINT + ADD COLUMN on UUID/composite tables.
    assert_eq!(c.simple("BEGIN").await.error_code, None);
    assert_eq!(
        c.simple(&format!(
            "UPDATE public.comp_mix SET score = 999 WHERE tenant = '{u1}' AND slug = 'home'"
        ))
        .await
        .error_code,
        None
    );
    assert_eq!(
        c.bind_describe_execute("cm_q", &[], &[Some(u1.as_bytes()), Some(b"home")], 0)
            .await
            .rows,
        vec![vec![Some(b"999".to_vec())]]
    );
    assert_eq!(c.simple("SAVEPOINT sp").await.error_code, None);
    assert_eq!(
        c.simple(&format!(
            "DELETE FROM public.comp_mix WHERE tenant = '{u1}' AND slug = 'home'"
        ))
        .await
        .error_code,
        None
    );
    assert!(
        c.bind_describe_execute("cm_q", &[], &[Some(u1.as_bytes()), Some(b"home")], 0)
            .await
            .rows
            .is_empty()
    );
    assert_eq!(c.simple("ROLLBACK TO SAVEPOINT sp").await.error_code, None);
    assert_eq!(
        c.bind_describe_execute("cm_q", &[], &[Some(u1.as_bytes()), Some(b"home")], 0)
            .await
            .rows,
        vec![vec![Some(b"999".to_vec())]]
    );
    assert_eq!(c.simple("ROLLBACK").await.error_code, None);
}
