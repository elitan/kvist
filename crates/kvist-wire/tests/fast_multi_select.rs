//! Exhaustive differential and invalidation tests for `FastMultiPlan`:
//! - Full-key equality on unique and non-unique plain B-Tree indexes (single & composite keys),
//!   optional `ORDER BY`, `LIMIT`, and `OFFSET`.
//! - Single-column `PK IN (list)` and `PK = ANY($1)` / `PK = ANY(ARRAY[...])` with deduplication,
//!   duplicates, NULLs, missing keys, `ORDER BY`, `LIMIT`, and `OFFSET`.
//! - Exact byte-for-byte wire equality (both text and binary formats, `RowDescription`, exact row
//!   order with and without `ORDER BY`, `CommandComplete`, and `ErrorResponse` SQLSTATE) against
//!   the general executor (`PgWireServer::with_fast_multi(false)`).

use std::sync::Arc;
use std::time::Duration;

use kvist_sql::Session;
use kvist_sql::catalog::{encode_index_key, encode_row_key_i64_stack, load_table};
use kvist_sql::types::Value;
use kvist_store::{KvistStore, SimClock, SimIo, StoreConfig, WriteBatch};
use kvist_wire::PgWireServer;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

const V3_0: u32 = 3 << 16;

type WireMsg = (u8, Vec<u8>);

struct DualServers {
    store: KvistStore,
    fast_port: u16,
    slow_port: u16,
    _stop: watch::Sender<bool>,
}

impl DualServers {
    async fn start() -> Self {
        let store = KvistStore::open_with_io(
            Arc::new(SimIo::new()),
            Arc::new(SimIo::new()),
            Arc::new(SimClock::new(1_700_000_000_000)),
            StoreConfig::default(),
        )
        .unwrap();
        let fast_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let slow_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let fast_port = fast_listener.local_addr().unwrap().port();
        let slow_port = slow_listener.local_addr().unwrap().port();
        let (stop, mut stopped_fast) = watch::channel(false);
        let mut stopped_slow = stop.subscribe();

        let fast_server = PgWireServer::new(store.clone()).with_fast_multi(true);
        let slow_server = PgWireServer::new(store.clone()).with_fast_multi(false);
        tokio::spawn(async move {
            fast_server
                .serve_listener(fast_listener, &mut stopped_fast)
                .await
        });
        tokio::spawn(async move {
            slow_server
                .serve_listener(slow_listener, &mut stopped_slow)
                .await
        });
        Self {
            store,
            fast_port,
            slow_port,
            _stop: stop,
        }
    }

    async fn connect_fast(&self, db: &str) -> WireClient {
        connect_port(self.fast_port, db).await
    }

    async fn connect_slow(&self, db: &str) -> WireClient {
        connect_port(self.slow_port, db).await
    }
}

async fn connect_port(port: u16, db: &str) -> WireClient {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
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
    columns: Vec<(String, i32, i16)>,
    rows: Vec<Vec<Option<Vec<u8>>>>,
    tag: Option<String>,
    error_code: Option<String>,
}

fn parse_row_desc(body: &[u8]) -> Vec<(String, i32, i16)> {
    let ncols = i16::from_be_bytes(body[0..2].try_into().unwrap()) as usize;
    let mut pos = 2;
    let mut cols = Vec::with_capacity(ncols);
    for _ in 0..ncols {
        let end = body[pos..].iter().position(|&b| b == 0).unwrap() + pos;
        let name = String::from_utf8(body[pos..end].to_vec()).unwrap();
        pos = end + 1 + 4 + 2;
        let oid = i32::from_be_bytes(body[pos..pos + 4].try_into().unwrap());
        pos += 4 + 2 + 4;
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
        p.extend_from_slice(&(param_oids.len() as i16).to_be_bytes());
        for &oid in param_oids {
            p.extend_from_slice(&oid.to_be_bytes());
        }
        self.stream.write_all(&frame(b'P', &p)).await.unwrap();
        self.stream.write_all(&frame(b'S', &[])).await.unwrap();
        decode_outcome(&self.read_until_ready().await)
    }

    async fn bind_describe_exec(
        &mut self,
        stmt_name: &str,
        params: &[Option<&[u8]>],
        param_fmt: i16,
        result_fmt: i16,
    ) -> ExtendedOutcome {
        self.bind_exec_inner(stmt_name, params, param_fmt, result_fmt, true)
            .await
    }

    async fn bind_exec_no_describe(
        &mut self,
        stmt_name: &str,
        params: &[Option<&[u8]>],
        param_fmt: i16,
        result_fmt: i16,
    ) -> ExtendedOutcome {
        self.bind_exec_inner(stmt_name, params, param_fmt, result_fmt, false)
            .await
    }

    async fn bind_exec_inner(
        &mut self,
        stmt_name: &str,
        params: &[Option<&[u8]>],
        param_fmt: i16,
        result_fmt: i16,
        describe_portal: bool,
    ) -> ExtendedOutcome {
        let mut buf = Vec::new();
        let mut b = Vec::new();
        b.push(0); // unnamed portal
        b.extend_from_slice(stmt_name.as_bytes());
        b.push(0);
        b.extend_from_slice(&1i16.to_be_bytes());
        b.extend_from_slice(&param_fmt.to_be_bytes());
        b.extend_from_slice(&(params.len() as i16).to_be_bytes());
        for param in params {
            match param {
                None => b.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(bytes) => {
                    b.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
                    b.extend_from_slice(bytes);
                }
            }
        }
        b.extend_from_slice(&1i16.to_be_bytes());
        b.extend_from_slice(&result_fmt.to_be_bytes());
        buf.extend_from_slice(&frame(b'B', &b));

        if describe_portal {
            buf.extend_from_slice(&frame(b'D', &[b'P', 0]));
        }
        buf.extend_from_slice(&frame(b'E', &[0, 0, 0, 0, 0]));
        buf.extend_from_slice(&frame(b'S', &[]));

        self.stream.write_all(&buf).await.unwrap();
        decode_outcome(&self.read_until_ready().await)
    }

    async fn extended_oneshot(
        &mut self,
        sql: &str,
        param_oids: &[i32],
        params: &[Option<&[u8]>],
        result_fmt: i16,
    ) -> ExtendedOutcome {
        let mut buf = Vec::new();
        let mut p = Vec::new();
        p.push(0); // unnamed stmt
        p.extend_from_slice(sql.as_bytes());
        p.push(0);
        p.extend_from_slice(&(param_oids.len() as i16).to_be_bytes());
        for &oid in param_oids {
            p.extend_from_slice(&oid.to_be_bytes());
        }
        buf.extend_from_slice(&frame(b'P', &p));

        let mut b = Vec::new();
        b.push(0); // unnamed portal
        b.push(0); // unnamed stmt
        b.extend_from_slice(&0i16.to_be_bytes());
        b.extend_from_slice(&(params.len() as i16).to_be_bytes());
        for param in params {
            match param {
                None => b.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(bytes) => {
                    b.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
                    b.extend_from_slice(bytes);
                }
            }
        }
        b.extend_from_slice(&1i16.to_be_bytes());
        b.extend_from_slice(&result_fmt.to_be_bytes());
        buf.extend_from_slice(&frame(b'B', &b));
        buf.extend_from_slice(&frame(b'D', &[b'P', 0]));
        buf.extend_from_slice(&frame(b'E', &[0, 0, 0, 0, 0]));
        buf.extend_from_slice(&frame(b'S', &[]));

        self.stream.write_all(&buf).await.unwrap();
        decode_outcome(&self.read_until_ready().await)
    }
}

async fn assert_same_prepared(
    fast: &mut WireClient,
    slow: &mut WireClient,
    stmt_name: &str,
    sql: &str,
    param_oids: &[i32],
    param_sets: &[Vec<Option<Vec<u8>>>],
) {
    let pf = fast.parse(stmt_name, sql, param_oids).await;
    let ps = slow.parse(stmt_name, sql, param_oids).await;
    assert_eq!(pf, ps, "parse mismatch for {sql}");
    if pf.error_code.is_some() {
        return;
    }
    for params in param_sets {
        let refs: Vec<Option<&[u8]>> = params.iter().map(|p| p.as_deref()).collect();
        for fmt in [0i16, 1i16] {
            let of = fast.bind_describe_exec(stmt_name, &refs, 0, fmt).await;
            let os = slow.bind_describe_exec(stmt_name, &refs, 0, fmt).await;
            assert_eq!(
                of, os,
                "prepared mismatch (fmt={fmt}) for `{sql}` with params={params:?}"
            );
        }
    }
}

async fn assert_same_oneshot(
    fast: &mut WireClient,
    slow: &mut WireClient,
    sql: &str,
    param_oids: &[i32],
    params: &[Option<Vec<u8>>],
) {
    let refs: Vec<Option<&[u8]>> = params.iter().map(|p| p.as_deref()).collect();
    for fmt in [0i16, 1i16] {
        let of = fast.extended_oneshot(sql, param_oids, &refs, fmt).await;
        let os = slow.extended_oneshot(sql, param_oids, &refs, fmt).await;
        assert_eq!(
            of, os,
            "oneshot mismatch (fmt={fmt}) for `{sql}` with params={params:?}"
        );
    }
}

fn p_str(s: impl AsRef<str>) -> Option<Vec<u8>> {
    Some(s.as_ref().as_bytes().to_vec())
}

#[tokio::test]
async fn randomized_differential_all_shapes_types_and_wire_formats() {
    let servers = DualServers::start().await;
    let mut fast = servers.connect_fast("postgres").await;
    let mut slow = servers.connect_slow("postgres").await;

    // Seed tables covering int2, int4, int8, text, uuid, timestamptz, composite indexes,
    // missing trailing column defaults (ADD COLUMN), and >64 columns.
    let setup = "
        CREATE TABLE orders (
            id INT8 PRIMARY KEY,
            user_id INT4 NOT NULL,
            email TEXT UNIQUE,
            tag TEXT,
            created_at TIMESTAMPTZ NOT NULL,
            note TEXT
        );
        CREATE INDEX idx_orders_user ON orders (user_id);
        CREATE INDEX idx_orders_user_tag ON orders (user_id, tag);
        CREATE INDEX idx_orders_ts ON orders (created_at);

        INSERT INTO orders (id, user_id, email, tag, created_at, note)
        SELECT
            i,
            (i % 17)::int4,
            CASE WHEN i % 11 = 0 THEN NULL ELSE 'user_' || i || '.invalid.test' END,
            CASE WHEN i % 5 = 0 THEN NULL ELSE 'tag_' || (i % 4) END,
            TIMESTAMPTZ '2026-01-01 00:00:00+00' + ((i % 20) * INTERVAL '1 hour'),
            CASE WHEN i % 7 = 0 THEN NULL ELSE 'note_' || i END
        FROM generate_series(1, 220) i;

        ALTER TABLE orders ADD COLUMN added_def TEXT DEFAULT 'legacy_default';
        ALTER TABLE orders ADD COLUMN added_null INT4;

        INSERT INTO orders (id, user_id, email, tag, created_at, note, added_def, added_null)
        VALUES
            (221, 3, 'extra221.invalid.test', 'tag_1', TIMESTAMPTZ '2026-01-01 03:00:00+00', 'new', 'custom', 99),
            (222, 3, 'extra222.invalid.test', 'tag_1', TIMESTAMPTZ '2026-01-01 03:00:00+00', NULL, NULL, 100);

        CREATE TABLE small_pk (id INT2 PRIMARY KEY, v TEXT);
        INSERT INTO small_pk SELECT i::int2, 's' || i FROM generate_series(-20, 40) i;

        CREATE TABLE text_pk (k TEXT PRIMARY KEY, grp INT4, payload TEXT);
        CREATE INDEX idx_text_grp ON text_pk (grp);
        INSERT INTO text_pk SELECT 'key_' || lpad(i::text, 3, '0'), i % 5, 'p' || i FROM generate_series(1, 60) i;

        CREATE TABLE uuid_pk (
            u UUID PRIMARY KEY,
            grp INT4,
            label TEXT UNIQUE
        );
        CREATE INDEX idx_uuid_grp ON uuid_pk (grp);
    ";
    assert_eq!(fast.simple(setup).await.error_code, None);

    // Populate UUID rows deterministically.
    let mut uuids = Vec::new();
    for i in 1..=40u32 {
        let u = format!("00000000-0000-4000-8000-{i:012x}");
        let sql = format!(
            "INSERT INTO uuid_pk VALUES ('{u}'::uuid, {}, 'lbl_{i}')",
            i % 6
        );
        assert_eq!(fast.simple(&sql).await.error_code, None);
        uuids.push(u);
    }

    // Wide table (>64 columns) with secondary index + ADD COLUMN default.
    let mut wide_cols = vec!["id INT8 PRIMARY KEY".to_string(), "grp INT4".to_string()];
    for c in 2..72 {
        wide_cols.push(format!("c{c} INT4"));
    }
    let create_wide = format!(
        "CREATE TABLE wide_t ({}); CREATE INDEX idx_wide_grp ON wide_t (grp);",
        wide_cols.join(", ")
    );
    assert_eq!(fast.simple(&create_wide).await.error_code, None);
    for i in 1..=30 {
        let mut vals = vec![i.to_string(), (i % 4).to_string()];
        for c in 2..72 {
            vals.push(((i + c) % 100).to_string());
        }
        let ins = format!("INSERT INTO wide_t VALUES ({})", vals.join(", "));
        assert_eq!(fast.simple(&ins).await.error_code, None);
    }
    assert_eq!(
        fast.simple("ALTER TABLE wide_t ADD COLUMN tail_def TEXT DEFAULT 'tail_val'")
            .await
            .error_code,
        None
    );

    // Perform updates and deletes so indexes see churn before differential reads.
    assert_eq!(
        fast.simple(
            "UPDATE orders SET user_id = 3, tag = 'tag_2', email = 'moved.invalid.test' WHERE id = 10;
             UPDATE orders SET user_id = 19, email = NULL WHERE id = 20;
             DELETE FROM orders WHERE id IN (3, 37, 54, 71);"
        )
        .await
        .error_code,
        None
    );

    let mut rng = StdRng::seed_from_u64(0x3B00_2026);

    // 1. Unique index lookups (email, uuid label) with text & binary results, LIMIT/OFFSET, schema names.
    let unique_queries = [
        (
            "u_email_1",
            "SELECT id, user_id, email, added_def, added_null FROM orders WHERE email = $1",
            vec![25],
        ),
        (
            "u_email_orm",
            "SELECT \"public\".\"orders\".\"id\", \"public\".\"orders\".\"added_def\" FROM \"public\".\"orders\" WHERE \"public\".\"orders\".\"email\" = $1 AND 1=1 LIMIT 1",
            vec![25],
        ),
        (
            "u_email_star",
            "SELECT o.* FROM \"public\".\"orders\" AS o WHERE o.email = $1 OFFSET $2 LIMIT $3",
            vec![25, 20, 20],
        ),
    ];
    for (name, sql, oids) in &unique_queries {
        let mut param_sets = Vec::new();
        for _ in 0..16 {
            let email = match rng.random_range(0..6) {
                0 => p_str("moved.invalid.test"),
                1 => p_str("extra221.invalid.test"),
                2 => p_str("missing.invalid.test"),
                3 => None,
                _ => p_str(format!("user_{}.invalid.test", rng.random_range(1..=220))),
            };
            if oids.len() == 1 {
                param_sets.push(vec![email]);
            } else {
                let off = match rng.random_range(0..5) {
                    0 => None,
                    1 => p_str("0"),
                    2 => p_str("1"),
                    3 => p_str("-1"),
                    _ => p_str("200"),
                };
                let lim = match rng.random_range(0..5) {
                    0 => None,
                    1 => p_str("0"),
                    2 => p_str("1"),
                    3 => p_str("-2"),
                    _ => p_str("5"),
                };
                param_sets.push(vec![email, off, lim]);
            }
        }
        assert_same_prepared(&mut fast, &mut slow, name, sql, oids, &param_sets).await;
    }

    // 2. Non-unique single & composite index lookups: NO ORDER BY, ORDER BY idx_col, ORDER BY pk ASC/DESC,
    //    LIMIT & OFFSET constants and params, timestamptz index, >64 column wide table.
    let idx_queries: Vec<(&str, &str, Vec<i32>)> = vec![
        (
            "idx_no_ob",
            "SELECT id, user_id, tag, added_def FROM orders WHERE user_id = $1 LIMIT 10",
            vec![23],
        ),
        (
            "idx_lim_param",
            "SELECT id, note, added_def FROM orders WHERE user_id = $1 LIMIT $2 OFFSET $3",
            vec![23, 20, 20],
        ),
        (
            "idx_ob_pk_asc",
            "SELECT id, user_id, added_def FROM orders WHERE user_id = $1 ORDER BY id ASC LIMIT $2 OFFSET $3",
            vec![23, 20, 20],
        ),
        (
            "idx_ob_pk_desc",
            "SELECT id, user_id, added_def FROM orders WHERE user_id = $1 ORDER BY id DESC LIMIT $2 OFFSET $3",
            vec![23, 20, 20],
        ),
        (
            "idx_ob_idx_desc",
            "SELECT id, user_id FROM orders WHERE user_id = $1 ORDER BY user_id DESC LIMIT 12",
            vec![23],
        ),
        (
            "idx_ob_idx_then_pk_desc",
            "SELECT id, user_id FROM orders WHERE user_id = $1 ORDER BY user_id ASC, id DESC LIMIT 8",
            vec![23],
        ),
        (
            "idx_comp",
            "SELECT id, user_id, tag, added_def FROM orders WHERE user_id = $1 AND tag = $2 LIMIT $3 OFFSET $4",
            vec![23, 25, 20, 20],
        ),
        (
            "idx_comp_desc",
            "SELECT id, user_id, tag FROM orders WHERE tag = $2 AND user_id = $1 ORDER BY id DESC LIMIT 10",
            vec![23, 25],
        ),
        (
            "idx_ts",
            "SELECT id, created_at, added_def FROM orders WHERE created_at = $1 ORDER BY id DESC LIMIT 5",
            vec![1184],
        ),
        (
            "idx_wide",
            "SELECT * FROM wide_t WHERE grp = $1 ORDER BY id DESC LIMIT $2 OFFSET $3",
            vec![23, 20, 20],
        ),
    ];

    for (name, sql, oids) in &idx_queries {
        let mut param_sets = Vec::new();
        for _ in 0..14 {
            let uid = match rng.random_range(0..6) {
                0 => p_str("3"),
                1 => p_str("999"),
                2 => None,
                _ => p_str(rng.random_range(0..18).to_string()),
            };
            let lim = match rng.random_range(0..7) {
                0 => p_str("0"),
                1 => p_str("1"),
                2 => p_str("5"),
                3 => p_str("20"),
                4 => None,
                5 => p_str("-1"),
                _ => p_str("200"),
            };
            let off = match rng.random_range(0..6) {
                0 => p_str("0"),
                1 => p_str("2"),
                2 => p_str("15"),
                3 => None,
                4 => p_str("-3"),
                _ => p_str("150"),
            };
            let tag = match rng.random_range(0..5) {
                0 => p_str("tag_1"),
                1 => p_str("tag_2"),
                2 => p_str("no_such_tag"),
                3 => None,
                _ => p_str(format!("tag_{}", rng.random_range(0..4))),
            };
            let params = match *name {
                "idx_no_ob" | "idx_ob_idx_desc" | "idx_ob_idx_then_pk_desc" => vec![uid],
                "idx_lim_param" | "idx_ob_pk_asc" | "idx_ob_pk_desc" => vec![uid, lim, off],
                "idx_comp" => vec![uid, tag, lim, off],
                "idx_comp_desc" => vec![uid, tag],
                "idx_ts" => {
                    let h = rng.random_range(0..22);
                    vec![if h == 21 {
                        None
                    } else {
                        p_str(format!("2026-01-01 {h:02}:00:00+00"))
                    }]
                }
                "idx_wide" => vec![p_str(rng.random_range(0..5).to_string()), lim, off],
                _ => unreachable!(),
            };
            param_sets.push(params);
        }
        assert_same_prepared(&mut fast, &mut slow, name, sql, oids, &param_sets).await;
    }

    // 3. PK IN (list) & PK = ANY($1) across int2, int8, text, uuid; duplicates, NULLs,
    //    missing keys, out-of-range ints, empty arrays, NULL arrays, >128 items, ORDER BY, LIMIT/OFFSET.
    assert_same_prepared(
        &mut fast,
        &mut slow,
        "pk_in5",
        "SELECT id, user_id, added_def FROM orders WHERE id IN ($1, $2, $3, $4, $5)",
        &[20, 20, 20, 20, 20],
        &[
            vec![
                p_str("50"),
                p_str("10"),
                p_str("10"),
                p_str("999"),
                p_str("221"),
            ],
            vec![None, p_str("5"), None, p_str("3"), p_str("1")],
            vec![None, None, None, None, None],
            vec![
                p_str("222"),
                p_str("1"),
                p_str("221"),
                p_str("1"),
                p_str("2"),
            ],
        ],
    )
    .await;

    assert_same_prepared(
        &mut fast,
        &mut slow,
        "pk_in5_desc_lim",
        "SELECT id, note, added_def FROM orders WHERE id IN ($1, $2, $3, $4, $5) ORDER BY id DESC LIMIT $6 OFFSET $7",
        &[20, 20, 20, 20, 20, 20, 20],
        &[
            vec![
                p_str("100"),
                p_str("5"),
                p_str("50"),
                p_str("5"),
                p_str("221"),
                p_str("2"),
                p_str("1"),
            ],
            vec![
                p_str("100"),
                None,
                p_str("50"),
                p_str("9999"),
                p_str("1"),
                p_str("0"),
                p_str("0"),
            ],
            vec![
                p_str("100"),
                p_str("5"),
                p_str("50"),
                p_str("1"),
                p_str("221"),
                None,
                p_str("2"),
            ],
            vec![
                p_str("100"),
                p_str("5"),
                p_str("50"),
                p_str("1"),
                p_str("221"),
                p_str("-1"),
                p_str("0"),
            ],
        ],
    )
    .await;

    // INT8 = ANY($1) with duplicates, NULLs, missing, empty, NULL array, >128 elements
    let big_arr = format!(
        "{{{}}}",
        (1..=160)
            .map(|i| i.to_string())
            .collect::<Vec<_>>()
            .join(",")
    );
    assert_same_prepared(
        &mut fast,
        &mut slow,
        "pk_any_int8",
        "SELECT id, added_def FROM orders WHERE id = ANY($1)",
        &[1016], // int8[]
        &[
            vec![p_str("{50,1,50,NULL,221,9999,2}")],
            vec![p_str("{}")],
            vec![p_str("{NULL,NULL}")],
            vec![None],
            vec![p_str(&big_arr)],
        ],
    )
    .await;

    assert_same_prepared(
        &mut fast,
        &mut slow,
        "pk_any_int8_desc",
        "SELECT id, added_def FROM orders WHERE id = ANY($1::int8[]) ORDER BY id DESC LIMIT 3 OFFSET 1",
        &[1016],
        &[
            vec![p_str("{221,10,50,2,10,NULL,999}")],
            vec![p_str("{}")],
            vec![None],
        ],
    )
    .await;

    // INT2 PK with negative values, out-of-range int8 values in IN list, and int2[]
    assert_same_oneshot(
        &mut fast,
        &mut slow,
        "SELECT id, v FROM small_pk WHERE id IN (-10, 100000, 5, -10, NULL, 0)",
        &[],
        &[],
    )
    .await;
    assert_same_prepared(
        &mut fast,
        &mut slow,
        "pk_any_int2",
        "SELECT id, v FROM small_pk WHERE id = ANY($1) ORDER BY id DESC",
        &[1005], // int2[]
        &[vec![p_str("{10,-5,10,NULL,40,999}")], vec![None]],
    )
    .await;

    // TEXT PK IN and = ANY(text[])
    assert_same_prepared(
        &mut fast,
        &mut slow,
        "pk_in_text",
        "SELECT k, payload FROM text_pk WHERE k IN ($1, $2, $3, $4)",
        &[25, 25, 25, 25],
        &[
            vec![
                p_str("key_010"),
                p_str("key_002"),
                p_str("key_010"),
                p_str("missing"),
            ],
            vec![None, p_str("key_005"), None, p_str("key_001")],
        ],
    )
    .await;
    assert_same_prepared(
        &mut fast,
        &mut slow,
        "pk_any_text",
        "SELECT k, payload FROM text_pk WHERE k = ANY($1) ORDER BY k DESC LIMIT 3",
        &[1009], // text[]
        &[
            vec![p_str("{key_030,key_005,key_030,NULL,key_015,missing}")],
            vec![p_str("{}")],
            vec![None],
        ],
    )
    .await;

    // UUID PK IN and = ANY(uuid[]) and secondary index on uuid table
    assert_same_prepared(
        &mut fast,
        &mut slow,
        "pk_in_uuid",
        "SELECT u, label FROM uuid_pk WHERE u IN ($1, $2, $3)",
        &[2950, 2950, 2950],
        &[
            vec![p_str(&uuids[10]), p_str(&uuids[2]), p_str(&uuids[10])],
            vec![
                None,
                p_str(&uuids[0]),
                p_str("00000000-0000-4000-8000-ffffffffffff"),
            ],
        ],
    )
    .await;
    let uuid_arr = format!("{{{},{},NULL,{}}}", uuids[20], uuids[3], uuids[20]);
    assert_same_prepared(
        &mut fast,
        &mut slow,
        "pk_any_uuid",
        "SELECT u, label FROM uuid_pk WHERE u = ANY($1) ORDER BY u DESC",
        &[2951], // uuid[]
        &[vec![p_str(&uuid_arr)], vec![None]],
    )
    .await;
    assert_same_prepared(
        &mut fast,
        &mut slow,
        "idx_uuid_grp",
        "SELECT u, label FROM uuid_pk WHERE grp = $1 ORDER BY u DESC LIMIT 4 OFFSET 1",
        &[23],
        &[vec![p_str("2")], vec![p_str("5")], vec![p_str("99")]],
    )
    .await;
}

#[tokio::test]
async fn stale_and_dangling_index_entries_are_rechecked_and_skipped() {
    let servers = DualServers::start().await;
    let mut fast = servers.connect_fast("postgres").await;
    let mut slow = servers.connect_slow("postgres").await;

    assert_eq!(
        fast.simple(
            "CREATE TABLE items (id INT8 PRIMARY KEY, grp INT4 NOT NULL, name TEXT);
             CREATE INDEX idx_items_grp ON items (grp);
             INSERT INTO items VALUES
                (10, 7, 'live_10'),
                (20, 99, 'moved_20'),
                (30, 7, 'live_30'),
                (40, 7, 'live_40');"
        )
        .await
        .error_code,
        None
    );

    // Inject two stale index entries directly into storage for grp = 7:
    // 1. A dangling entry pointing to nonexistent row id = 5
    // 2. A stale entry pointing to live row id = 20 whose grp is actually 99 (not 7!)
    let snap = servers.store.read_branch("main").unwrap();
    let schema = load_table(&snap, "items").unwrap().unwrap();
    let idx = schema
        .indexes
        .iter()
        .find(|i| i.name == "idx_items_grp")
        .unwrap();
    let rk_deleted = encode_row_key_i64_stack(schema.id, 5);
    let rk_stale = encode_row_key_i64_stack(schema.id, 20);
    let ik_deleted = encode_index_key(schema.id, idx.id, &[Value::Int64(7)], &rk_deleted);
    let ik_stale = encode_index_key(schema.id, idx.id, &[Value::Int64(7)], &rk_stale);
    let mut wb = WriteBatch::new("main").with_message("inject stale index entries");
    wb.put(ik_deleted, Vec::new());
    wb.put(ik_stale, Vec::new());
    servers.store.commit(wb).unwrap();

    // Verify stale/dangling entries are skipped AND do NOT consume OFFSET or LIMIT!
    for sql in [
        "SELECT id, name FROM items WHERE grp = $1 LIMIT 1",
        "SELECT id, name FROM items WHERE grp = $1 LIMIT 2 OFFSET 1",
        "SELECT id, name FROM items WHERE grp = $1 ORDER BY id DESC LIMIT 2 OFFSET 1",
        "SELECT name FROM items WHERE grp = $1 LIMIT 5",
    ] {
        assert_same_oneshot(&mut fast, &mut slow, sql, &[23], &[p_str("7")]).await;
    }

    // Confirm actual rows returned by fast path exclude id=5 and id=20.
    let res = fast
        .extended_oneshot(
            "SELECT id FROM items WHERE grp = $1 LIMIT 2 OFFSET 1",
            &[23],
            &[Some(b"7")],
            0,
        )
        .await;
    assert_eq!(res.error_code, None);
    assert_eq!(
        res.rows,
        vec![vec![Some(b"30".to_vec())], vec![Some(b"40".to_vec())]]
    );

    // Inject 200 stale entries (100..300) between live id=40 and live id=400: still under
    // MAX_INDEX_SCAN_ENTRIES (256), so fast path succeeds without bailing out.
    assert_eq!(
        fast.simple("INSERT INTO items VALUES (400, 7, 'live_400'), (900, 7, 'live_900')")
            .await
            .error_code,
        None
    );
    let mut wb = WriteBatch::new("main").with_message("inject 200 stale index entries");
    for fake_id in 100..300i64 {
        let rk = encode_row_key_i64_stack(schema.id, fake_id);
        let ik = encode_index_key(schema.id, idx.id, &[Value::Int64(7)], &rk);
        wb.put(ik, Vec::new());
    }
    servers.store.commit(wb).unwrap();

    for sql in [
        "SELECT id, name FROM items WHERE grp = $1 LIMIT 5",
        "SELECT id, name FROM items WHERE grp = $1 ORDER BY id DESC LIMIT 5",
    ] {
        assert_same_oneshot(&mut fast, &mut slow, sql, &[23], &[p_str("7")]).await;
    }

    // Inject 100 more stale entries (500..600 -> 300 total stale entries): fast path emits
    // id=10, 30, 40, 400 and then exceeds MAX_INDEX_SCAN_ENTRIES (256) before reaching id=900,
    // bailing out mid-stream and truncating buffered wire bytes cleanly before fallback.
    let mut wb = WriteBatch::new("main").with_message("inject 100 more stale index entries");
    for fake_id in 500..600i64 {
        let rk = encode_row_key_i64_stack(schema.id, fake_id);
        let ik = encode_index_key(schema.id, idx.id, &[Value::Int64(7)], &rk);
        wb.put(ik, Vec::new());
    }
    servers.store.commit(wb).unwrap();

    for sql in [
        "SELECT id, name FROM items WHERE grp = $1 LIMIT 5",
        "SELECT id, name FROM items WHERE grp = $1 ORDER BY id DESC LIMIT 5",
    ] {
        assert_same_oneshot(&mut fast, &mut slow, sql, &[23], &[p_str("7")]).await;
    }
}

#[tokio::test]
async fn prepared_invalidation_ddl_rls_role_search_path_tx_and_timeout() {
    let servers = DualServers::start().await;
    let mut fast = servers.connect_fast("postgres").await;
    let mut slow = servers.connect_slow("postgres").await;
    let mut ddl = servers.connect_fast("postgres").await;

    assert_eq!(
        fast.simple(
            "CREATE SCHEMA s1;
             CREATE SCHEMA s2;
             CREATE TABLE s1.t (id INT8 PRIMARY KEY, grp INT4, email TEXT UNIQUE, val TEXT);
             CREATE INDEX t_grp ON s1.t (grp);
             INSERT INTO s1.t VALUES (1, 10, 'a.s1.test', 'from_s1_1'), (2, 10, 'b.s1.test', 'from_s1_2');
             CREATE TABLE s2.t (id INT8 PRIMARY KEY, grp INT4, email TEXT UNIQUE, val TEXT);
             CREATE INDEX t2_grp ON s2.t (grp);
             INSERT INTO s2.t VALUES (1, 10, 'a.s1.test', 'from_s2_1'), (2, 10, 'b.s1.test', 'from_s2_2');"
        )
        .await
        .error_code,
        None
    );

    assert_eq!(fast.simple("SET search_path = s1").await.error_code, None);
    assert_eq!(slow.simple("SET search_path = s1").await.error_code, None);

    let q_idx = "SELECT id, val FROM t WHERE grp = $1 LIMIT 5";
    let q_uniq = "SELECT id, val FROM t WHERE email = $1";
    let q_in = "SELECT id, val FROM t WHERE id IN ($1, $2)";
    let q_star = "SELECT * FROM t WHERE grp = $1 LIMIT 5";

    for (name, sql, oids) in [
        ("p_idx", q_idx, &[23][..]),
        ("p_uniq", q_uniq, &[25][..]),
        ("p_in", q_in, &[20, 20][..]),
        ("p_star", q_star, &[23][..]),
    ] {
        assert_eq!(fast.parse(name, sql, oids).await.error_code, None);
        assert_eq!(slow.parse(name, sql, oids).await.error_code, None);
    }

    // Warm up on s1.
    for fmt in [0i16, 1i16] {
        assert_eq!(
            fast.bind_describe_exec("p_idx", &[Some(b"10")], 0, fmt)
                .await,
            slow.bind_describe_exec("p_idx", &[Some(b"10")], 0, fmt)
                .await
        );
        assert_eq!(
            fast.bind_describe_exec("p_uniq", &[Some(b"a.s1.test")], 0, fmt)
                .await,
            slow.bind_describe_exec("p_uniq", &[Some(b"a.s1.test")], 0, fmt)
                .await
        );
        assert_eq!(
            fast.bind_describe_exec("p_in", &[Some(b"2"), Some(b"1")], 0, fmt)
                .await,
            slow.bind_describe_exec("p_in", &[Some(b"2"), Some(b"1")], 0, fmt)
                .await
        );
        assert_eq!(
            fast.bind_describe_exec("p_star", &[Some(b"10")], 0, fmt)
                .await,
            slow.bind_describe_exec("p_star", &[Some(b"10")], 0, fmt)
                .await
        );
    }

    // 1. SET search_path = s2 must invalidate prepared fast plans and read s2.t!
    assert_eq!(fast.simple("SET search_path = s2").await.error_code, None);
    assert_eq!(slow.simple("SET search_path = s2").await.error_code, None);
    let r_fast = fast.bind_describe_exec("p_idx", &[Some(b"10")], 0, 0).await;
    let r_slow = slow.bind_describe_exec("p_idx", &[Some(b"10")], 0, 0).await;
    assert_eq!(r_fast, r_slow);
    assert_eq!(r_fast.rows[0][1], Some(b"from_s2_1".to_vec()));
    assert_eq!(
        fast.bind_describe_exec("p_in", &[Some(b"1"), Some(b"2")], 0, 0)
            .await,
        slow.bind_describe_exec("p_in", &[Some(b"1"), Some(b"2")], 0, 0)
            .await
    );

    // Switch back to s1.
    assert_eq!(fast.simple("SET search_path = s1").await.error_code, None);
    assert_eq!(slow.simple("SET search_path = s1").await.error_code, None);

    // 2. DROP INDEX on another connection must invalidate p_idx cleanly.
    assert_eq!(ddl.simple("DROP INDEX s1.t_grp").await.error_code, None);
    assert_eq!(
        fast.bind_describe_exec("p_idx", &[Some(b"10")], 0, 0).await,
        slow.bind_describe_exec("p_idx", &[Some(b"10")], 0, 0).await
    );
    assert_eq!(
        ddl.simple("CREATE INDEX t_grp ON s1.t (grp)")
            .await
            .error_code,
        None
    );

    // 3. ADD COLUMN with default + without default on another connection:
    //    - `p_star` without Describe Portal must return 0A000 (cached plan must not change result type).
    //    - `p_star` WITH Describe Portal re-describes and returns the stored default on old short rows!
    //    - `p_idx` / `p_in` must still succeed.
    assert_eq!(
        ddl.simple("ALTER TABLE s1.t ADD COLUMN tag TEXT DEFAULT 'def_tag'")
            .await
            .error_code,
        None
    );
    assert_eq!(
        ddl.simple("ALTER TABLE s1.t ADD COLUMN opt_int INT4")
            .await
            .error_code,
        None
    );
    let star_no_desc_fast = fast
        .bind_exec_no_describe("p_star", &[Some(b"10")], 0, 0)
        .await;
    let star_no_desc_slow = slow
        .bind_exec_no_describe("p_star", &[Some(b"10")], 0, 0)
        .await;
    assert_eq!(star_no_desc_fast.error_code.as_deref(), Some("0A000"));
    assert_eq!(star_no_desc_fast, star_no_desc_slow);

    let star_desc_fast = fast
        .bind_describe_exec("p_star", &[Some(b"10")], 0, 0)
        .await;
    let star_desc_slow = slow
        .bind_describe_exec("p_star", &[Some(b"10")], 0, 0)
        .await;
    assert_eq!(star_desc_fast.error_code, None);
    assert_eq!(star_desc_fast, star_desc_slow);
    assert_eq!(star_desc_fast.rows[0][4], Some(b"def_tag".to_vec()));
    assert_eq!(star_desc_fast.rows[0][5], None);

    assert_same_prepared(
        &mut fast,
        &mut slow,
        "p_star_new",
        "SELECT * FROM t WHERE grp = $1 LIMIT 5",
        &[23],
        &[vec![p_str("10")]],
    )
    .await;
    assert_same_prepared(
        &mut fast,
        &mut slow,
        "p_in_star_new",
        "SELECT * FROM t WHERE id IN ($1, $2)",
        &[20, 20],
        &[vec![p_str("1"), p_str("2")]],
    )
    .await;

    // 4. ENABLE ROW LEVEL SECURITY + POLICY + SET ROLE must invalidate and filter rows!
    assert_eq!(
        ddl.simple(
            "ALTER TABLE s1.t ENABLE ROW LEVEL SECURITY;
             CREATE POLICY only_id_2 ON s1.t FOR SELECT USING (id = 2);"
        )
        .await
        .error_code,
        None
    );
    assert_eq!(fast.simple("SET ROLE app_user").await.error_code, None);
    assert_eq!(slow.simple("SET ROLE app_user").await.error_code, None);
    for (name, params) in [
        ("p_idx", vec![Some(&b"10"[..])]),
        ("p_uniq", vec![Some(&b"a.s1.test"[..])]),
        ("p_in", vec![Some(&b"1"[..]), Some(&b"2"[..])]),
    ] {
        let rf = fast.bind_describe_exec(name, &params, 0, 0).await;
        let rs = slow.bind_describe_exec(name, &params, 0, 0).await;
        assert_eq!(rf, rs, "RLS mismatch for {name}");
    }
    let rls_rows = fast
        .bind_describe_exec("p_in", &[Some(b"1"), Some(b"2")], 0, 0)
        .await;
    assert_eq!(rls_rows.rows.len(), 1);
    assert_eq!(rls_rows.rows[0][0], Some(b"2".to_vec()));

    assert_eq!(fast.simple("RESET ROLE").await.error_code, None);
    assert_eq!(slow.simple("RESET ROLE").await.error_code, None);
    assert_eq!(
        ddl.simple("ALTER TABLE s1.t DISABLE ROW LEVEL SECURITY")
            .await
            .error_code,
        None
    );

    // 5. Open transaction with staged writes must see staged rows (falls back cleanly).
    assert_eq!(fast.simple("BEGIN").await.error_code, None);
    assert_eq!(
        fast.simple(
            "INSERT INTO s1.t (id, grp, email, val) VALUES (3, 10, 'c.s1.test', 'staged_3')"
        )
        .await
        .error_code,
        None
    );
    let tx_idx = fast.bind_describe_exec("p_idx", &[Some(b"10")], 0, 0).await;
    assert_eq!(tx_idx.rows.len(), 3);
    assert_eq!(tx_idx.rows[2][1], Some(b"staged_3".to_vec()));
    let tx_in = fast
        .bind_describe_exec("p_in", &[Some(b"1"), Some(b"3")], 0, 0)
        .await;
    assert_eq!(tx_in.rows.len(), 2);
    assert_eq!(tx_in.rows[1][1], Some(b"staged_3".to_vec()));
    assert_eq!(fast.simple("ROLLBACK").await.error_code, None);

    // 6. SERIALIZABLE transaction, track_reads, AS OF, and FOR UPDATE all match general path.
    assert_eq!(
        fast.simple("BEGIN ISOLATION LEVEL SERIALIZABLE")
            .await
            .error_code,
        None
    );
    assert_eq!(
        slow.simple("BEGIN ISOLATION LEVEL SERIALIZABLE")
            .await
            .error_code,
        None
    );
    assert_eq!(
        fast.bind_describe_exec("p_idx", &[Some(b"10")], 0, 0).await,
        slow.bind_describe_exec("p_idx", &[Some(b"10")], 0, 0).await
    );
    assert_eq!(fast.simple("ROLLBACK").await.error_code, None);
    assert_eq!(slow.simple("ROLLBACK").await.error_code, None);

    // track_reads
    assert_eq!(
        fast.simple("SET kvist.track_reads = on").await.error_code,
        None
    );
    assert_eq!(
        slow.simple("SET kvist.track_reads = on").await.error_code,
        None
    );
    assert_eq!(
        fast.bind_describe_exec("p_idx", &[Some(b"10")], 0, 0).await,
        slow.bind_describe_exec("p_idx", &[Some(b"10")], 0, 0).await
    );
    assert_eq!(
        fast.bind_describe_exec("p_in", &[Some(b"1"), Some(b"2")], 0, 0)
            .await,
        slow.bind_describe_exec("p_in", &[Some(b"1"), Some(b"2")], 0, 0)
            .await
    );
    assert_eq!(
        fast.simple("SET kvist.track_reads = off").await.error_code,
        None
    );
    assert_eq!(
        slow.simple("SET kvist.track_reads = off").await.error_code,
        None
    );

    // AS OF historical snapshot: capture current head, mutate row 1, then read AS OF old commit.
    let old_commit = servers.store.branch_head("main").unwrap();
    assert_eq!(
        ddl.simple("UPDATE s1.t SET val = 'mutated_after_as_of' WHERE id = 1")
            .await
            .error_code,
        None
    );
    let set_as_of = format!("SET kvist.as_of_commit = {}", old_commit.0);
    assert_eq!(fast.simple(&set_as_of).await.error_code, None);
    assert_eq!(slow.simple(&set_as_of).await.error_code, None);
    let asof_fast = fast.bind_describe_exec("p_idx", &[Some(b"10")], 0, 0).await;
    let asof_slow = slow.bind_describe_exec("p_idx", &[Some(b"10")], 0, 0).await;
    assert_eq!(asof_fast, asof_slow);
    assert_eq!(asof_fast.rows[0][1], Some(b"from_s1_1".to_vec()));
    assert_eq!(
        fast.bind_describe_exec("p_in", &[Some(b"1"), Some(b"2")], 0, 0)
            .await,
        slow.bind_describe_exec("p_in", &[Some(b"1"), Some(b"2")], 0, 0)
            .await
    );
    assert_eq!(
        fast.simple("RESET kvist.as_of_commit").await.error_code,
        None
    );
    assert_eq!(
        slow.simple("RESET kvist.as_of_commit").await.error_code,
        None
    );

    // Re-executing an already-completed named portal inside a transaction returns SELECT 0.
    {
        assert_eq!(fast.simple("BEGIN").await.error_code, None);
        let mut buf = Vec::new();
        let mut b = Vec::new();
        b.extend_from_slice(b"done_portal\0p_idx\0");
        b.extend_from_slice(&0i16.to_be_bytes());
        b.extend_from_slice(&1i16.to_be_bytes());
        b.extend_from_slice(&2i32.to_be_bytes());
        b.extend_from_slice(b"10");
        b.extend_from_slice(&0i16.to_be_bytes());
        buf.extend_from_slice(&frame(b'B', &b));
        let mut exec = b"done_portal\0".to_vec();
        exec.extend_from_slice(&0i32.to_be_bytes());
        buf.extend_from_slice(&frame(b'E', &exec));
        buf.extend_from_slice(&frame(b'S', &[]));
        fast.stream.write_all(&buf).await.unwrap();
        let first = decode_outcome(&fast.read_until_ready().await);
        assert_eq!(first.tag.as_deref(), Some("SELECT 2"));

        let mut buf2 = Vec::new();
        buf2.extend_from_slice(&frame(b'E', &exec));
        buf2.extend_from_slice(&frame(b'S', &[]));
        fast.stream.write_all(&buf2).await.unwrap();
        let second = decode_outcome(&fast.read_until_ready().await);
        assert_eq!(second.error_code, None);
        assert_eq!(second.tag.as_deref(), Some("SELECT 0"));
        assert!(second.rows.is_empty());
        assert_eq!(fast.simple("COMMIT").await.error_code, None);
    }

    assert_same_oneshot(
        &mut fast,
        &mut slow,
        "SELECT id, val FROM s1.t WHERE id IN ($1, $2) FOR UPDATE",
        &[20, 20],
        &[p_str("1"), p_str("2")],
    )
    .await;

    // 7. Non-default database isolation.
    assert_eq!(
        ddl.simple("CREATE DATABASE other_db").await.error_code,
        None
    );
    let mut other_fast = servers.connect_fast("other_db").await;
    let mut other_slow = servers.connect_slow("other_db").await;
    assert_eq!(
        other_fast
            .simple(
                "CREATE TABLE t (id INT8 PRIMARY KEY, grp INT4, v TEXT);
                 CREATE INDEX t_grp ON t (grp);
                 INSERT INTO t VALUES (1, 10, 'other_db_1'), (2, 10, 'other_db_2');"
            )
            .await
            .error_code,
        None
    );
    assert_same_prepared(
        &mut other_fast,
        &mut other_slow,
        "od_idx",
        "SELECT id, v FROM t WHERE grp = $1 ORDER BY id DESC LIMIT 2",
        &[23],
        &[vec![p_str("10")]],
    )
    .await;
    assert_same_prepared(
        &mut other_fast,
        &mut other_slow,
        "od_in",
        "SELECT id, v FROM t WHERE id = ANY($1)",
        &[1016],
        &[vec![p_str("{2,1,2,NULL}")]],
    )
    .await;
}

#[tokio::test]
async fn concurrent_ddl_while_running_prepared_fast_multi() {
    let servers = DualServers::start().await;
    let mut setup = servers.connect_fast("postgres").await;
    assert_eq!(
        setup
            .simple(
                "CREATE TABLE c_t (id INT8 PRIMARY KEY, grp INT4, v TEXT);
                 CREATE INDEX c_t_grp ON c_t (grp);
                 INSERT INTO c_t SELECT i, i % 5, 'v' || i FROM generate_series(1, 50) i;"
            )
            .await
            .error_code,
        None
    );

    let mut ddl_client = servers.connect_fast("postgres").await;
    let mut reader = servers.connect_fast("postgres").await;
    assert_eq!(
        reader
            .parse(
                "q_idx",
                "SELECT id, v FROM c_t WHERE grp = $1 ORDER BY id DESC LIMIT 5",
                &[23],
            )
            .await
            .error_code,
        None
    );
    assert_eq!(
        reader
            .parse(
                "q_in",
                "SELECT id, v FROM c_t WHERE id IN ($1, $2, $3)",
                &[20, 20, 20]
            )
            .await
            .error_code,
        None
    );

    let ddl_task = tokio::spawn(async move {
        for round in 0..8 {
            let _ = ddl_client.simple("DROP INDEX IF EXISTS c_t_grp").await;
            let _ = ddl_client.simple("CREATE INDEX c_t_grp ON c_t (grp)").await;
            let _ = ddl_client
                .simple(&format!(
                    "ALTER TABLE c_t ADD COLUMN extra_{round} TEXT DEFAULT 'd{round}'"
                ))
                .await;
        }
    });

    for _ in 0..40 {
        let r1 = reader
            .bind_describe_exec("q_idx", &[Some(b"2")], 0, 0)
            .await;
        assert_eq!(r1.error_code, None, "unexpected error under concurrent DDL");
        assert_eq!(r1.rows.len(), 5);
        let r2 = reader
            .bind_describe_exec("q_in", &[Some(b"30"), Some(b"10"), Some(b"20")], 0, 0)
            .await;
        assert_eq!(r2.error_code, None, "unexpected error under concurrent DDL");
        assert_eq!(r2.rows.len(), 3);
    }

    ddl_task.await.unwrap();
}

#[tokio::test]
async fn sql_unit_plan_respects_fast_multi_toggle_and_interrupt() {
    let store = KvistStore::open_with_io(
        Arc::new(SimIo::new()),
        Arc::new(SimIo::new()),
        Arc::new(SimClock::new(1_700_000_000_000)),
        StoreConfig::default(),
    )
    .unwrap();
    let mut s = Session::new(store, "main");
    s.execute_sql(
        "CREATE TABLE t (id INT8 PRIMARY KEY, g INT4);
         CREATE INDEX tg ON t (g);
         INSERT INTO t VALUES (1, 10), (2, 10);",
    )
    .unwrap();
    let stmt = kvist_sql::parse_one("SELECT id FROM t WHERE g = $1 LIMIT 5").unwrap();
    let kvist_sql::ast::Statement::Query(q) = &stmt else {
        panic!()
    };
    let plan = kvist_sql::FastMultiPlan::compile(&s, &stmt, q, None, &[]).unwrap();

    // In-flight cancel during row emission must report 57014 (`query_canceled`) cleanly.
    let intr = s.interrupt();
    let err = plan
        .run(
            &mut s,
            kvist_sql::FastParams::Ints(&[Some(10)]),
            &[],
            |_| {
                intr.cancel();
                Ok(())
            },
        )
        .unwrap_err();
    assert_eq!(err.sqlstate(), "57014");

    // Terminated session must report 57P01 cleanly before scanning.
    s.interrupt().terminate();
    let err = plan
        .run(
            &mut s,
            kvist_sql::FastParams::Ints(&[Some(10)]),
            &[],
            |_| Ok(()),
        )
        .unwrap_err();
    assert_eq!(err.sqlstate(), "57P01");

    // Disabled toggle skips compilation.
    s.set_fast_multi_enabled(false);
    assert!(kvist_sql::FastMultiPlan::compile(&s, &stmt, q, None, &[]).is_none());
}

#[tokio::test]
async fn index_prefix_order_by_differential_ties_nulls_overlay_and_bailout() {
    let servers = DualServers::start().await;
    let mut fast = servers.connect_fast("postgres").await;
    let mut slow = servers.connect_slow("postgres").await;

    // 1. Randomized table with ties, NULLs, TIMESTAMPTZ, TEXT (UTF-8/case/empty), NUMERIC (-0.0),
    //    FLOAT8 (NaN/-0.0), plus composite (user_id, grp, created_at) and unique (user_id, u_ts).
    assert_eq!(
        fast.simple(
            "CREATE TABLE feed (
                id INT8 PRIMARY KEY,
                user_id INT4 NOT NULL,
                grp INT4 NOT NULL,
                created_at TIMESTAMPTZ,
                u_ts TIMESTAMPTZ,
                label TEXT,
                num NUMERIC,
                flt DOUBLE PRECISION,
                title TEXT NOT NULL
             );
             CREATE INDEX feed_u_ts ON feed (user_id, created_at);
             CREATE UNIQUE INDEX feed_u_uts ON feed (user_id, u_ts);
             CREATE INDEX feed_u_grp_ts ON feed (user_id, grp, created_at);
             CREATE INDEX feed_u_label ON feed (user_id, label);
             CREATE INDEX feed_u_num ON feed (user_id, num);
             CREATE INDEX feed_u_flt ON feed (user_id, flt);

             CREATE TABLE comp_pk (
                k1 INT4 NOT NULL,
                k2 TEXT NOT NULL,
                u INT4 NOT NULL,
                ts INT8,
                v TEXT,
                PRIMARY KEY (k1, k2)
             );
             CREATE INDEX comp_pk_u_ts ON comp_pk (u, ts);

             CREATE TABLE keyless_feed (
                u INT4 NOT NULL,
                ts INT8,
                v TEXT
             );
             CREATE INDEX keyless_u_ts ON keyless_feed (u, ts);"
        )
        .await
        .error_code,
        None
    );

    let mut rng = StdRng::seed_from_u64(0x3B20_2026);
    let mut sql = String::from("INSERT INTO feed VALUES ");
    let labels = [
        "NULL", "'alpha'", "'Alpha'", "'beta'", "''", "'élan'", "'Ωmega'", "'a_0'", "'a_1'",
    ];
    let nums = [
        "NULL",
        "'-0.0'::numeric",
        "'0.0'::numeric",
        "'-1.5'",
        "'1.5'",
    ];
    let flts = [
        "NULL",
        "'NaN'::float8",
        "'-0.0'::float8",
        "'0.0'::float8",
        "'2.5'",
    ];
    for id in 1..=260i64 {
        let uid = if id <= 180 {
            rng.random_range(1..=4)
        } else {
            // user_id = 5: dense ties (only 6 distinct timestamps across 80 rows!)
            5
        };
        let grp = rng.random_range(1..=3);
        // Deliberately heavy ties + NULLs (~15% NULLs)
        let ts = if rng.random_range(0..7) == 0 {
            "NULL".to_string()
        } else {
            let bucket = if uid == 5 {
                rng.random_range(1..=6)
            } else {
                rng.random_range(1..=12)
            };
            format!("TIMESTAMPTZ '2025-06-01 00:00:00+00' + INTERVAL '{bucket} seconds'")
        };
        // Unique nullable timestamp (distinct non-nulls + multiple NULLs for tie testing)
        let uts = if id % 9 == 0 {
            "NULL".to_string()
        } else {
            format!("TIMESTAMPTZ '2025-06-01 00:00:00+00' + INTERVAL '{id} seconds'")
        };
        let lbl = labels[rng.random_range(0..labels.len())];
        let num = nums[rng.random_range(0..nums.len())];
        let flt = flts[rng.random_range(0..flts.len())];
        if id > 1 {
            sql.push(',');
        }
        sql.push_str(&format!(
            "({id},{uid},{grp},{ts},{uts},{lbl},{num},{flt},'post_{id}')"
        ));
    }
    assert_eq!(fast.simple(&sql).await.error_code, None);

    // Seed composite PK & keyless tables with heavy ties + NULLs.
    let mut csql = String::from("INSERT INTO comp_pk VALUES ");
    let mut ksql = String::from("INSERT INTO keyless_feed VALUES ");
    for i in 1..=60i64 {
        let u = (i % 2) + 1;
        let ts = if i % 7 == 0 {
            "NULL".to_string()
        } else {
            ((i % 5) * 10).to_string()
        };
        if i > 1 {
            csql.push(',');
            ksql.push(',');
        }
        csql.push_str(&format!("({},'k_{:02}',{u},{ts},'v_{i}')", (i * 7) % 13, i));
        ksql.push_str(&format!("({u},{ts},'kv_{i}')"));
    }
    assert_eq!(fast.simple(&csql).await.error_code, None);
    assert_eq!(fast.simple(&ksql).await.error_code, None);

    // Differential checks across ASC/DESC, ties crossing LIMIT & OFFSET, NULLS FIRST/LAST,
    // NULL equality param, parameterized $n LIMIT/OFFSET (valid, 0, NULL, negative, >128),
    // trailing PK columns, composite 3-col index, unique nullable index, text/numeric/float keys.
    let uid_params: Vec<Vec<Option<Vec<u8>>>> = vec![
        vec![p_str("1")],
        vec![p_str("2")],
        vec![p_str("5")],
        vec![p_str("999")],
        vec![None], // NULL in equality parameter -> 0 rows
    ];
    for (name, query) in [
        (
            "q_desc_20",
            "SELECT id, created_at, title FROM feed WHERE user_id = $1 ORDER BY created_at DESC LIMIT 20",
        ),
        (
            "q_asc_20",
            "SELECT id, created_at, title FROM feed WHERE user_id = $1 ORDER BY created_at ASC LIMIT 20",
        ),
        (
            "q_desc_tie_cut",
            "SELECT id, created_at FROM feed WHERE user_id = $1 ORDER BY created_at DESC LIMIT 7 OFFSET 3",
        ),
        (
            "q_asc_tie_cut",
            "SELECT id, created_at FROM feed WHERE user_id = $1 ORDER BY created_at ASC LIMIT 7 OFFSET 3",
        ),
        (
            "q_desc_nulls_last",
            "SELECT id, created_at FROM feed WHERE user_id = $1 ORDER BY created_at DESC NULLS LAST LIMIT 15",
        ),
        (
            "q_asc_nulls_first",
            "SELECT id, created_at FROM feed WHERE user_id = $1 ORDER BY created_at ASC NULLS FIRST LIMIT 15",
        ),
        (
            "q_desc_pk_desc",
            "SELECT id, created_at FROM feed WHERE user_id = $1 ORDER BY created_at DESC, id DESC LIMIT 12 OFFSET 2",
        ),
        (
            "q_asc_pk_asc",
            "SELECT id, created_at FROM feed WHERE user_id = $1 ORDER BY created_at ASC, id ASC LIMIT 12 OFFSET 2",
        ),
        (
            "q_uniq_desc",
            "SELECT id, u_ts FROM feed WHERE user_id = $1 ORDER BY u_ts DESC LIMIT 15",
        ),
        (
            "q_comp3_desc",
            "SELECT id, grp, created_at FROM feed WHERE user_id = $1 ORDER BY grp DESC, created_at DESC LIMIT 15 OFFSET 4",
        ),
        (
            "q_comp3_asc",
            "SELECT id, grp, created_at FROM feed WHERE user_id = $1 ORDER BY grp ASC, created_at ASC LIMIT 15 OFFSET 4",
        ),
        (
            "q_text_desc",
            "SELECT id, label FROM feed WHERE user_id = $1 ORDER BY label DESC LIMIT 15 OFFSET 2",
        ),
        (
            "q_text_asc",
            "SELECT id, label FROM feed WHERE user_id = $1 ORDER BY label ASC LIMIT 15 OFFSET 2",
        ),
        (
            "q_num_desc",
            "SELECT id, num FROM feed WHERE user_id = $1 ORDER BY num DESC LIMIT 15",
        ),
        (
            "q_flt_desc",
            "SELECT id, flt FROM feed WHERE user_id = $1 ORDER BY flt DESC LIMIT 15",
        ),
        (
            "q_comp_pk_desc",
            "SELECT k1, k2, ts, v FROM comp_pk WHERE u = $1 ORDER BY ts DESC LIMIT 12 OFFSET 3",
        ),
        (
            "q_keyless_desc",
            "SELECT ts, v FROM keyless_feed WHERE u = $1 ORDER BY ts DESC LIMIT 12 OFFSET 3",
        ),
    ] {
        assert_same_prepared(&mut fast, &mut slow, name, query, &[23], &uid_params).await;
    }

    // Two leading eq cols + trailing order col + parameterized LIMIT & OFFSET (incl. NULL/0/-1/200)
    assert_same_prepared(
        &mut fast,
        &mut slow,
        "q_param_lim",
        "SELECT id, created_at FROM feed WHERE user_id = $1 AND grp = $2 ORDER BY created_at DESC LIMIT $3 OFFSET $4",
        &[23, 23, 20, 20],
        &[
            vec![p_str("5"), p_str("1"), p_str("5"), p_str("2")],
            vec![p_str("5"), p_str("1"), p_str("0"), p_str("0")],
            vec![p_str("5"), p_str("1"), None, p_str("0")],
            vec![p_str("5"), p_str("1"), p_str("200"), p_str("0")],
            vec![p_str("5"), p_str("1"), p_str("-1"), p_str("0")],
            vec![None, p_str("1"), p_str("5"), p_str("0")],
            vec![p_str("5"), None, p_str("5"), p_str("0")],
        ],
    )
    .await;

    // 2. Oversized tie group (> MAX_TIE_GROUP = 128) AFTER 5 distinct earlier rows:
    //    fast path emits 5 rows, then hits the tie-group cap at row 134, bails, truncates `out`,
    //    and falls back to the general executor with zero duplicate/corrupt wire bytes.
    let mut tie_sql = String::from("INSERT INTO feed VALUES ");
    for i in 1..=5i64 {
        let id = 10_000 + i;
        if i > 1 {
            tie_sql.push(',');
        }
        tie_sql.push_str(&format!(
            "({id}, 77, 1, TIMESTAMPTZ '2026-01-01 00:00:00+00' + INTERVAL '{i} seconds', NULL, 'hi', 0, 0, 'top_{i}')"
        ));
    }
    for i in 1..=160i64 {
        let id = 20_000 + i;
        tie_sql.push_str(&format!(
            ",({id}, 77, 1, TIMESTAMPTZ '2025-12-31 00:00:00+00', NULL, 'tie', 0, 0, 'tie_{i}')"
        ));
    }
    assert_eq!(fast.simple(&tie_sql).await.error_code, None);

    assert_same_prepared(
        &mut fast,
        &mut slow,
        "q_big_tie",
        "SELECT id, title FROM feed WHERE user_id = $1 ORDER BY created_at DESC LIMIT 20",
        &[23],
        &[vec![p_str("77")]],
    )
    .await;

    // 3. Stale index entry whose `created_at` (order_col) changed while `user_id` stayed the same,
    //    plus a dangling entry pointing to a deleted row.
    assert_eq!(
        fast.simple(
            "INSERT INTO feed VALUES
                (30001, 88, 1, TIMESTAMPTZ '2025-01-01 00:00:10+00', NULL, 'a', 0, 0, 'live_10'),
                (30002, 88, 1, TIMESTAMPTZ '2025-01-01 00:00:20+00', NULL, 'a', 0, 0, 'live_20');"
        )
        .await
        .error_code,
        None
    );
    let snap = servers.store.read_branch("main").unwrap();
    let schema = load_table(&snap, "feed").unwrap().unwrap();
    let idx = schema
        .indexes
        .iter()
        .find(|i| i.name == "feed_u_ts")
        .unwrap();
    let rk_deleted = encode_row_key_i64_stack(schema.id, 39999);
    let fake_ts = Value::Timestamp(2_000_000_000_000_000);
    let ik_dangling = encode_index_key(
        schema.id,
        idx.id,
        &[Value::Int64(88), fake_ts.clone()],
        &rk_deleted,
    );
    let mut wb = WriteBatch::new("main").with_message("inject dangling order_col index entry");
    wb.put(ik_dangling, Vec::new());
    servers.store.commit(wb).unwrap();

    // Dangling entry must be skipped identically by both fast and slow paths.
    assert_same_oneshot(
        &mut fast,
        &mut slow,
        "SELECT id, created_at, title FROM feed WHERE user_id = $1 ORDER BY created_at DESC LIMIT 5",
        &[23],
        &[p_str("88")],
    )
    .await;

    // Also verify `live_order_matches` rejects a stale order_col entry pointing to a live row
    // whose live `created_at` no longer matches the index key.
    let rk_live = encode_row_key_i64_stack(schema.id, 30001);
    let ik_stale_order =
        encode_index_key(schema.id, idx.id, &[Value::Int64(88), fake_ts], &rk_live);
    let mut wb = WriteBatch::new("main").with_message("inject stale order_col index entry");
    wb.put(ik_stale_order, Vec::new());
    servers.store.commit(wb).unwrap();

    let stale_res = fast
        .extended_oneshot(
            "SELECT id, title FROM feed WHERE user_id = $1 ORDER BY created_at DESC LIMIT 5",
            &[23],
            &[Some(b"88")],
            0,
        )
        .await;
    assert_eq!(stale_res.error_code, None);
    assert_eq!(
        stale_res.rows,
        vec![
            vec![Some(b"30002".to_vec()), Some(b"live_20".to_vec())],
            vec![Some(b"30001".to_vec()), Some(b"live_10".to_vec())],
        ]
    );

    // 4. Uncommitted overlay writes inside an explicit transaction must be visible (use clean
    //    user_id = 89 with no synthetic stale entries).
    assert_eq!(
        fast.simple(
            "INSERT INTO feed VALUES
                (31001, 89, 1, TIMESTAMPTZ '2025-01-01 00:00:10+00', NULL, 'a', 0, 0, 'u89_10'),
                (31002, 89, 1, TIMESTAMPTZ '2025-01-01 00:00:20+00', NULL, 'a', 0, 0, 'u89_20');"
        )
        .await
        .error_code,
        None
    );
    // 4. Uncommitted overlay writes inside an explicit transaction must be visible (run fast then
    //    slow sequentially because both connections share the same store and row locks).
    let overlay_dml = "INSERT INTO feed VALUES (40001, 89, 1, TIMESTAMPTZ '2026-06-01 00:00:00+00', NULL, 'new', 0, 0, 'staged_new');
                       DELETE FROM feed WHERE id = 31002;";
    assert_eq!(fast.simple("BEGIN").await.error_code, None);
    assert_eq!(fast.simple(overlay_dml).await.error_code, None);
    let f_ov = fast
        .bind_describe_exec("q_desc_20", &[Some(b"89")], 0, 0)
        .await;
    assert_eq!(fast.simple("ROLLBACK").await.error_code, None);

    assert_eq!(slow.simple("BEGIN").await.error_code, None);
    assert_eq!(slow.simple(overlay_dml).await.error_code, None);
    let s_ov = slow
        .bind_describe_exec("q_desc_20", &[Some(b"89")], 0, 0)
        .await;
    assert_eq!(slow.simple("ROLLBACK").await.error_code, None);

    assert_eq!(f_ov.error_code, None);
    assert_eq!(f_ov, s_ov);
    assert_eq!(f_ov.rows.len(), 2);
    assert_eq!(f_ov.rows[0][0], Some(b"40001".to_vec()));
}

#[tokio::test]
async fn index_prefix_order_by_large_tie_groups_forward_scan() {
    let servers = DualServers::start().await;
    let mut fast = servers.connect_fast("postgres").await;
    let mut slow = servers.connect_slow("postgres").await;

    // Seed tie groups of 129, 256, 257, and 5,000 rows, plus consecutive 60-row tie groups
    // (to exercise continuing the reverse scan after a forward-scanned tie group finishes
    // without hitting LIMIT) and a 200-row NULL tie group (0xFF next_prefix edge case).
    assert_eq!(
        fast.simple(
            "CREATE TABLE day_feed (
                id INT8 PRIMARY KEY,
                user_id INT4 NOT NULL,
                day DATE,
                title TEXT NOT NULL
             );
             -- user 129: 5 newer rows + 129-row tie group + 5 older rows
             INSERT INTO day_feed
               SELECT i, 129, DATE '2025-07-01' + i::int, 'top_' || i FROM generate_series(1, 5) i;
             INSERT INTO day_feed
               SELECT 1000 + i, 129, DATE '2025-06-01', 't129_' || i FROM generate_series(1, 129) i;
             INSERT INTO day_feed
               SELECT 2000 + i, 129, DATE '2025-05-01' - i::int, 'old_' || i FROM generate_series(1, 5) i;

             -- user 256: 256-row tie group + 10 older rows
             INSERT INTO day_feed
               SELECT 10000 + i, 256, DATE '2025-06-01', 't256_' || i FROM generate_series(1, 256) i;
             INSERT INTO day_feed
               SELECT 11000 + i, 256, DATE '2025-05-01', 'old256_' || i FROM generate_series(1, 10) i;

             -- user 257: 257-row tie group + 10 older rows
             INSERT INTO day_feed
               SELECT 20000 + i, 257, DATE '2025-06-01', 't257_' || i FROM generate_series(1, 257) i;
             INSERT INTO day_feed
               SELECT 21000 + i, 257, DATE '2025-05-01', 'old257_' || i FROM generate_series(1, 10) i;

             -- user 5000: 5,000-row tie group + 5 newer rows + 5 older rows
             INSERT INTO day_feed
               SELECT 30000 + i, 5000, DATE '2025-07-01' + i::int, 'top5k_' || i FROM generate_series(1, 5) i;
             INSERT INTO day_feed
               SELECT 40000 + i, 5000, DATE '2025-06-01', 't5k_' || i FROM generate_series(1, 5000) i;
             INSERT INTO day_feed
               SELECT 50000 + i, 5000, DATE '2025-05-01' - i::int, 'old5k_' || i FROM generate_series(1, 5) i;

             -- user 602: two consecutive 70-row tie groups (exceeds MAX_TIE_GROUP=64 twice) + 10 older rows
             INSERT INTO day_feed
               SELECT 60000 + i, 602, DATE '2025-06-02', 'g1_' || i FROM generate_series(1, 70) i;
             INSERT INTO day_feed
               SELECT 61000 + i, 602, DATE '2025-06-01', 'g2_' || i FROM generate_series(1, 70) i;
             INSERT INTO day_feed
               SELECT 62000 + i, 602, DATE '2025-05-01', 'g3_' || i FROM generate_series(1, 10) i;

             -- user 999: 200 NULL tie rows (0xFF order_bytes) + 10 non-NULL rows
             INSERT INTO day_feed
               SELECT 70000 + i, 999, NULL, 'null_' || i FROM generate_series(1, 200) i;
             INSERT INTO day_feed
               SELECT 71000 + i, 999, DATE '2025-06-01', 'nonnull_' || i FROM generate_series(1, 10) i;

             CREATE INDEX day_feed_u_day ON day_feed (user_id, day);"
        )
        .await
        .error_code,
        None
    );

    let users = vec![
        vec![p_str("129")],
        vec![p_str("256")],
        vec![p_str("257")],
        vec![p_str("5000")],
        vec![p_str("602")],
        vec![p_str("999")],
    ];
    for (name, query) in [
        (
            "lim20",
            "SELECT id, day, title FROM day_feed WHERE user_id = $1 ORDER BY day DESC LIMIT 20",
        ),
        (
            "lim20_off10",
            "SELECT id, day, title FROM day_feed WHERE user_id = $1 ORDER BY day DESC LIMIT 20 OFFSET 10",
        ),
        (
            "lim20_off50",
            "SELECT id, day, title FROM day_feed WHERE user_id = $1 ORDER BY day DESC LIMIT 20 OFFSET 50",
        ),
        (
            "lim20_off108",
            "SELECT id, day, title FROM day_feed WHERE user_id = $1 ORDER BY day DESC LIMIT 20 OFFSET 108",
        ),
        (
            "lim100_off20",
            "SELECT id, day, title FROM day_feed WHERE user_id = $1 ORDER BY day DESC LIMIT 100 OFFSET 20",
        ),
    ] {
        assert_same_prepared(&mut fast, &mut slow, name, query, &[23], &users).await;
    }
}
