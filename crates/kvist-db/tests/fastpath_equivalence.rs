//! Fast-path vs General-Executor Equivalence Tests:
//! Verifies exact result and final-state parity across ALL PostgreSQL wire execution paths:
//! 1. Reference general executor: Simple protocol inside `BEGIN ... COMMIT` (and `BEGIN ISOLATION LEVEL SERIALIZABLE` for non-streaming reads)
//! 2. Simple protocol autocommit (autocommit aggregates, keyless inserts, >256 KB streaming)
//! 3. Extended protocol `Parse + Describe + Bind + Execute + Sync` (text format; hits prepared `fast_read`, `fast_update`, `fast_insert`)
//! 4. Extended protocol `Parse + Bind + Execute + Close('P') + Close('S') + Sync` (#201, #209)
//! 5. Extended protocol with binary parameters & binary results (`format = 1`)
//! 6. Extended protocol with split TCP packets (separate `Execute` and `Sync` frames, plus mid-frame splits)
//! 7. Multi-statement simple protocol (`stmt1; stmt2; ...`)
//!
//! Covers past regressions: `#182`, `#188`, `#201`, `#209`, `#210`, `#256`, `#262`.

use std::sync::Arc;
use std::time::Duration;

use kvist_sql::DataType;
use kvist_store::{KvistStore, SimClock, SimIo, StoreConfig};
use kvist_wire::PgWireServer;
use kvist_wire::codec::decode_binary;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

const V3_0: u32 = 3 << 16;

type WireMsg = (u8, Vec<u8>);

struct WireHarness {
    port: u16,
    store: KvistStore,
    _stop: watch::Sender<bool>,
}

impl WireHarness {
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
        let server = PgWireServer::new(store.clone());
        tokio::spawn(async move { server.serve_listener(listener, &mut stopped).await });
        Self {
            port,
            store,
            _stop: stop,
        }
    }

    async fn connect(&self) -> RawPgClient {
        let mut stream = TcpStream::connect(("127.0.0.1", self.port)).await.unwrap();
        stream.set_nodelay(true).unwrap();
        let mut body = V3_0.to_be_bytes().to_vec();
        body.extend_from_slice(b"user\0postgres\0database\0postgres\0\0");
        let len = (body.len() as u32 + 4).to_be_bytes();
        stream.write_all(&len).await.unwrap();
        stream.write_all(&body).await.unwrap();
        let mut client = RawPgClient { stream };
        let msgs = client.read_until_ready().await;
        assert_eq!(msgs.last().unwrap().0, b'Z', "startup failed: {msgs:?}");
        client
    }
}

struct RawPgClient {
    stream: TcpStream,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ResultTable {
    columns: Vec<(String, i32)>,
    rows: Vec<Vec<Option<String>>>,
}

fn frame(kind: u8, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + body.len());
    out.push(kind);
    out.extend_from_slice(&(body.len() as u32 + 4).to_be_bytes());
    out.extend_from_slice(body);
    out
}

fn parse_row_description(body: &[u8]) -> Vec<(String, i32, i16)> {
    let ncols = i16::from_be_bytes(body[0..2].try_into().unwrap()) as usize;
    let mut pos = 2;
    let mut cols = Vec::with_capacity(ncols);
    for _ in 0..ncols {
        let end = body[pos..].iter().position(|&b| b == 0).unwrap() + pos;
        let name = String::from_utf8(body[pos..end].to_vec()).unwrap();
        pos = end + 1;
        pos += 4; // table oid
        pos += 2; // attr num
        let oid = i32::from_be_bytes(body[pos..pos + 4].try_into().unwrap());
        pos += 4;
        pos += 2; // type size
        pos += 4; // type mod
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

fn decode_tables(msgs: &[WireMsg]) -> Vec<ResultTable> {
    let mut tables = Vec::new();
    let mut current_desc: Option<Vec<(String, i32, i16)>> = None;
    let mut current_rows: Vec<Vec<Option<String>>> = Vec::new();

    for (kind, body) in msgs {
        match *kind {
            b'E' => panic!("unexpected PG error: {}", String::from_utf8_lossy(body)),
            b'T' => {
                if let Some(desc) = current_desc.take() {
                    tables.push(ResultTable {
                        columns: desc.into_iter().map(|(n, o, _)| (n, o)).collect(),
                        rows: std::mem::take(&mut current_rows),
                    });
                }
                current_desc = Some(parse_row_description(body));
            }
            b'D' => {
                let desc = current_desc
                    .as_ref()
                    .expect("DataRow without RowDescription");
                let raw_cells = parse_data_row(body);
                let mut row = Vec::with_capacity(raw_cells.len());
                for (cell, (_, oid, fmt)) in raw_cells.into_iter().zip(desc) {
                    let text = cell.map(|bytes| {
                        if *fmt == 0 {
                            String::from_utf8(bytes).unwrap()
                        } else {
                            let dt = DataType::from_pg_oid(*oid);
                            let val = decode_binary(&bytes, *oid, &dt).unwrap_or_else(|e| {
                                panic!("decode_binary oid={oid} dt={dt:?}: {e}")
                            });
                            val.to_column_text(&dt)
                        }
                    });
                    row.push(text);
                }
                current_rows.push(row);
            }
            b'C' => {
                if let Some(desc) = current_desc.take() {
                    tables.push(ResultTable {
                        columns: desc.into_iter().map(|(n, o, _)| (n, o)).collect(),
                        rows: std::mem::take(&mut current_rows),
                    });
                }
            }
            _ => {}
        }
    }
    tables
}

struct ExtOpts {
    result_format: i16,
    close_after_execute: bool,
    split_sync: bool,
}

impl RawPgClient {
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
            let Some((kind, body)) = tokio::time::timeout(Duration::from_secs(20), fut)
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

    async fn simple(&mut self, sql: &str) -> Vec<ResultTable> {
        let mut body = sql.as_bytes().to_vec();
        body.push(0);
        self.stream.write_all(&frame(b'Q', &body)).await.unwrap();
        let msgs = self.read_until_ready().await;
        decode_tables(&msgs)
    }

    /// Reference general executor: wraps statement in `BEGIN ... COMMIT` (simple protocol).
    /// When `general_read_oracle` is true, enables `SET LOCAL kvist.track_reads = on` to disable
    /// `try_fast_pk_select`, `plan_streaming_agg`, `can_stream_query`, `allows_fast_path`, and
    /// `OrderedScan` so fast paths are truly compared against the general executor.
    async fn simple_in_tx(&mut self, sql: &str, general_read_oracle: bool) -> Vec<ResultTable> {
        let begin = if general_read_oracle {
            "BEGIN ISOLATION LEVEL SERIALIZABLE; SET LOCAL kvist.track_reads = on"
        } else {
            "BEGIN"
        };
        let _ = self.simple(begin).await;
        let out = self.simple(sql).await;
        let _ = self.simple("COMMIT").await;
        out
    }

    /// Extended protocol execution with configurable close, binary result format, and split-packet Sync.
    async fn extended(
        &mut self,
        stmt_name: &str,
        sql: &str,
        param_oids: &[i32],
        param_formats: &[i16],
        params: &[Option<&[u8]>],
        opts: ExtOpts,
    ) -> Vec<ResultTable> {
        let ExtOpts {
            result_format,
            close_after_execute,
            split_sync,
        } = opts;
        // Parse
        let mut parse = Vec::new();
        parse.extend_from_slice(stmt_name.as_bytes());
        parse.push(0);
        parse.extend_from_slice(sql.as_bytes());
        parse.push(0);
        parse.extend_from_slice(&(param_oids.len() as u16).to_be_bytes());
        for &oid in param_oids {
            parse.extend_from_slice(&oid.to_be_bytes());
        }

        // Bind (unnamed portal)
        let mut bind = Vec::new();
        bind.push(0); // portal ""
        bind.extend_from_slice(stmt_name.as_bytes());
        bind.push(0);
        bind.extend_from_slice(&(param_formats.len() as u16).to_be_bytes());
        for &f in param_formats {
            bind.extend_from_slice(&f.to_be_bytes());
        }
        bind.extend_from_slice(&(params.len() as u16).to_be_bytes());
        for p in params {
            match p {
                None => bind.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(bytes) => {
                    bind.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
                    bind.extend_from_slice(bytes);
                }
            }
        }
        bind.extend_from_slice(&1u16.to_be_bytes());
        bind.extend_from_slice(&result_format.to_be_bytes());

        // Describe Portal
        let desc = b"P\0";
        // Execute (unlimited rows)
        let exec = b"\0\0\0\0\0";

        let mut head = Vec::new();
        head.extend_from_slice(&frame(b'P', &parse));
        head.extend_from_slice(&frame(b'B', &bind));
        head.extend_from_slice(&frame(b'D', desc));
        head.extend_from_slice(&frame(b'E', exec));
        if close_after_execute {
            head.extend_from_slice(&frame(b'C', b"P\0"));
            let mut close_s = vec![b'S'];
            close_s.extend_from_slice(stmt_name.as_bytes());
            close_s.push(0);
            head.extend_from_slice(&frame(b'C', &close_s));
        }

        let sync = frame(b'S', &[]);
        if split_sync {
            // Split mid-packet and separate Execute from Sync across TCP writes.
            let mid = head.len() / 2;
            self.stream.write_all(&head[..mid]).await.unwrap();
            self.stream.flush().await.unwrap();
            tokio::task::yield_now().await;
            self.stream.write_all(&head[mid..]).await.unwrap();
            self.stream.flush().await.unwrap();
            tokio::task::yield_now().await;
            // Even split the 5-byte Sync frame into 2 + 3 bytes.
            self.stream.write_all(&sync[..2]).await.unwrap();
            self.stream.flush().await.unwrap();
            tokio::task::yield_now().await;
            self.stream.write_all(&sync[2..]).await.unwrap();
            self.stream.flush().await.unwrap();
        } else {
            head.extend_from_slice(&sync);
            self.stream.write_all(&head).await.unwrap();
        }

        let msgs = self.read_until_ready().await;
        decode_tables(&msgs)
    }
}

#[derive(Clone, Copy, Debug)]
enum ExecMode {
    RefTxSimple,
    AutocommitSimple,
    ExtTextSync,
    ExtCloseSync,
    ExtBinarySync,
    ExtSplitPacketSync,
}

const ALL_MODES: &[ExecMode] = &[
    ExecMode::RefTxSimple,
    ExecMode::AutocommitSimple,
    ExecMode::ExtTextSync,
    ExecMode::ExtCloseSync,
    ExecMode::ExtBinarySync,
    ExecMode::ExtSplitPacketSync,
];

async fn run_stmt(
    c: &mut RawPgClient,
    mode: ExecMode,
    sql: &str,
    serializable_ref: bool,
) -> Vec<ResultTable> {
    match mode {
        ExecMode::RefTxSimple => c.simple_in_tx(sql, serializable_ref).await,
        ExecMode::AutocommitSimple => c.simple(sql).await,
        ExecMode::ExtTextSync => {
            c.extended(
                "",
                sql,
                &[],
                &[],
                &[],
                ExtOpts {
                    result_format: 0,
                    close_after_execute: false,
                    split_sync: false,
                },
            )
            .await
        }
        ExecMode::ExtCloseSync => {
            c.extended(
                "st_close",
                sql,
                &[],
                &[],
                &[],
                ExtOpts {
                    result_format: 0,
                    close_after_execute: true,
                    split_sync: false,
                },
            )
            .await
        }
        ExecMode::ExtBinarySync => {
            c.extended(
                "",
                sql,
                &[],
                &[],
                &[],
                ExtOpts {
                    result_format: 1,
                    close_after_execute: false,
                    split_sync: false,
                },
            )
            .await
        }
        ExecMode::ExtSplitPacketSync => {
            c.extended(
                "st_split",
                sql,
                &[],
                &[],
                &[],
                ExtOpts {
                    result_format: 0,
                    close_after_execute: true,
                    split_sync: true,
                },
            )
            .await
        }
    }
}

async fn run_workload(mode: ExecMode) -> (Vec<(String, Vec<ResultTable>)>, Vec<ResultTable>) {
    let srv = WireHarness::start().await;
    let mut c = srv.connect().await;

    // Seed identical schema on fresh deterministic store (`SimClock` fixed at 1_700_000_000_000).
    c.simple(
        "CREATE TABLE items (
            id INT4 PRIMARY KEY,
            grp INT4 NOT NULL,
            val INT8 NOT NULL,
            amt NUMERIC NOT NULL,
            label TEXT NOT NULL DEFAULT 'def',
            created TIMESTAMPTZ NOT NULL DEFAULT now()
         );
         CREATE INDEX idx_items_grp ON items (grp);
         CREATE TABLE logs (
            tag TEXT NOT NULL,
            score INT4 NOT NULL DEFAULT 42,
            note TEXT DEFAULT 'none',
            ts TIMESTAMPTZ NOT NULL DEFAULT now()
         );
         CREATE TABLE plain_kv (
            id INT4 PRIMARY KEY,
            val INT8 NOT NULL
         );
         CREATE TABLE hist (
            aid INT4 NOT NULL,
            delta INT8,
            ts TIMESTAMPTZ NOT NULL
         );
         CREATE TABLE big (
            id INT4 PRIMARY KEY,
            payload TEXT NOT NULL
         );",
    )
    .await;

    let mut transcript: Vec<(String, Vec<ResultTable>)> = Vec::new();
    let mut record = |label: &str, res: Vec<ResultTable>| {
        transcript.push((label.to_string(), res));
    };

    // 1. Empty-table aggregates (autocommit streaming aggregate fast path vs general executor)
    for (label, sql) in [
        (
            "empty_agg",
            "SELECT COUNT(*), COUNT(val), SUM(val), AVG(val), MIN(val), MAX(val) FROM items",
        ),
        (
            "empty_agg_whole_row",
            "SELECT COUNT(items), COUNT(items.*) FROM items",
        ),
    ] {
        record(label, run_stmt(&mut c, mode, sql, true).await);
    }

    // 2. Inserts into keyed table (explicit + DEFAULT + now() + RETURNING)
    for (label, sql) in [
        (
            "ins_item_1",
            "INSERT INTO items (id, grp, val, amt) VALUES (1, 10, 100, 12.50) RETURNING id, grp, val, amt, label, created IS NOT NULL AND created > '2020-01-01 00:00:00+00'::timestamptz AS has_now",
        ),
        (
            "ins_item_2",
            "INSERT INTO items (id, grp, val, amt, label) VALUES (2, 10, 250, 25.00, 'beta'), (3, 20, -50, 0.00, DEFAULT) RETURNING id, label, created IS NOT NULL AND created > '2020-01-01 00:00:00+00'::timestamptz AS has_now",
        ),
        (
            "ins_item_4",
            "INSERT INTO items (id, grp, val, amt, label) VALUES (4, 20, 400, 99.99, 'delta')",
        ),
    ] {
        record(label, run_stmt(&mut c, mode, sql, false).await);
    }

    // 3. Keyless inserts: both with DEFAULT/RETURNING and plain int/now() (hits `KeylessInsertPlan` / `fast_insert`)
    for (label, sql) in [
        ("ins_log_1", "INSERT INTO logs (tag) VALUES ('alpha')"),
        (
            "ins_log_2",
            "INSERT INTO logs (tag, score, note) VALUES ('beta', DEFAULT, 'custom') RETURNING tag, score, note, ts IS NOT NULL AND ts > '2020-01-01 00:00:00+00'::timestamptz AS has_now",
        ),
        (
            "ins_log_3",
            "INSERT INTO logs VALUES ('gamma', 7, DEFAULT, now())",
        ),
        ("ins_hist_1", "INSERT INTO hist VALUES (1, 10, now())"),
        ("ins_hist_2", "INSERT INTO hist VALUES (2, NULL, now())"),
    ] {
        record(label, run_stmt(&mut c, mode, sql, false).await);
    }

    // 4. Point reads & updates: plain indexless PK table genuinely hits `PkUpdatePlan` (`fast_update`)
    //    and `try_fast_pk_update`, while `items` covers indexed UPDATE/DELETE + RETURNING.
    c.simple("INSERT INTO plain_kv VALUES (1, 100), (2, 200)")
        .await;
    for (label, sql, is_read) in [
        (
            "plain_pk_read",
            "SELECT val FROM plain_kv WHERE id = 1",
            true,
        ),
        (
            "plain_pk_upd_add",
            "UPDATE plain_kv SET val = val + 15 WHERE id = 1",
            false,
        ),
        (
            "plain_pk_upd_set",
            "UPDATE plain_kv SET val = 300 WHERE id = 2",
            false,
        ),
        (
            "plain_pk_upd_miss",
            "UPDATE plain_kv SET val = 999 WHERE id = 999",
            false,
        ),
        (
            "pk_read_1",
            "SELECT id, val, amt, label FROM items WHERE id = 1",
            true,
        ),
        ("pk_read_single", "SELECT val FROM items WHERE id = 2", true),
        ("pk_read_miss", "SELECT val FROM items WHERE id = 999", true),
        (
            "pk_upd_add",
            "UPDATE items SET val = val + 15 WHERE id = 1",
            false,
        ),
        (
            "pk_upd_set",
            "UPDATE items SET val = 300 WHERE id = 2",
            false,
        ),
        (
            "upd_returning",
            "UPDATE items SET label = 'updated' WHERE grp = 20 RETURNING id, label, val",
            false,
        ),
        (
            "del_returning",
            "DELETE FROM items WHERE id = 3 RETURNING id, grp, val",
            false,
        ),
    ] {
        record(label, run_stmt(&mut c, mode, sql, is_read).await);
    }

    // 5. Diverse aggregates: plain, filtered, grouped (both without and with HAVING),
    //    scalar subquery, whole-row refs (#182, #256, #262) — compared against general read oracle!
    for (label, sql) in [
        (
            "agg_plain",
            "SELECT COUNT(*), SUM(val), MIN(val), MAX(val), SUM(amt) FROM items",
        ),
        (
            "agg_where",
            "SELECT COUNT(*), SUM(val) FROM items WHERE grp = 10",
        ),
        (
            "agg_group_plain",
            "SELECT grp, COUNT(*), SUM(val) FROM items GROUP BY grp ORDER BY grp",
        ),
        (
            "agg_group_having",
            "SELECT grp, COUNT(*), SUM(val) FROM items GROUP BY grp HAVING SUM(val) > 0 ORDER BY grp",
        ),
        (
            "agg_with_subquery",
            "SELECT COUNT(*), (SELECT MAX(val) FROM items), (SELECT COUNT(*) FROM logs) FROM items",
        ),
        (
            "agg_whole_row",
            "SELECT COUNT(items), COUNT(items.*) FROM items",
        ),
        (
            "agg_group_whole_row",
            "SELECT grp, COUNT(items) FROM items GROUP BY grp ORDER BY grp",
        ),
    ] {
        record(label, run_stmt(&mut c, mode, sql, true).await);
    }

    // 6. >300 KB streaming SELECT (80 rows x 5 KB = ~400 KB > 256 KB PART_BYTES)
    c.simple(
        "INSERT INTO big (id, payload)
         SELECT i, repeat('k' || (i % 10)::text, 2560)
         FROM generate_series(1, 80) i",
    )
    .await;
    for (label, sql) in [
        (
            "stream_big_summary",
            "SELECT id, length(payload), left(payload, 16), right(payload, 16) FROM big ORDER BY id",
        ),
        ("stream_big_full", "SELECT id, payload FROM big ORDER BY id"),
    ] {
        // Serializable reference disables RowStream completely so it tests streaming vs non-streaming!
        record(label, run_stmt(&mut c, mode, sql, true).await);
    }

    // Snapshot final state of all tables (deterministic order; verify `now()` columns are populated)
    let final_state = vec![
        c.simple("SELECT id, grp, val, amt, label, created IS NOT NULL AND created > '2020-01-01 00:00:00+00'::timestamptz AS has_now FROM items ORDER BY id")
            .await
            .remove(0),
        c.simple("SELECT tag, score, note, ts IS NOT NULL AND ts > '2020-01-01 00:00:00+00'::timestamptz AS has_now FROM logs ORDER BY tag, score")
            .await
            .remove(0),
        c.simple("SELECT id, val FROM plain_kv ORDER BY id")
            .await
            .remove(0),
        c.simple("SELECT aid, delta, ts IS NOT NULL AND ts > '2020-01-01 00:00:00+00'::timestamptz AS has_now FROM hist ORDER BY aid")
            .await
            .remove(0),
        c.simple("SELECT COUNT(*), SUM(length(payload)) FROM big")
            .await
            .remove(0),
    ];

    (transcript, final_state)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn all_execution_paths_match_general_executor_exactly() {
    let (ref_transcript, ref_final) = run_workload(ExecMode::RefTxSimple).await;

    // Sanity check that streaming table actually exceeded 300 KB.
    let big_bytes: i64 = ref_final[4].rows[0][1].as_deref().unwrap().parse().unwrap();
    assert!(
        big_bytes > 300_000,
        "streaming test payload must exceed 300 KB, got {big_bytes}"
    );

    for &mode in &ALL_MODES[1..] {
        let (transcript, final_state) = run_workload(mode).await;
        assert_eq!(
            transcript.len(),
            ref_transcript.len(),
            "{mode:?}: step count mismatch"
        );
        for ((ref_lbl, ref_res), (got_lbl, got_res)) in ref_transcript.iter().zip(&transcript) {
            assert_eq!(got_lbl, ref_lbl);
            assert_eq!(
                got_res, ref_res,
                "{mode:?}: result mismatch at step `{ref_lbl}`"
            );
        }
        assert_eq!(
            final_state, ref_final,
            "{mode:?}: final table state diverged from RefTxSimple"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multi_statement_simple_matches_individual_extended_and_binary_params() {
    let srv_multi = WireHarness::start().await;
    let srv_ext = WireHarness::start().await;
    let mut c_multi = srv_multi.connect().await;
    let mut c_ext = srv_ext.connect().await;

    let ddl = "CREATE TABLE kv (
        id INT4 PRIMARY KEY,
        i2 INT2,
        i8 INT8,
        f8 FLOAT8,
        num NUMERIC,
        flag BOOL,
        txt TEXT,
        raw BYTEA,
        uid UUID,
        jb JSONB,
        arr INT4[]
    )";
    c_multi.simple(ddl).await;
    c_ext.simple(ddl).await;

    // Multi-statement simple protocol: INSERT + UPDATE + SELECT + DELETE + SELECT in ONE `Q` message!
    let multi_res = c_multi
        .simple(
            "INSERT INTO kv VALUES (1, -7, 9000000000, 3.25, 12.340, true, 'hi', '\\xdeadbeef', '12345678-1234-5678-1234-567812345678', '{\"k\":1}', ARRAY[1,2,3]);
             INSERT INTO kv VALUES (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL);
             UPDATE kv SET i8 = i8 + 100 WHERE id = 1 RETURNING id, i8;
             SELECT * FROM kv ORDER BY id;
             DELETE FROM kv WHERE id = 2 RETURNING id;
             SELECT COUNT(*), SUM(i8) FROM kv;",
        )
        .await;

    // Equivalent workload via Extended protocol with BINARY parameters & BINARY results (including Execute+Close+Sync)!
    let p_id1 = 1i32.to_be_bytes();
    let p_i2 = (-7i16).to_be_bytes();
    let p_i8 = 9_000_000_000i64.to_be_bytes();
    let p_f8 = 3.25f64.to_be_bytes();
    let p_num = kvist_sql::PgNumeric::parse("12.340")
        .unwrap()
        .to_pg_binary();
    let p_flag = [1u8];
    let p_txt = b"hi";
    let p_raw = [0xdeu8, 0xad, 0xbe, 0xef];
    let p_uid = *uuid::Uuid::parse_str("12345678-1234-5678-1234-567812345678")
        .unwrap()
        .as_bytes();
    let mut p_jb = vec![1u8];
    p_jb.extend_from_slice(br#"{"k":1}"#);
    // Binary INT4[] for {1,2,3}: ndim=1, flags=0, elem_oid=23, dim=3, lbound=1, items=[4,1],[4,2],[4,3]
    let mut p_arr = Vec::new();
    for n in [1i32, 0, 23, 3, 1, 4, 1, 4, 2, 4, 3] {
        p_arr.extend_from_slice(&n.to_be_bytes());
    }

    let oids = [23, 21, 20, 701, 1700, 16, 25, 17, 2950, 3802, 1007];
    let fmts = [1i16; 11];
    let insert_sql = "INSERT INTO kv VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)";

    c_ext
        .extended(
            "ins_bin",
            insert_sql,
            &oids,
            &fmts,
            &[
                Some(&p_id1),
                Some(&p_i2),
                Some(&p_i8),
                Some(&p_f8),
                Some(&p_num),
                Some(&p_flag),
                Some(p_txt),
                Some(&p_raw),
                Some(&p_uid),
                Some(&p_jb),
                Some(&p_arr),
            ],
            ExtOpts {
                result_format: 1,
                close_after_execute: false,
                split_sync: false,
            },
        )
        .await;

    let p_id2 = 2i32.to_be_bytes();
    c_ext
        .extended(
            "ins_null",
            insert_sql,
            &oids,
            &fmts,
            &[
                Some(&p_id2),
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
            ],
            ExtOpts {
                result_format: 1,
                close_after_execute: true,
                split_sync: true,
            },
        )
        .await;

    let delta = 100i64.to_be_bytes();
    let r_upd = c_ext
        .extended(
            "upd_bin",
            "UPDATE kv SET i8 = i8 + $1 WHERE id = $2 RETURNING id, i8",
            &[20, 23],
            &[1, 1],
            &[Some(&delta), Some(&p_id1)],
            ExtOpts {
                result_format: 1,
                close_after_execute: true,
                split_sync: false,
            },
        )
        .await;
    let r_sel = c_ext
        .extended(
            "sel_bin",
            "SELECT * FROM kv ORDER BY id",
            &[],
            &[],
            &[],
            ExtOpts {
                result_format: 1,
                close_after_execute: false,
                split_sync: true,
            },
        )
        .await;
    let r_del = c_ext
        .extended(
            "del_bin",
            "DELETE FROM kv WHERE id = $1 RETURNING id",
            &[23],
            &[1],
            &[Some(&p_id2)],
            ExtOpts {
                result_format: 1,
                close_after_execute: true,
                split_sync: false,
            },
        )
        .await;
    let r_agg = c_ext
        .extended(
            "agg_bin",
            "SELECT COUNT(*), SUM(i8) FROM kv",
            &[],
            &[],
            &[],
            ExtOpts {
                result_format: 1,
                close_after_execute: false,
                split_sync: false,
            },
        )
        .await;

    let mut ext_res = Vec::new();
    ext_res.extend(r_upd);
    ext_res.extend(r_sel);
    ext_res.extend(r_del);
    ext_res.extend(r_agg);

    assert_eq!(
        ext_res, multi_res,
        "multi-statement simple protocol and binary extended protocol diverged"
    );

    // Parameterized prepared fast paths (`PkUpdatePlan` / `fast_update` and `KeylessInsertPlan` / `fast_insert`)
    // compared against transactional simple protocol.
    let fast_ddl = "CREATE TABLE pkv (id INT4 PRIMARY KEY, val INT8 NOT NULL);
                    INSERT INTO pkv VALUES (1, 10), (2, 20);
                    CREATE TABLE phist (aid INT4 NOT NULL, delta INT8, ts TIMESTAMPTZ NOT NULL);";
    c_multi.simple(fast_ddl).await;
    c_ext.simple(fast_ddl).await;

    c_multi
        .simple_in_tx(
            "UPDATE pkv SET val = val + 5 WHERE id = 1;
             UPDATE pkv SET val = 99 WHERE id = 2;
             INSERT INTO phist VALUES (1, 5, now());
             INSERT INTO phist VALUES (2, NULL, now());",
            false,
        )
        .await;

    let d5 = 5i64.to_be_bytes();
    let v99 = 99i64.to_be_bytes();
    c_ext
        .extended(
            "pk_add",
            "UPDATE pkv SET val = val + $1 WHERE id = $2",
            &[20, 23],
            &[1, 1],
            &[Some(&d5), Some(&p_id1)],
            ExtOpts {
                result_format: 1,
                close_after_execute: false,
                split_sync: false,
            },
        )
        .await;
    c_ext
        .extended(
            "pk_set",
            "UPDATE pkv SET val = $1 WHERE id = $2",
            &[20, 23],
            &[1, 1],
            &[Some(&v99), Some(&p_id2)],
            ExtOpts {
                result_format: 1,
                close_after_execute: true,
                split_sync: true,
            },
        )
        .await;
    c_ext
        .extended(
            "hist_ins",
            "INSERT INTO phist VALUES ($1, $2, now())",
            &[23, 20],
            &[1, 1],
            &[Some(&p_id1), Some(&d5)],
            ExtOpts {
                result_format: 0,
                close_after_execute: false,
                split_sync: false,
            },
        )
        .await;
    c_ext
        .extended(
            "hist_ins_null",
            "INSERT INTO phist VALUES ($1, $2, now())",
            &[23, 20],
            &[1, 1],
            &[Some(&p_id2), None],
            ExtOpts {
                result_format: 0,
                close_after_execute: true,
                split_sync: false,
            },
        )
        .await;

    assert_eq!(
        c_ext.simple("SELECT id, val FROM pkv ORDER BY id").await,
        c_multi.simple("SELECT id, val FROM pkv ORDER BY id").await
    );
    assert_eq!(
        c_ext
            .simple("SELECT aid, delta, ts IS NOT NULL AND ts > '2020-01-01 00:00:00+00'::timestamptz FROM phist ORDER BY aid")
            .await,
        c_multi
            .simple("SELECT aid, delta, ts IS NOT NULL AND ts > '2020-01-01 00:00:00+00'::timestamptz FROM phist ORDER BY aid")
            .await
    );
}

#[tokio::test]
async fn fastpath_reads_and_writes_short_rows_after_add_column() {
    let h_ref = WireHarness::start().await;
    let h_ext = WireHarness::start().await;
    let mut c_ref = h_ref.connect().await;
    let mut c_ext = h_ext.connect().await;

    let setup = "
        CREATE TABLE pkv (id INT4 PRIMARY KEY, val INT8 NOT NULL);
        INSERT INTO pkv VALUES (1, 10), (2, 20), (3, 30);
        ALTER TABLE pkv ADD COLUMN extra INT8;
        ALTER TABLE pkv ADD COLUMN note TEXT DEFAULT NULL;
        CREATE TABLE phist (aid INT4 NOT NULL, delta INT8);
        INSERT INTO phist VALUES (1, 5);
        ALTER TABLE phist ADD COLUMN extra INT8;
    ";
    c_ref.simple(setup).await;
    c_ext.simple(setup).await;

    let p_id1 = 1i32.to_be_bytes();
    let p_id2 = 2i32.to_be_bytes();
    let p_id3 = 3i32.to_be_bytes();
    let d5 = 5i64.to_be_bytes();
    let v77 = 77i64.to_be_bytes();

    // 1. Prepared single-col and multi-col PkSelect on short rows (NULL in added columns).
    let opts = |result_format| ExtOpts {
        result_format,
        close_after_execute: false,
        split_sync: false,
    };
    for fmt in [0i16, 1] {
        let ext_one = c_ext
            .extended(
                &format!("sel_one_{fmt}"),
                "SELECT extra FROM pkv WHERE id = $1",
                &[23],
                &[1],
                &[Some(&p_id1)],
                opts(fmt),
            )
            .await;
        let ref_one = c_ref
            .simple_in_tx("SELECT extra FROM pkv WHERE id = 1", false)
            .await;
        assert_eq!(ext_one, ref_one);

        let ext_multi = c_ext
            .extended(
                &format!("sel_multi_{fmt}"),
                "SELECT id, val, extra, note FROM pkv WHERE id = $1",
                &[23],
                &[1],
                &[Some(&p_id2)],
                opts(fmt),
            )
            .await;
        let ref_multi = c_ref
            .simple_in_tx("SELECT id, val, extra, note FROM pkv WHERE id = 2", false)
            .await;
        assert_eq!(ext_multi, ref_multi);
    }

    // 2. Prepared PkUpdate on an existing column (keeps row short) and on the added column
    //    (falls back from patch_row_i64 and writes full row), plus KeylessInsert after ADD COLUMN.
    c_ref
        .simple_in_tx(
            "UPDATE pkv SET val = val + 5 WHERE id = 1;
             UPDATE pkv SET extra = 77 WHERE id = 2;
             INSERT INTO phist VALUES (2, 5, 77);
             INSERT INTO phist VALUES (3, 5, NULL);",
            false,
        )
        .await;

    c_ext
        .extended(
            "upd_old_col",
            "UPDATE pkv SET val = val + $1 WHERE id = $2",
            &[20, 23],
            &[1, 1],
            &[Some(&d5), Some(&p_id1)],
            opts(0),
        )
        .await;
    c_ext
        .extended(
            "upd_new_col",
            "UPDATE pkv SET extra = $1 WHERE id = $2",
            &[20, 23],
            &[1, 1],
            &[Some(&v77), Some(&p_id2)],
            opts(0),
        )
        .await;
    c_ext
        .extended(
            "ins_keyless_1",
            "INSERT INTO phist VALUES ($1, $2, $3)",
            &[23, 20, 20],
            &[1, 1, 1],
            &[Some(&p_id2), Some(&d5), Some(&v77)],
            opts(0),
        )
        .await;
    c_ext
        .extended(
            "ins_keyless_2",
            "INSERT INTO phist VALUES ($1, $2, $3)",
            &[23, 20, 20],
            &[1, 1, 1],
            &[Some(&p_id3), Some(&d5), None],
            opts(0),
        )
        .await;

    // Read updated short row (id=1), updated full row (id=2), untouched short row (id=3).
    assert_eq!(
        c_ext
            .simple("SELECT id, val, extra, note FROM pkv ORDER BY id")
            .await,
        c_ref
            .simple("SELECT id, val, extra, note FROM pkv ORDER BY id")
            .await
    );
    assert_eq!(
        c_ext
            .simple("SELECT aid, delta, extra FROM phist ORDER BY aid")
            .await,
        c_ref
            .simple("SELECT aid, delta, extra FROM phist ORDER BY aid")
            .await
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wire_pk_select_and_cdc_fill_missing_catalog_defaults() {
    use kvist_db::cdc::poll_cdc_changes;
    use kvist_db::pack::{restore_pack, write_pack};
    use kvist_sql::Session;
    use kvist_sql::catalog::table_catalog_key_in_schema;

    let harness = WireHarness::start().await;
    let mut c1 = harness.connect().await;
    let mut c2 = harness.connect().await;

    c1.simple(
        "CREATE TABLE pkdef (id INT PRIMARY KEY, val INT);
         INSERT INTO pkdef VALUES (1, 10), (2, 20), (3, 30);",
    )
    .await;

    let opts = |fmt: i16| ExtOpts {
        result_format: fmt,
        close_after_execute: false,
        split_sync: false,
    };
    let p_id1 = 1i32.to_be_bytes();
    let p_id2 = 2i32.to_be_bytes();
    let p_id3 = 3i32.to_be_bytes();

    // Prepare and run statements on BOTH c1 and c2 BEFORE the catalog-default ALTER.
    let before_val = c1
        .extended(
            "before_val",
            "SELECT val FROM pkdef WHERE id = $1",
            &[23],
            &[1],
            &[Some(&p_id1)],
            opts(0),
        )
        .await;
    assert_eq!(before_val[0].rows, vec![vec![Some("10".to_string())]]);
    let before_c2 = c2
        .extended(
            "before_c2",
            "SELECT val FROM pkdef WHERE id = $1",
            &[23],
            &[1],
            &[Some(&p_id3)],
            opts(0),
        )
        .await;
    assert_eq!(before_c2[0].rows, vec![vec![Some("30".to_string())]]);

    let head_before_alter = harness.store.branch_head("main").unwrap();

    // Real production catalog-default ADD COLUMN over PG wire (writes `"stored_columns"` +
    // `"min_version": 2`, leaving all existing rows short on disk).
    c1.simple(
        "ALTER TABLE pkdef
             ADD COLUMN active BOOL NOT NULL DEFAULT true,
             ADD COLUMN label TEXT NOT NULL DEFAULT 'hi',
             ADD COLUMN bonus INT NOT NULL DEFAULT 100;",
    )
    .await;
    let head_after_alter = harness.store.branch_head("main").unwrap();

    // Verify `"stored_columns"` and `"min_version":2` were written and ZERO row-level CDC
    // UPDATE events were emitted by the ALTER TABLE itself.
    let cat_key = table_catalog_key_in_schema("public", "pkdef");
    let cat_raw = String::from_utf8(
        harness
            .store
            .read_branch("main")
            .unwrap()
            .get(&cat_key)
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert!(cat_raw.contains("\"stored_columns\""));
    assert!(cat_raw.contains("\"min_version\":2"));

    let (_h, alter_cdc) = poll_cdc_changes(&harness.store, "main", head_before_alter).unwrap();
    assert!(
        alter_cdc.is_empty(),
        "catalog-default ADD COLUMN must not emit per-row CDC UPDATE events: {alter_cdc:?}"
    );

    // Re-execute statements prepared BEFORE the ALTER on BOTH c1 and c2.
    let exec_prepared = |stmt: &[u8], param: &[u8]| {
        let mut bind_exec = Vec::new();
        let mut bind = Vec::new();
        bind.push(0); // portal ""
        bind.extend_from_slice(stmt);
        bind.push(0);
        bind.extend_from_slice(&1u16.to_be_bytes());
        bind.extend_from_slice(&1i16.to_be_bytes());
        bind.extend_from_slice(&1u16.to_be_bytes());
        bind.extend_from_slice(&4i32.to_be_bytes());
        bind.extend_from_slice(param);
        bind.extend_from_slice(&1u16.to_be_bytes());
        bind.extend_from_slice(&0i16.to_be_bytes());
        bind_exec.extend_from_slice(&frame(b'B', &bind));
        bind_exec.extend_from_slice(&frame(b'D', b"P\0"));
        bind_exec.extend_from_slice(&frame(b'E', b"\0\0\0\0\0"));
        bind_exec.extend_from_slice(&frame(b'S', &[]));
        bind_exec
    };
    c1.stream
        .write_all(&exec_prepared(b"before_val", &p_id2))
        .await
        .unwrap();
    let reused_c1 = decode_tables(&c1.read_until_ready().await);
    assert_eq!(reused_c1[0].rows, vec![vec![Some("20".to_string())]]);

    c2.stream
        .write_all(&exec_prepared(b"before_c2", &p_id1))
        .await
        .unwrap();
    let reused_c2 = decode_tables(&c2.read_until_ready().await);
    assert_eq!(reused_c2[0].rows, vec![vec![Some("10".to_string())]]);

    // Prepared single-column and multi-column PkSelectPlan on c2 (both text & binary formats)
    // must return the `missing` defaults (`true` and `'hi'`) on short rows.
    for fmt in [0i16, 1] {
        let single_active = c2
            .extended(
                &format!("sel_active_{fmt}"),
                "SELECT active FROM pkdef WHERE id = $1",
                &[23],
                &[1],
                &[Some(&p_id1)],
                opts(fmt),
            )
            .await;
        assert_eq!(single_active[0].rows, vec![vec![Some("t".to_string())]]);

        let single_label = c2
            .extended(
                &format!("sel_label_{fmt}"),
                "SELECT label FROM pkdef WHERE id = $1",
                &[23],
                &[1],
                &[Some(&p_id2)],
                opts(fmt),
            )
            .await;
        assert_eq!(single_label[0].rows, vec![vec![Some("hi".to_string())]]);

        let multi = c2
            .extended(
                &format!("sel_multi_{fmt}"),
                "SELECT id, val, active, label FROM pkdef WHERE id = $1",
                &[23],
                &[1],
                &[Some(&p_id3)],
                opts(fmt),
            )
            .await;
        assert_eq!(
            multi[0].rows,
            vec![vec![
                Some("3".to_string()),
                Some("30".to_string()),
                Some("t".to_string()),
                Some("hi".to_string()),
            ]]
        );
    }

    // Fast PkUpdate on `val` (row 2 stays short), fast PkUpdate on missing column `bonus`
    // (row 3 falls back from patch_row_i64 and computes 100 + 5 = 105), + full UPDATE on row 1.
    let d5 = 5i64.to_be_bytes();
    c2.extended(
        "upd_val",
        "UPDATE pkdef SET val = val + $1 WHERE id = $2",
        &[20, 23],
        &[1, 1],
        &[Some(&d5), Some(&p_id2)],
        opts(0),
    )
    .await;
    c2.extended(
        "upd_bonus",
        "UPDATE pkdef SET bonus = bonus + $1 WHERE id = $2",
        &[20, 23],
        &[1, 1],
        &[Some(&d5), Some(&p_id3)],
        opts(0),
    )
    .await;
    c2.simple("UPDATE pkdef SET active = false, label = 'set' WHERE id = 1")
        .await;

    let all = c2
        .simple("SELECT id, val, active, label, bonus FROM pkdef ORDER BY id")
        .await;
    assert_eq!(
        all[0].rows,
        vec![
            vec![
                Some("1".into()),
                Some("10".into()),
                Some("f".into()),
                Some("set".into()),
                Some("100".into()),
            ],
            vec![
                Some("2".into()),
                Some("25".into()),
                Some("t".into()),
                Some("hi".into()),
                Some("100".into()),
            ],
            vec![
                Some("3".into()),
                Some("30".into()),
                Some("t".into()),
                Some("hi".into()),
                Some("105".into()),
            ],
        ]
    );

    // CDC decodes both old_row and new_row with `missing` filled in on short row 2!
    let (_head, events) = poll_cdc_changes(&harness.store, "main", head_after_alter).unwrap();
    let row2_ev = events
        .iter()
        .find(|e| {
            e.table_name == "pkdef"
                && e.new_row.as_ref().and_then(|r| r.get("id")) == Some(&serde_json::json!(2))
        })
        .expect("expected CDC event for row 2");
    assert_eq!(
        row2_ev.old_row.as_ref().unwrap()["active"],
        serde_json::json!(true)
    );
    assert_eq!(
        row2_ev.old_row.as_ref().unwrap()["label"],
        serde_json::json!("hi")
    );
    assert_eq!(
        row2_ev.new_row.as_ref().unwrap()["active"],
        serde_json::json!(true)
    );
    assert_eq!(
        row2_ev.new_row.as_ref().unwrap()["label"],
        serde_json::json!("hi")
    );
    assert_eq!(
        row2_ev.new_row.as_ref().unwrap()["val"],
        serde_json::json!(25)
    );

    // Backup (`write_pack`) and restore (`restore_pack`) preserve catalog defaults on short rows.
    let tmp = tempfile::tempdir().unwrap();
    let src_dir = tmp.path().join("src");
    let pack_path = tmp.path().join("backup.pack");
    let dst_dir = tmp.path().join("dst");
    let disk_store = KvistStore::open(&src_dir, StoreConfig::default()).unwrap();
    let mut s = Session::new(disk_store.clone(), "main");
    s.execute_sql(
        "CREATE TABLE bk (id INT PRIMARY KEY);
         INSERT INTO bk VALUES (1), (2);
         ALTER TABLE bk ADD COLUMN flag BOOL NOT NULL DEFAULT true, ADD COLUMN tag TEXT NOT NULL DEFAULT 'bk';",
    )
    .unwrap();
    write_pack(&disk_store, "bk1", &pack_path, &|_| Ok(())).unwrap();
    drop(s);
    drop(disk_store);

    let restored = restore_pack(&pack_path, "bk1", &dst_dir, &|_| Ok(())).unwrap();
    let mut rs = Session::new(restored, "main");
    let rows = rs
        .execute_sql("SELECT id, flag, tag FROM bk ORDER BY id")
        .unwrap();
    let out: Vec<Vec<String>> = rows[0]
        .rows
        .iter()
        .map(|r| r.iter().map(|v| v.to_pg_text()).collect())
        .collect();
    assert_eq!(
        out,
        vec![
            vec!["1".to_string(), "t".to_string(), "bk".to_string()],
            vec!["2".to_string(), "t".to_string(), "bk".to_string()],
        ]
    );
}
