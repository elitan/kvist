//! End-to-end extended-protocol wire tests for `StatementCheckCache`:
//! prepares statements once, warms the cache, mutates schema from another connection or inside
//! transactions with staged DDL / savepoints, and verifies identical results/errors against
//! unprepared execution.

use std::sync::Arc;

use kvist_store::{KvistStore, SimClock, SimIo, StoreConfig};
use kvist_wire::PgWireServer;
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

    async fn connect(&self) -> WireClient {
        let mut stream = TcpStream::connect(("127.0.0.1", self.port)).await.unwrap();
        stream.set_nodelay(true).unwrap();
        let mut body = V3_0.to_be_bytes().to_vec();
        body.extend_from_slice(b"user\0postgres\0database\0postgres\0\0");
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
struct Outcome {
    rows: Vec<Vec<Option<String>>>,
    tag: Option<String>,
    error: Option<(String, String)>,
}

fn parse_data_row(body: &[u8]) -> Vec<Option<String>> {
    let n = u16::from_be_bytes(body[0..2].try_into().unwrap()) as usize;
    let mut pos = 2;
    let mut cols = Vec::with_capacity(n);
    for _ in 0..n {
        let len = i32::from_be_bytes(body[pos..pos + 4].try_into().unwrap());
        pos += 4;
        if len < 0 {
            cols.push(None);
        } else {
            let len = len as usize;
            cols.push(Some(
                String::from_utf8(body[pos..pos + len].to_vec()).unwrap(),
            ));
            pos += len;
        }
    }
    cols
}

fn parse_error(body: &[u8]) -> (String, String) {
    let mut pos = 0;
    let mut code = String::new();
    let mut msg = String::new();
    while pos < body.len() && body[pos] != 0 {
        let field = body[pos];
        pos += 1;
        let end = body[pos..].iter().position(|&b| b == 0).unwrap() + pos;
        let val = String::from_utf8_lossy(&body[pos..end]).into_owned();
        if field == b'C' {
            code = val;
        } else if field == b'M' {
            msg = val;
        }
        pos = end + 1;
    }
    (code, msg)
}

fn collect_outcome(msgs: &[WireMsg]) -> Outcome {
    let mut out = Outcome {
        rows: Vec::new(),
        tag: None,
        error: None,
    };
    for (kind, body) in msgs {
        match *kind {
            b'D' => out.rows.push(parse_data_row(body)),
            b'C' => {
                let end = body.iter().position(|&b| b == 0).unwrap_or(body.len());
                out.tag = Some(String::from_utf8_lossy(&body[..end]).into_owned());
            }
            b'E' => out.error = Some(parse_error(body)),
            _ => {}
        }
    }
    out
}

impl WireClient {
    async fn read_msg(&mut self) -> WireMsg {
        let mut hdr = [0u8; 5];
        self.stream.read_exact(&mut hdr).await.unwrap();
        let kind = hdr[0];
        let len = u32::from_be_bytes(hdr[1..5].try_into().unwrap()) as usize;
        let mut body = vec![0u8; len - 4];
        self.stream.read_exact(&mut body).await.unwrap();
        (kind, body)
    }

    async fn read_until_ready(&mut self) -> Vec<WireMsg> {
        let mut msgs = Vec::new();
        loop {
            let msg = self.read_msg().await;
            let done = msg.0 == b'Z';
            msgs.push(msg);
            if done {
                return msgs;
            }
        }
    }

    async fn simple(&mut self, sql: &str) -> Outcome {
        let mut body = sql.as_bytes().to_vec();
        body.push(0);
        self.stream.write_all(&frame(b'Q', &body)).await.unwrap();
        collect_outcome(&self.read_until_ready().await)
    }

    async fn parse(&mut self, name: &str, sql: &str, oids: &[i32]) -> Outcome {
        let mut body = Vec::new();
        body.extend_from_slice(name.as_bytes());
        body.push(0);
        body.extend_from_slice(sql.as_bytes());
        body.push(0);
        body.extend_from_slice(&(oids.len() as u16).to_be_bytes());
        for &oid in oids {
            body.extend_from_slice(&oid.to_be_bytes());
        }
        let mut wire = frame(b'P', &body);
        wire.extend_from_slice(&frame(b'S', &[]));
        self.stream.write_all(&wire).await.unwrap();
        collect_outcome(&self.read_until_ready().await)
    }

    async fn exec_prepared(&mut self, name: &str, params: &[Option<&str>]) -> Outcome {
        let mut bind = Vec::new();
        bind.push(0); // unnamed portal
        bind.extend_from_slice(name.as_bytes());
        bind.push(0);
        bind.extend_from_slice(&0u16.to_be_bytes()); // text param formats
        bind.extend_from_slice(&(params.len() as u16).to_be_bytes());
        for p in params {
            match p {
                None => bind.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(s) => {
                    bind.extend_from_slice(&(s.len() as i32).to_be_bytes());
                    bind.extend_from_slice(s.as_bytes());
                }
            }
        }
        bind.extend_from_slice(&0u16.to_be_bytes()); // text result formats

        let mut exec = Vec::new();
        exec.push(0); // unnamed portal
        exec.extend_from_slice(&0i32.to_be_bytes());

        let mut wire = frame(b'B', &bind);
        wire.extend_from_slice(&frame(b'E', &exec));
        wire.extend_from_slice(&frame(b'S', &[]));
        self.stream.write_all(&wire).await.unwrap();
        collect_outcome(&self.read_until_ready().await)
    }

    async fn exec_fresh(&mut self, sql: &str, oids: &[i32], params: &[Option<&str>]) -> Outcome {
        let p = self.parse("", sql, oids).await;
        if p.error.is_some() {
            return p;
        }
        self.exec_prepared("", params).await
    }
}

#[tokio::test]
async fn prepared_check_cache_invalidates_on_cross_connection_ddl() {
    let srv = Server::start().await;
    let mut a = srv.connect().await;
    let mut b = srv.connect().await;
    let mut fresh = srv.connect().await;

    let setup = a
        .simple(
            "CREATE TYPE mood AS ENUM ('ok', 'great');
             CREATE TABLE items (id INT PRIMARY KEY, grp INT, note TEXT, st mood);
             CREATE INDEX items_grp ON items (grp);
             INSERT INTO items VALUES (1, 10, 'hello', 'ok'), (2, 10, 'world', 'great');
             CREATE VIEW v_items AS SELECT id, grp, note FROM items WHERE grp > 0;",
        )
        .await;
    assert_eq!(setup.error, None);

    // Prepare statements that take the general executor (not FastPlan::PkSelect).
    // Projecting a TEXT column keeps `check_columns` passing on `DROP TABLE` so `check_statement`
    // itself must catch `42P01` (rather than `0A000` from column type change).
    let sql_where_col = "SELECT note FROM items WHERE grp = $1 AND note IS NOT NULL ORDER BY id";
    let sql_enum = "SELECT note FROM items WHERE grp = $1 AND st = 'ok'::mood ORDER BY id";
    let sql_view = "SELECT id, note FROM v_items WHERE grp = $1 ORDER BY id";
    assert_eq!(a.parse("s_where", sql_where_col, &[23]).await.error, None);
    assert_eq!(a.parse("s_enum", sql_enum, &[23]).await.error, None);
    assert_eq!(a.parse("s_view", sql_view, &[23]).await.error, None);

    // Warm caches (2 executions each).
    for _ in 0..2 {
        assert_eq!(
            a.exec_prepared("s_where", &[Some("10")]).await.rows,
            vec![vec![Some("hello".into())], vec![Some("world".into())]]
        );
        assert_eq!(
            a.exec_prepared("s_enum", &[Some("10")]).await.rows,
            vec![vec![Some("hello".into())]]
        );
        assert_eq!(a.exec_prepared("s_view", &[Some("10")]).await.rows.len(), 2);
    }

    // 1. Cross-connection ALTER TYPE ADD VALUE + new enum row.
    assert_eq!(
        b.simple(
            "ALTER TYPE mood ADD VALUE 'best'; INSERT INTO items VALUES (3, 10, 'hi', 'best');"
        )
        .await
        .error,
        None
    );
    assert_eq!(
        a.exec_prepared("s_enum", &[Some("10")]).await,
        fresh.exec_fresh(sql_enum, &[23], &[Some("10")]).await
    );

    // 2. Cross-connection CREATE OR REPLACE VIEW changes view predicate.
    assert_eq!(
        b.simple("CREATE OR REPLACE VIEW v_items AS SELECT id, grp, note FROM items WHERE id = 2;")
            .await
            .error,
        None
    );
    let r_view = a.exec_prepared("s_view", &[Some("10")]).await;
    let f_view = fresh.exec_fresh(sql_view, &[23], &[Some("10")]).await;
    assert_eq!(r_view, f_view);
    assert_eq!(
        r_view.rows,
        vec![vec![Some("2".into()), Some("world".into())]]
    );

    // 3. Cross-connection RENAME COLUMN breaks `note`.
    assert_eq!(
        b.simple("ALTER TABLE items RENAME COLUMN note TO memo")
            .await
            .error,
        None
    );
    let r_ren = a.exec_prepared("s_where", &[Some("10")]).await;
    let f_ren = fresh.exec_fresh(sql_where_col, &[23], &[Some("10")]).await;
    assert_eq!(r_ren.error.as_ref().map(|e| e.0.as_str()), Some("42703"));
    assert_eq!(r_ren.error, f_ren.error);

    // Rename back so `s_where` works again (proves failed check was never cached).
    assert_eq!(
        b.simple("ALTER TABLE items RENAME COLUMN memo TO note")
            .await
            .error,
        None
    );
    assert_eq!(
        a.exec_prepared("s_where", &[Some("10")]).await,
        fresh.exec_fresh(sql_where_col, &[23], &[Some("10")]).await
    );

    // 4. Cross-connection RETYPE COLUMN `grp` from INT to TEXT -> `grp = $1::int4` fails.
    assert_eq!(
        b.simple("DROP VIEW v_items; ALTER TABLE items ALTER COLUMN grp TYPE TEXT;")
            .await
            .error,
        None
    );
    let r_retype = a.exec_prepared("s_where", &[Some("10")]).await;
    let f_retype = fresh.exec_fresh(sql_where_col, &[23], &[Some("10")]).await;
    assert!(r_retype.error.is_some());
    assert_eq!(r_retype.error, f_retype.error);

    // 5. Cross-connection DROP COLUMN.
    assert_eq!(
        b.simple("ALTER TABLE items DROP COLUMN note").await.error,
        None
    );
    let r_drop_col = a.exec_prepared("s_where", &[Some("10")]).await;
    let f_drop_col = fresh.exec_fresh(sql_where_col, &[23], &[Some("10")]).await;
    assert_eq!(
        r_drop_col.error.as_ref().map(|e| e.0.as_str()),
        Some("42703")
    );
    assert_eq!(r_drop_col.error, f_drop_col.error);

    // 6. Cross-connection DROP TABLE.
    assert_eq!(b.simple("DROP TABLE items").await.error, None);
    let r_drop_tbl = a.exec_prepared("s_where", &[Some("10")]).await;
    let f_drop_tbl = fresh.exec_fresh(sql_where_col, &[23], &[Some("10")]).await;
    assert_eq!(
        r_drop_tbl.error.as_ref().map(|e| e.0.as_str()),
        Some("42P01")
    );
    assert_eq!(r_drop_tbl.error, f_drop_tbl.error);
}

#[tokio::test]
async fn prepared_check_cache_handles_search_path_staged_ddl_and_param_oids() {
    let srv = Server::start().await;
    let mut a = srv.connect().await;
    let mut fresh = srv.connect().await;

    assert_eq!(
        a.simple(
            "CREATE SCHEMA sa;
             CREATE SCHEMA sb;
             CREATE TABLE sa.docs (id INT PRIMARY KEY, grp INT, title TEXT);
             INSERT INTO sa.docs VALUES (1, 1, 'a_doc');
             CREATE TABLE sb.docs (id INT PRIMARY KEY, grp INT, label TEXT);
             INSERT INTO sb.docs VALUES (2, 1, 'b_doc');
             SET search_path = sa;",
        )
        .await
        .error,
        None
    );

    let sql = "SELECT title FROM docs WHERE grp = $1 AND title IS NOT NULL";
    assert_eq!(a.parse("s1", sql, &[23]).await.error, None);

    // Warm cache on `sa`.
    for _ in 0..2 {
        assert_eq!(
            a.exec_prepared("s1", &[Some("1")]).await.rows,
            vec![vec![Some("a_doc".into())]]
        );
    }

    // Changing search_path to `sb` (no `title` column) must fail identically to fresh.
    assert_eq!(a.simple("SET search_path = sb").await.error, None);
    assert_eq!(fresh.simple("SET search_path = sb").await.error, None);
    let r_sb = a.exec_prepared("s1", &[Some("1")]).await;
    let f_sb = fresh.exec_fresh(sql, &[23], &[Some("1")]).await;
    assert_eq!(r_sb.error.as_ref().map(|e| e.0.as_str()), Some("42703"));
    assert_eq!(r_sb.error, f_sb.error);

    // Back to `sa`.
    assert_eq!(a.simple("SET search_path = sa").await.error, None);
    assert_eq!(
        a.exec_prepared("s1", &[Some("1")]).await.rows,
        vec![vec![Some("a_doc".into())]]
    );

    // Staged DDL inside a transaction + ROLLBACK TO SAVEPOINT + ROLLBACK.
    assert_eq!(
        a.simple("BEGIN; SAVEPOINT sp1; ALTER TABLE sa.docs DROP COLUMN title;")
            .await
            .error,
        None
    );
    let r_staged = a.exec_prepared("s1", &[Some("1")]).await;
    assert_eq!(r_staged.error.as_ref().map(|e| e.0.as_str()), Some("42703"));

    assert_eq!(a.simple("ROLLBACK TO SAVEPOINT sp1").await.error, None);
    assert_eq!(
        a.exec_prepared("s1", &[Some("1")]).await.rows,
        vec![vec![Some("a_doc".into())]]
    );

    assert_eq!(a.simple("DROP TABLE sa.docs").await.error, None);
    let r_dropped = a.exec_prepared("s1", &[Some("1")]).await;
    assert_eq!(
        r_dropped.error.as_ref().map(|e| e.0.as_str()),
        Some("42P01")
    );

    assert_eq!(a.simple("ROLLBACK").await.error, None);
    assert_eq!(
        a.exec_prepared("s1", &[Some("1")]).await.rows,
        vec![vec![Some("a_doc".into())]]
    );

    // Same SQL prepared with different parameter type OIDs: INT4 (23) succeeds, DATE (1082) fails.
    let sql_expr = "SELECT id FROM sa.docs WHERE grp = $1 + 1";
    assert_eq!(a.parse("p_int", sql_expr, &[23]).await.error, None);
    assert_eq!(a.parse("p_date", sql_expr, &[1082]).await.error, None);

    assert_eq!(
        a.exec_prepared("p_int", &[Some("0")]).await.rows,
        vec![vec![Some("1".into())]]
    );
    let r_date = a.exec_prepared("p_date", &[Some("2026-01-01")]).await;
    let f_date = fresh
        .exec_fresh(sql_expr, &[1082], &[Some("2026-01-01")])
        .await;
    assert!(r_date.error.is_some());
    assert_eq!(r_date.error, f_date.error);
}

#[tokio::test]
async fn prepared_check_cache_handles_materialized_view_refresh_and_rls_changes() {
    let srv = Server::start().await;
    let mut a = srv.connect().await;
    let mut b = srv.connect().await;
    let mut fresh = srv.connect().await;

    assert_eq!(
        a.simple(
            "CREATE TABLE src (id INT PRIMARY KEY, grp INT, val TEXT);
             INSERT INTO src VALUES (1, 10, 'one'), (2, 10, 'two');
             CREATE MATERIALIZED VIEW mv_src AS SELECT id, grp, val FROM src;
             CREATE TABLE secrets (id INT PRIMARY KEY, owner TEXT, body TEXT);
             INSERT INTO secrets VALUES (1, 'alice', 'a1'), (2, 'bob', 'b1');",
        )
        .await
        .error,
        None
    );

    // --- 1. Materialized view: REFRESH WITH NO DATA and REFRESH in another connection ---
    let sql_mv = "SELECT id, val FROM mv_src WHERE grp = $1 ORDER BY id";
    assert_eq!(a.parse("s_mv", sql_mv, &[23]).await.error, None);

    // Warm cache (2 executions).
    for _ in 0..2 {
        assert_eq!(
            a.exec_prepared("s_mv", &[Some("10")]).await.rows,
            vec![
                vec![Some("1".into()), Some("one".into())],
                vec![Some("2".into()), Some("two".into())],
            ]
        );
    }

    // REFRESH WITH NO DATA in conn `b` -> prepared SELECT must fail identically to fresh (55000).
    assert_eq!(
        b.simple("REFRESH MATERIALIZED VIEW mv_src WITH NO DATA")
            .await
            .error,
        None
    );
    let r_nodata = a.exec_prepared("s_mv", &[Some("10")]).await;
    let f_nodata = fresh.exec_fresh(sql_mv, &[23], &[Some("10")]).await;
    assert_eq!(r_nodata.error.as_ref().map(|e| e.0.as_str()), Some("55000"));
    assert_eq!(r_nodata, f_nodata);

    // Insert a row and REFRESH in conn `b` -> prepared SELECT sees updated rows, matches fresh.
    assert_eq!(
        b.simple("INSERT INTO src VALUES (3, 10, 'three'); REFRESH MATERIALIZED VIEW mv_src;")
            .await
            .error,
        None
    );
    let r_refreshed = a.exec_prepared("s_mv", &[Some("10")]).await;
    let f_refreshed = fresh.exec_fresh(sql_mv, &[23], &[Some("10")]).await;
    assert_eq!(r_refreshed, f_refreshed);
    assert_eq!(r_refreshed.rows.len(), 3);

    // --- 2. RLS: ENABLE/DISABLE ROW LEVEL SECURITY and CREATE/DROP POLICY across connections ---
    assert_eq!(a.simple("SET ROLE alice").await.error, None);
    assert_eq!(fresh.simple("SET ROLE alice").await.error, None);

    let sql_rls = "SELECT id, body FROM secrets WHERE id > $1 ORDER BY id";
    assert_eq!(a.parse("s_rls", sql_rls, &[23]).await.error, None);

    // Warm cache with RLS disabled (both rows visible).
    for _ in 0..2 {
        assert_eq!(
            a.exec_prepared("s_rls", &[Some("0")]).await.rows,
            vec![
                vec![Some("1".into()), Some("a1".into())],
                vec![Some("2".into()), Some("b1".into())],
            ]
        );
    }

    // ENABLE ROW LEVEL SECURITY with no policies -> 0 rows visible to non-superuser `alice`.
    assert_eq!(
        b.simple("ALTER TABLE secrets ENABLE ROW LEVEL SECURITY")
            .await
            .error,
        None
    );
    let r_en = a.exec_prepared("s_rls", &[Some("0")]).await;
    let f_en = fresh.exec_fresh(sql_rls, &[23], &[Some("0")]).await;
    assert_eq!(r_en, f_en);
    assert!(r_en.rows.is_empty());

    // CREATE POLICY using `current_user` -> only alice's row visible.
    assert_eq!(
        b.simple("CREATE POLICY own_rows ON secrets FOR SELECT USING (owner = current_user)")
            .await
            .error,
        None
    );
    let r_pol = a.exec_prepared("s_rls", &[Some("0")]).await;
    let f_pol = fresh.exec_fresh(sql_rls, &[23], &[Some("0")]).await;
    assert_eq!(r_pol, f_pol);
    assert_eq!(r_pol.rows, vec![vec![Some("1".into()), Some("a1".into())]]);

    // DROP POLICY -> back to 0 rows.
    assert_eq!(
        b.simple("DROP POLICY own_rows ON secrets").await.error,
        None
    );
    let r_drop_pol = a.exec_prepared("s_rls", &[Some("0")]).await;
    let f_drop_pol = fresh.exec_fresh(sql_rls, &[23], &[Some("0")]).await;
    assert_eq!(r_drop_pol, f_drop_pol);
    assert!(r_drop_pol.rows.is_empty());

    // DISABLE ROW LEVEL SECURITY -> both rows visible again.
    assert_eq!(
        b.simple("ALTER TABLE secrets DISABLE ROW LEVEL SECURITY")
            .await
            .error,
        None
    );
    let r_dis = a.exec_prepared("s_rls", &[Some("0")]).await;
    let f_dis = fresh.exec_fresh(sql_rls, &[23], &[Some("0")]).await;
    assert_eq!(r_dis, f_dis);
    assert_eq!(r_dis.rows.len(), 2);
}
