//! Integration tests for PostgREST, Supabase Auth, and Discourse compatibility quick-wins:
//! 1. OID reg-type array casts (`::regnamespace[]`, `::regclass[]`, sibling `reg*[]`)
//! 2. String-literal `EXTRACT('field' FROM expr)`
//! 3. `pg_cast`, `pg_basetype`, `pg_relation_is_updatable`, `pg_has_role`,
//!    `has_any_column_privilege`, `information_schema._pg_truetypid/_pg_truetypmod/_pg_char_max_length`
//! 4. `DO` / PL/pgSQL `EXCEPTION WHEN OTHERS` catching `0A000` with subtransaction rollback
//! 5. `pg_notify`, `pgcrypto` (`gen_salt` / `crypt`), and `ts_headline`

use std::sync::Arc;
use std::time::Duration;

use kvist_db::{KvistDb, Value};
use kvist_wire::PgWireServer;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_postgres::{AsyncMessage, NoTls};

fn exec(db: &KvistDb, sql: &str) -> Vec<Vec<Value>> {
    let mut s = db.session();
    s.execute_sql(sql)
        .unwrap_or_else(|e| panic!("SQL failed:\n{sql}\nError: {e}"))
        .pop()
        .map(|r| r.rows)
        .unwrap_or_default()
}

fn exec_err(db: &KvistDb, sql: &str) -> &'static str {
    let mut s = db.session();
    s.execute_sql(sql)
        .expect_err(&format!("expected error for SQL:\n{sql}"))
        .sqlstate()
}

#[test]
fn reg_type_array_casts_and_catalog_filters() {
    let db = KvistDb::open_in_memory().unwrap();
    exec(
        &db,
        "CREATE SCHEMA api;
         CREATE TABLE api.items (id INT PRIMARY KEY, title VARCHAR(64));
         CREATE TABLE public.notes (id INT PRIMARY KEY, body TEXT);",
    );

    // PostgREST schema filter: c.relnamespace = ANY(ARRAY['api']::regnamespace[])
    let rows = exec(
        &db,
        "SELECT n.nspname, c.relname
         FROM pg_class c
         JOIN pg_namespace n ON n.oid = c.relnamespace
         WHERE c.relnamespace = ANY(ARRAY['api']::regnamespace[])
           AND c.relkind = 'r'",
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0], Value::Text("api".into()));
    assert_eq!(rows[0][1], Value::Text("items".into()));

    // Text-array literal, CAST(... AS ...), schema-qualified, empty, and NULL elements
    let rows = exec(
        &db,
        "SELECT array_length(ARRAY['public', 'api']::regnamespace[], 1),
                array_length('{api,public}'::regnamespace[], 1),
                cardinality(ARRAY[]::regnamespace[]),
                (ARRAY[NULL, 'public']::pg_catalog.regnamespace[])[1],
                (CAST(ARRAY['public'] AS regnamespace[]))[1]",
    );
    assert_eq!(rows[0][0], Value::Int64(2));
    assert_eq!(rows[0][1], Value::Int64(2));
    assert_eq!(rows[0][2], Value::Int64(0));
    assert_eq!(rows[0][3], Value::Null);
    assert_eq!(rows[0][4], Value::Int64(2200));

    // ::regclass[] against pg_class.oid
    let rows = exec(
        &db,
        "SELECT relname FROM pg_class
         WHERE oid = ANY(ARRAY['api.items', 'public.notes']::regclass[])
         ORDER BY relname",
    );
    assert_eq!(
        rows,
        vec![
            vec![Value::Text("items".into())],
            vec![Value::Text("notes".into())],
        ]
    );

    // Sibling reg* and reg*[] casts
    let rows = exec(
        &db,
        "SELECT (ARRAY['now', 'quote_ident']::regproc[])[1],
                (ARRAY['lower(text)']::regprocedure[])[1],
                (ARRAY['int4', 'text']::regtype[])[1],
                'postgres'::regrole,
                (ARRAY['postgres']::regrole[])[1],
                'english'::regconfig,
                (ARRAY['english', 'simple']::regconfig[])[2],
                'simple'::regdictionary,
                (ARRAY['simple']::regdictionary[])[1],
                'default'::regcollation,
                (ARRAY['default', 'C']::regcollation[])[2],
                (ARRAY['0']::regoper[])[1],
                (ARRAY['0']::regoperator[])[1]",
    );
    assert_eq!(rows[0][0], Value::Int64(1299));
    assert_eq!(rows[0][1], Value::Int64(870));
    assert_eq!(rows[0][2], Value::Int64(23));
    assert_eq!(rows[0][3], Value::Int64(10));
    assert_eq!(rows[0][4], Value::Int64(10));
    assert_eq!(rows[0][5], Value::Int64(13748));
    assert_eq!(rows[0][6], Value::Int64(3765));
    assert_eq!(rows[0][7], Value::Int64(3765));
    assert_eq!(rows[0][8], Value::Int64(3765));
    assert_eq!(rows[0][9], Value::Int64(100));
    assert_eq!(rows[0][10], Value::Int64(950));
    assert_eq!(rows[0][11], Value::Int64(0));
    assert_eq!(rows[0][12], Value::Int64(0));

    // Multi-dimensional reg*[] arrays recurse properly
    let rows = exec(
        &db,
        "SELECT ARRAY[ARRAY['public', 'pg_catalog']]::regnamespace[]",
    );
    assert_eq!(
        rows[0][0],
        Value::Array(vec![Value::Array(vec![
            Value::Int64(2200),
            Value::Int64(11)
        ])])
    );

    // Error codes for nonexistent / ambiguous objects
    assert_eq!(exec_err(&db, "SELECT ARRAY['lower']::regproc[]"), "42725");
    assert_eq!(
        exec_err(&db, "SELECT ARRAY['no_such_schema']::regnamespace[]"),
        "3F000"
    );
    assert_eq!(
        exec_err(&db, "SELECT ARRAY['no_such_table']::regclass[]"),
        "42P01"
    );
    assert_eq!(
        exec_err(&db, "SELECT ARRAY['no_such_role']::regrole[]"),
        "42704"
    );
}

#[test]
fn extract_accepts_string_literal_and_identifier_fields() {
    let db = KvistDb::open_in_memory().unwrap();
    let rows = exec(
        &db,
        "SELECT extract('milliseconds' FROM interval '1.5s')::text,
                extract(milliseconds FROM interval '1.5s')::text,
                extract('epoch' FROM interval '2 hours')::int,
                extract('year' FROM date '2026-06-15')::int,
                extract('month' FROM timestamp '2026-06-15 10:30:00')::int",
    );
    assert_eq!(rows[0][0], Value::Text("1500.000".into()));
    assert_eq!(rows[0][1], Value::Text("1500.000".into()));
    assert_eq!(rows[0][2], Value::Int64(7200));
    assert_eq!(rows[0][3], Value::Int64(2026));
    assert_eq!(rows[0][4], Value::Int64(6));

    // View deparse round-trip
    exec(
        &db,
        "CREATE VIEW v_extract AS SELECT extract('milliseconds' FROM interval '1.5s') AS ms",
    );
    let rows = exec(&db, "SELECT ms::text FROM v_extract");
    assert_eq!(rows[0][0], Value::Text("1500.000".into()));
}

#[test]
fn postgrest_pg17_introspection_catalog_and_functions() {
    let db = KvistDb::open_in_memory().unwrap();
    exec(
        &db,
        "CREATE SCHEMA api;
         CREATE TYPE api.status AS ENUM ('open', 'closed');
         CREATE TABLE api.tickets (
           id INT PRIMARY KEY,
           title VARCHAR(64) NOT NULL,
           body TEXT,
           state api.status NOT NULL
         );
         CREATE VIEW api.v_readonly AS SELECT id, title FROM api.tickets;
         CREATE VIEW api.v_updatable AS SELECT id, title FROM api.tickets;
         CREATE FUNCTION api.v_upsert() RETURNS TRIGGER LANGUAGE plpgsql AS $$
         BEGIN RETURN NEW; END $$;
         CREATE TRIGGER t_ins INSTEAD OF INSERT ON api.v_updatable
           FOR EACH ROW EXECUTE FUNCTION api.v_upsert();
         CREATE TRIGGER t_upd INSTEAD OF UPDATE ON api.v_updatable
           FOR EACH ROW EXECUTE FUNCTION api.v_upsert();",
    );

    // 1. pg_cast query (PostgREST dataRepresentations pattern)
    let rows = exec(
        &db,
        "SELECT count(*)
         FROM pg_catalog.pg_cast c
         JOIN pg_type src ON c.castsource = src.oid
         JOIN pg_type dst ON c.casttarget = dst.oid
         LEFT JOIN pg_proc p ON c.castfunc = p.oid
         WHERE c.castcontext IN ('i', 'a', 'e')
           AND c.castmethod IN ('f', 'b', 'i')",
    );
    let cast_count = rows[0][0].as_i64().unwrap().unwrap();
    assert!(
        cast_count >= 50,
        "expected built-in casts, got {cast_count}"
    );

    // 2. PostgREST PG 17 SchemaCache column & table metadata query
    let rows = exec(
        &db,
        "SELECT a.attname,
                information_schema._pg_truetypid(a.*, t.*),
                information_schema._pg_truetypmod(a.*, t.*),
                information_schema._pg_char_max_length(
                  information_schema._pg_truetypid(a.*, t.*),
                  information_schema._pg_truetypmod(a.*, t.*)
                ) AS max_len,
                pg_basetype(a.atttypid) = a.atttypid AS basetype_matches,
                pg_relation_is_updatable(c.oid, false) AS updatable
         FROM pg_class c
         JOIN pg_namespace n ON n.oid = c.relnamespace
         JOIN pg_attribute a ON a.attrelid = c.oid
         JOIN pg_type t ON t.oid = a.atttypid
         WHERE c.relnamespace = ANY(ARRAY['api']::regnamespace[])
           AND c.relname = 'tickets'
           AND a.attnum > 0 AND NOT a.attisdropped
           AND pg_has_role(current_user, 'USAGE')
           AND has_any_column_privilege(c.oid, 'SELECT')
         ORDER BY a.attnum",
    );
    assert_eq!(rows.len(), 4);
    // id: int4 (23), typmod -1, max_len NULL
    assert_eq!(rows[0][0], Value::Text("id".into()));
    assert_eq!(rows[0][1], Value::Int64(23));
    assert_eq!(rows[0][2], Value::Int64(-1));
    assert_eq!(rows[0][3], Value::Null);
    assert_eq!(rows[0][4], Value::Bool(true));
    assert_eq!(rows[0][5], Value::Int64(28));
    // title: varchar(64) -> atttypid 1043, typmod 68, max_len 64
    assert_eq!(rows[1][0], Value::Text("title".into()));
    assert_eq!(rows[1][1], Value::Int64(1043));
    assert_eq!(rows[1][2], Value::Int64(68));
    assert_eq!(rows[1][3], Value::Int64(64));
    // body: text -> max_len NULL
    assert_eq!(rows[2][0], Value::Text("body".into()));
    assert_eq!(rows[2][3], Value::Null);
    // state: enum -> basetype_matches = true
    assert_eq!(rows[3][0], Value::Text("state".into()));
    assert_eq!(rows[3][4], Value::Bool(true));

    // 3. pg_basetype edge cases
    let rows = exec(
        &db,
        "SELECT pg_basetype(23),
                pg_basetype(9999999),
                pg_basetype(0),
                pg_basetype(NULL)",
    );
    assert_eq!(rows[0][0], Value::Int64(23));
    assert_eq!(rows[0][1], Value::Int64(0));
    assert_eq!(rows[0][2], Value::Int64(0));
    assert_eq!(rows[0][3], Value::Null);

    // 4. pg_relation_is_updatable for tables, read-only views, and INSTEAD OF trigger views
    let rows = exec(
        &db,
        "SELECT pg_relation_is_updatable('api.tickets'::regclass, false),
                pg_relation_is_updatable('api.v_readonly'::regclass, true),
                pg_relation_is_updatable('api.v_updatable'::regclass, false),
                pg_relation_is_updatable('api.v_updatable'::regclass, true),
                pg_relation_is_updatable(NULL, true)",
    );
    assert_eq!(rows[0][0], Value::Int64(28)); // INSERT(8)|UPDATE(4)|DELETE(16)
    assert_eq!(rows[0][1], Value::Int64(0));
    assert_eq!(rows[0][2], Value::Int64(0));
    assert_eq!(rows[0][3], Value::Int64(12)); // INSERT(8)|UPDATE(4)
    assert_eq!(rows[0][4], Value::Null);

    // 5. pg_has_role and has_any_column_privilege 2-arg, 3-arg, and NULL strictness
    let rows = exec(
        &db,
        "SELECT pg_has_role('postgres', 'USAGE'),
                pg_has_role('postgres', 'postgres', 'MEMBER'),
                pg_has_role(NULL, 'USAGE'),
                has_any_column_privilege('api.tickets', 'SELECT'),
                has_any_column_privilege('postgres', 'api.tickets', 'UPDATE'),
                has_any_column_privilege(NULL, 'SELECT')",
    );
    assert_eq!(rows[0][0], Value::Bool(true));
    assert_eq!(rows[0][1], Value::Bool(true));
    assert_eq!(rows[0][2], Value::Null);
    assert_eq!(rows[0][3], Value::Bool(true));
    assert_eq!(rows[0][4], Value::Bool(true));
    assert_eq!(rows[0][5], Value::Null);
}

#[test]
fn do_block_exception_when_others_catches_0a000_and_rolls_back_subtx() {
    let db = KvistDb::open_in_memory().unwrap();
    exec(
        &db,
        "CREATE TABLE auth_users (id INT PRIMARY KEY, email TEXT);
         CREATE TABLE audit_log (id INT PRIMARY KEY, state TEXT);",
    );

    // Exact Supabase Auth migration pattern: hash index fallback to btree
    exec(
        &db,
        "DO $$ BEGIN
           BEGIN
             INSERT INTO auth_users VALUES (1, 'rolled_back@example.com');
             CREATE INDEX IF NOT EXISTS idx_auth_email ON auth_users USING hash (email);
           EXCEPTION WHEN OTHERS THEN
             INSERT INTO audit_log VALUES (1, SQLSTATE);
             CREATE INDEX IF NOT EXISTS idx_auth_email ON auth_users USING btree (email);
           END;
         END $$;",
    );

    // Subtransaction rolled back the pre-error INSERT, recorded SQLSTATE '0A000', created btree index
    let users = exec(&db, "SELECT id FROM auth_users");
    assert!(users.is_empty(), "pre-error INSERT must be rolled back");
    let log = exec(&db, "SELECT state FROM audit_log");
    assert_eq!(log, vec![vec![Value::Text("0A000".into())]]);
    let indexes = exec(
        &db,
        "SELECT indexdef FROM pg_indexes WHERE indexname = 'idx_auth_email'",
    );
    assert_eq!(indexes.len(), 1);
    assert!(
        indexes[0][0].to_pg_text().contains("btree"),
        "expected btree fallback index, got {}",
        indexes[0][0].to_pg_text()
    );

    // Explicit WHEN feature_not_supported also catches 0A000
    exec(
        &db,
        "DO $$ BEGIN
           BEGIN
             CREATE INDEX idx_spgist ON auth_users USING spgist (email);
           EXCEPTION WHEN feature_not_supported THEN
             INSERT INTO audit_log VALUES (2, SQLSTATE);
           END;
         END $$;",
    );
    let log = exec(&db, "SELECT id, state FROM audit_log ORDER BY id");
    assert_eq!(log.len(), 2);
    assert_eq!(log[1][1], Value::Text("0A000".into()));

    // EXECUTE ... USING <record> with unsupported DDL catches 0A000 (not XX000)
    exec(
        &db,
        "DO $$ DECLARE r record; BEGIN
           SELECT 1 AS x INTO r;
           BEGIN
             EXECUTE 'CREATE INDEX idx_dyn ON auth_users USING hash (email)' USING r;
           EXCEPTION WHEN feature_not_supported THEN
             INSERT INTO audit_log VALUES (3, SQLSTATE);
           END;
         END $$;",
    );
    let log = exec(&db, "SELECT id, state FROM audit_log ORDER BY id");
    assert_eq!(log.len(), 3);
    assert_eq!(log[2][1], Value::Text("0A000".into()));

    // LANGUAGE sql functions still reject unsupported 0A000 DDL at creation time
    assert_eq!(
        exec_err(
            &db,
            "CREATE FUNCTION f_bad_sql() RETURNS void LANGUAGE sql AS $$
               CREATE INDEX idx_sql ON auth_users USING hash (email);
             $$;"
        ),
        "0A000"
    );

    // Unguarded DO block and direct DDL still surface 0A000
    assert_eq!(
        exec_err(
            &db,
            "DO $$ BEGIN CREATE INDEX idx_fail ON auth_users USING hash (email); END $$;"
        ),
        "0A000"
    );
    assert_eq!(
        exec_err(
            &db,
            "CREATE INDEX idx_fail ON auth_users USING hash (email)"
        ),
        "0A000"
    );
}

#[test]
fn pgcrypto_gen_salt_and_crypt() {
    let db = KvistDb::open_in_memory().unwrap();

    // OpenBSD / PG pgcrypto reference vectors
    let rows = exec(
        &db,
        "SELECT crypt('abc', '$2a$06$If6bvum7DFjUnE9p2uDeDu'),
                crypt('password', '$1$12345678')",
    );
    assert_eq!(
        rows[0][0],
        Value::Text("$2a$06$If6bvum7DFjUnE9p2uDeDu0YHzrHM6tf.iqN8.yx.jNN1ILEf7h0i".into())
    );
    assert_eq!(
        rows[0][1],
        Value::Text("$1$12345678$o2n/JiO/h5VviOInWJ4OQ/".into())
    );

    // Supabase Auth style signup + login verification with gen_salt('bf') & gen_salt('bf', 4)
    exec(
        &db,
        "CREATE TABLE accounts (id INT PRIMARY KEY, pw_hash TEXT);
         INSERT INTO accounts VALUES (1, crypt('hunter2', gen_salt('bf', 4)));
         INSERT INTO accounts VALUES (2, crypt('legacy', gen_salt('md5')));",
    );
    let rows = exec(
        &db,
        "SELECT id,
                crypt('hunter2', pw_hash) = pw_hash AS match_pw1,
                crypt('wrong', pw_hash) = pw_hash AS match_wrong,
                crypt('legacy', pw_hash) = pw_hash AS match_pw2
         FROM accounts ORDER BY id",
    );
    assert_eq!(rows[0][1], Value::Bool(true));
    assert_eq!(rows[0][2], Value::Bool(false));
    assert_eq!(rows[1][3], Value::Bool(true));
    assert_eq!(rows[1][2], Value::Bool(false));

    // Default bf cost is 6
    let rows = exec(
        &db,
        "SELECT gen_salt('bf'), crypt(NULL, '$2a$04$DCq7YPn5Rq63x1Lad4cll.'), gen_salt(NULL)",
    );
    assert!(rows[0][0].to_pg_text().starts_with("$2a$06$"));
    assert_eq!(rows[0][1], Value::Null);
    assert_eq!(rows[0][2], Value::Null);

    // Multi-byte UTF-8 salt in md5-crypt does not panic on byte-boundary truncation
    let rows = exec(&db, "SELECT crypt('pw', '$1$aaaaaaaé')");
    let utf8_hash = rows[0][0].to_pg_text();
    assert!(utf8_hash.starts_with("$1$aaaaaaa$"), "{utf8_hash}");
    assert_eq!(
        exec(
            &db,
            &format!("SELECT crypt('pw', '{utf8_hash}') = '{utf8_hash}'")
        )[0][0],
        Value::Bool(true)
    );

    // Expensive bcrypt respects statement_timeout (does not hang uninterruptibly)
    {
        let mut s = db.session();
        s.execute_sql("SET statement_timeout = '50ms'").unwrap();
        let err = s
            .execute_sql("SELECT crypt('x', '$2a$20$DCq7YPn5Rq63x1Lad4cll.')")
            .expect_err("expected statement_timeout cancellation");
        assert_eq!(err.sqlstate(), "57014");
    }

    // Invalid inputs -> 22023
    assert_eq!(exec_err(&db, "SELECT gen_salt('bf', 3)"), "22023");
    assert_eq!(exec_err(&db, "SELECT gen_salt('bf', 32)"), "22023");
    assert_eq!(exec_err(&db, "SELECT gen_salt('unknown')"), "22023");
    assert_eq!(exec_err(&db, "SELECT crypt('a', 'not-a-salt')"), "22023");
}

#[test]
fn ts_headline_highlighting_and_options() {
    let db = KvistDb::open_in_memory().unwrap();
    let rows = exec(
        &db,
        "SELECT ts_headline('one two', to_tsquery('one')),
                ts_headline('english', 'The quick brown fox jumps over the lazy dog', to_tsquery('english', 'jumping & fox')),
                ts_headline('english'::regconfig, 'The quick brown fox', to_tsquery('english', 'fox'), 'StartSel=<mark>, StopSel=</mark>, HighlightAll=true'),
                ts_headline('simple', 'Running runners run', to_tsquery('simple', 'run')),
                ts_headline('one two', NULL::tsquery)",
    );
    assert_eq!(rows[0][0], Value::Text("<b>one</b> two".into()));
    assert_eq!(
        rows[0][1],
        Value::Text("The quick brown <b>fox</b> <b>jumps</b> over the lazy dog".into())
    );
    assert_eq!(
        rows[0][2],
        Value::Text("The quick brown <mark>fox</mark>".into())
    );
    // In 'simple' config, 'run' does not stem 'Running' or 'runners'
    assert_eq!(rows[0][3], Value::Text("Running runners <b>run</b>".into()));
    assert_eq!(rows[0][4], Value::Null);

    // MaxWords / MinWords / MaxFragments windowing
    let rows = exec(
        &db,
        "SELECT ts_headline(
           'english',
           'PostgreSQL is reliable and proven. Alpha beta gamma delta epsilon zeta eta theta iota kappa. Search with PostgreSQL works great.',
           to_tsquery('english', 'postgresql'),
           'MaxWords=6, MinWords=2, MaxFragments=2, FragmentDelimiter=\" ... \"'
         )",
    );
    let hl = rows[0][0].to_pg_text();
    assert!(hl.contains(" ... "), "expected fragment delimiter: {hl}");
    assert_eq!(
        hl.matches("<b>PostgreSQL</b>").count(),
        2,
        "expected two highlighted matches: {hl}"
    );

    // 2-arg ts_headline (omitting regconfig) is rejected in generated columns; 3-arg with config is allowed
    assert_eq!(
        exec_err(
            &db,
            "CREATE TABLE t_hl_bad (
               id INT PRIMARY KEY,
               body TEXT,
               hl TEXT GENERATED ALWAYS AS (ts_headline(body, to_tsquery('english', 'a'))) STORED
             )"
        ),
        "42P17"
    );
    exec(
        &db,
        "CREATE TABLE t_hl_ok (
           id INT PRIMARY KEY,
           body TEXT,
           hl TEXT GENERATED ALWAYS AS (ts_headline('english', body, to_tsquery('english', 'fox'))) STORED
         );
         INSERT INTO t_hl_ok (id, body) VALUES (1, 'quick fox');",
    );
    let rows = exec(&db, "SELECT hl FROM t_hl_ok");
    assert_eq!(rows[0][0], Value::Text("quick <b>fox</b>".into()));

    // Invalid options -> 22023
    assert_eq!(
        exec_err(
            &db,
            "SELECT ts_headline('one two', to_tsquery('one'), 'MinWords=10, MaxWords=5')"
        ),
        "22023"
    );
}

#[tokio::test]
async fn pg_notify_delivers_over_wire_and_respects_transactions() {
    let db = KvistDb::open_in_memory().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = Arc::new(PgWireServer::new(db.store().clone()));
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let server_task = tokio::spawn({
        let server = Arc::clone(&server);
        async move {
            let _ = server.serve_listener(listener, &mut shutdown_rx).await;
        }
    });

    let url = format!("postgres://postgres@127.0.0.1:{}/postgres", addr.port());
    let (sub_client, mut sub_conn) = tokio_postgres::connect(&url, NoTls).await.unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Some(msg) = futures_util::future::poll_fn(|cx| sub_conn.poll_message(cx)).await {
            if let Ok(AsyncMessage::Notification(n)) = msg {
                let _ = tx.send((n.channel().to_string(), n.payload().to_string()));
            }
        }
    });

    let (pub_client, pub_conn) = tokio_postgres::connect(&url, NoTls).await.unwrap();
    tokio::spawn(pub_conn);

    sub_client
        .batch_execute("LISTEN discourse_bus")
        .await
        .unwrap();

    // 1. Direct pg_notify in autocommit
    pub_client
        .simple_query("SELECT pg_notify('discourse_bus', '{\"topic\":1}')")
        .await
        .unwrap();
    // 2. Rolled-back transaction must NOT deliver
    pub_client
        .batch_execute("BEGIN; SELECT pg_notify('discourse_bus', 'rolled_back'); ROLLBACK;")
        .await
        .unwrap();
    // 3. Committed transaction MUST deliver
    pub_client
        .batch_execute("BEGIN; SELECT pg_notify('discourse_bus', 'committed'); COMMIT;")
        .await
        .unwrap();
    // 4. DO block with subtransaction rollback + kept notification
    pub_client
        .batch_execute(
            "DO $$ BEGIN
               BEGIN
                 PERFORM pg_notify('discourse_bus', 'subtx_aborted');
                 RAISE EXCEPTION 'abort';
               EXCEPTION WHEN OTHERS THEN
                 PERFORM pg_notify('discourse_bus', 'from_do');
               END;
             END $$;",
        )
        .await
        .unwrap();
    // 5. SELECT combining a writing/forking user function and pg_notify preserves the notification
    pub_client
        .batch_execute(
            "CREATE TABLE bump_tbl (n INT PRIMARY KEY);
             CREATE FUNCTION bump(v INT) RETURNS INT LANGUAGE plpgsql AS $$
             BEGIN
               INSERT INTO bump_tbl VALUES (v);
               RETURN v;
             END $$;",
        )
        .await
        .unwrap();
    pub_client
        .simple_query("SELECT bump(1), pg_notify('discourse_bus', 'after_udf_auto')")
        .await
        .unwrap();
    pub_client
        .batch_execute("BEGIN; SELECT bump(2), pg_notify('discourse_bus', 'after_udf_tx'); COMMIT;")
        .await
        .unwrap();
    // 6. NULL channel is no-op; NULL payload sends empty string
    pub_client
        .simple_query("SELECT pg_notify(NULL, 'ignored'), pg_notify('discourse_bus', NULL)")
        .await
        .unwrap();

    let mut received = Vec::new();
    for _ in 0..6 {
        let item = tokio::time::timeout(Duration::from_secs(3), rx.recv())
            .await
            .expect("timed out waiting for pg_notify")
            .expect("notification channel closed");
        received.push(item);
    }
    assert_eq!(
        received,
        vec![
            ("discourse_bus".into(), "{\"topic\":1}".into()),
            ("discourse_bus".into(), "committed".into()),
            ("discourse_bus".into(), "from_do".into()),
            ("discourse_bus".into(), "after_udf_auto".into()),
            ("discourse_bus".into(), "after_udf_tx".into()),
            ("discourse_bus".into(), "".into()),
        ]
    );

    // Validation errors: empty channel and oversized payload
    let err = pub_client
        .simple_query("SELECT pg_notify('', 'x')")
        .await
        .unwrap_err();
    assert_eq!(err.code().map(|c| c.code()), Some("22023"));
    let err = pub_client
        .simple_query("SELECT pg_notify('discourse_bus', repeat('a', 8000))")
        .await
        .unwrap_err();
    assert_eq!(err.code().map(|c| c.code()), Some("22023"));

    let _ = shutdown_tx.send(true);
    server_task.abort();
}
