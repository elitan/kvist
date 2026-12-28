use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use kvist_store::{KvistStore, ReadSnapshot, SimIo, StoreConfig, SystemClock};

use super::*;
use crate::catalog::{PREFIX_FTS, PREFIX_VEC, encode_row_key, load_table};
use crate::multimodal::PREFIX_GIN;

fn fresh_store() -> KvistStore {
    KvistStore::open_with_io(
        Arc::new(SimIo::new()),
        Arc::new(SimIo::new()),
        Arc::new(SystemClock),
        StoreConfig::default(),
    )
    .unwrap()
}

fn with_force_update_all<T>(f: impl FnOnce() -> T) -> T {
    struct Reset(bool);
    impl Drop for Reset {
        fn drop(&mut self) {
            FORCE_UPDATE_ALL_INDEXES.set(self.0);
        }
    }
    let prev = FORCE_UPDATE_ALL_INDEXES.replace(true);
    let _reset = Reset(prev);
    f()
}

fn scan_prefix(store: &KvistStore, prefix: &[u8]) -> Vec<(Vec<u8>, Vec<u8>)> {
    let snap: ReadSnapshot = store.read_branch("main").unwrap();
    snap.kv_scan_prefix(prefix).unwrap()
}

fn verify_hnsw_graph(
    store: &KvistStore,
    table: &str,
    index_name: &str,
) -> BTreeMap<Vec<u8>, Vec<f32>> {
    let snap: ReadSnapshot = store.read_branch("main").unwrap();
    let schema = load_table(&snap, table).unwrap().unwrap();
    let idx = schema
        .indexes
        .iter()
        .find(|i| i.name == index_name)
        .unwrap();
    let mut node_prefix = hnsw_index_prefix(schema.id, idx.id);
    node_prefix.push(b'N');
    let mut meta_key = hnsw_index_prefix(schema.id, idx.id);
    meta_key.push(b'M');

    let mut vectors: BTreeMap<Vec<u8>, Vec<f32>> = BTreeMap::new();
    let mut links: BTreeMap<Vec<u8>, Vec<Vec<Vec<u8>>>> = BTreeMap::new();
    for (k, raw) in snap.kv_scan_prefix(&node_prefix).unwrap() {
        let mut src = raw.as_slice();
        let dim = u16::from_le_bytes([src[0], src[1]]) as usize;
        src = &src[2..];
        let mut vec = Vec::with_capacity(dim);
        for chunk in src[..dim * 4].as_chunks::<4>().0 {
            vec.push(f32::from_le_bytes(*chunk));
        }
        src = &src[dim * 4..];
        let layers = usize::from(src[0]);
        src = &src[1..];
        let mut node_links = Vec::with_capacity(layers);
        for _ in 0..layers {
            let cnt = u16::from_le_bytes([src[0], src[1]]) as usize;
            src = &src[2..];
            let mut layer_links = Vec::with_capacity(cnt);
            for _ in 0..cnt {
                let len = u16::from_le_bytes([src[0], src[1]]) as usize;
                src = &src[2..];
                layer_links.push(src[..len].to_vec());
                src = &src[len..];
            }
            node_links.push(layer_links);
        }
        let rk = k[node_prefix.len()..].to_vec();
        vectors.insert(rk.clone(), vec);
        links.insert(rk, node_links);
    }

    let meta = snap.kv_get(&meta_key).unwrap();
    if vectors.is_empty() {
        assert!(meta.is_none(), "empty graph must not have header");
        return vectors;
    }
    let meta = meta.expect("non-empty graph missing header");
    let max_layer = u32::from_le_bytes(meta[0..4].try_into().unwrap()) as usize;
    let node_count = u64::from_le_bytes(meta[4..12].try_into().unwrap()) as usize;
    assert_eq!(node_count, vectors.len(), "header node_count mismatch");
    let ep_len = u16::from_le_bytes(meta[12..14].try_into().unwrap()) as usize;
    let ep = &meta[14..14 + ep_len];
    assert_eq!(links[ep].len(), max_layer + 1, "entry point layer mismatch");

    for layer in 0..=max_layer {
        let members: BTreeSet<&Vec<u8>> = links
            .iter()
            .filter(|(_, l)| l.len() > layer)
            .map(|(k, _)| k)
            .collect();
        for &k in &members {
            let ls = &links[k][layer];
            let uniq: BTreeSet<&Vec<u8>> = ls.iter().collect();
            assert_eq!(uniq.len(), ls.len(), "duplicate link on layer {layer}");
            assert!(!uniq.contains(k), "self link on layer {layer}");
            assert!(
                ls.len() <= 32,
                "too many links ({}) on layer {layer}",
                ls.len()
            );
            for other in ls {
                assert!(members.contains(other), "dangling link on layer {layer}");
                assert!(
                    links[other][layer].contains(k),
                    "one-way link on layer {layer}"
                );
            }
        }
        let mut seen = BTreeSet::new();
        let mut stack: Vec<&Vec<u8>> = members.first().copied().into_iter().collect();
        while let Some(cur) = stack.pop() {
            if seen.insert(cur) {
                stack.extend(links[cur][layer].iter());
            }
        }
        assert_eq!(seen.len(), members.len(), "layer {layer} is disconnected");
    }
    vectors
}

#[test]
fn hnsw_update_skips_unchanged_and_tracks_bytes_nulls_and_predicates() {
    let store = fresh_store();
    let mut s = Session::new(store.clone(), "main");
    s.execute_sql(
        "CREATE TABLE items (
            id INT PRIMARY KEY,
            title TEXT,
            active BOOL,
            emb VECTOR(3)
        );
        CREATE INDEX idx_all ON items USING hnsw (emb vector_l2_ops);
        CREATE INDEX idx_part ON items USING hnsw (emb vector_l2_ops) WHERE active = true;",
    )
    .unwrap();
    s.execute_sql(
        "INSERT INTO items VALUES
            (1, 'a', true,  '[-0.0, 1.0, 2.0]'),
            (2, 'b', true,  '[0.5, 0.5, 0.5]'),
            (3, 'c', false, '[0.2, 0.3, 0.4]'),
            (4, 'd', true,  NULL),
            (5, 'e', true,  '[1.0, 2.0, 3.0]');",
    )
    .unwrap();

    // 1. Title-only UPDATE leaves HNSW bytes completely untouched (even for row 1 with -0.0 and row 4 with NULL).
    let before = scan_prefix(&store, &[PREFIX_VEC]);
    s.execute_sql("UPDATE items SET title = title || '_v2' WHERE id IN (1, 2, 3, 4)")
        .unwrap();
    assert_eq!(
        scan_prefix(&store, &[PREFIX_VEC]),
        before,
        "title-only UPDATE must not touch HNSW entries"
    );

    // 2. Stored-byte comparison distinguishes -0.0 from +0.0 and distinct NaN bit patterns
    //    even if an older row or direct Value bypasses SQL vector normalization.
    assert!(!same_stored_value(
        &Value::Vector(vec![-0.0, 1.0]),
        &Value::Vector(vec![0.0, 1.0])
    ));
    assert!(same_stored_value(
        &Value::Vector(vec![f32::NAN, 1.0]),
        &Value::Vector(vec![f32::NAN, 1.0])
    ));
    assert!(!same_stored_value(
        &Value::Vector(vec![f32::from_bits(0x7fc0_0000)]),
        &Value::Vector(vec![f32::from_bits(0x7fc0_0001)])
    ));
    // SQL vector update to a different value updates HNSW stored bytes.
    s.execute_sql("UPDATE items SET emb = '[0.0, 1.5, 2.0]' WHERE id = 1")
        .unwrap();
    let vecs_all = verify_hnsw_graph(&store, "items", "idx_all");
    let snap: ReadSnapshot = store.read_branch("main").unwrap();
    let schema = load_table(&snap, "items").unwrap().unwrap();
    let rk1 = encode_row_key(schema.id, &[Value::Int64(1)]);
    assert_eq!(vecs_all[&rk1], vec![0.0, 1.5, 2.0]);

    // 3. NULL -> vector inserts; vector -> NULL deletes.
    s.execute_sql("UPDATE items SET emb = '[3.0, 4.0, 5.0]' WHERE id = 4")
        .unwrap();
    let rk4 = encode_row_key(schema.id, &[Value::Int64(4)]);
    assert!(verify_hnsw_graph(&store, "items", "idx_all").contains_key(&rk4));
    assert!(verify_hnsw_graph(&store, "items", "idx_part").contains_key(&rk4));

    s.execute_sql("UPDATE items SET emb = NULL WHERE id = 4")
        .unwrap();
    assert!(!verify_hnsw_graph(&store, "items", "idx_all").contains_key(&rk4));
    assert!(!verify_hnsw_graph(&store, "items", "idx_part").contains_key(&rk4));

    // 4. Partial predicate flips each way: false -> true inserts; true -> false deletes.
    let rk3 = encode_row_key(schema.id, &[Value::Int64(3)]);
    assert!(!verify_hnsw_graph(&store, "items", "idx_part").contains_key(&rk3));
    s.execute_sql("UPDATE items SET active = true WHERE id = 3")
        .unwrap();
    assert!(verify_hnsw_graph(&store, "items", "idx_part").contains_key(&rk3));
    s.execute_sql("UPDATE items SET active = false WHERE id = 3")
        .unwrap();
    assert!(!verify_hnsw_graph(&store, "items", "idx_part").contains_key(&rk3));

    // 5. PK change moves entry even when vector bytes did not change.
    s.execute_sql("UPDATE items SET id = 50 WHERE id = 5")
        .unwrap();
    let rk5 = encode_row_key(schema.id, &[Value::Int64(5)]);
    let rk50 = encode_row_key(schema.id, &[Value::Int64(50)]);
    let vecs_all = verify_hnsw_graph(&store, "items", "idx_all");
    assert!(!vecs_all.contains_key(&rk5));
    assert!(vecs_all.contains_key(&rk50));

    // 6. User function in predicate takes old path (updates when function body changes).
    s.execute_sql(
        "CREATE FUNCTION keep_row(b BOOL) RETURNS BOOL LANGUAGE SQL IMMUTABLE AS $$ SELECT b $$;
         CREATE INDEX idx_udf ON items USING hnsw (emb vector_l2_ops) WHERE keep_row(active);",
    )
    .unwrap();
    s.execute_sql(
        "CREATE OR REPLACE FUNCTION keep_row(b BOOL) RETURNS BOOL LANGUAGE SQL IMMUTABLE AS $$ SELECT NOT b $$",
    )
    .unwrap();
    // Title-only UPDATE still re-evaluates UDF predicate and updates idx_udf.
    s.execute_sql("UPDATE items SET title = 'udf_check' WHERE id = 3")
        .unwrap();
    assert!(verify_hnsw_graph(&store, "items", "idx_udf").contains_key(&rk3));
}

#[test]
fn hnsw_update_covers_upsert_fk_cascade_set_null_and_open_tx() {
    let store = fresh_store();
    let mut s = Session::new(store.clone(), "main");
    s.execute_sql(
        "CREATE TABLE parents (pid INT PRIMARY KEY, label TEXT);
         CREATE TABLE children (
            id INT PRIMARY KEY,
            pid INT REFERENCES parents(pid) ON UPDATE CASCADE ON DELETE SET NULL,
            title TEXT,
            emb VECTOR(3)
         );
         CREATE INDEX child_hnsw ON children USING hnsw (emb vector_l2_ops);
         CREATE INDEX child_part ON children USING hnsw (emb vector_l2_ops) WHERE pid IS NOT NULL;
         INSERT INTO parents VALUES (10, 'p10'), (20, 'p20');
         INSERT INTO children VALUES
            (1, 10, 'c1', '[1.0, 0.0, 0.0]'),
            (2, 20, 'c2', '[0.0, 1.0, 0.0]'),
            (3, 10, 'c3', '[0.0, 0.0, 1.0]');",
    )
    .unwrap();

    // 1. ON CONFLICT DO UPDATE changing title only does not touch HNSW.
    let before = scan_prefix(&store, &[PREFIX_VEC]);
    s.execute_sql(
        "INSERT INTO children VALUES (1, 10, 'c1_upsert', '[1.0, 0.0, 0.0]')
         ON CONFLICT (id) DO UPDATE SET title = EXCLUDED.title",
    )
    .unwrap();
    assert_eq!(scan_prefix(&store, &[PREFIX_VEC]), before);

    // ON CONFLICT DO UPDATE changing vector DOES update HNSW.
    s.execute_sql(
        "INSERT INTO children VALUES (1, 10, 'c1_vec', '[2.0, 0.0, 0.0]')
         ON CONFLICT (id) DO UPDATE SET emb = EXCLUDED.emb",
    )
    .unwrap();
    let snap: ReadSnapshot = store.read_branch("main").unwrap();
    let schema = load_table(&snap, "children").unwrap().unwrap();
    let rk1 = encode_row_key(schema.id, &[Value::Int64(1)]);
    assert_eq!(
        verify_hnsw_graph(&store, "children", "child_hnsw")[&rk1],
        vec![2.0, 0.0, 0.0]
    );

    // 2. FK ON UPDATE CASCADE changes pid (10 -> 11): predicate `pid IS NOT NULL` stays true,
    // vector & PK unchanged -> HNSW untouched!
    let before = scan_prefix(&store, &[PREFIX_VEC]);
    s.execute_sql("UPDATE parents SET pid = 11 WHERE pid = 10")
        .unwrap();
    assert_eq!(scan_prefix(&store, &[PREFIX_VEC]), before);

    // 3. FK ON DELETE SET NULL flips `pid IS NOT NULL` from true -> false for row 2:
    // `child_part` MUST remove row 2, while `child_hnsw` keeps row 2!
    let rk2 = encode_row_key(schema.id, &[Value::Int64(2)]);
    s.execute_sql("DELETE FROM parents WHERE pid = 20").unwrap();
    assert!(verify_hnsw_graph(&store, "children", "child_hnsw").contains_key(&rk2));
    assert!(!verify_hnsw_graph(&store, "children", "child_part").contains_key(&rk2));

    // 4. UPDATE in an open transaction that inserted the row itself + SAVEPOINT + COMMIT.
    s.execute_sql("BEGIN").unwrap();
    s.execute_sql("INSERT INTO children VALUES (4, 11, 'c4', '[0.5, 0.5, 0.5]')")
        .unwrap();
    s.execute_sql("UPDATE children SET title = 'c4_renamed' WHERE id = 4")
        .unwrap();
    s.execute_sql("SAVEPOINT sp").unwrap();
    s.execute_sql("UPDATE children SET emb = '[9.0, 9.0, 9.0]' WHERE id = 4")
        .unwrap();
    s.execute_sql("ROLLBACK TO sp").unwrap();
    s.execute_sql("COMMIT").unwrap();

    let rk4 = encode_row_key(schema.id, &[Value::Int64(4)]);
    let vecs = verify_hnsw_graph(&store, "children", "child_hnsw");
    assert_eq!(vecs[&rk4], vec![0.5, 0.5, 0.5]);
    assert_eq!(
        verify_hnsw_graph(&store, "children", "child_part")[&rk4],
        vec![0.5, 0.5, 0.5]
    );
}

#[test]
fn random_hnsw_updates_keep_graph_whole_and_match_search() {
    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }
        fn below(&mut self, n: usize) -> usize {
            (self.next() % n as u64) as usize
        }
        fn vec4(&mut self) -> String {
            let v: Vec<f32> = (0..4)
                .map(|_| (self.next() % 21) as f32 / 10.0 - 1.0)
                .collect();
            format!("'[{:.1},{:.1},{:.1},{:.1}]'", v[0], v[1], v[2], v[3])
        }
    }

    for (opclass, op) in [
        ("vector_l2_ops", "<->"),
        ("vector_cosine_ops", "<=>"),
        ("vector_ip_ops", "<#>"),
    ] {
        let mut rng = Rng(1000 + opclass.len() as u64);
        let fast_store = fresh_store();
        let ref_store = fresh_store();
        let mut fast = Session::new(fast_store.clone(), "main");
        let mut reference = Session::new(ref_store.clone(), "main");

        let ddl = format!(
            "CREATE TABLE t (id INT PRIMARY KEY, title TEXT, active BOOL, emb VECTOR(4));
             CREATE INDEX idx_h ON t USING hnsw (emb {opclass});
             CREATE INDEX idx_p ON t USING hnsw (emb {opclass}) WHERE active = true;"
        );
        fast.execute_sql(&ddl).unwrap();
        with_force_update_all(|| reference.execute_sql(&ddl).unwrap());

        for id in 0..40 {
            let sql = format!(
                "INSERT INTO t VALUES ({id}, 't{id}', {}, {})",
                id % 2 == 0,
                if id % 7 == 0 {
                    "NULL".to_string()
                } else {
                    rng.vec4()
                }
            );
            fast.execute_sql(&sql).unwrap();
            with_force_update_all(|| reference.execute_sql(&sql).unwrap());
        }

        let mut next_pk = 100usize;
        for step in 0..160 {
            let id = rng.below(50);
            let sql = match rng.below(7) {
                0 | 1 => format!("UPDATE t SET title = 's{step}' WHERE id = {id}"),
                2 => format!("UPDATE t SET emb = {} WHERE id = {id}", rng.vec4()),
                3 => format!("UPDATE t SET emb = NULL WHERE id = {id}"),
                4 => format!("UPDATE t SET active = NOT active WHERE id = {id}"),
                5 => format!(
                    "INSERT INTO t VALUES ({id}, 'u{step}', true, {})
                     ON CONFLICT (id) DO UPDATE SET title = EXCLUDED.title",
                    rng.vec4()
                ),
                _ => {
                    let npk = next_pk;
                    next_pk += 1;
                    format!("UPDATE t SET id = {npk} WHERE id = {id}")
                }
            };
            fast.execute_sql(&sql).unwrap();
            with_force_update_all(|| reference.execute_sql(&sql).unwrap());
        }

        let fast_vecs = verify_hnsw_graph(&fast_store, "t", "idx_h");
        let ref_vecs = verify_hnsw_graph(&ref_store, "t", "idx_h");
        assert_eq!(
            fast_vecs.len(),
            ref_vecs.len(),
            "{opclass}: node count differs"
        );
        for (k, fv) in &fast_vecs {
            let rv = &ref_vecs[k];
            assert!(
                fv.iter().zip(rv).all(|(a, b)| a.to_bits() == b.to_bits()),
                "{opclass}: vector bytes differ for key {k:?}"
            );
        }
        let fast_part = verify_hnsw_graph(&fast_store, "t", "idx_p");
        let ref_part = verify_hnsw_graph(&ref_store, "t", "idx_p");
        assert_eq!(
            fast_part.keys().collect::<Vec<_>>(),
            ref_part.keys().collect::<Vec<_>>()
        );

        // Top-5 search results must match exact order & distances.
        for _ in 0..10 {
            let q = rng.vec4();
            let qsql = format!(
                "SELECT id, emb {op} {q}::vector AS d FROM t WHERE emb IS NOT NULL ORDER BY emb {op} {q}::vector, id LIMIT 5"
            );
            let got = fast.execute_sql(&qsql).unwrap().pop().unwrap().rows;
            let want = reference.execute_sql(&qsql).unwrap().pop().unwrap().rows;
            assert_eq!(got, want, "{opclass}: search results differ for {q}");
        }
    }
}

#[test]
fn gin_trigram_tsvector_jsonb_and_bm25_update_parity_byte_for_byte() {
    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }
        fn below(&mut self, n: usize) -> usize {
            (self.next() % n as u64) as usize
        }
    }

    let fast_store = fresh_store();
    let ref_store = fresh_store();
    let mut fast = Session::new(fast_store.clone(), "main");
    let mut reference = Session::new(ref_store.clone(), "main");

    let ddl = "
        CREATE TABLE parents (pid INT PRIMARY KEY);
        INSERT INTO parents VALUES (1), (2), (3);
        CREATE TABLE docs (
            id INT PRIMARY KEY,
            pid INT REFERENCES parents(pid) ON UPDATE CASCADE ON DELETE SET NULL,
            title TEXT,
            active BOOL,
            body TEXT,
            tsv TSVECTOR,
            doc JSONB
        );
        CREATE INDEX idx_gin_jsonb ON docs USING gin (doc);
        CREATE INDEX idx_gin_part  ON docs USING gin (doc) WHERE active = true;
        CREATE INDEX idx_gin_tsv   ON docs USING gin (tsv);
        CREATE INDEX idx_gin_expr  ON docs USING gin (to_tsvector('english', body));
        CREATE INDEX idx_gin_trgm  ON docs USING gin (body gin_trgm_ops);
        CREATE INDEX idx_bm25      ON docs USING bm25 (body);
    ";
    fast.execute_sql(ddl).unwrap();
    with_force_update_all(|| reference.execute_sql(ddl).unwrap());

    let bodies = [
        "quick brown fox jumps over lazy dog",
        "rust storage engine btree copy on write",
        "vector search graph nearest neighbors",
        "inverted index trigram full text search",
    ];
    let jsons = [
        r#"{"a":1,"tags":["x","y"]}"#,
        r#"{"a":1.0,"tags":["y","z"]}"#,
        r#"{"b":0.0,"nested":{"k":"v"}}"#,
        r#"{"b":-0.0,"nested":{"k":"v"}}"#,
    ];

    let run_both = |f: &mut Session, r: &mut Session, sql: &str| {
        f.execute_sql(sql).unwrap();
        with_force_update_all(|| r.execute_sql(sql).unwrap());
    };

    for id in 0..30 {
        let body = if id % 6 == 0 {
            "NULL".to_string()
        } else {
            format!("'{}'", bodies[id % bodies.len()])
        };
        let tsv = if id % 6 == 0 {
            "NULL".to_string()
        } else {
            format!("to_tsvector('english', '{}')", bodies[id % bodies.len()])
        };
        let doc = if id % 5 == 0 {
            "NULL".to_string()
        } else {
            format!("'{}'::jsonb", jsons[id % jsons.len()])
        };
        let sql = format!(
            "INSERT INTO docs VALUES ({id}, {}, 't{id}', {}, {body}, {tsv}, {doc})",
            (id % 3) + 1,
            id % 2 == 0
        );
        run_both(&mut fast, &mut reference, &sql);
    }

    // Verify title-only UPDATE emits zero GIN/FTS mutations.
    let gin_before = scan_prefix(&fast_store, &[PREFIX_GIN]);
    let fts_before = scan_prefix(&fast_store, &[PREFIX_FTS]);
    run_both(
        &mut fast,
        &mut reference,
        "UPDATE docs SET title = 'untouched' WHERE id < 15",
    );
    assert_eq!(scan_prefix(&fast_store, &[PREFIX_GIN]), gin_before);
    assert_eq!(scan_prefix(&fast_store, &[PREFIX_FTS]), fts_before);

    // Random mix of updates, NULLs, JSONB -0.0/1.0 flips, predicate flips, upserts, PK moves, FK cascades.
    let mut rng = Rng(2026);
    let mut next_pk = 100usize;
    for step in 0..120 {
        let id = rng.below(35);
        let sql = match rng.below(9) {
            0 | 1 => format!("UPDATE docs SET title = 'm{step}' WHERE id = {id}"),
            2 => format!(
                "UPDATE docs SET body = '{}' WHERE id = {id}",
                bodies[rng.below(bodies.len())]
            ),
            3 => format!(
                "UPDATE docs SET doc = '{}'::jsonb WHERE id = {id}",
                jsons[rng.below(jsons.len())]
            ),
            4 => format!(
                "UPDATE docs SET tsv = to_tsvector('english', '{}') WHERE id = {id}",
                bodies[rng.below(bodies.len())]
            ),
            5 => format!("UPDATE docs SET body = NULL, doc = NULL, tsv = NULL WHERE id = {id}"),
            6 => format!("UPDATE docs SET active = NOT active WHERE id = {id}"),
            7 => format!(
                "INSERT INTO docs VALUES ({id}, 1, 'up{step}', true, 'new', to_tsvector('english', 'new'), '{{\"n\":1}}'::jsonb)
                 ON CONFLICT (id) DO UPDATE SET title = EXCLUDED.title"
            ),
            _ => {
                let npk = next_pk;
                next_pk += 1;
                format!("UPDATE docs SET id = {npk} WHERE id = {id}")
            }
        };
        run_both(&mut fast, &mut reference, &sql);
    }

    // FK cascade + SET NULL + open transaction self-insert/update.
    run_both(
        &mut fast,
        &mut reference,
        "UPDATE parents SET pid = 10 WHERE pid = 1",
    );
    run_both(
        &mut fast,
        &mut reference,
        "DELETE FROM parents WHERE pid = 2",
    );
    run_both(
        &mut fast,
        &mut reference,
        "BEGIN;
         INSERT INTO docs VALUES (500, 3, 'tx', true, 'quick fox', to_tsvector('english', 'quick fox'), '{\"tx\":true}'::jsonb);
         UPDATE docs SET title = 'tx2' WHERE id = 500;
         COMMIT;",
    );

    assert_eq!(
        scan_prefix(&fast_store, &[PREFIX_GIN]),
        scan_prefix(&ref_store, &[PREFIX_GIN]),
        "GIN entries differ from old path"
    );
    assert_eq!(
        scan_prefix(&fast_store, &[PREFIX_FTS]),
        scan_prefix(&ref_store, &[PREFIX_FTS]),
        "BM25/FTS entries differ from old path"
    );
}
