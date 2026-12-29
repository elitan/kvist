use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use kvist_store::wal::KvOp;
use kvist_store::{KvistStore, ReadSnapshot, SimIo, StoreConfig, SystemClock};

use super::*;
use crate::Session;
use crate::catalog::{encode_row_key, load_table};

const INDEX: (u32, u32) = (1, 2);
const METRICS: [VectorMetric; 3] = [
    VectorMetric::L2,
    VectorMetric::Cosine,
    VectorMetric::InnerProduct,
];

/// Repeatable random numbers.
struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    fn vector(&mut self, dim: usize) -> Vec<f32> {
        (0..dim)
            .map(|_| (self.next() % 20_001) as f32 / 10_000.0 - 1.0)
            .collect()
    }
}

/// A store in memory that counts lookups.
#[derive(Default, Clone)]
struct Memory {
    entries: BTreeMap<Vec<u8>, Vec<u8>>,
    reads: Cell<usize>,
}

impl Memory {
    fn apply(&mut self, batch: WriteBatch) {
        for op in batch.into_ops() {
            match op {
                KvOp::Put { key, value } => {
                    self.entries.insert(key, value);
                }
                KvOp::Delete { key } => {
                    self.entries.remove(&key);
                }
                KvOp::DeleteRange { start, end } => {
                    self.entries.retain(|k, _| {
                        k.as_slice() < start.as_slice() || k.as_slice() >= end.as_slice()
                    });
                }
            }
        }
    }
}

impl KvView for Memory {
    fn kv_get(&self, key: &[u8]) -> SqlResult<Option<Vec<u8>>> {
        self.reads.set(self.reads.get() + 1);
        Ok(self.entries.get(key).cloned())
    }

    fn kv_scan_prefix(&self, prefix: &[u8]) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        let from_prefix = self.entries.range(prefix.to_vec()..);
        let found: Vec<_> = from_prefix
            .take_while(|(k, _)| k.starts_with(prefix))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        self.reads.set(self.reads.get() + found.len());
        Ok(found)
    }

    fn kv_range(&self, _: Option<&[u8]>, _: Option<&[u8]>) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        panic!("not used by the index")
    }

    fn kv_rough_size(&self, _: Option<&[u8]>, _: Option<&[u8]>) -> SqlResult<u64> {
        panic!("not used by the index")
    }
}

/// An index next to the vectors that it should hold.
#[derive(Default)]
struct Fixture {
    store: Memory,
    vectors: BTreeMap<Vec<u8>, Vec<f32>>,
    metric: VectorMetric,
}

impl Fixture {
    fn new(metric: VectorMetric) -> Self {
        Self {
            metric,
            ..Self::default()
        }
    }

    fn with_vectors(metric: VectorMetric, count: usize, dim: usize) -> (Self, Random) {
        let mut random = Random(42);
        let mut fixture = Self::new(metric);
        for id in 0..count {
            fixture.insert(&mut WriteBatch::new("main"), id, random.vector(dim));
        }
        (fixture, random)
    }

    fn insert(&mut self, batch: &mut WriteBatch, id: usize, vector: Vec<f32>) {
        let standalone = batch.is_empty();
        self.insert_later(batch, id, vector);
        if standalone {
            self.store
                .apply(std::mem::replace(batch, WriteBatch::new("main")));
        }
    }

    /// Adds to `batch` only.
    fn insert_later(&mut self, batch: &mut WriteBatch, id: usize, vector: Vec<f32>) {
        let key = key(id);
        let interrupt = Interrupt::default();
        hnsw_insert(
            &self.store,
            batch,
            INDEX,
            self.metric,
            &key,
            &vector,
            &interrupt,
        )
        .unwrap();
        self.vectors.insert(key, vector);
    }

    fn delete_later(&mut self, batch: &mut WriteBatch, id: usize) {
        let key = key(id);
        let interrupt = Interrupt::default();
        hnsw_delete(&self.store, batch, INDEX.0, INDEX.1, &key, &interrupt).unwrap();
        self.vectors.remove(&key);
    }

    fn delete(&mut self, id: usize) {
        let mut batch = WriteBatch::new("main");
        self.delete_later(&mut batch, id);
        self.store.apply(batch);
    }

    fn check(&self) {
        let keys = check_graph(&self.store, INDEX);
        assert!(keys.iter().eq(self.vectors.keys()), "wrong set of vectors");
    }

    fn exact(&self, query: &[f32], k: usize) -> Vec<Vec<u8>> {
        let distance = |v: &[f32]| vector_distance(query, v, self.metric).unwrap();
        let mut all: Vec<_> = (self.vectors.iter())
            .map(|(key, v)| (distance(v), key.clone()))
            .collect();
        all.sort_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        all.into_iter().take(k).map(|(_, key)| key).collect()
    }

    /// The share of the true `k` nearest vectors that searches find.
    fn recall(&self, random: &mut Random, k: usize) -> f64 {
        const QUERIES: usize = 20;
        let dim = self.vectors.values().next().map_or(1, Vec::len);
        let mut hits = 0;
        let interrupt = Interrupt::default();
        for _ in 0..QUERIES {
            let query = random.vector(dim);
            let found = hnsw_search(
                &self.store,
                INDEX.0,
                INDEX.1,
                &query,
                k,
                self.metric,
                &interrupt,
            )
            .unwrap();
            assert_eq!(found.len(), k.min(self.vectors.len()));
            assert!(found.is_sorted_by(|a, b| a.1 <= b.1));
            let exact = self.exact(&query, k);
            hits += found.iter().filter(|(key, _)| exact.contains(key)).count();
        }
        hits as f64 / (QUERIES * k.min(self.vectors.len())) as f64
    }

    fn entry_point(&self) -> usize {
        let meta = self.store.kv_get(&meta_key(INDEX.0, INDEX.1)).unwrap();
        let key = Meta::decode(&meta.unwrap()).unwrap().entry_point.unwrap();
        usize::from_be_bytes(key.try_into().unwrap())
    }
}

fn key(id: usize) -> Vec<u8> {
    id.to_be_bytes().to_vec()
}

/// Panics if an index breaks an invariant. Returns the keys of all vectors in it.
fn check_graph(view: &impl KvView, (table_id, index_id): (u32, u32)) -> Vec<Vec<u8>> {
    let prefix = nodes_prefix(table_id, index_id);
    let mut nodes: BTreeMap<Vec<u8>, Vec<Vec<Vec<u8>>>> = BTreeMap::new();
    for (key, raw) in view.kv_scan_prefix(&prefix).unwrap() {
        let mut links: Vec<Vec<Vec<u8>>> = vec![Vec::new(); MAX_LEVEL + 1];
        let (_, layers) = decode_entry(&raw, |layer, key| links[layer].push(key.to_vec())).unwrap();
        links.truncate(layers);
        nodes.insert(key[prefix.len()..].to_vec(), links);
    }
    let Some(meta) = view.kv_get(&meta_key(table_id, index_id)).unwrap() else {
        assert!(nodes.is_empty(), "vectors without a header");
        return Vec::new();
    };
    let meta = Meta::decode(&meta).unwrap();
    assert_eq!(meta.node_count, nodes.len(), "wrong count");
    let top = nodes
        .values()
        .map(Vec::len)
        .max()
        .expect("a header without vectors")
        - 1;
    assert_eq!(meta.max_layer, top, "wrong top layer");
    let entry_point = &nodes[meta.entry_point.as_ref().unwrap()];
    assert_eq!(
        entry_point.len(),
        top + 1,
        "entry point is not on the top layer"
    );

    for layer in 0..=top {
        let members: BTreeSet<_> = (nodes.iter().filter(|(_, l)| l.len() > layer))
            .map(|(key, _)| key)
            .collect();
        for &key in &members {
            let links = &nodes[key][layer];
            let distinct: BTreeSet<_> = links.iter().collect();
            assert_eq!(distinct.len(), links.len(), "double link");
            assert!(!distinct.contains(key), "link to itself");
            assert!(links.len() <= MAX_LINKS, "{} links", links.len());
            for other in links {
                assert!(members.contains(other), "dangling link on layer {layer}");
                assert!(
                    nodes[other][layer].contains(key),
                    "one-way link on layer {layer}"
                );
            }
        }
        let mut reached = BTreeSet::new();
        let mut open: Vec<_> = members.first().copied().into_iter().collect();
        while let Some(key) = open.pop() {
            if reached.insert(key) {
                open.extend(&nodes[key][layer]);
            }
        }
        assert_eq!(reached.len(), members.len(), "layer {layer} is split");
    }
    nodes.into_keys().collect()
}

#[test]
fn finds_the_nearest_vectors_for_every_metric() {
    for metric in METRICS {
        let (fixture, mut random) = Fixture::with_vectors(metric, 400, 12);
        fixture.check();
        let recall = fixture.recall(&mut random, 10);
        assert!(recall >= 0.97, "{metric:?}: recall {recall}");
        assert_eq!(fixture.recall(&mut random, 400), 1.0);
    }
}

#[test]
fn a_search_with_another_metric_is_exact() {
    let (mut fixture, mut random) = Fixture::with_vectors(VectorMetric::L2, 400, 8);
    for metric in [VectorMetric::Cosine, VectorMetric::InnerProduct] {
        fixture.metric = metric;
        assert_eq!(fixture.recall(&mut random, 10), 1.0, "{metric:?}");
    }
}

#[test]
fn a_search_looks_at_a_small_part_of_the_index() {
    let (fixture, mut random) = Fixture::with_vectors(VectorMetric::L2, 1_500, 4);
    fixture.store.reads.set(0);
    let query = random.vector(4);
    hnsw_search(
        &fixture.store,
        INDEX.0,
        INDEX.1,
        &query,
        5,
        VectorMetric::L2,
        &Interrupt::default(),
    )
    .unwrap();
    let reads = fixture.store.reads.get();
    assert!(reads < 600, "{reads} entries read");
}

#[test]
fn stays_whole_when_vectors_are_deleted_one_by_one() {
    for metric in METRICS {
        let (mut fixture, mut random) = Fixture::with_vectors(metric, 160, 8);
        let mut left: Vec<usize> = (0..160).collect();
        while left.len() > 1 {
            let id = left.swap_remove(random.below(left.len()));
            fixture.delete(id);
            if left.len().is_multiple_of(25) {
                fixture.check();
                let recall = fixture.recall(&mut random, 10);
                assert!(
                    recall >= 0.95,
                    "{metric:?}, {} left: recall {recall}",
                    left.len()
                );
            }
        }
        fixture.check();
        fixture.delete(left[0]);
        fixture.check();
        assert!(
            fixture.store.entries.is_empty(),
            "the last delete leaves nothing behind"
        );
    }
}

#[test]
fn deleting_the_entry_point_elects_another() {
    let (mut fixture, mut random) = Fixture::with_vectors(VectorMetric::L2, 120, 6);
    while fixture.vectors.len() > 1 {
        fixture.delete(fixture.entry_point());
        fixture.check();
    }
    fixture.insert(&mut WriteBatch::new("main"), 900, random.vector(6));
    fixture.check();
}

#[test]
fn one_batch_sees_its_own_changes() {
    let (mut fixture, mut random) = Fixture::with_vectors(VectorMetric::Cosine, 200, 6);
    let mut batch = WriteBatch::new("main");
    // Every other vector including the entry point, then replacements for some.
    fixture.delete_later(&mut batch, fixture.entry_point());
    for id in (0..200).step_by(2) {
        fixture.delete_later(&mut batch, id);
    }
    for id in (0..300).step_by(3) {
        fixture.insert_later(&mut batch, id, random.vector(6));
    }
    fixture.store.apply(batch);
    fixture.check();
    assert!(fixture.recall(&mut random, 10) >= 0.95);

    // Delete everything and start over.
    let mut batch = WriteBatch::new("main");
    for id in 0..300 {
        fixture.delete_later(&mut batch, id);
    }
    for id in 50..150 {
        fixture.insert_later(&mut batch, id, random.vector(6));
    }
    fixture.store.apply(batch);
    fixture.check();
    assert_eq!(fixture.vectors.len(), 100);
    assert!(fixture.recall(&mut random, 10) >= 0.95);

    let mut batch = WriteBatch::new("main");
    for id in 50..150 {
        fixture.delete_later(&mut batch, id);
    }
    fixture.store.apply(batch);
    assert!(fixture.store.entries.is_empty());
}

#[test]
fn random_batches_keep_the_graph_whole() {
    for seed in 1..=6 {
        let mut random = Random(seed);
        let mut fixture = Fixture::new(METRICS[seed as usize % 3]);
        for _ in 0..40 {
            let mut batch = WriteBatch::new("main");
            for _ in 0..random.below(20) {
                let id = random.below(80);
                if random.below(5) < 2 {
                    fixture.delete_later(&mut batch, id);
                } else {
                    // Few values, so that many vectors are equal.
                    let vector = (0..2).map(|_| random.below(4) as f32 - 1.0).collect();
                    fixture.insert_later(&mut batch, id, vector);
                }
            }
            fixture.store.apply(batch);
            fixture.check();
        }
    }
}

#[test]
fn equal_vectors_do_not_split_the_graph() {
    let mut fixture = Fixture::new(VectorMetric::L2);
    let mut batch = WriteBatch::new("main");
    for id in 0..200 {
        fixture.insert_later(&mut batch, id, vec![1.0, 1.0]);
    }
    for id in 200..210 {
        fixture.insert_later(&mut batch, id, vec![5.0, id as f32]);
    }
    fixture.store.apply(batch);
    fixture.check();
    let found = hnsw_search(
        &fixture.store,
        1,
        2,
        &[5.0, 200.0],
        3,
        VectorMetric::L2,
        &Interrupt::default(),
    )
    .unwrap();
    let found: Vec<_> = found.into_iter().map(|(k, _)| k).collect();
    assert_eq!(found, [key(200), key(201), key(202)]);
    for id in 0..199 {
        fixture.delete(id);
    }
    fixture.check();
}

#[test]
fn popular_vectors_do_not_collect_links() {
    // All vectors are nearest to the same few, which are the first or the longest ones.
    for metric in METRICS {
        let mut fixture = Fixture::new(metric);
        let mut random = Random(9);
        let mut batch = WriteBatch::new("main");
        for id in 0..400 {
            let scale = if id < 20 { 1_000.0 } else { 1.0 };
            let vector = match metric {
                VectorMetric::InnerProduct => random.vector(3).iter().map(|v| v * scale).collect(),
                _ => vec![1.0, 0.0, 0.0],
            };
            fixture.insert_later(&mut batch, id, vector);
        }
        fixture.store.apply(batch);
        fixture.check();
        for id in 0..100 {
            fixture.delete(id);
        }
        fixture.check();
    }
}

#[test]
fn deleting_an_unknown_vector_changes_nothing() {
    let (mut fixture, _) = Fixture::with_vectors(VectorMetric::L2, 20, 3);
    let before = fixture.store.entries.clone();
    fixture.delete(99);
    assert_eq!(fixture.store.entries, before);
}

/// Older versions left links to deleted vectors, and headers that name a deleted entry point.
#[test]
fn damaged_graphs_still_give_full_results() {
    let (mut fixture, mut random) = Fixture::with_vectors(VectorMetric::L2, 200, 4);
    let mut gone = vec![fixture.entry_point()];
    gone.extend(0..60);
    for id in gone {
        let mut node = nodes_prefix(INDEX.0, INDEX.1);
        node.extend(key(id));
        fixture.store.entries.remove(&node);
        fixture.vectors.remove(&key(id));
    }
    assert!(fixture.recall(&mut random, 10) >= 0.9);
    // Changes work, and the header is repaired.
    fixture.insert(&mut WriteBatch::new("main"), 500, random.vector(4));
    for id in 60..199 {
        fixture.delete(id);
    }
    assert_eq!(fixture.recall(&mut random, 10), 1.0);
    assert!(fixture.vectors.contains_key(&key(fixture.entry_point())));
}

#[test]
fn headers_without_a_metric_mean_l2() {
    let meta = Meta {
        entry_point: Some(key(7)),
        max_layer: 2,
        node_count: 9,
        metric: VectorMetric::L2,
    };
    let mut raw = meta.encode();
    assert_eq!(Meta::decode(&raw).unwrap(), meta);
    raw.pop();
    assert_eq!(Meta::decode(&raw).unwrap(), meta);
}

fn session() -> (KvistStore, Session) {
    let store = KvistStore::open_with_io(
        Arc::new(SimIo::new()),
        Arc::new(SimIo::new()),
        Arc::new(SystemClock),
        StoreConfig::default(),
    )
    .unwrap();
    let mut session = Session::new(store.clone(), "main");
    let sql = "CREATE TABLE items (id INT PRIMARY KEY, grp INT, emb VECTOR(4));
        CREATE INDEX items_emb ON items USING hnsw (emb vector_cosine_ops)";
    session.execute_sql(sql).unwrap();
    (store, session)
}

/// Checks the index of `items` on a branch, and that it holds exactly the rows with a vector.
fn check_table(store: &KvistStore, branch: &str) -> usize {
    let snapshot: ReadSnapshot = store.read_branch(branch).unwrap();
    let mut session = Session::new(store.clone(), branch);
    let schema = load_table(&snapshot, "items").unwrap().unwrap();
    let index = schema
        .indexes
        .iter()
        .find(|i| i.name == "items_emb")
        .unwrap();
    assert_eq!(index.metric, VectorMetric::Cosine);
    let keys = check_graph(&snapshot, (schema.id, index.id));
    let rows = session
        .execute_sql("SELECT id FROM items WHERE emb IS NOT NULL ORDER BY id")
        .unwrap();
    let expected: BTreeSet<_> = (rows[0].rows.iter())
        .map(|row| encode_row_key(schema.id, &row[..1]))
        .collect();
    assert_eq!(keys.into_iter().collect::<BTreeSet<_>>(), expected);
    expected.len()
}

fn values(random: &mut Random, ids: impl Iterator<Item = usize>) -> String {
    ids.map(|id| format!("({id}, {}, '{:?}')", id % 10, random.vector(4)))
        .collect::<Vec<_>>()
        .join(", ")
}

#[test]
fn sql_changes_and_rollbacks_keep_the_graph_whole() {
    let (store, mut session) = session();
    let mut random = Random(3);
    let mut run = |sql: &str| {
        session
            .execute_sql(sql)
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    };
    run(&format!(
        "INSERT INTO items VALUES {}",
        values(&mut random, 0..150)
    ));
    assert_eq!(check_table(&store, "main"), 150);

    run("BEGIN");
    run("DELETE FROM items WHERE grp < 5");
    run(&format!(
        "INSERT INTO items VALUES {}",
        values(&mut random, 150..200)
    ));
    run("SAVEPOINT s");
    run("DELETE FROM items");
    run("ROLLBACK TO s");
    run("UPDATE items SET emb = '[1,2,3,4]' WHERE grp = 7");
    run("UPDATE items SET emb = NULL WHERE grp = 8");
    run("COMMIT");
    assert_eq!(check_table(&store, "main"), 75 + 50 - 15 - 5);

    run("BEGIN");
    run("DELETE FROM items");
    run("INSERT INTO items VALUES (1, 1, '[1,0,0,0]')");
    run("ROLLBACK");
    assert_eq!(check_table(&store, "main"), 105);

    run("BEGIN");
    run("DELETE FROM items");
    run("INSERT INTO items VALUES (1, 1, '[1,0,0,0]'), (2, 1, '[0,1,0,0]')");
    run("COMMIT");
    assert_eq!(check_table(&store, "main"), 2);
    run("DELETE FROM items");
    assert_eq!(check_table(&store, "main"), 0);
}

#[test]
fn branches_have_their_own_graph() {
    let (store, mut main) = session();
    let mut random = Random(5);
    let rows = values(&mut random, 0..120);
    main.execute_sql(&format!("INSERT INTO items VALUES {rows}"))
        .unwrap();
    store.create_branch("dev", "main").unwrap();
    let mut dev = Session::new(store.clone(), "dev");
    dev.execute_sql("DELETE FROM items WHERE id < 100").unwrap();
    let rows = values(&mut random, 200..230);
    main.execute_sql(&format!("INSERT INTO items VALUES {rows}"))
        .unwrap();
    assert_eq!(check_table(&store, "main"), 150);
    assert_eq!(check_table(&store, "dev"), 20);
}

#[test]
fn concurrent_writers_keep_the_graph_whole() {
    let (store, _) = session();
    std::thread::scope(|scope| {
        for thread in 0..4 {
            let mut session = Session::new(store.clone(), "main");
            scope.spawn(move || {
                let mut random = Random(thread as u64 + 1);
                for id in 0..25 {
                    let row = values(&mut random, std::iter::once(thread * 100 + id));
                    session
                        .execute_sql(&format!("INSERT INTO items VALUES {row}"))
                        .unwrap();
                    if id % 5 == 4 {
                        let id = thread * 100 + id - 2;
                        session
                            .execute_sql(&format!("DELETE FROM items WHERE id = {id}"))
                            .unwrap();
                    }
                }
            });
        }
    });
    assert_eq!(check_table(&store, "main"), 4 * 20);
}

#[test]
fn an_empty_search_finds_nothing() {
    let store = Memory::default();
    let interrupt = Interrupt::default();
    assert!(
        hnsw_search(&store, 1, 2, &[1.0], 5, VectorMetric::L2, &interrupt)
            .unwrap()
            .is_empty()
    );
    let (fixture, _) = Fixture::with_vectors(VectorMetric::L2, 3, 2);
    assert!(
        hnsw_search(
            &fixture.store,
            1,
            2,
            &[1.0, 1.0],
            0,
            VectorMetric::L2,
            &interrupt,
        )
        .unwrap()
        .is_empty()
    );
}

fn with_row_by_row<T>(f: impl FnOnce() -> T) -> T {
    struct Reset(bool);
    impl Drop for Reset {
        fn drop(&mut self) {
            FORCE_HNSW_ROW_BY_ROW.set(self.0);
        }
    }
    let prev = FORCE_HNSW_ROW_BY_ROW.replace(true);
    let _reset = Reset(prev);
    f()
}

fn fresh_store() -> KvistStore {
    KvistStore::open_with_io(
        Arc::new(SimIo::new()),
        Arc::new(SimIo::new()),
        Arc::new(SystemClock),
        StoreConfig::default(),
    )
    .unwrap()
}

/// Raw `(suffix, value)` pairs stored for `index_name` on `table_name`, with the
/// `(PREFIX_VEC, table_id, index_id)` prefix stripped so two indexes can be compared byte-for-byte.
fn index_bytes(store: &KvistStore, table_name: &str, index_name: &str) -> Vec<(Vec<u8>, Vec<u8>)> {
    let snapshot: ReadSnapshot = store.read_branch("main").unwrap();
    let schema = load_table(&snapshot, table_name).unwrap().unwrap();
    let index = schema
        .indexes
        .iter()
        .find(|i| i.name == index_name)
        .unwrap();
    let prefix = hnsw_index_prefix(schema.id, index.id);
    snapshot
        .kv_scan_prefix(&prefix)
        .unwrap()
        .into_iter()
        .map(|(k, v)| (k[prefix.len()..].to_vec(), v))
        .collect()
}

#[test]
fn bulk_builder_writes_each_node_once_in_key_order_and_matches_row_by_row() {
    let interrupt = Interrupt::default();
    let mut empty = WriteBatch::new("main");
    HnswBuilder::new(INDEX, VectorMetric::L2, &interrupt)
        .finish(&mut empty)
        .unwrap();
    assert!(empty.is_empty());

    for metric in METRICS {
        let mut random = Random(101 + metric.tag() as u64);
        let mut reference = Fixture::new(metric);
        let mut builder = HnswBuilder::new(INDEX, metric, &interrupt);
        let mut ref_batch = WriteBatch::new("main");
        let dup_a = vec![0.25, -0.5, 0.75, -0.25, 0.5, -0.75];
        let dup_b = vec![1.0, 0.0, 0.0, 0.0, 0.0, 0.0];
        let mut count = 0usize;
        for id in 0..400 {
            if id % 11 == 0 {
                continue;
            }
            let vec = match id % 10 {
                1 => dup_a.clone(),
                2 => dup_b.clone(),
                _ => random.vector(6),
            };
            reference.insert_later(&mut ref_batch, id, vec.clone());
            builder.insert(&key(id), &vec).unwrap();
            count += 1;
        }
        reference.store.apply(ref_batch);

        let mut bulk_batch = WriteBatch::new("main");
        builder.finish(&mut bulk_batch).unwrap();

        // Exactly 1 header + 1 entry per vector, all Puts in strictly ascending key order.
        assert_eq!(bulk_batch.ops().len(), count + 1, "{metric:?}");
        let keys: Vec<&[u8]> = bulk_batch
            .ops()
            .iter()
            .map(|op| match op {
                KvOp::Put { key, .. } => key.as_slice(),
                KvOp::Delete { .. } | KvOp::DeleteRange { .. } => {
                    panic!("unexpected delete in fresh build")
                }
            })
            .collect();
        assert!(
            keys.windows(2).all(|w| w[0] < w[1]),
            "{metric:?}: keys not strictly sorted"
        );

        let mut bulk_store = Memory::default();
        bulk_store.apply(bulk_batch);
        assert_eq!(
            bulk_store.entries, reference.store.entries,
            "{metric:?}: bulk graph bytes differ from row-by-row"
        );
        check_graph(&bulk_store, INDEX);
    }
}

fn assert_create_index_parity_2k(opclass: &str, metric: VectorMetric) {
    let store = fresh_store();
    let mut session = Session::new(store.clone(), "main");
    session
        .execute_sql("CREATE TABLE vecs (id INT PRIMARY KEY, grp INT, active BOOL, emb VECTOR(8))")
        .unwrap();

    let mut random = Random(2026 + metric.tag() as u64);
    let dup_a = "[0.25,-0.5,0.75,-0.25,0.5,-0.75,0.25,0.5]";
    let dup_b = "[1,0,0,0,0,0,0,0]";
    // Insert 2,200 rows with NULLs and exact duplicates, then delete ~200 rows before indexing.
    for chunk_start in (0..2_200usize).step_by(200) {
        let vals: Vec<String> = (chunk_start..chunk_start + 200)
            .map(|id| {
                let emb = match id % 10 {
                    0 => "NULL".to_string(),
                    1 => format!("'{dup_a}'"),
                    2 => format!("'{dup_b}'"),
                    _ => format!("'{:?}'", random.vector(8)),
                };
                format!("({id}, {}, {}, {emb})", id % 20, id % 3 != 0)
            })
            .collect();
        session
            .execute_sql(&format!("INSERT INTO vecs VALUES {}", vals.join(", ")))
            .unwrap();
    }
    session
        .execute_sql("DELETE FROM vecs WHERE id % 11 = 0")
        .unwrap();

    let live_count = session
        .execute_sql("SELECT COUNT(*) FROM vecs")
        .unwrap()
        .pop()
        .unwrap()
        .rows[0][0]
        .as_i64()
        .unwrap();
    assert_eq!(live_count, Some(2_000));

    session
        .execute_sql(&format!(
            "CREATE INDEX idx_bulk ON vecs USING hnsw (emb {opclass})"
        ))
        .unwrap();
    with_row_by_row(|| {
        session
            .execute_sql(&format!(
                "CREATE INDEX idx_ref ON vecs USING hnsw (emb {opclass})"
            ))
            .unwrap();
    });

    let bulk = index_bytes(&store, "vecs", "idx_bulk");
    let reference = index_bytes(&store, "vecs", "idx_ref");
    assert_eq!(
        bulk, reference,
        "{opclass}: stored HNSW entries differ from row-by-row build"
    );

    let snapshot: ReadSnapshot = store.read_branch("main").unwrap();
    let schema = load_table(&snapshot, "vecs").unwrap().unwrap();
    let idx = schema
        .indexes
        .iter()
        .find(|i| i.name == "idx_bulk")
        .unwrap();
    check_graph(&snapshot, (schema.id, idx.id));

    // Verify Recall@10 against exact brute-force scan across 15 queries.
    let mut vectors: Vec<(Vec<u8>, Vec<f32>)> = Vec::new();
    let prefix = nodes_prefix(schema.id, idx.id);
    for (k, raw) in snapshot.kv_scan_prefix(&prefix).unwrap() {
        let (v, _) = decode_entry(&raw, |_, _| {}).unwrap();
        vectors.push((k[prefix.len()..].to_vec(), v));
    }
    let interrupt = Interrupt::default();
    let mut hits = 0usize;
    let queries = 15usize;
    for _ in 0..queries {
        let q = random.vector(8);
        let got = hnsw_search(&snapshot, schema.id, idx.id, &q, 10, metric, &interrupt).unwrap();
        let mut exact: Vec<(f64, &[u8])> = vectors
            .iter()
            .map(|(k, v)| (vector_distance(&q, v, metric).unwrap(), k.as_slice()))
            .collect();
        exact.sort_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(b.1)));
        let top10: BTreeSet<&[u8]> = exact.iter().take(10).map(|(_, k)| *k).collect();
        hits += got
            .iter()
            .filter(|(k, _)| top10.contains(k.as_slice()))
            .count();
    }
    let recall = hits as f64 / (queries * 10) as f64;
    assert!(recall >= 0.95, "{opclass}: recall@10 {recall} < 0.95");
}

#[test]
fn sql_create_index_parity_2k_l2() {
    assert_create_index_parity_2k("vector_l2_ops", VectorMetric::L2);
}

#[test]
fn sql_create_index_parity_2k_cosine() {
    assert_create_index_parity_2k("vector_cosine_ops", VectorMetric::Cosine);
}

#[test]
fn sql_create_index_parity_2k_ip() {
    assert_create_index_parity_2k("vector_ip_ops", VectorMetric::InnerProduct);
}

#[test]
fn sql_create_index_partial_wide_missing_default_tx_and_matview() {
    let store = fresh_store();
    let mut session = Session::new(store.clone(), "main");

    // 1. Empty table & all-NULL table emit zero HNSW keys (not even a header).
    session
        .execute_sql("CREATE TABLE empty_v (id INT PRIMARY KEY, emb VECTOR(4))")
        .unwrap();
    session
        .execute_sql("CREATE INDEX empty_bulk ON empty_v USING hnsw (emb)")
        .unwrap();
    with_row_by_row(|| {
        session
            .execute_sql("CREATE INDEX empty_ref ON empty_v USING hnsw (emb)")
            .unwrap();
    });
    assert!(index_bytes(&store, "empty_v", "empty_bulk").is_empty());
    assert_eq!(
        index_bytes(&store, "empty_v", "empty_bulk"),
        index_bytes(&store, "empty_v", "empty_ref")
    );
    session
        .execute_sql("INSERT INTO empty_v VALUES (1, NULL), (2, NULL)")
        .unwrap();
    session
        .execute_sql("CREATE INDEX nulls_bulk ON empty_v USING hnsw (emb)")
        .unwrap();
    assert!(index_bytes(&store, "empty_v", "nulls_bulk").is_empty());

    // 2. Wide table + ADD COLUMN DEFAULT (catalog missing_value) + partial WHERE + tx overlay.
    session
        .execute_sql(
            "CREATE TABLE wide_v (id INT PRIMARY KEY, pad TEXT, active BOOL, emb VECTOR(4))",
        )
        .unwrap();
    let mut random = Random(77);
    let pad = "p".repeat(4_096);
    for id in 0..80 {
        let emb = if id % 9 == 0 {
            "NULL".to_string()
        } else {
            format!("'{:?}'", random.vector(4))
        };
        session
            .execute_sql(&format!(
                "INSERT INTO wide_v VALUES ({id}, '{pad}', {}, {emb})",
                id % 2 == 0
            ))
            .unwrap();
    }
    session
        .execute_sql("ALTER TABLE wide_v ADD COLUMN def_emb VECTOR(4) DEFAULT '[0.1,0.2,0.3,0.4]'")
        .unwrap();

    // Partial index parity.
    session
        .execute_sql("CREATE INDEX part_bulk ON wide_v USING hnsw (emb) WHERE active = true")
        .unwrap();
    with_row_by_row(|| {
        session
            .execute_sql("CREATE INDEX part_ref ON wide_v USING hnsw (emb) WHERE active = true")
            .unwrap();
    });
    assert_eq!(
        index_bytes(&store, "wide_v", "part_bulk"),
        index_bytes(&store, "wide_v", "part_ref")
    );

    // Catalog missing_value default column parity.
    session
        .execute_sql("CREATE INDEX def_bulk ON wide_v USING hnsw (def_emb)")
        .unwrap();
    with_row_by_row(|| {
        session
            .execute_sql("CREATE INDEX def_ref ON wide_v USING hnsw (def_emb)")
            .unwrap();
    });
    assert_eq!(
        index_bytes(&store, "wide_v", "def_bulk"),
        index_bytes(&store, "wide_v", "def_ref")
    );

    // Transaction with uncommitted inserts/updates/deletes + savepoint rollback.
    session.execute_sql("BEGIN").unwrap();
    session
        .execute_sql("DELETE FROM wide_v WHERE id < 10")
        .unwrap();
    session
        .execute_sql(&format!(
            "INSERT INTO wide_v VALUES (200, '{pad}', true, '[0.9,0.1,0.2,0.3]', '[0.5,0.5,0.5,0.5]')"
        ))
        .unwrap();
    session.execute_sql("SAVEPOINT sp").unwrap();
    session
        .execute_sql("CREATE INDEX tx_bulk ON wide_v USING hnsw (emb)")
        .unwrap();
    session.execute_sql("ROLLBACK TO sp").unwrap();
    session
        .execute_sql("CREATE INDEX tx_bulk ON wide_v USING hnsw (emb)")
        .unwrap();
    with_row_by_row(|| {
        session
            .execute_sql("CREATE INDEX tx_ref ON wide_v USING hnsw (emb)")
            .unwrap();
    });
    session.execute_sql("COMMIT").unwrap();
    assert_eq!(
        index_bytes(&store, "wide_v", "tx_bulk"),
        index_bytes(&store, "wide_v", "tx_ref")
    );

    // Subsequent DML on top of the bulk-built index keeps graph invariants intact.
    session
        .execute_sql(&format!(
            "INSERT INTO wide_v VALUES (201, '{pad}', true, '[0.4,0.4,0.4,0.4]', '[0.1,0.2,0.3,0.4]')"
        ))
        .unwrap();
    session
        .execute_sql("UPDATE wide_v SET emb = '[0.8,0.8,0.8,0.8]' WHERE id = 200")
        .unwrap();
    session
        .execute_sql("DELETE FROM wide_v WHERE id = 20")
        .unwrap();
    let snapshot: ReadSnapshot = store.read_branch("main").unwrap();
    let schema = load_table(&snapshot, "wide_v").unwrap().unwrap();
    let tx_idx = schema.indexes.iter().find(|i| i.name == "tx_bulk").unwrap();
    check_graph(&snapshot, (schema.id, tx_idx.id));

    // Materialized view REFRESH with HNSW index.
    session
        .execute_sql(
            "CREATE MATERIALIZED VIEW mv_v AS SELECT id, emb FROM wide_v WHERE emb IS NOT NULL",
        )
        .unwrap();
    session
        .execute_sql("CREATE INDEX mv_idx ON mv_v USING hnsw (emb vector_cosine_ops)")
        .unwrap();
    session
        .execute_sql("REFRESH MATERIALIZED VIEW mv_v")
        .unwrap();
    let snapshot: ReadSnapshot = store.read_branch("main").unwrap();
    let mv_schema = load_table(&snapshot, "mv_v").unwrap().unwrap();
    let mv_idx = mv_schema
        .indexes
        .iter()
        .find(|i| i.name == "mv_idx")
        .unwrap();
    let keys = check_graph(&snapshot, (mv_schema.id, mv_idx.id));
    let expected = session
        .execute_sql("SELECT COUNT(*) FROM mv_v")
        .unwrap()
        .pop()
        .unwrap()
        .rows[0][0]
        .as_i64()
        .unwrap()
        .unwrap() as usize;
    assert_eq!(keys.len(), expected);
}

#[test]
fn cancel_and_statement_timeout_stop_build_within_100ms() {
    use std::time::{Duration, Instant};

    let store = fresh_store();
    let mut setup = Session::new(store.clone(), "main");
    setup
        .execute_sql("CREATE TABLE big_v (id INT PRIMARY KEY, emb VECTOR(64))")
        .unwrap();
    let mut random = Random(999);
    for chunk_start in (0..1_200usize).step_by(100) {
        let vals: Vec<String> = (chunk_start..chunk_start + 100)
            .map(|id| format!("({id}, '{:?}')", random.vector(64)))
            .collect();
        setup
            .execute_sql(&format!("INSERT INTO big_v VALUES {}", vals.join(", ")))
            .unwrap();
    }

    // 1. Explicit cancellation stops within 100 ms and leaves no partial index.
    let mut session = Session::new(store.clone(), "main");
    let cancel = session.interrupt();
    let (tx, rx) = std::sync::mpsc::channel();
    let handle = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(5));
        let sent = Instant::now();
        cancel.cancel();
        let _ = tx.send(sent);
    });
    let err = session
        .execute_sql("CREATE INDEX cancel_idx ON big_v USING hnsw (emb)")
        .expect_err("expected cancel error");
    let cancel_sent = rx.recv().unwrap();
    handle.join().unwrap();
    let after_cancel = cancel_sent.elapsed();
    assert_eq!(err.sqlstate(), "57014", "unexpected error: {err}");
    assert!(
        after_cancel < Duration::from_millis(100),
        "cancel took {after_cancel:?} (> 100 ms)"
    );
    let snapshot: ReadSnapshot = store.read_branch("main").unwrap();
    let schema = load_table(&snapshot, "big_v").unwrap().unwrap();
    assert!(
        schema.indexes.is_empty(),
        "canceled build left index behind"
    );

    // 2. statement_timeout stops within 100 ms past the deadline and leaves no partial index.
    let mut timeout_session = Session::new(store.clone(), "main");
    timeout_session
        .execute_sql("SET statement_timeout = '5ms'")
        .unwrap();
    let started = Instant::now();
    let err = timeout_session
        .execute_sql("CREATE INDEX timeout_idx ON big_v USING hnsw (emb)")
        .expect_err("expected statement_timeout error");
    let elapsed = started.elapsed();
    assert_eq!(err.sqlstate(), "57014", "unexpected error: {err}");
    assert!(
        elapsed < Duration::from_millis(105),
        "statement_timeout took {elapsed:?} (> 100 ms past 5 ms deadline)"
    );
    let snapshot: ReadSnapshot = store.read_branch("main").unwrap();
    let schema = load_table(&snapshot, "big_v").unwrap().unwrap();
    assert!(
        schema.indexes.is_empty(),
        "timed-out build left index behind"
    );
}

#[test]
fn build_does_not_hold_write_lock_for_other_tables() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};

    let store = fresh_store();
    let mut setup = Session::new(store.clone(), "main");
    setup
        .execute_sql(
            "CREATE TABLE hnsw_t (id INT PRIMARY KEY, emb VECTOR(64));
             CREATE TABLE other_t (id INT PRIMARY KEY);",
        )
        .unwrap();
    let mut random = Random(555);
    for chunk_start in (0..1_000usize).step_by(100) {
        let vals: Vec<String> = (chunk_start..chunk_start + 100)
            .map(|id| format!("({id}, '{:?}')", random.vector(64)))
            .collect();
        setup
            .execute_sql(&format!("INSERT INTO hnsw_t VALUES {}", vals.join(", ")))
            .unwrap();
    }

    let done = Arc::new(AtomicBool::new(false));
    let start = Arc::new(std::sync::Barrier::new(2));
    let done_writer = Arc::clone(&done);
    let start_writer = Arc::clone(&start);
    let writer_store = store.clone();
    let writer = std::thread::spawn(move || {
        let mut s = Session::new(writer_store, "main");
        let mut commits_during_build = 0usize;
        let mut worst_commit = Duration::ZERO;
        start_writer.wait();
        for id in 0..200 {
            if done_writer.load(Ordering::Acquire) {
                break;
            }
            let t0 = Instant::now();
            s.execute_sql(&format!("INSERT INTO other_t VALUES ({id})"))
                .unwrap();
            let dt = t0.elapsed();
            if !done_writer.load(Ordering::Acquire) {
                commits_during_build += 1;
                worst_commit = worst_commit.max(dt);
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        (commits_during_build, worst_commit)
    });

    let mut builder = Session::new(store.clone(), "main");
    start.wait();
    builder
        .execute_sql("CREATE INDEX hnsw_t_idx ON hnsw_t USING hnsw (emb)")
        .unwrap();
    done.store(true, Ordering::Release);

    let (commits_during_build, worst_commit) = writer.join().unwrap();
    assert!(
        commits_during_build >= 1,
        "other client could not commit during HNSW build"
    );
    assert!(
        worst_commit < Duration::from_millis(200),
        "other client waited {worst_commit:?} during HNSW build"
    );
}

#[test]
fn cancel_stops_build_during_finish() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    let store = fresh_store();
    let mut setup = Session::new(store.clone(), "main");
    setup
        .execute_sql("CREATE TABLE fin_v (id INT PRIMARY KEY, emb VECTOR(8))")
        .unwrap();
    let mut random = Random(1234);
    for chunk_start in (0..2_500usize).step_by(250) {
        let vals: Vec<String> = (chunk_start..chunk_start + 250)
            .map(|id| format!("({id}, '{:?}')", random.vector(8)))
            .collect();
        setup
            .execute_sql(&format!("INSERT INTO fin_v VALUES {}", vals.join(", ")))
            .unwrap();
    }

    let mut session = Session::new(store.clone(), "main");
    let cancel = session.interrupt();
    let seen = Arc::new(AtomicUsize::new(0));
    let seen_hook = Arc::clone(&seen);
    let cancel_at = Arc::new(std::sync::Mutex::new(None::<Instant>));
    let cancel_at_hook = Arc::clone(&cancel_at);

    struct ClearHook;
    impl Drop for ClearHook {
        fn drop(&mut self) {
            ON_HNSW_FINISH_NODE.set(None);
        }
    }
    let _clear = ClearHook;
    ON_HNSW_FINISH_NODE.set(Some(Box::new(move || {
        let done = seen_hook.fetch_add(1, Ordering::Relaxed);
        if done == 100 {
            *cancel_at_hook.lock().unwrap() = Some(Instant::now());
            cancel.cancel();
        }
    })));

    let err = session
        .execute_sql("CREATE INDEX fin_idx ON fin_v USING hnsw (emb)")
        .expect_err("expected cancel error during finish");
    assert_eq!(err.sqlstate(), "57014", "unexpected error: {err}");
    let after_cancel = cancel_at
        .lock()
        .unwrap()
        .expect("finish hook did not fire")
        .elapsed();
    let encoded = seen.load(Ordering::Relaxed);
    assert!(
        encoded < 2_000,
        "cancel did not stop mid-finish (encoded {encoded} / 2500 nodes)"
    );
    assert!(
        after_cancel < Duration::from_millis(100),
        "cancel during finish took {after_cancel:?} (> 100 ms)"
    );

    let snapshot: ReadSnapshot = store.read_branch("main").unwrap();
    let schema = load_table(&snapshot, "fin_v").unwrap().unwrap();
    assert!(
        schema.indexes.is_empty(),
        "canceled finish left index behind"
    );
    let leftover = snapshot.kv_scan_prefix(&[PREFIX_VEC]).unwrap();
    assert!(
        leftover.is_empty(),
        "canceled finish left vector keys behind"
    );
}

#[test]
fn sql_hnsw_after_truncate_drop_and_refresh_in_same_tx() {
    let store = fresh_store();
    let mut session = Session::new(store.clone(), "main");
    let mut random = Random(438);

    session
        .execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, emb VECTOR(4));
             CREATE INDEX t_idx ON t USING hnsw (emb vector_cosine_ops);",
        )
        .unwrap();
    let initial: Vec<String> = (0..60)
        .map(|id| format!("({id}, '{:?}')", random.vector(4)))
        .collect();
    session
        .execute_sql(&format!("INSERT INTO t VALUES {}", initial.join(", ")))
        .unwrap();
    session
        .execute_sql(
            "CREATE MATERIALIZED VIEW mv AS SELECT id, emb FROM t;
             CREATE INDEX mv_idx ON mv USING hnsw (emb vector_cosine_ops);",
        )
        .unwrap();

    // TRUNCATE + re-insert + DROP/CREATE INDEX + REFRESH MATERIALIZED VIEW in one transaction.
    let replacement: Vec<String> = (100..140)
        .map(|id| format!("({id}, '{:?}')", random.vector(4)))
        .collect();
    session.execute_sql("BEGIN").unwrap();
    session.execute_sql("TRUNCATE t").unwrap();
    session
        .execute_sql(&format!("INSERT INTO t VALUES {}", replacement.join(", ")))
        .unwrap();
    session.execute_sql("DROP INDEX t_idx").unwrap();
    session
        .execute_sql("CREATE INDEX t_idx ON t USING hnsw (emb vector_cosine_ops)")
        .unwrap();
    session.execute_sql("REFRESH MATERIALIZED VIEW mv").unwrap();
    // Query inside the transaction before commit must see only the replacement rows.
    let in_tx = session
        .execute_sql("SELECT id FROM t ORDER BY emb <=> '[1,0,0,0]' LIMIT 5")
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(in_tx.rows.len(), 5);
    assert!(
        in_tx
            .rows
            .iter()
            .all(|r| r[0].as_i64().unwrap().unwrap() >= 100)
    );
    session.execute_sql("COMMIT").unwrap();

    let snapshot: ReadSnapshot = store.read_branch("main").unwrap();
    let t_schema = load_table(&snapshot, "t").unwrap().unwrap();
    let t_idx = t_schema.indexes.iter().find(|i| i.name == "t_idx").unwrap();
    let t_keys = check_graph(&snapshot, (t_schema.id, t_idx.id));
    assert_eq!(t_keys.len(), 40);

    let mv_schema = load_table(&snapshot, "mv").unwrap().unwrap();
    let mv_idx = mv_schema
        .indexes
        .iter()
        .find(|i| i.name == "mv_idx")
        .unwrap();
    let mv_keys = check_graph(&snapshot, (mv_schema.id, mv_idx.id));
    assert_eq!(mv_keys.len(), 40);

    // Re-creating after TRUNCATE with zero new rows in the same transaction produces an empty graph.
    session.execute_sql("BEGIN").unwrap();
    session.execute_sql("TRUNCATE t").unwrap();
    session.execute_sql("DROP INDEX t_idx").unwrap();
    session
        .execute_sql("CREATE INDEX t_idx ON t USING hnsw (emb vector_cosine_ops)")
        .unwrap();
    session.execute_sql("COMMIT").unwrap();
    assert!(index_bytes(&store, "t", "t_idx").is_empty());

    // Refreshing the materialized view to empty also clears its HNSW graph cleanly.
    session.execute_sql("REFRESH MATERIALIZED VIEW mv").unwrap();
    assert!(index_bytes(&store, "mv", "mv_idx").is_empty());
}

fn with_graph_search<T>(f: impl FnOnce() -> T) -> T {
    struct Reset(bool);
    impl Drop for Reset {
        fn drop(&mut self) {
            FORCE_GRAPH_HNSW_SEARCH.set(self.0);
        }
    }
    let prev = FORCE_GRAPH_HNSW_SEARCH.replace(true);
    let _reset = Reset(prev);
    f()
}

fn assert_nearest_eq(got: &Nearest, want: &Nearest, ctx: &str) {
    assert_eq!(got.len(), want.len(), "{ctx}: len mismatch");
    for (i, ((gk, gd), (wk, wd))) in got.iter().zip(want).enumerate() {
        assert_eq!(gk, wk, "{ctx}: key mismatch at {i}");
        assert_eq!(
            gd.to_bits(),
            wd.to_bits(),
            "{ctx}: distance mismatch at {i}: {gd} vs {wd}"
        );
    }
}

#[test]
fn fast_search_matches_graph_search_across_metrics_ties_deletes_and_limits() {
    let interrupt = Interrupt::default();
    for metric in METRICS {
        let mut random = Random(700 + metric.tag() as u64);
        let mut fixture = Fixture::new(metric);
        let tie_vec = vec![0.25, -0.5, 0.75, -0.25, 0.5, -0.75];
        for id in 0..450 {
            let v = if id % 9 == 0 {
                tie_vec.clone()
            } else {
                random.vector(6)
            };
            fixture.insert(&mut WriteBatch::new("main"), id, v);
        }
        // Clean deletes for some vectors.
        for id in (0..450).step_by(7) {
            fixture.delete(id);
        }
        // Check exact parity on normal graph across metrics and ef / LIMIT > ef values.
        for query_metric in METRICS {
            for k in [1, 5, 10, 64, 150, 500] {
                for _ in 0..4 {
                    let q = random.vector(6);
                    let got = hnsw_search(
                        &fixture.store,
                        INDEX.0,
                        INDEX.1,
                        &q,
                        k,
                        query_metric,
                        &interrupt,
                    )
                    .unwrap();
                    let want = with_graph_search(|| {
                        hnsw_search(
                            &fixture.store,
                            INDEX.0,
                            INDEX.1,
                            &q,
                            k,
                            query_metric,
                            &interrupt,
                        )
                        .unwrap()
                    });
                    assert_nearest_eq(&got, &want, &format!("{metric:?}/{query_metric:?}/k={k}"));
                }
            }
        }
        // Raw deletions leaving dangling links + missing entry point.
        let mut gone = vec![fixture.entry_point()];
        gone.extend((1..80).step_by(2));
        for id in gone {
            let mut node = nodes_prefix(INDEX.0, INDEX.1);
            node.extend(key(id));
            fixture.store.entries.remove(&node);
        }
        for k in [5, 10, 200] {
            let q = random.vector(6);
            let got =
                hnsw_search(&fixture.store, INDEX.0, INDEX.1, &q, k, metric, &interrupt).unwrap();
            let want = with_graph_search(|| {
                hnsw_search(&fixture.store, INDEX.0, INDEX.1, &q, k, metric, &interrupt).unwrap()
            });
            assert_nearest_eq(&got, &want, &format!("damaged/{metric:?}/k={k}"));
        }
    }
}

#[test]
fn fast_search_sql_parity_open_tx_partial_overflow_and_ties() {
    let store = KvistStore::open_with_io(
        Arc::new(SimIo::new()),
        Arc::new(SimIo::new()),
        Arc::new(SystemClock),
        StoreConfig::default(),
    )
    .unwrap();
    let mut s = Session::new(store.clone(), "main");
    // 384d hits single-page overflow in btree_get_with; 1536d hits multi-page overflow fallback.
    s.execute_sql(
        "CREATE TABLE v384 (id INT PRIMARY KEY, active BOOL, emb VECTOR(384));
         CREATE INDEX idx_v384 ON v384 USING hnsw (emb vector_l2_ops);
         CREATE INDEX idx_v384_part ON v384 USING hnsw (emb vector_l2_ops) WHERE active = true;
         CREATE TABLE v1536 (id INT PRIMARY KEY, emb VECTOR(1536));
         CREATE INDEX idx_v1536 ON v1536 USING hnsw (emb vector_cosine_ops);",
    )
    .unwrap();

    let mut rng = Random(888);
    let tie384 = format!("{:?}", vec![0.1f32; 384]);
    for id in 0..90 {
        let vec_str = if id % 10 == 0 {
            tie384.clone()
        } else {
            format!("{:?}", rng.vector(384))
        };
        s.execute_sql(&format!(
            "INSERT INTO v384 VALUES ({id}, {}, '{vec_str}')",
            id % 2 == 0
        ))
        .unwrap();
    }
    for id in 0..25 {
        let vec_str = format!("{:?}", rng.vector(1536));
        s.execute_sql(&format!("INSERT INTO v1536 VALUES ({id}, '{vec_str}')"))
            .unwrap();
    }

    // Open transaction with own inserts, updates, and deletes.
    s.execute_sql("BEGIN").unwrap();
    for id in 90..110 {
        let vec_str = format!("{:?}", rng.vector(384));
        s.execute_sql(&format!(
            "INSERT INTO v384 VALUES ({id}, true, '{vec_str}')"
        ))
        .unwrap();
    }
    s.execute_sql("DELETE FROM v384 WHERE id < 20").unwrap();
    s.execute_sql(&format!("UPDATE v384 SET emb = '{tie384}' WHERE id = 25"))
        .unwrap();

    let q384 = format!("{:?}", rng.vector(384));
    for sql in [
        format!(
            "SELECT id, emb <-> '{q384}'::vector FROM v384 ORDER BY emb <-> '{q384}'::vector LIMIT 10"
        ),
        format!(
            "SELECT id, emb <-> '{q384}'::vector FROM v384 WHERE active = true ORDER BY emb <-> '{q384}'::vector LIMIT 10"
        ),
        format!(
            "SELECT id, emb <-> '{q384}'::vector FROM v384 ORDER BY emb <-> '{q384}'::vector LIMIT 120"
        ),
    ] {
        let got = s.execute_sql(&sql).unwrap().pop().unwrap().rows;
        let want = with_graph_search(|| s.execute_sql(&sql).unwrap().pop().unwrap().rows);
        assert_eq!(got, want, "mismatch for {sql}");
    }
    s.execute_sql("COMMIT").unwrap();

    let q1536 = format!("{:?}", rng.vector(1536));
    let sql1536 = format!(
        "SELECT id, emb <=> '{q1536}'::vector FROM v1536 ORDER BY emb <=> '{q1536}'::vector LIMIT 10"
    );
    let got = s.execute_sql(&sql1536).unwrap().pop().unwrap().rows;
    let want = with_graph_search(|| s.execute_sql(&sql1536).unwrap().pop().unwrap().rows);
    assert_eq!(got, want, "1536d overflow mismatch");
}

#[test]
fn fast_search_rejects_corrupt_and_short_entries_without_panicking() {
    let interrupt = Interrupt::default();
    let (fixture, mut rng) = Fixture::with_vectors(VectorMetric::L2, 120, 4);
    let q = rng.vector(4);
    let ep_id = fixture.entry_point();
    let mut ep_key = nodes_prefix(INDEX.0, INDEX.1);
    ep_key.extend(key(ep_id));
    let orig_ep = fixture.store.entries[&ep_key].clone();

    // Truncate entry point at every shorter length: must return Err, never panic.
    for len in 0..orig_ep.len() {
        let mut bad = fixture.store.clone();
        bad.entries.insert(ep_key.clone(), orig_ep[..len].to_vec());
        let res = hnsw_search(&bad, INDEX.0, INDEX.1, &q, 5, VectorMetric::L2, &interrupt);
        assert!(
            res.is_err(),
            "expected error for truncated entry point len={len}"
        );
    }

    // Truncate a non-entry neighbor node on layer 0: must return Err, never panic.
    let neighbor_key = fixture
        .store
        .entries
        .keys()
        .find(|k| k.starts_with(&nodes_prefix(INDEX.0, INDEX.1)) && **k != ep_key)
        .unwrap()
        .clone();
    let orig_nb = fixture.store.entries[&neighbor_key].clone();
    for len in [0, 1, 5, orig_nb.len() - 1] {
        let mut bad = fixture.store.clone();
        bad.entries
            .insert(neighbor_key.clone(), orig_nb[..len].to_vec());
        let res = hnsw_search(
            &bad,
            INDEX.0,
            INDEX.1,
            &q,
            100,
            VectorMetric::L2,
            &interrupt,
        );
        assert!(
            res.is_err(),
            "expected error for truncated neighbor len={len}"
        );
    }

    // Truncated header returns Err without panic.
    let mkey = meta_key(INDEX.0, INDEX.1);
    for len in [0, 3, 10, 13] {
        let mut bad = fixture.store.clone();
        let orig_m = bad.entries[&mkey].clone();
        bad.entries.insert(mkey.clone(), orig_m[..len].to_vec());
        let res = HnswSearch::new(&bad, INDEX.0, INDEX.1, &q, VectorMetric::L2, &interrupt);
        assert!(
            res.is_err(),
            "expected error for truncated header len={len}"
        );
    }
}

#[test]
fn fast_search_honors_cancel() {
    let (fixture, mut rng) = Fixture::with_vectors(VectorMetric::L2, 150, 4);
    let q = rng.vector(4);
    let interrupt = Interrupt::default();
    interrupt.start(0, 0, 0, 0);
    interrupt.cancel();
    let err = hnsw_search(
        &fixture.store,
        INDEX.0,
        INDEX.1,
        &q,
        10,
        VectorMetric::L2,
        &interrupt,
    )
    .expect_err("expected cancel error");
    assert_eq!(err.sqlstate(), "57014");
    interrupt.finish();
}

fn with_graph_insert<T>(f: impl FnOnce() -> T) -> T {
    struct Reset(bool);
    impl Drop for Reset {
        fn drop(&mut self) {
            FORCE_GRAPH_HNSW_INSERT.set(self.0);
        }
    }
    let prev = FORCE_GRAPH_HNSW_INSERT.replace(true);
    let _guard = Reset(prev);
    f()
}

type RawEntries = Vec<(Vec<u8>, Vec<u8>)>;

fn all_vec_entries(store: &KvistStore) -> RawEntries {
    store
        .read_branch("main")
        .unwrap()
        .scan_prefix(&[PREFIX_VEC])
        .unwrap()
}

#[test]
fn fast_insert_matches_graph_bytes_exactly() {
    for (opclass, seed) in [
        ("vector_l2_ops", 101u64),
        ("vector_cosine_ops", 202u64),
        ("vector_ip_ops", 303u64),
    ] {
        let mut rng = Random(seed);
        let mut stmts: Vec<String> = Vec::new();
        stmts.push("CREATE TABLE t (id INT PRIMARY KEY, note TEXT, emb VECTOR(4))".into());
        stmts.push(format!(
            "CREATE INDEX t_emb ON t USING hnsw (emb {opclass})"
        ));

        // Equal-distance symmetric vectors + duplicates + NULLs.
        let special = [
            "NULL",
            "'[0,0,0,0]'",
            "'[1,0,0,0]'",
            "'[-1,0,0,0]'",
            "'[0,1,0,0]'",
            "'[0,-1,0,0]'",
            "'[0,0,1,0]'",
            "'[0,0,-1,0]'",
            "'[1,0,0,0]'", // exact duplicate
            "'[1,0,0,0]'", // exact duplicate
            "NULL",
        ];
        for (i, v) in special.iter().enumerate() {
            stmts.push(format!("INSERT INTO t VALUES ({i}, 's{i}', {v})"));
        }

        // Random inserts spanning multiple HNSW layers and triggering shrink.
        let mut next_id = special.len();
        let mut live_ids: Vec<usize> = (0..next_id).collect();
        for _ in 0..120 {
            let v = rng.vector(4);
            stmts.push(format!(
                "INSERT INTO t VALUES ({next_id}, 'r{next_id}', '{v:?}')"
            ));
            live_ids.push(next_id);
            next_id += 1;
        }

        // Random mix of inserts, deletes, vector updates, unchanged updates, NULL transitions,
        // duplicates, and equal-distance points.
        for step in 0..80 {
            match rng.below(6) {
                0 => {
                    let v = rng.vector(4);
                    stmts.push(format!(
                        "INSERT INTO t VALUES ({next_id}, 'm{step}', '{v:?}')"
                    ));
                    live_ids.push(next_id);
                    next_id += 1;
                }
                1 => {
                    stmts.push(format!("INSERT INTO t VALUES ({next_id}, 'n{step}', NULL)"));
                    live_ids.push(next_id);
                    next_id += 1;
                }
                2 if !live_ids.is_empty() => {
                    let pos = rng.below(live_ids.len());
                    let id = live_ids.swap_remove(pos);
                    stmts.push(format!("DELETE FROM t WHERE id = {id}"));
                }
                3 if !live_ids.is_empty() => {
                    let id = live_ids[rng.below(live_ids.len())];
                    let v = rng.vector(4);
                    stmts.push(format!("UPDATE t SET emb = '{v:?}' WHERE id = {id}"));
                }
                4 if !live_ids.is_empty() => {
                    let id = live_ids[rng.below(live_ids.len())];
                    let expr = match rng.below(3) {
                        0 => "NULL".to_string(),
                        1 => "'[1,0,0,0]'".to_string(),
                        _ => "'[0,1,0,0]'".to_string(),
                    };
                    stmts.push(format!("UPDATE t SET emb = {expr} WHERE id = {id}"));
                }
                _ if !live_ids.is_empty() => {
                    let id = live_ids[rng.below(live_ids.len())];
                    stmts.push(format!("UPDATE t SET note = 'u{step}' WHERE id = {id}"));
                }
                _ => {}
            }
        }

        let run_all = |use_oracle: bool| -> (KvistStore, RawEntries) {
            let store = fresh_store();
            let mut s = Session::new(store.clone(), "main");
            let mut exec = || {
                for sql in &stmts {
                    s.execute_sql(sql).unwrap();
                }
            };
            if use_oracle {
                with_graph_insert(exec);
            } else {
                exec();
            }
            let entries = all_vec_entries(&store);
            (store, entries)
        };

        let (_, oracle_bytes) = run_all(true);
        let (fast_store, fast_bytes) = run_all(false);
        assert!(!fast_bytes.is_empty());
        assert_eq!(
            fast_bytes, oracle_bytes,
            "PREFIX_VEC byte mismatch for {opclass}"
        );
        let snapshot = fast_store.read_branch("main").unwrap();
        let schema = load_table(&snapshot, "t").unwrap().unwrap();
        check_graph(&snapshot, (schema.id, schema.indexes[0].id));
    }

    // Store-level direct replace of existing row_key + damaged entry_point fallback parity.
    let (base, mut rng) = Fixture::with_vectors(VectorMetric::L2, 60, 4);
    let interrupt = Interrupt::default();
    let replacement = rng.vector(4);
    let existing_key = 7u64.to_be_bytes().to_vec();
    let mut b_oracle = WriteBatch::new("main");
    with_graph_insert(|| {
        hnsw_insert(
            &base.store,
            &mut b_oracle,
            INDEX,
            VectorMetric::L2,
            &existing_key,
            &replacement,
            &interrupt,
        )
        .unwrap();
    });
    let mut b_fast = WriteBatch::new("main");
    hnsw_insert(
        &base.store,
        &mut b_fast,
        INDEX,
        VectorMetric::L2,
        &existing_key,
        &replacement,
        &interrupt,
    )
    .unwrap();
    let mut s_oracle = base.store.clone();
    s_oracle.apply(b_oracle);
    let mut s_fast = base.store.clone();
    s_fast.apply(b_fast);
    assert_eq!(s_fast.entries, s_oracle.entries);
}

#[test]
fn fast_insert_search_in_same_transaction() {
    let store = fresh_store();
    let mut s = Session::new(store.clone(), "main");
    s.execute_sql(
        "CREATE TABLE tv (id INT PRIMARY KEY, emb VECTOR(4));
         CREATE INDEX tv_idx ON tv USING hnsw (emb vector_l2_ops);",
    )
    .unwrap();
    for i in 1..=20 {
        let x = i as f32 * 10.0;
        s.execute_sql(&format!("INSERT INTO tv VALUES ({i}, '[{x},0,0,0]')"))
            .unwrap();
    }

    let top_id = |s: &mut Session, q: &str| -> i64 {
        s.execute_sql(&format!(
            "SELECT id FROM tv ORDER BY emb <-> '{q}'::vector LIMIT 1"
        ))
        .unwrap()
        .pop()
        .unwrap()
        .rows[0][0]
            .as_i64()
            .unwrap()
            .unwrap()
    };

    s.execute_sql("BEGIN").unwrap();
    s.execute_sql("INSERT INTO tv VALUES (100, '[0.1,0,0,0]')")
        .unwrap();
    assert_eq!(top_id(&mut s, "[0,0,0,0]"), 100);

    // Update moves id=100 far away and inserts id=101 inside a savepoint.
    s.execute_sql("UPDATE tv SET emb = '[999,0,0,0]' WHERE id = 100")
        .unwrap();
    assert_eq!(top_id(&mut s, "[0,0,0,0]"), 1);

    s.execute_sql("SAVEPOINT sp").unwrap();
    s.execute_sql("INSERT INTO tv VALUES (101, '[0.05,0,0,0]')")
        .unwrap();
    assert_eq!(top_id(&mut s, "[0,0,0,0]"), 101);
    s.execute_sql("ROLLBACK TO SAVEPOINT sp").unwrap();
    assert_eq!(top_id(&mut s, "[0,0,0,0]"), 1);

    s.execute_sql("DELETE FROM tv WHERE id = 1").unwrap();
    assert_eq!(top_id(&mut s, "[0,0,0,0]"), 2);

    s.execute_sql("INSERT INTO tv VALUES (102, '[0.2,0,0,0]')")
        .unwrap();
    assert_eq!(top_id(&mut s, "[0,0,0,0]"), 102);
    s.execute_sql("COMMIT").unwrap();

    assert_eq!(top_id(&mut s, "[0,0,0,0]"), 102);
    let snapshot = store.read_branch("main").unwrap();
    let schema = load_table(&snapshot, "tv").unwrap().unwrap();
    check_graph(&snapshot, (schema.id, schema.indexes[0].id));
}

#[test]
fn fast_insert_two_sessions_concurrent_writes() {
    let store = fresh_store();
    let mut setup = Session::new(store.clone(), "main");
    setup
        .execute_sql(
            "CREATE TABLE ct (id INT PRIMARY KEY, emb VECTOR(4));
             CREATE INDEX ct_idx ON ct USING hnsw (emb vector_l2_ops);",
        )
        .unwrap();
    let mut rng = Random(77);
    for i in 0..30 {
        let v = rng.vector(4);
        setup
            .execute_sql(&format!("INSERT INTO ct VALUES ({i}, '{v:?}')"))
            .unwrap();
    }

    let barrier = Arc::new(std::sync::Barrier::new(2));
    let mut handles = Vec::new();
    for worker in 0..2usize {
        let st = store.clone();
        let b = Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            let mut s = Session::new(st, "main");
            let mut r = Random(1000 + worker as u64);
            b.wait();
            for i in 0..25 {
                let id = 100 + worker * 100 + i;
                let v = r.vector(4);
                // Mix autocommit and explicit READ COMMITTED transactions with retry on conflict.
                let use_tx = i % 3 == 0;
                loop {
                    let res: SqlResult<()> = (|| {
                        if use_tx {
                            s.execute_sql("BEGIN")?;
                        }
                        s.execute_sql(&format!("INSERT INTO ct VALUES ({id}, '{v:?}')"))?;
                        if i % 5 == 0 {
                            let v2 = r.vector(4);
                            s.execute_sql(&format!(
                                "UPDATE ct SET emb = '{v2:?}' WHERE id = {id}"
                            ))?;
                        }
                        if use_tx {
                            s.execute_sql("COMMIT")?;
                        }
                        Ok(())
                    })();
                    match res {
                        Ok(()) => break,
                        Err(e) if e.sqlstate() == "40001" => {
                            if use_tx {
                                let _ = s.execute_sql("ROLLBACK");
                            }
                            continue;
                        }
                        Err(e) => panic!("unexpected error on worker {worker} i={i}: {e}"),
                    }
                }
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    let count = setup
        .execute_sql("SELECT COUNT(*) FROM ct")
        .unwrap()
        .pop()
        .unwrap()
        .rows[0][0]
        .as_i64()
        .unwrap()
        .unwrap();
    assert_eq!(count, 80);

    let snapshot = store.read_branch("main").unwrap();
    let schema = load_table(&snapshot, "ct").unwrap().unwrap();
    let keys = check_graph(&snapshot, (schema.id, schema.indexes[0].id));
    assert_eq!(keys.len(), 80);
}

#[test]
fn fast_insert_honors_cancel() {
    let (fixture, mut rng) = Fixture::with_vectors(VectorMetric::L2, 100, 4);
    let v = rng.vector(4);
    let interrupt = Interrupt::default();
    interrupt.start(0, 0, 0, 0);
    interrupt.cancel();
    let mut batch = WriteBatch::new("main");
    let err = hnsw_insert(
        &fixture.store,
        &mut batch,
        INDEX,
        VectorMetric::L2,
        &999u64.to_be_bytes(),
        &v,
        &interrupt,
    )
    .expect_err("expected cancel error");
    assert_eq!(err.sqlstate(), "57014");
    assert!(batch.is_empty());
    interrupt.finish();
}

#[test]
fn raw_links_multi_layer_and_dangling_shrink_match_decoded_oracle() {
    // Build a 120-node graph (multi-layer + full MAX_LINKS nodes), then delete one neighbor
    // entry directly from the store to simulate a damaged dangling link and verify shrink +
    // delete on raw link bytes produce identical PREFIX_VEC bytes to the decoded oracle.
    let (mut base, mut rng) = Fixture::with_vectors(VectorMetric::L2, 120, 4);
    let interrupt = Interrupt::default();

    // Remove one non-entry node directly without updating neighbors to create dangling links.
    let mraw = base.store.entries[&meta_key(INDEX.0, INDEX.1)].clone();
    let meta = Meta::decode(&mraw).unwrap();
    let ep_full = [nodes_prefix(INDEX.0, INDEX.1), meta.entry_point.unwrap()].concat();
    let victim = base
        .store
        .entries
        .keys()
        .find(|k| k.starts_with(&nodes_prefix(INDEX.0, INDEX.1)) && **k != ep_full)
        .unwrap()
        .clone();
    base.store.entries.remove(&victim);

    let mut s_oracle = base.store.clone();
    let mut s_fast = base.store.clone();
    for i in 0..20u64 {
        let key = (500 + i).to_be_bytes();
        let v = rng.vector(4);
        let mut bo = WriteBatch::new("main");
        with_graph_insert(|| {
            hnsw_insert(
                &s_oracle,
                &mut bo,
                INDEX,
                VectorMetric::L2,
                &key,
                &v,
                &interrupt,
            )
            .unwrap();
        });
        s_oracle.apply(bo);

        let mut bf = WriteBatch::new("main");
        hnsw_insert(
            &s_fast,
            &mut bf,
            INDEX,
            VectorMetric::L2,
            &key,
            &v,
            &interrupt,
        )
        .unwrap();
        s_fast.apply(bf);
        assert_eq!(s_fast.entries, s_oracle.entries, "insert step {i}");
    }

    // Delete 15 nodes (including multi-layer nodes) through both paths and compare every byte.
    for i in 0..15u64 {
        let key = (10 + i * 3).to_be_bytes();
        let mut bo = WriteBatch::new("main");
        with_graph_insert(|| {
            hnsw_delete(&s_oracle, &mut bo, INDEX.0, INDEX.1, &key, &interrupt).unwrap();
        });
        s_oracle.apply(bo);

        let mut bf = WriteBatch::new("main");
        hnsw_delete(&s_fast, &mut bf, INDEX.0, INDEX.1, &key, &interrupt).unwrap();
        s_fast.apply(bf);
        assert_eq!(s_fast.entries, s_oracle.entries, "delete step {i}");
    }
}

/// Extracts every `PREFIX_VEC` key/value pair from `snapshot` for byte-exact comparison.
fn all_vec_bytes(snapshot: &ReadSnapshot) -> BTreeMap<Vec<u8>, Vec<u8>> {
    snapshot
        .kv_scan_prefix(&[PREFIX_VEC])
        .unwrap()
        .into_iter()
        .collect()
}

fn fmt_vec(v: &[f32]) -> String {
    let mut s = String::from("[");
    for (i, x) in v.iter().enumerate() {
        if i > 0 {
            s.push(',');
        }
        s.push_str(&format!("{x:.4}"));
    }
    s.push(']');
    s
}

#[test]
fn hnsw_batch_sql_byte_exact_parity_all_dml_and_two_indexes() {
    let run_workload = |use_oracle: bool| -> BTreeMap<Vec<u8>, Vec<u8>> {
        let store = fresh_store();
        let mut s = Session::new(store.clone(), "main");
        let exec = |s: &mut Session, sql: &str| {
            if use_oracle {
                with_graph_insert(|| s.execute_sql(sql).unwrap());
            } else {
                s.execute_sql(sql).unwrap();
            }
        };
        exec(
            &mut s,
            "CREATE TABLE items (id INT PRIMARY KEY, grp INT, emb1 VECTOR(4), emb2 VECTOR(4));
             CREATE INDEX idx_emb1 ON items USING hnsw (emb1 vector_l2_ops);
             CREATE INDEX idx_emb2 ON items USING hnsw (emb2 vector_cosine_ops);
             CREATE TABLE staging (id INT PRIMARY KEY, grp INT, emb1 VECTOR(4), emb2 VECTOR(4));",
        );

        let mut rng = Random(2026);
        // 1. Multi-row INSERT with NULLs, duplicate vectors, and equal-distance ties.
        let mut vals = Vec::new();
        for id in 1..=60 {
            let e1 = if id % 9 == 0 {
                "NULL".to_string()
            } else if id % 11 == 0 {
                "'[0.5,0.5,0.5,0.5]'".to_string()
            } else if id == 13 || id == 14 {
                // Symmetric equal-distance tie around [0,0,0,0].
                let sign = if id == 13 { 1.0 } else { -1.0 };
                format!("'[{sign},0,0,0]'")
            } else {
                format!("'{}'", fmt_vec(&rng.vector(4)))
            };
            let e2 = if id % 7 == 0 {
                "NULL".to_string()
            } else if id % 10 == 0 {
                "'[1,0,0,0]'".to_string()
            } else {
                format!("'{}'", fmt_vec(&rng.vector(4)))
            };
            vals.push(format!("({id}, {}, {e1}, {e2})", id % 5));
        }
        exec(
            &mut s,
            &format!("INSERT INTO items VALUES {}", vals.join(", ")),
        );

        // 2. INSERT .. SELECT (25 rows).
        let mut stg_vals = Vec::new();
        for id in 61..=85 {
            let e1 = format!("'{}'", fmt_vec(&rng.vector(4)));
            let e2 = if id % 5 == 0 {
                "NULL".to_string()
            } else {
                format!("'{}'", fmt_vec(&rng.vector(4)))
            };
            stg_vals.push(format!("({id}, {}, {e1}, {e2})", id % 5));
        }
        exec(
            &mut s,
            &format!("INSERT INTO staging VALUES {}", stg_vals.join(", ")),
        );
        exec(&mut s, "INSERT INTO items SELECT * FROM staging");

        // 3. COPY FROM STDIN (20 rows, including NULLs).
        let mut copy_data = String::new();
        for id in 86..=105 {
            let e1 = if id % 6 == 0 {
                "\\N".to_string()
            } else {
                fmt_vec(&rng.vector(4))
            };
            let e2 = fmt_vec(&rng.vector(4));
            copy_data.push_str(&format!("{id}\t{}\t{e1}\t{e2}\n", id % 5));
        }
        if use_oracle {
            with_graph_insert(|| {
                s.exec_copy_from_text("items", None, '\t', &copy_data)
                    .unwrap();
            });
        } else {
            s.exec_copy_from_text("items", None, '\t', &copy_data)
                .unwrap();
        }

        // 4. Multi-row UPDATE: change emb1, set some to NULL, NULL -> vector, leave emb2 untouched.
        exec(
            &mut s,
            "UPDATE items
             SET emb1 = CASE
                 WHEN id % 4 = 0 THEN NULL
                 WHEN emb1 IS NULL THEN '[0.25,0.25,0.25,0.25]'::vector
                 ELSE '[0.1,0.2,0.3,0.4]'::vector
             END
             WHERE id BETWEEN 1 AND 30",
        );
        // Update PK + emb2 for several rows.
        exec(
            &mut s,
            "UPDATE items SET id = id + 1000, emb2 = '[0.3,0.4,0.5,0.6]'::vector
             WHERE id BETWEEN 31 AND 40",
        );

        // 5. INSERT ... ON CONFLICT DO UPDATE (mix of new rows and existing rows).
        let mut upsert_vals = Vec::new();
        for id in [5, 10, 15, 200, 201, 202] {
            let v1 = fmt_vec(&rng.vector(4));
            let v2 = fmt_vec(&rng.vector(4));
            upsert_vals.push(format!("({id}, 9, '{v1}', '{v2}')"));
        }
        exec(
            &mut s,
            &format!(
                "INSERT INTO items VALUES {}
                 ON CONFLICT (id) DO UPDATE SET emb1 = EXCLUDED.emb1, emb2 = EXCLUDED.emb2",
                upsert_vals.join(", ")
            ),
        );

        // 6. MERGE (matched update, matched delete, not-matched insert).
        exec(
            &mut s,
            "MERGE INTO items AS t
             USING (VALUES
                 (45, '[0.9,0.1,0.1,0.1]'::vector, '[0.1,0.9,0.1,0.1]'::vector, 'upd'),
                 (46, '[0.8,0.2,0.1,0.1]'::vector, '[0.2,0.8,0.1,0.1]'::vector, 'del'),
                 (47, '[0.7,0.3,0.1,0.1]'::vector, '[0.3,0.7,0.1,0.1]'::vector, 'del'),
                 (301, '[0.6,0.4,0.1,0.1]'::vector, '[0.4,0.6,0.1,0.1]'::vector, 'ins'),
                 (302, '[0.5,0.5,0.1,0.1]'::vector, '[0.5,0.5,0.1,0.1]'::vector, 'ins')
             ) AS src(id, e1, e2, op)
             ON t.id = src.id
             WHEN MATCHED AND src.op = 'del' THEN DELETE
             WHEN MATCHED THEN UPDATE SET emb1 = src.e1, emb2 = src.e2
             WHEN NOT MATCHED THEN INSERT (id, grp, emb1, emb2) VALUES (src.id, 1, src.e1, src.e2)",
        );

        // 7. Multi-row DELETE (including NULL-vector rows and entry point).
        exec(&mut s, "DELETE FROM items WHERE id BETWEEN 50 AND 90");

        let snap = store.read_branch("main").unwrap();
        let schema = load_table(&snap, "items").unwrap().unwrap();
        for idx in &schema.indexes {
            check_graph(&snap, (schema.id, idx.id));
        }
        let mid_bytes = all_vec_bytes(&snap);

        // 8. Delete ALL remaining rows (meta removed), then multi-row re-insert.
        exec(&mut s, "DELETE FROM items");
        let empty_snap = store.read_branch("main").unwrap();
        assert!(all_vec_bytes(&empty_snap).is_empty());

        exec(
            &mut s,
            "INSERT INTO items VALUES
             (1, 0, '[1,0,0,0]', '[0,1,0,0]'),
             (2, 0, '[0,1,0,0]', '[0,0,1,0]'),
             (3, 0, '[0,0,1,0]', '[1,0,0,0]')",
        );

        let final_snap = store.read_branch("main").unwrap();
        let mut combined = mid_bytes;
        for (k, v) in all_vec_bytes(&final_snap) {
            let mut fk = vec![0xFF];
            fk.extend_from_slice(&k);
            combined.insert(fk, v);
        }
        combined
    };

    let batched = run_workload(false);
    let oracle = run_workload(true);
    assert_eq!(batched, oracle);
}

#[test]
fn hnsw_batch_spill_at_tiny_work_mem_matches_oracle_bytes() {
    let run_with_spill = |use_oracle: bool| -> (BTreeMap<Vec<u8>, Vec<u8>>, usize) {
        let store = fresh_store();
        let mut s = Session::new(store.clone(), "main");
        let exec = |s: &mut Session, sql: &str| {
            if use_oracle {
                with_graph_insert(|| s.execute_sql(sql).unwrap());
            } else {
                s.execute_sql(sql).unwrap();
            }
        };
        exec(
            &mut s,
            "CREATE TABLE sp (id INT PRIMARY KEY, emb VECTOR(64));
             CREATE INDEX sp_idx ON sp USING hnsw (emb vector_l2_ops);
             SET work_mem = '256kB';",
        );
        reset_hnsw_batch_spills();

        let mut rng = Random(4242);
        let mut vals = Vec::with_capacity(200);
        for id in 1..=200 {
            vals.push(format!("({id}, '{}')", fmt_vec(&rng.vector(64))));
        }
        exec(
            &mut s,
            &format!("INSERT INTO sp VALUES {}", vals.join(", ")),
        );

        let new_vec = fmt_vec(&rng.vector(64));
        exec(
            &mut s,
            &format!("UPDATE sp SET emb = '{new_vec}' WHERE id BETWEEN 1 AND 80"),
        );
        exec(&mut s, "DELETE FROM sp WHERE id BETWEEN 81 AND 130");

        let spills = hnsw_batch_spills();
        let snap = store.read_branch("main").unwrap();
        let schema = load_table(&snap, "sp").unwrap().unwrap();
        let keys = check_graph(&snap, (schema.id, schema.indexes[0].id));
        assert_eq!(keys.len(), 150);
        (all_vec_bytes(&snap), spills)
    };

    let (batched_bytes, spills) = run_with_spill(false);
    let (oracle_bytes, oracle_spills) = run_with_spill(true);
    assert!(
        spills > 0,
        "expected at least one HnswBatch spill at 256kB work_mem"
    );
    assert_eq!(oracle_spills, 0);
    assert_eq!(batched_bytes, oracle_bytes);
}

#[test]
fn hnsw_batch_rollback_to_savepoint_and_same_tx_search() {
    let store = fresh_store();
    let mut s = Session::new(store.clone(), "main");
    s.execute_sql(
        "CREATE TABLE sv (id INT PRIMARY KEY, emb VECTOR(4));
         CREATE INDEX sv_idx ON sv USING hnsw (emb vector_l2_ops);",
    )
    .unwrap();

    let top_ids = |s: &mut Session, q: &str, k: usize| -> Vec<i64> {
        s.execute_sql(&format!(
            "SELECT id FROM sv ORDER BY emb <-> '{q}'::vector LIMIT {k}"
        ))
        .unwrap()
        .pop()
        .unwrap()
        .rows
        .into_iter()
        .map(|r| r[0].as_i64().unwrap().unwrap())
        .collect()
    };

    // Initial 30 rows far from origin.
    let init: Vec<String> = (1..=30)
        .map(|i| format!("({i}, '[{},0,0,0]')", i as f32 * 10.0))
        .collect();
    s.execute_sql(&format!("INSERT INTO sv VALUES {}", init.join(", ")))
        .unwrap();

    s.execute_sql("BEGIN").unwrap();
    // Multi-row INSERT in open tx.
    let batch1: Vec<String> = (101..=120)
        .map(|i| format!("({i}, '[{},0,0,0]')", (i - 100) as f32))
        .collect();
    s.execute_sql(&format!("INSERT INTO sv VALUES {}", batch1.join(", ")))
        .unwrap();
    assert_eq!(top_ids(&mut s, "[0,0,0,0]", 3), vec![101, 102, 103]);

    s.execute_sql("SAVEPOINT sp1").unwrap();
    // Multi-row INSERT closer to origin + multi-row UPDATE + multi-row DELETE inside savepoint.
    s.execute_sql(
        "INSERT INTO sv VALUES (201, '[0.1,0,0,0]'), (202, '[0.2,0,0,0]'), (203, '[0.3,0,0,0]')",
    )
    .unwrap();
    assert_eq!(top_ids(&mut s, "[0,0,0,0]", 3), vec![201, 202, 203]);

    s.execute_sql("UPDATE sv SET emb = '[500,0,0,0]' WHERE id IN (201, 101)")
        .unwrap();
    s.execute_sql("DELETE FROM sv WHERE id IN (202, 102)")
        .unwrap();
    assert_eq!(top_ids(&mut s, "[0,0,0,0]", 2), vec![203, 103]);

    s.execute_sql("ROLLBACK TO SAVEPOINT sp1").unwrap();
    assert_eq!(top_ids(&mut s, "[0,0,0,0]", 3), vec![101, 102, 103]);

    // Multi-row delete before COMMIT.
    s.execute_sql("DELETE FROM sv WHERE id IN (101, 102)")
        .unwrap();
    assert_eq!(top_ids(&mut s, "[0,0,0,0]", 2), vec![103, 104]);
    s.execute_sql("COMMIT").unwrap();

    assert_eq!(top_ids(&mut s, "[0,0,0,0]", 2), vec![103, 104]);
    let snap = store.read_branch("main").unwrap();
    let schema = load_table(&snap, "sv").unwrap().unwrap();
    assert_eq!(
        check_graph(&snap, (schema.id, schema.indexes[0].id)).len(),
        48
    );
}

#[test]
fn hnsw_batch_error_at_row_500_of_1000_rolls_back_atomically() {
    for tiny_work_mem in [false, true] {
        let store = fresh_store();
        let mut s = Session::new(store.clone(), "main");
        s.execute_sql(
            "CREATE TABLE errt (id INT PRIMARY KEY, val INT CHECK (val >= 0), emb VECTOR(32));
             CREATE INDEX errt_idx ON errt USING hnsw (emb vector_l2_ops);
             CREATE TABLE src_check (id INT PRIMARY KEY, val INT, emb VECTOR(32));
             CREATE TABLE src_pk (id INT PRIMARY KEY, val INT, emb VECTOR(32));",
        )
        .unwrap();
        let mut rng = Random(9001);
        let seed: Vec<String> = (1..=30)
            .map(|i| format!("({i}, {i}, '{}')", fmt_vec(&rng.vector(32))))
            .collect();
        s.execute_sql(&format!("INSERT INTO errt VALUES {}", seed.join(", ")))
            .unwrap();

        // Populate 1,000-row staging tables (row 500 has CHECK failure / duplicate PK).
        for chunk in (1..=1000usize).step_by(200) {
            let mut chk_vals = Vec::with_capacity(200);
            let mut pk_vals = Vec::with_capacity(200);
            for i in chunk..(chunk + 200) {
                let v = fmt_vec(&rng.vector(32));
                let chk_val = if i == 500 { -1 } else { i as i32 };
                chk_vals.push(format!("({}, {chk_val}, '{v}')", 100 + i));
                let pk_target = if i == 500 { 200 } else { 100 + i };
                pk_vals.push(format!("({i}, {pk_target}, '{v}')"));
            }
            s.execute_sql(&format!(
                "INSERT INTO src_check VALUES {}",
                chk_vals.join(", ")
            ))
            .unwrap();
            s.execute_sql(&format!("INSERT INTO src_pk VALUES {}", pk_vals.join(", ")))
                .unwrap();
        }
        if tiny_work_mem {
            // 512kB fits the 1,000-row SELECT buffer while forcing HnswBatch to spill before row 500.
            s.execute_sql("SET work_mem = '512kB'").unwrap();
        }
        let before_bytes = all_vec_bytes(&store.read_branch("main").unwrap());

        // Case A: CHECK failure at row 500 of 1,000.
        reset_hnsw_batch_spills();
        let err = s
            .execute_sql("INSERT INTO errt SELECT id, val, emb FROM src_check ORDER BY id")
            .expect_err("expected CHECK violation at row 500");
        assert_eq!(err.sqlstate(), "23514", "unexpected error: {err}");
        if tiny_work_mem {
            assert!(
                hnsw_batch_spills() > 0,
                "expected spill before row 500 under 512kB work_mem"
            );
        }
        let after_check = all_vec_bytes(&store.read_branch("main").unwrap());
        assert_eq!(after_check, before_bytes);

        // Case B: PK duplicate at row 500 of 1,000 (collides with row 100 of same statement).
        let err = s
            .execute_sql("INSERT INTO errt SELECT val, id, emb FROM src_pk ORDER BY id")
            .expect_err("expected PK violation at row 500");
        assert_eq!(err.sqlstate(), "23505", "unexpected error: {err}");
        let after_pk = all_vec_bytes(&store.read_branch("main").unwrap());
        assert_eq!(after_pk, before_bytes);

        let snap = store.read_branch("main").unwrap();
        let schema = load_table(&snap, "errt").unwrap().unwrap();
        assert_eq!(
            check_graph(&snap, (schema.id, schema.indexes[0].id)).len(),
            30
        );
    }
}

#[test]
fn hnsw_batch_on_conflict_do_update_same_statement_duplicate_returns_21000() {
    let store = fresh_store();
    let mut s = Session::new(store.clone(), "main");
    s.execute_sql(
        "CREATE TABLE up (id INT PRIMARY KEY, emb VECTOR(4));
         CREATE INDEX up_idx ON up USING hnsw (emb vector_l2_ops);
         INSERT INTO up VALUES (1, '[1,0,0,0]'), (2, '[2,0,0,0]'), (3, '[3,0,0,0]');",
    )
    .unwrap();
    let before_bytes = all_vec_bytes(&store.read_branch("main").unwrap());

    // Row 5 inserts id=50; row 12 conflicts with id=50 from the same statement -> 21000.
    let mut vals = Vec::new();
    for i in 1..=15 {
        let id = if i == 12 { 50 } else { 45 + i };
        vals.push(format!("({id}, '[{i},0,0,0]')"));
    }
    let err = s
        .execute_sql(&format!(
            "INSERT INTO up VALUES {} ON CONFLICT (id) DO UPDATE SET emb = EXCLUDED.emb",
            vals.join(", ")
        ))
        .expect_err("expected 21000 on duplicate key in same ON CONFLICT DO UPDATE");
    assert_eq!(err.sqlstate(), "21000");

    let snap = store.read_branch("main").unwrap();
    assert_eq!(all_vec_bytes(&snap), before_bytes);
    let schema = load_table(&snap, "up").unwrap().unwrap();
    assert_eq!(
        check_graph(&snap, (schema.id, schema.indexes[0].id)).len(),
        3
    );
}

#[test]
fn hnsw_batch_triggers_see_live_vector_search_mid_statement() {
    let store = fresh_store();
    let mut s = Session::new(store.clone(), "main");
    s.execute_sql(
        "CREATE TABLE trig_t (id INT PRIMARY KEY, emb VECTOR(4));
         CREATE INDEX trig_t_idx ON trig_t USING hnsw (emb vector_l2_ops);
         CREATE TABLE trig_log (inserted_id INT, seen_nearest INT);
         CREATE FUNCTION log_nearest() RETURNS TRIGGER AS $$
         DECLARE
             nearest_id INT;
         BEGIN
             SELECT id INTO nearest_id FROM trig_t ORDER BY emb <-> NEW.emb LIMIT 1;
             INSERT INTO trig_log VALUES (NEW.id, nearest_id);
             RETURN NEW;
         END;
         $$ LANGUAGE plpgsql;
         CREATE TRIGGER trg_after_row AFTER INSERT ON trig_t
         FOR EACH ROW EXECUTE FUNCTION log_nearest();",
    )
    .unwrap();

    // Multi-row INSERT: each AFTER INSERT row trigger must immediately find the just-inserted row
    // (distance 0) via HNSW vector search, and a BEFORE trigger must see preceding rows.
    s.execute_sql(
        "INSERT INTO trig_t VALUES
         (1, '[10,0,0,0]'),
         (2, '[20,0,0,0]'),
         (3, '[30,0,0,0]'),
         (4, '[40,0,0,0]'),
         (5, '[50,0,0,0]')",
    )
    .unwrap();

    let rows = s
        .execute_sql("SELECT inserted_id, seen_nearest FROM trig_log ORDER BY inserted_id")
        .unwrap()
        .pop()
        .unwrap()
        .rows;
    let pairs: Vec<(i64, i64)> = rows
        .into_iter()
        .map(|r| {
            (
                r[0].as_i64().unwrap().unwrap(),
                r[1].as_i64().unwrap().unwrap(),
            )
        })
        .collect();
    assert_eq!(pairs, vec![(1, 1), (2, 2), (3, 3), (4, 4), (5, 5)]);

    // Now test a BEFORE INSERT row trigger seeing preceding rows inserted earlier in the same
    // multi-row statement.
    s.execute_sql(
        "DROP TRIGGER trg_after_row ON trig_t;
         DELETE FROM trig_log;
         CREATE TRIGGER trg_before_row BEFORE INSERT ON trig_t
         FOR EACH ROW EXECUTE FUNCTION log_nearest();
         INSERT INTO trig_t VALUES
         (10, '[10.1,0,0,0]'),
         (11, '[10.11,0,0,0]'),
         (12, '[10.111,0,0,0]')",
    )
    .unwrap();
    let before_rows = s
        .execute_sql("SELECT inserted_id, seen_nearest FROM trig_log ORDER BY inserted_id")
        .unwrap()
        .pop()
        .unwrap()
        .rows;
    let before_pairs: Vec<(i64, i64)> = before_rows
        .into_iter()
        .map(|r| {
            (
                r[0].as_i64().unwrap().unwrap(),
                r[1].as_i64().unwrap().unwrap(),
            )
        })
        .collect();
    assert_eq!(before_pairs, vec![(10, 1), (11, 10), (12, 11)]);

    // Statement-level trigger (uses HnswBatch, flushed before AFTER STATEMENT runs).
    s.execute_sql(
        "DROP TRIGGER trg_before_row ON trig_t;
         DELETE FROM trig_log;
         CREATE FUNCTION log_stmt_nearest() RETURNS TRIGGER AS $$
         DECLARE
             nearest_id INT;
         BEGIN
             SELECT id INTO nearest_id FROM trig_t ORDER BY emb <-> '[0,0,0,0]'::vector LIMIT 1;
             INSERT INTO trig_log VALUES (0, nearest_id);
             RETURN NULL;
         END;
         $$ LANGUAGE plpgsql;
         CREATE TRIGGER trg_after_stmt AFTER INSERT ON trig_t
         FOR EACH STATEMENT EXECUTE FUNCTION log_stmt_nearest();
         INSERT INTO trig_t VALUES (99, '[0.01,0,0,0]'), (98, '[0.5,0,0,0]')",
    )
    .unwrap();
    let stmt_seen = s
        .execute_sql("SELECT seen_nearest FROM trig_log")
        .unwrap()
        .pop()
        .unwrap()
        .rows[0][0]
        .as_i64()
        .unwrap()
        .unwrap();
    assert_eq!(stmt_seen, 99);
}

#[test]
fn hnsw_batch_cancel_honors_interrupt_without_leaking_state() {
    let (fixture, mut rng) = Fixture::with_vectors(VectorMetric::L2, 60, 4);
    let interrupt = Interrupt::default();
    interrupt.start(0, 0, 0, 0);
    let mut batch_hnsw = HnswBatch::new(0);
    for i in 0..10u64 {
        batch_hnsw
            .insert(
                &fixture.store,
                INDEX,
                VectorMetric::L2,
                &(500 + i).to_be_bytes(),
                &rng.vector(4),
                &interrupt,
            )
            .unwrap();
    }
    interrupt.cancel();
    let err = batch_hnsw
        .insert(
            &fixture.store,
            INDEX,
            VectorMetric::L2,
            &600u64.to_be_bytes(),
            &rng.vector(4),
            &interrupt,
        )
        .expect_err("expected cancel on insert");
    assert_eq!(err.sqlstate(), "57014");

    let mut wb = WriteBatch::new("main");
    let flush_err = batch_hnsw
        .flush_to_batch(&mut wb, &interrupt)
        .expect_err("expected cancel on flush");
    assert_eq!(flush_err.sqlstate(), "57014");
    assert!(wb.is_empty());
    interrupt.finish();

    // SQL-level mid-statement cancel during a large multi-row INSERT..SELECT leaves store untouched.
    let store = fresh_store();
    let mut s = Session::new(store.clone(), "main");
    s.execute_sql(
        "CREATE TABLE csql (id INT PRIMARY KEY, emb VECTOR(64));
         CREATE INDEX csql_idx ON csql USING hnsw (emb vector_l2_ops);
         CREATE TABLE csql_src (id INT PRIMARY KEY, emb VECTOR(64));",
    )
    .unwrap();
    let mut r = Random(888);
    let seed: Vec<String> = (1..=30)
        .map(|i| format!("({i}, '{}')", fmt_vec(&r.vector(64))))
        .collect();
    s.execute_sql(&format!("INSERT INTO csql VALUES {}", seed.join(", ")))
        .unwrap();
    for chunk in (100..2100usize).step_by(200) {
        let vals: Vec<String> = (chunk..chunk + 200)
            .map(|i| format!("({i}, '{}')", fmt_vec(&r.vector(64))))
            .collect();
        s.execute_sql(&format!("INSERT INTO csql_src VALUES {}", vals.join(", ")))
            .unwrap();
    }
    let before = all_vec_bytes(&store.read_branch("main").unwrap());

    s.execute_sql("SET statement_timeout = '5ms'").unwrap();
    let sql_err = s
        .execute_sql("INSERT INTO csql SELECT * FROM csql_src")
        .expect_err("expected statement_timeout cancel during multi-row HNSW insert");
    assert_eq!(sql_err.sqlstate(), "57014", "unexpected error: {sql_err}");
    let after = all_vec_bytes(&store.read_branch("main").unwrap());
    assert_eq!(after, before);
    let snap = store.read_branch("main").unwrap();
    let schema = load_table(&snap, "csql").unwrap().unwrap();
    assert_eq!(
        check_graph(&snap, (schema.id, schema.indexes[0].id)).len(),
        30
    );
}

#[test]
fn hnsw_batch_two_sessions_concurrent_multi_row_writes() {
    let store = fresh_store();
    let mut setup = Session::new(store.clone(), "main");
    setup
        .execute_sql(
            "CREATE TABLE ctb (id INT PRIMARY KEY, emb VECTOR(4));
             CREATE INDEX ctb_idx ON ctb USING hnsw (emb vector_l2_ops);",
        )
        .unwrap();
    let mut rng = Random(31337);
    let seed: Vec<String> = (1..=40)
        .map(|i| format!("({i}, '{}')", fmt_vec(&rng.vector(4))))
        .collect();
    setup
        .execute_sql(&format!("INSERT INTO ctb VALUES {}", seed.join(", ")))
        .unwrap();

    let barrier = Arc::new(std::sync::Barrier::new(2));
    let mut handles = Vec::new();
    for worker in 0..2usize {
        let st = store.clone();
        let b = Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            let mut s = Session::new(st, "main");
            let mut r = Random(5000 + worker as u64);
            b.wait();
            for round in 0..6usize {
                let base_id = 1000 + worker * 1000 + round * 20;
                let vals: Vec<String> = (0..10)
                    .map(|j| format!("({}, '{}')", base_id + j, fmt_vec(&r.vector(4))))
                    .collect();
                let ins_sql = format!("INSERT INTO ctb VALUES {}", vals.join(", "));
                let upd_vec = fmt_vec(&r.vector(4));
                let upd_sql = format!(
                    "UPDATE ctb SET emb = '{upd_vec}' WHERE id BETWEEN {} AND {}",
                    base_id,
                    base_id + 4
                );
                let del_sql = format!(
                    "DELETE FROM ctb WHERE id BETWEEN {} AND {}",
                    base_id + 8,
                    base_id + 9
                );
                let use_tx = round % 2 == 0;
                loop {
                    let res: SqlResult<()> = (|| {
                        if use_tx {
                            s.execute_sql("BEGIN")?;
                        }
                        s.execute_sql(&ins_sql)?;
                        s.execute_sql(&upd_sql)?;
                        s.execute_sql(&del_sql)?;
                        if use_tx {
                            s.execute_sql("COMMIT")?;
                        }
                        Ok(())
                    })();
                    match res {
                        Ok(()) => break,
                        Err(e) if e.sqlstate() == "40001" => {
                            if use_tx {
                                let _ = s.execute_sql("ROLLBACK");
                            }
                            continue;
                        }
                        Err(e) => panic!("unexpected error on worker {worker} round {round}: {e}"),
                    }
                }
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    // 40 seed + 2 workers * 6 rounds * (10 inserted - 2 deleted) = 136 rows.
    let count = setup
        .execute_sql("SELECT COUNT(*) FROM ctb")
        .unwrap()
        .pop()
        .unwrap()
        .rows[0][0]
        .as_i64()
        .unwrap()
        .unwrap();
    assert_eq!(count, 136);

    let snap = store.read_branch("main").unwrap();
    let schema = load_table(&snap, "ctb").unwrap().unwrap();
    let keys = check_graph(&snap, (schema.id, schema.indexes[0].id));
    assert_eq!(keys.len(), 136);
}

#[test]
fn hnsw_batch_memory_estimate_tracks_real_size() {
    let interrupt = Interrupt::default();
    let measure = |dim: usize| -> usize {
        let mut rng = Random(700 + dim as u64);
        let mut batch = HnswBatch::new(0);
        for i in 0..40u64 {
            batch
                .insert(
                    &EMPTY_VIEW,
                    INDEX,
                    VectorMetric::L2,
                    &i.to_be_bytes(),
                    &rng.vector(dim),
                    &interrupt,
                )
                .unwrap();
        }
        let bytes = batch.total_bytes();
        let mut wb = WriteBatch::new("main");
        batch.flush_to_batch(&mut wb, &interrupt).unwrap();
        assert_eq!(batch.total_bytes(), 0);
        assert!(batch.is_empty());
        bytes
    };

    let small = measure(4);
    let large = measure(256);
    // 40 nodes * (256 - 4) * 4 bytes = 40,320 extra bytes of vectors alone (allowing small link
    // capacity variance between the two random graphs).
    assert!(
        large >= small + 35_000,
        "expected real vector size scaling: small={small}, large={large}"
    );
}

#[test]
fn hnsw_batch_self_referencing_fk_cascade_matches_oracle() {
    let run = |use_oracle: bool| -> BTreeMap<Vec<u8>, Vec<u8>> {
        let store = fresh_store();
        let mut s = Session::new(store.clone(), "main");
        let exec = |s: &mut Session, sql: &str| {
            if use_oracle {
                with_graph_insert(|| s.execute_sql(sql).unwrap());
            } else {
                s.execute_sql(sql).unwrap();
            }
        };
        exec(
            &mut s,
            "CREATE TABLE tree (
                 id INT PRIMARY KEY,
                 parent_id INT REFERENCES tree(id) ON DELETE CASCADE,
                 emb VECTOR(4)
             );
             CREATE INDEX tree_idx ON tree USING hnsw (emb vector_l2_ops);",
        );
        exec(
            &mut s,
            "INSERT INTO tree VALUES
             (1, NULL, '[1,0,0,0]'),
             (2, NULL, '[2,0,0,0]'),
             (3, 1, '[1.1,0,0,0]'),
             (4, 1, '[1.2,0,0,0]'),
             (5, 2, '[2.1,0,0,0]'),
             (6, 3, '[1.11,0,0,0]'),
             (7, NULL, '[7,0,0,0]')",
        );
        exec(&mut s, "DELETE FROM tree WHERE id IN (1, 2)");
        let snap = store.read_branch("main").unwrap();
        let schema = load_table(&snap, "tree").unwrap().unwrap();
        assert_eq!(
            check_graph(&snap, (schema.id, schema.indexes[0].id)).len(),
            1
        );
        all_vec_bytes(&snap)
    };
    assert_eq!(run(false), run(true));
}

#[test]
fn hnsw_batch_tight_global_budget_spills_without_shedding_standard_or_oom_counters() {
    use crate::interrupt::BranchTier;
    use crate::memory::{GlobalMemoryBudget, QueryMemoryBudget};

    let run_case = |use_oracle: bool| -> BTreeMap<Vec<u8>, Vec<u8>> {
        let store = fresh_store();
        let mut setup = Session::new(store.clone(), "main");
        setup
            .execute_sql(
                "CREATE TABLE gbt (id INT PRIMARY KEY, emb VECTOR(16));
                 CREATE INDEX gbt_idx ON gbt USING hnsw (emb vector_l2_ops);
                 CREATE TABLE gbt_src (id INT PRIMARY KEY, emb VECTOR(16));
                 CREATE TABLE std_tbl (id INT PRIMARY KEY, label TEXT);",
            )
            .unwrap();
        let mut rng = Random(12345);
        for chunk in (1..=1000usize).step_by(200) {
            let vals: Vec<String> = (chunk..chunk + 200)
                .map(|i| format!("({i}, '{}')", fmt_vec(&rng.vector(16))))
                .collect();
            setup
                .execute_sql(&format!("INSERT INTO gbt_src VALUES {}", vals.join(", ")))
                .unwrap();
        }
        setup
            .execute_sql("INSERT INTO std_tbl VALUES (1, 'ok'), (2, 'alive')")
            .unwrap();

        // 1 MiB global budget: a running Standard query holds 400 KiB (within Standard's cap) and
        // another Protected query holds 320 KiB, leaving ~304 KiB headroom — enough for SELECT's
        // 1,000-row input (~180 KiB) while forcing HnswBatch to spill via `try_reserve_direct_no_oom`
        // without shedding the running Standard query or bumping OOM counters.
        let global = Arc::new(GlobalMemoryBudget::new(1024 * 1024));
        let std_active = QueryMemoryBudget::new(
            BranchTier::Standard,
            1024 * 1024,
            Some(Arc::clone(&global)),
            None,
        );
        let prot_other = QueryMemoryBudget::new(
            BranchTier::Protected,
            1024 * 1024,
            Some(Arc::clone(&global)),
            None,
        );
        let held_by_std = 400 * 1024u64;
        let held_by_prot = 320 * 1024u64;
        assert!(std_active.try_reserve_direct_no_oom(held_by_std));
        assert!(prot_other.try_reserve_direct_no_oom(held_by_prot));

        let mut prot = Session::new(store.clone(), "main").with_memory_budget(Arc::clone(&global));
        let mut std_sess = Session::new(store.clone(), "main")
            .with_limits(crate::interrupt::SessionLimits {
                tier: BranchTier::Standard,
                ..crate::interrupt::SessionLimits::unlimited()
            })
            .with_memory_budget(Arc::clone(&global));

        reset_hnsw_batch_spills();
        if use_oracle {
            with_graph_insert(|| {
                prot.execute_sql("INSERT INTO gbt SELECT id, emb FROM gbt_src")
                    .unwrap();
            });
        } else {
            prot.execute_sql("INSERT INTO gbt SELECT id, emb FROM gbt_src")
                .unwrap();
            assert!(
                hnsw_batch_spills() > 0,
                "expected HnswBatch spill under tight GlobalMemoryBudget"
            );
        }

        // The Standard query must not have been shed, and Standard session must still run cleanly.
        assert!(!std_active.is_shed(), "Standard query must not be shed");
        let std_rows = std_sess
            .execute_sql("SELECT COUNT(*) FROM std_tbl")
            .unwrap()
            .pop()
            .unwrap()
            .rows[0][0]
            .as_i64()
            .unwrap()
            .unwrap();
        assert_eq!(std_rows, 2);

        let stats = global.stats();
        assert_eq!(stats.oom_rejected_protected_total, 0);
        assert_eq!(stats.oom_rejected_standard_total, 0);
        assert_eq!(stats.standard_shed_total, 0);
        assert_eq!(
            stats.used_bytes,
            held_by_std + held_by_prot,
            "HnswBatch must release all reserved bytes after flush"
        );
        std_active.release_direct(held_by_std);
        prot_other.release_direct(held_by_prot);
        assert_eq!(global.stats().used_bytes, 0);

        let snap = store.read_branch("main").unwrap();
        let schema = load_table(&snap, "gbt").unwrap().unwrap();
        assert_eq!(
            check_graph(&snap, (schema.id, schema.indexes[0].id)).len(),
            1000
        );
        all_vec_bytes(&snap)
    };

    assert_eq!(run_case(false), run_case(true));
}

#[test]
fn hnsw_batch_high_dim_tiny_work_mem_falls_back_and_matches_oracle() {
    use crate::interrupt::BranchTier;
    use crate::memory::{GlobalMemoryBudget, QueryMemoryBudget};

    // (a) 1,536-dim vectors with `work_mem = '256kB'`: upfront bypass skips HnswBatch (zero
    // single-row spill thrashing) while preserving byte-exact parity with oracle.
    let run_1536 = |use_oracle: bool| -> BTreeMap<Vec<u8>, Vec<u8>> {
        let store = fresh_store();
        let mut s = Session::new(store.clone(), "main");
        let exec = |s: &mut Session, sql: &str| {
            if use_oracle {
                with_graph_insert(|| s.execute_sql(sql).unwrap());
            } else {
                s.execute_sql(sql).unwrap();
            }
        };
        exec(
            &mut s,
            "CREATE TABLE hi (id INT PRIMARY KEY, emb VECTOR(1536));
             CREATE INDEX hi_idx ON hi USING hnsw (emb vector_l2_ops);",
        );
        let mut rng = Random(1536);
        let seed: Vec<String> = (1..=12)
            .map(|i| format!("({i}, '{}'::vector)", fmt_vec(&rng.vector(1536))))
            .collect();
        exec(
            &mut s,
            &format!("INSERT INTO hi VALUES {}", seed.join(", ")),
        );

        exec(&mut s, "SET work_mem = '256kB'");
        reset_hnsw_batch_spills();
        let two: Vec<String> = (101..=102)
            .map(|i| format!("({i}, '{}'::vector)", fmt_vec(&rng.vector(1536))))
            .collect();
        exec(&mut s, &format!("INSERT INTO hi VALUES {}", two.join(", ")));
        if !use_oracle {
            assert_eq!(
                hnsw_batch_spills(),
                0,
                "1536-dim at 256kB must bypass HnswBatch upfront"
            );
        }
        let ten: Vec<String> = (201..=210)
            .map(|i| format!("({i}, '{}'::vector)", fmt_vec(&rng.vector(1536))))
            .collect();
        exec(&mut s, &format!("INSERT INTO hi VALUES {}", ten.join(", ")));
        if !use_oracle {
            assert_eq!(hnsw_batch_spills(), 0);
        }
        let snap = store.read_branch("main").unwrap();
        let schema = load_table(&snap, "hi").unwrap().unwrap();
        assert_eq!(
            check_graph(&snap, (schema.id, schema.indexes[0].id)).len(),
            24
        );
        all_vec_bytes(&snap)
    };
    assert_eq!(run_1536(false), run_1536(true));

    // (b) Runtime single-row spill fallback: tight GlobalMemoryBudget forces single-row spills on
    // rows 1 and 2, then disables HnswBatch for the rest of the 20-row INSERT (so spills == 2).
    let run_thrash = |use_oracle: bool| -> BTreeMap<Vec<u8>, Vec<u8>> {
        let store = fresh_store();
        let mut setup = Session::new(store.clone(), "main");
        setup
            .execute_sql(
                "CREATE TABLE thr (id INT PRIMARY KEY, emb VECTOR(32));
                 CREATE INDEX thr_idx ON thr USING hnsw (emb vector_l2_ops);",
            )
            .unwrap();
        let mut rng = Random(3232);
        let seed: Vec<String> = (1..=80)
            .map(|i| format!("({i}, '{}'::vector)", fmt_vec(&rng.vector(32))))
            .collect();
        setup
            .execute_sql(&format!("INSERT INTO thr VALUES {}", seed.join(", ")))
            .unwrap();

        let global = Arc::new(GlobalMemoryBudget::new(256 * 1024));
        let std_active = QueryMemoryBudget::new(
            BranchTier::Standard,
            256 * 1024,
            Some(Arc::clone(&global)),
            None,
        );
        let prot_other = QueryMemoryBudget::new(
            BranchTier::Protected,
            256 * 1024,
            Some(Arc::clone(&global)),
            None,
        );
        // Leave only 16 KiB headroom: fits the 20-row VALUES list (~5 KiB) while failing
        // `try_sync_reservation()` on every single HnswBatch row.
        let held_std = 96 * 1024u64;
        let held_prot = 144 * 1024u64;
        assert!(std_active.try_reserve_direct_no_oom(held_std));
        assert!(prot_other.try_reserve_direct_no_oom(held_prot));

        let mut s = Session::new(store.clone(), "main").with_memory_budget(Arc::clone(&global));
        let batch_vals: Vec<String> = (101..=120)
            .map(|i| format!("({i}, '{}'::vector)", fmt_vec(&rng.vector(32))))
            .collect();
        let sql = format!("INSERT INTO thr VALUES {}", batch_vals.join(", "));
        reset_hnsw_batch_spills();
        if use_oracle {
            with_graph_insert(|| s.execute_sql(&sql).unwrap());
        } else {
            s.execute_sql(&sql).unwrap();
            assert_eq!(
                hnsw_batch_spills(),
                usize::from(MAX_CONSECUTIVE_SINGLE_ROW_SPILLS),
                "expected fallback after {MAX_CONSECUTIVE_SINGLE_ROW_SPILLS} consecutive 1-row spills"
            );
        }
        assert!(!std_active.is_shed());
        let stats = global.stats();
        assert_eq!(stats.oom_rejected_protected_total, 0);
        assert_eq!(stats.standard_shed_total, 0);
        std_active.release_direct(held_std);
        prot_other.release_direct(held_prot);
        assert_eq!(global.stats().used_bytes, 0);

        let snap = store.read_branch("main").unwrap();
        let schema = load_table(&snap, "thr").unwrap().unwrap();
        assert_eq!(
            check_graph(&snap, (schema.id, schema.indexes[0].id)).len(),
            100
        );
        all_vec_bytes(&snap)
    };
    assert_eq!(run_thrash(false), run_thrash(true));
}

/// Runs `steps` seeded random DML statements (1-50 rows each, covering INSERT, INSERT..SELECT,
/// COPY, UPDATE, DELETE, ON CONFLICT DO UPDATE, MERGE, random mid-statement errors, savepoints
/// with rollback, tiny/default work_mem, NULL/duplicate/tie vectors, and 1 + 2 HNSW indexes) on
/// both the batched path and the non-batched oracle, comparing every `PREFIX_VEC` byte after every
/// top-level statement.
fn run_random_hnsw_parity(seed: u64, steps: usize) {
    let store_b = fresh_store();
    let store_o = fresh_store();
    let mut sb = Session::new(store_b.clone(), "main");
    let mut so = Session::new(store_o.clone(), "main");

    let ddl = "CREATE TABLE rt1 (id INT PRIMARY KEY, val INT CHECK (val >= 0), emb VECTOR(4));
               CREATE INDEX rt1_idx ON rt1 USING hnsw (emb vector_l2_ops);
               CREATE TABLE rt2 (id INT PRIMARY KEY, val INT CHECK (val >= 0), e1 VECTOR(4), e2 VECTOR(4));
               CREATE INDEX rt2_i1 ON rt2 USING hnsw (e1 vector_l2_ops);
               CREATE INDEX rt2_i2 ON rt2 USING hnsw (e2 vector_cosine_ops);
               CREATE TABLE stg1 (id INT PRIMARY KEY, val INT, emb VECTOR(4));
               CREATE TABLE stg2 (id INT PRIMARY KEY, val INT, e1 VECTOR(4), e2 VECTOR(4));";
    sb.execute_sql(ddl).unwrap();
    with_graph_insert(|| so.execute_sql(ddl).unwrap());

    let mut rng = Random(seed);
    let mut next_id: i64 = 1;
    let mut in_tx = false;
    let mut has_sp = false;
    let dup_vecs = [
        "'[0.5,0.5,0.5,0.5]'::vector",
        "'[1,0,0,0]'::vector",
        "'[-1,0,0,0]'::vector",
    ];
    let rand_vec_sql = |rng: &mut Random| -> String {
        match rng.below(10) {
            0 => "NULL".to_string(),
            1 => dup_vecs[rng.below(dup_vecs.len())].to_string(),
            _ => format!("'{}'::vector", fmt_vec(&rng.vector(4))),
        }
    };
    let rand_vec_copy = |rng: &mut Random| -> String {
        match rng.below(8) {
            0 => "\\N".to_string(),
            1 => "[0.5,0.5,0.5,0.5]".to_string(),
            _ => fmt_vec(&rng.vector(4)),
        }
    };

    let exec_both = |sb: &mut Session, so: &mut Session, sql: &str, step: usize| {
        let rb = sb.execute_sql(sql);
        let ro = with_graph_insert(|| so.execute_sql(sql));
        match (&rb, &ro) {
            (Ok(_), Ok(_)) => {}
            (Err(eb), Err(eo)) => {
                assert_eq!(
                    eb.sqlstate(),
                    eo.sqlstate(),
                    "seed={seed} step={step}: sqlstate mismatch: batched={eb} oracle={eo}"
                );
            }
            _ => panic!("seed={seed} step={step}: outcome mismatch: batched={rb:?} oracle={ro:?}"),
        }
    };

    for step in 0..steps {
        // Occasionally toggle work_mem between tiny spill threshold and default.
        if step % 17 == 0 {
            let wm_sql = match rng.below(3) {
                0 => "SET work_mem = '256kB'",
                1 => "SET work_mem = '512kB'",
                _ => "RESET work_mem",
            };
            exec_both(&mut sb, &mut so, wm_sql, step);
        }

        // Occasionally manage transactions and savepoints.
        if !in_tx && rng.below(12) == 0 {
            exec_both(&mut sb, &mut so, "BEGIN", step);
            in_tx = true;
            has_sp = false;
            continue;
        }
        if in_tx && !has_sp && rng.below(3) == 0 {
            exec_both(&mut sb, &mut so, "SAVEPOINT sp1", step);
            has_sp = true;
            continue;
        }
        if in_tx && rng.below(4) == 0 {
            if has_sp && rng.below(2) == 0 {
                exec_both(&mut sb, &mut so, "ROLLBACK TO SAVEPOINT sp1", step);
                has_sp = false;
            } else if rng.below(3) == 0 {
                exec_both(&mut sb, &mut so, "ROLLBACK", step);
                in_tx = false;
                has_sp = false;
            } else {
                exec_both(&mut sb, &mut so, "COMMIT", step);
                in_tx = false;
                has_sp = false;
            }
            if !in_tx {
                assert_eq!(
                    all_vec_bytes(&store_b.read_branch("main").unwrap()),
                    all_vec_bytes(&store_o.read_branch("main").unwrap()),
                    "seed={seed} step={step} (post-tx)"
                );
            }
            continue;
        }

        let use_two = rng.below(2) == 1;
        let nrows = if rng.below(6) == 0 {
            20 + rng.below(31)
        } else {
            1 + rng.below(10)
        };
        let inject_err = rng.below(9) == 0;
        let err_at = if inject_err {
            rng.below(nrows)
        } else {
            usize::MAX
        };

        match rng.below(7) {
            // 0: Multi-row INSERT (with optional CHECK or PK error in a random row).
            0 => {
                let start_id = next_id;
                let mut vals = Vec::with_capacity(nrows);
                for i in 0..nrows {
                    let mut id = next_id;
                    next_id += 1;
                    let mut val = (i as i64) + 1;
                    if i == err_at {
                        if rng.below(2) == 0 {
                            val = -1; // CHECK violation
                        } else if i > 0 {
                            id = start_id; // PK collision within same statement
                        } else {
                            val = -1;
                        }
                    }
                    if use_two {
                        vals.push(format!(
                            "({id}, {val}, {}, {})",
                            rand_vec_sql(&mut rng),
                            rand_vec_sql(&mut rng)
                        ));
                    } else {
                        vals.push(format!("({id}, {val}, {})", rand_vec_sql(&mut rng)));
                    }
                }
                let tbl = if use_two { "rt2" } else { "rt1" };
                let sql = format!("INSERT INTO {tbl} VALUES {}", vals.join(", "));
                exec_both(&mut sb, &mut so, &sql, step);
            }
            // 1: INSERT .. SELECT via staging table.
            1 => {
                let n = 1 + rng.below(10);
                let stg = if use_two { "stg2" } else { "stg1" };
                let tbl = if use_two { "rt2" } else { "rt1" };
                exec_both(&mut sb, &mut so, &format!("DELETE FROM {stg}"), step);
                let mut vals = Vec::with_capacity(n);
                for i in 0..n {
                    let id = next_id;
                    next_id += 1;
                    let val = if inject_err && i == err_at % n {
                        -1
                    } else {
                        i as i64
                    };
                    if use_two {
                        vals.push(format!(
                            "({id}, {val}, {}, {})",
                            rand_vec_sql(&mut rng),
                            rand_vec_sql(&mut rng)
                        ));
                    } else {
                        vals.push(format!("({id}, {val}, {})", rand_vec_sql(&mut rng)));
                    }
                }
                exec_both(
                    &mut sb,
                    &mut so,
                    &format!("INSERT INTO {stg} VALUES {}", vals.join(", ")),
                    step,
                );
                exec_both(
                    &mut sb,
                    &mut so,
                    &format!("INSERT INTO {tbl} SELECT * FROM {stg} ORDER BY id"),
                    step,
                );
            }
            // 2: COPY FROM STDIN (not allowed to fail mid-tx differently; test clean + NULLs).
            2 => {
                let n = 1 + rng.below(10);
                let tbl = if use_two { "rt2" } else { "rt1" };
                let mut data = String::new();
                for i in 0..n {
                    let id = next_id;
                    next_id += 1;
                    if use_two {
                        data.push_str(&format!(
                            "{id}\t{i}\t{}\t{}\n",
                            rand_vec_copy(&mut rng),
                            rand_vec_copy(&mut rng)
                        ));
                    } else {
                        data.push_str(&format!("{id}\t{i}\t{}\n", rand_vec_copy(&mut rng)));
                    }
                }
                let rb = sb.exec_copy_from_text(tbl, None, '\t', &data);
                let ro = with_graph_insert(|| so.exec_copy_from_text(tbl, None, '\t', &data));
                assert_eq!(rb.is_ok(), ro.is_ok(), "seed={seed} step={step} copy");
            }
            // 3: Multi-row UPDATE (vector, NULL, non-vector, or CHECK error).
            3 => {
                let span = (next_id.max(2) - 1) as usize;
                let lo = 1 + rng.below(span) as i64;
                let hi = lo + (1 + rng.below(35)) as i64;
                let sql = if use_two {
                    match rng.below(4) {
                        0 => format!(
                            "UPDATE rt2 SET e1 = {} WHERE id BETWEEN {lo} AND {hi}",
                            rand_vec_sql(&mut rng)
                        ),
                        1 => format!(
                            "UPDATE rt2 SET e1 = {}, e2 = {} WHERE id BETWEEN {lo} AND {hi}",
                            rand_vec_sql(&mut rng),
                            rand_vec_sql(&mut rng)
                        ),
                        2 => format!("UPDATE rt2 SET val = val + 1 WHERE id BETWEEN {lo} AND {hi}"),
                        _ => format!(
                            "UPDATE rt2 SET val = CASE WHEN id = {lo} THEN -1 ELSE val + 1 END, e1 = {} WHERE id BETWEEN {lo} AND {hi}",
                            rand_vec_sql(&mut rng)
                        ),
                    }
                } else {
                    match rng.below(4) {
                        0 => format!(
                            "UPDATE rt1 SET emb = {} WHERE id BETWEEN {lo} AND {hi}",
                            rand_vec_sql(&mut rng)
                        ),
                        1 => format!("UPDATE rt1 SET emb = NULL WHERE id BETWEEN {lo} AND {hi}"),
                        2 => format!("UPDATE rt1 SET val = val + 1 WHERE id BETWEEN {lo} AND {hi}"),
                        _ => format!(
                            "UPDATE rt1 SET val = CASE WHEN id = {lo} THEN -1 ELSE val + 1 END, emb = {} WHERE id BETWEEN {lo} AND {hi}",
                            rand_vec_sql(&mut rng)
                        ),
                    }
                };
                exec_both(&mut sb, &mut so, &sql, step);
            }
            // 4: Multi-row DELETE.
            4 => {
                let span = (next_id.max(2) - 1) as usize;
                let lo = 1 + rng.below(span) as i64;
                let hi = lo + (1 + rng.below(45)) as i64;
                let tbl = if use_two { "rt2" } else { "rt1" };
                exec_both(
                    &mut sb,
                    &mut so,
                    &format!("DELETE FROM {tbl} WHERE id BETWEEN {lo} AND {hi}"),
                    step,
                );
            }
            // 5: ON CONFLICT DO UPDATE (including occasional same-statement duplicate -> 21000).
            5 => {
                let n = 2 + rng.below(10);
                let mut used_ids: Vec<i64> = Vec::with_capacity(n);
                let mut vals = Vec::with_capacity(n);
                let span = (next_id.max(2) - 1) as usize;
                for i in 0..n {
                    let id = if inject_err && i == n - 1 && !used_ids.is_empty() {
                        used_ids[0] // same-statement duplicate -> 21000
                    } else if rng.below(2) == 0 && span > 0 {
                        let cand = 1 + rng.below(span) as i64;
                        if used_ids.contains(&cand) {
                            let fresh = next_id;
                            next_id += 1;
                            fresh
                        } else {
                            cand
                        }
                    } else {
                        let fresh = next_id;
                        next_id += 1;
                        fresh
                    };
                    used_ids.push(id);
                    if use_two {
                        vals.push(format!(
                            "({id}, {i}, {}, {})",
                            rand_vec_sql(&mut rng),
                            rand_vec_sql(&mut rng)
                        ));
                    } else {
                        vals.push(format!("({id}, {i}, {})", rand_vec_sql(&mut rng)));
                    }
                }
                let sql = if use_two {
                    format!(
                        "INSERT INTO rt2 VALUES {} ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val, e1 = EXCLUDED.e1, e2 = EXCLUDED.e2",
                        vals.join(", ")
                    )
                } else {
                    format!(
                        "INSERT INTO rt1 VALUES {} ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val, emb = EXCLUDED.emb",
                        vals.join(", ")
                    )
                };
                exec_both(&mut sb, &mut so, &sql, step);
            }
            // 6: MERGE (updates, deletes, inserts).
            _ => {
                let n = 2 + rng.below(10);
                let mut used_ids: Vec<i64> = Vec::with_capacity(n);
                let mut src = Vec::with_capacity(n);
                let span = (next_id.max(2) - 1) as usize;
                for i in 0..n {
                    let id = if rng.below(2) == 0 && span > 0 {
                        let cand = 1 + rng.below(span) as i64;
                        if used_ids.contains(&cand) {
                            let fresh = next_id;
                            next_id += 1;
                            fresh
                        } else {
                            cand
                        }
                    } else {
                        let fresh = next_id;
                        next_id += 1;
                        fresh
                    };
                    used_ids.push(id);
                    let op = match rng.below(3) {
                        0 => "del",
                        _ => "upd",
                    };
                    if use_two {
                        src.push(format!(
                            "({id}, {i}, {}, {}, '{op}')",
                            rand_vec_sql(&mut rng),
                            rand_vec_sql(&mut rng)
                        ));
                    } else {
                        src.push(format!("({id}, {i}, {}, '{op}')", rand_vec_sql(&mut rng)));
                    }
                }
                let sql = if use_two {
                    format!(
                        "MERGE INTO rt2 AS t USING (VALUES {}) AS s(id, val, e1, e2, op) ON t.id = s.id \
                         WHEN MATCHED AND s.op = 'del' THEN DELETE \
                         WHEN MATCHED THEN UPDATE SET val = s.val, e1 = s.e1, e2 = s.e2 \
                         WHEN NOT MATCHED THEN INSERT (id, val, e1, e2) VALUES (s.id, s.val, s.e1, s.e2)",
                        src.join(", ")
                    )
                } else {
                    format!(
                        "MERGE INTO rt1 AS t USING (VALUES {}) AS s(id, val, emb, op) ON t.id = s.id \
                         WHEN MATCHED AND s.op = 'del' THEN DELETE \
                         WHEN MATCHED THEN UPDATE SET val = s.val, emb = s.emb \
                         WHEN NOT MATCHED THEN INSERT (id, val, emb) VALUES (s.id, s.val, s.emb)",
                        src.join(", ")
                    )
                };
                exec_both(&mut sb, &mut so, &sql, step);
            }
        }

        if in_tx {
            // If an error aborted the transaction, roll back both cleanly so next steps continue.
            if sb.execute_sql("SELECT 1").is_err() {
                exec_both(&mut sb, &mut so, "ROLLBACK", step);
                in_tx = false;
                has_sp = false;
            }
        }

        if !in_tx {
            let vb = all_vec_bytes(&store_b.read_branch("main").unwrap());
            let vo = all_vec_bytes(&store_o.read_branch("main").unwrap());
            assert_eq!(
                vb, vo,
                "PREFIX_VEC byte mismatch at seed={seed} step={step}"
            );
        }
    }

    if in_tx {
        exec_both(&mut sb, &mut so, "COMMIT", steps);
    }
    let snap_b = store_b.read_branch("main").unwrap();
    let snap_o = store_o.read_branch("main").unwrap();
    assert_eq!(all_vec_bytes(&snap_b), all_vec_bytes(&snap_o));
    for tbl in ["rt1", "rt2"] {
        let schema = load_table(&snap_b, tbl).unwrap().unwrap();
        for idx in &schema.indexes {
            check_graph(&snap_b, (schema.id, idx.id));
        }
    }
}

#[test]
fn hnsw_batch_seeded_random_dml_matches_oracle_bytes() {
    for seed in [101u64, 2026, 99991] {
        run_random_hnsw_parity(seed, 100);
    }
}

#[test]
#[ignore]
fn hnsw_batch_seeded_random_dml_5000_stress() {
    for seed in 1u64..=50 {
        run_random_hnsw_parity(10_000 + seed * 37, 110);
    }
}

#[test]
fn hnsw_insert_fast_reuses_search_candidates_and_matches_oracle_across_dims() {
    let interrupt = Interrupt::default();
    for (dim, base_n, add_n, metric) in [
        (4usize, 180usize, 20usize, VectorMetric::L2),
        (128, 120, 10, VectorMetric::Cosine),
        (768, 40, 4, VectorMetric::InnerProduct),
        (1536, 30, 3, VectorMetric::L2),
    ] {
        let (mut fast_fix, mut rng) = Fixture::with_vectors(metric, base_n, dim);
        let mut oracle_store = fast_fix.store.clone();
        fast_fix.store.reads.set(0);
        oracle_store.reads.set(0);
        for i in 0..add_n {
            let v = rng.vector(dim);
            let k = key(base_n + i);
            let mut b_fast = WriteBatch::new("main");
            hnsw_insert(
                &fast_fix.store,
                &mut b_fast,
                INDEX,
                metric,
                &k,
                &v,
                &interrupt,
            )
            .unwrap();
            fast_fix.store.apply(b_fast);

            let mut b_oracle = WriteBatch::new("main");
            FORCE_GRAPH_HNSW_INSERT.set(true);
            let res = hnsw_insert(
                &oracle_store,
                &mut b_oracle,
                INDEX,
                metric,
                &k,
                &v,
                &interrupt,
            );
            FORCE_GRAPH_HNSW_INSERT.set(false);
            res.unwrap();
            oracle_store.apply(b_oracle);

            assert_eq!(
                fast_fix.store.entries, oracle_store.entries,
                "PREFIX_VEC mismatch dim={dim} metric={metric:?} step={i}"
            );
        }
        // Also verify HnswSearch zero-copy parity against Graph oracle.
        for q_i in 0..5 {
            let q = rng.vector(dim);
            let got = hnsw_search(
                &fast_fix.store,
                INDEX.0,
                INDEX.1,
                &q,
                10,
                metric,
                &interrupt,
            )
            .unwrap();
            FORCE_GRAPH_HNSW_SEARCH.set(true);
            let want = hnsw_search(
                &fast_fix.store,
                INDEX.0,
                INDEX.1,
                &q,
                10,
                metric,
                &interrupt,
            );
            FORCE_GRAPH_HNSW_SEARCH.set(false);
            assert_nearest_eq(&got, &want.unwrap(), &format!("dim={dim} q={q_i}"));
        }
    }
}

#[test]
fn hnsw_search_and_insert_handle_inline_and_heap_keys_identically() {
    let interrupt = Interrupt::default();
    let mut store_fast = Memory::default();
    let mut store_oracle = Memory::default();
    let mut rng = Random(0x5eed_cafe_1234_5678);
    let dim = 16;

    // Mix short keys (<= 22 B, InlineKey::Inline) and long keys (> 22 B, InlineKey::Heap).
    for i in 0..160usize {
        let k = if i % 2 == 0 {
            key(i)
        } else {
            format!("long-primary-key-exceeding-22-bytes-{i:06}").into_bytes()
        };
        let v = rng.vector(dim);
        let mut bf = WriteBatch::new("main");
        hnsw_insert(
            &store_fast,
            &mut bf,
            INDEX,
            VectorMetric::L2,
            &k,
            &v,
            &interrupt,
        )
        .unwrap();
        store_fast.apply(bf);

        let mut bo = WriteBatch::new("main");
        FORCE_GRAPH_HNSW_INSERT.set(true);
        let res = hnsw_insert(
            &store_oracle,
            &mut bo,
            INDEX,
            VectorMetric::L2,
            &k,
            &v,
            &interrupt,
        );
        FORCE_GRAPH_HNSW_INSERT.set(false);
        res.unwrap();
        store_oracle.apply(bo);
    }
    assert_eq!(store_fast.entries, store_oracle.entries);

    for q_i in 0..10 {
        let q = rng.vector(dim);
        let got = hnsw_search(
            &store_fast,
            INDEX.0,
            INDEX.1,
            &q,
            10,
            VectorMetric::L2,
            &interrupt,
        )
        .unwrap();
        FORCE_GRAPH_HNSW_SEARCH.set(true);
        let want = hnsw_search(
            &store_fast,
            INDEX.0,
            INDEX.1,
            &q,
            10,
            VectorMetric::L2,
            &interrupt,
        );
        FORCE_GRAPH_HNSW_SEARCH.set(false);
        assert_nearest_eq(&got, &want.unwrap(), &format!("mixed-keys q={q_i}"));
    }
}

#[test]
#[ignore]
fn hnsw_delete_variants_recall_and_churn_report() {
    let interrupt = Interrupt::default();
    let n = 2_000usize;
    let dim = 128usize;
    let n_queries = 80usize;
    let k = 10usize;
    let metric = VectorMetric::L2;

    let mut rng = Random(0x0042_cafe_dead_beef);
    let base_vecs: Vec<Vec<f32>> = (0..n).map(|_| rng.vector(dim)).collect();
    let queries: Vec<Vec<f32>> = (0..n_queries).map(|_| rng.vector(dim)).collect();

    // Build baseline 2,000 x 128d index once via HnswBuilder.
    let mut base_store = Memory::default();
    let mut builder = HnswBuilder::new(INDEX, metric, &interrupt);
    for (i, v) in base_vecs.iter().enumerate() {
        builder.insert(&key(i), v).unwrap();
    }
    let mut wb = WriteBatch::new("main");
    builder.finish(&mut wb).unwrap();
    base_store.apply(wb);

    let eval_recall = |store: &Memory, live: &BTreeMap<Vec<u8>, Vec<f32>>| -> (f64, f64, usize) {
        let mut hits = 0usize;
        let mut total_reads = 0usize;
        let mut short_results = 0usize;
        for q in &queries {
            store.reads.set(0);
            let got = hnsw_search(store, INDEX.0, INDEX.1, q, k, metric, &interrupt).unwrap();
            total_reads += store.reads.get();
            if got.len() < k.min(live.len()) {
                short_results += 1;
            }
            let mut truth: Vec<(f64, &[u8])> = live
                .iter()
                .map(|(rk, v)| (vector_distance(q, v, metric).unwrap(), rk.as_slice()))
                .collect();
            truth.sort_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(b.1)));
            let top_k: BTreeSet<&[u8]> = truth.into_iter().take(k).map(|(_, rk)| rk).collect();
            hits += got
                .iter()
                .filter(|(rk, _)| top_k.contains(rk.as_slice()))
                .count();
        }
        (
            hits as f64 / (n_queries * k) as f64,
            total_reads as f64 / n_queries as f64,
            short_results,
        )
    };

    let mut base_live: BTreeMap<Vec<u8>, Vec<f32>> = BTreeMap::new();
    for (i, v) in base_vecs.iter().enumerate() {
        base_live.insert(key(i), v.clone());
    }
    let (r0, reads0, _) = eval_recall(&base_store, &base_live);
    println!("BASE 2000x128d: recall@10={r0:.4} avg_kv_reads/query={reads0:.1}");

    // Deterministic random order & clustered order (sorted by distance to vector 0).
    let mut rand_ids: Vec<usize> = (0..n).collect();
    for i in (1..n).rev() {
        let j = rng.below(i + 1);
        rand_ids.swap(i, j);
    }
    let center = &base_vecs[0];
    let mut clust_ids: Vec<usize> = (0..n).collect();
    clust_ids.sort_by(|&a, &b| {
        let da = vector_distance(center, &base_vecs[a], metric).unwrap();
        let db = vector_distance(center, &base_vecs[b], metric).unwrap();
        da.total_cmp(&db)
    });

    for mode in [
        HnswDeleteMode::Eager,
        HnswDeleteMode::NoShrink,
        HnswDeleteMode::Lazy,
    ] {
        TEST_DELETE_MODE.set(Some(mode));
        println!("\n=== MODE {mode:?} ===");

        for (label, order) in [("random", &rand_ids), ("clustered", &clust_ids)] {
            let mut store = base_store.clone();
            let mut live = base_live.clone();
            let mut deleted_so_far = 0usize;
            let mut del_reads = 0usize;
            let mut del_bytes = 0usize;
            let mut del_ops = 0usize;
            for pct in [1usize, 10, 30, 50] {
                let target = n * pct / 100;
                let batch_ids = &order[deleted_so_far..target];
                store.reads.set(0);
                let mut hbatch = HnswBatch::new(0);
                for &id in batch_ids {
                    let rk = key(id);
                    hbatch
                        .delete_ex(&store, INDEX.0, INDEX.1, &rk, false, &interrupt)
                        .unwrap();
                    live.remove(&rk);
                }
                let mut wb = WriteBatch::new("main");
                hbatch.flush_to_batch(&mut wb, &interrupt).unwrap();
                del_reads += store.reads.get();
                for op in wb.ops() {
                    del_ops += 1;
                    match op {
                        KvOp::Put { key, value } => del_bytes += key.len() + value.len(),
                        KvOp::Delete { key } => del_bytes += key.len(),
                        _ => {}
                    }
                }
                store.apply(wb);
                deleted_so_far = target;
                let (rec, qreads, shorts) = eval_recall(&store, &live);
                println!(
                    "  {label:9} {pct:2}% del: recall@10={rec:.4} q_reads={qreads:5.1} short={shorts} | del_reads/row={:.1} del_B/row={:.0} del_ops/row={:.1}",
                    del_reads as f64 / deleted_so_far as f64,
                    del_bytes as f64 / deleted_so_far as f64,
                    del_ops as f64 / deleted_so_far as f64,
                );
            }
        }

        // 10 rounds of (delete 10% + insert 10%) without VACUUM.
        let mut store = base_store.clone();
        let mut live = base_live.clone();
        let mut live_ids: Vec<usize> = (0..n).collect();
        let mut next_id = n;
        let mut churn_rng = Random(0x9876_5432_10ab_cdef);
        for round in 1..=10usize {
            let del_n = live_ids.len() / 10;
            let mut hbatch = HnswBatch::new(0);
            for _ in 0..del_n {
                let idx = churn_rng.below(live_ids.len());
                let id = live_ids.swap_remove(idx);
                let rk = key(id);
                hbatch
                    .delete_ex(&store, INDEX.0, INDEX.1, &rk, false, &interrupt)
                    .unwrap();
                live.remove(&rk);
            }
            let mut wb = WriteBatch::new("main");
            hbatch.flush_to_batch(&mut wb, &interrupt).unwrap();
            store.apply(wb);

            let mut hbatch = HnswBatch::new(0);
            for _ in 0..del_n {
                let id = next_id;
                next_id += 1;
                let rk = key(id);
                let v = churn_rng.vector(dim);
                hbatch
                    .insert(&store, INDEX, metric, &rk, &v, &interrupt)
                    .unwrap();
                live.insert(rk, v);
                live_ids.push(id);
            }
            let mut wb = WriteBatch::new("main");
            hbatch.flush_to_batch(&mut wb, &interrupt).unwrap();
            store.apply(wb);

            if matches!(round, 1 | 5 | 10) {
                let (rec, qreads, shorts) = eval_recall(&store, &live);
                println!(
                    "  churn r{round:2} (10% del+ins): recall@10={rec:.4} q_reads={qreads:5.1} short={shorts}"
                );
            }
        }
    }
    TEST_DELETE_MODE.set(None);
}
