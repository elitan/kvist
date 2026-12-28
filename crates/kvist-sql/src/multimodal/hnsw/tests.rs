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
