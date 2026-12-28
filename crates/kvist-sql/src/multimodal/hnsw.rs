//! HNSW approximate nearest-neighbor index, stored as one entry per vector plus a header.
//!
//! Two invariants keep the graph searchable after any mix of inserts and deletes:
//!
//! * **Links are mutual.** If `a` lists `b` on a layer, `b` lists `a` there. A deleted vector's
//!   own links therefore name everything that points at it, so nothing is left dangling.
//! * **Every layer stays connected.** A link is only dropped when its two ends share a neighbor,
//!   and the neighbors of a deleted vector are linked to each other.
//!
//! A vector also never keeps more than `MAX_LINKS` links, however many others are nearest to it.
//!
//! Indexes written before these rules may break both. Searches skip links to missing vectors, and
//! fall back to comparing every vector when a graph yields too few.

use std::cmp::{Ordering, Reverse};
use std::collections::{BTreeSet, BinaryHeap, HashMap, HashSet};
use std::rc::Rc;

use kvist_store::WriteBatch;

use super::{BatchOverlayView, VectorMetric, vector_distance};
use crate::catalog::{KvView, PREFIX_VEC};
use crate::error::{SqlError, SqlResult};
use crate::interrupt::Interrupt;
use crate::types::MAX_VECTOR_DIM;

/// Links a new vector gets on each layer.
const M: usize = 16;
/// Links a vector keeps on each layer. A new one always has room to take over a link from each
/// neighbor that it fills up.
const MAX_LINKS: usize = 2 * M;
/// Candidates considered when linking a new vector.
const EF_CONSTRUCTION: usize = 64;
const MAX_LEVEL: usize = 4;

/// Row keys with their distances, nearest first.
pub type Nearest = Vec<(Vec<u8>, f64)>;

type NodeId = usize;
type FastMap<K, V> = HashMap<K, V, foldhash::fast::RandomState>;
type FastSet<K> = HashSet<K, foldhash::fast::RandomState>;
type GraphChanges = Vec<(Vec<u8>, Option<Vec<u8>>)>;

enum NodeLinks {
    /// Validated raw link bytes `[count: u16, (len: u16, key)...]` for `layer_count` layers.
    /// Avoids interning untouched neighbor keys into `Graph::ids` on read-only nodes.
    Raw {
        layer_count: usize,
        bytes: Vec<u8>,
    },
    Decoded(Vec<Vec<NodeId>>),
}

impl NodeLinks {
    fn layer_count(&self) -> usize {
        match self {
            Self::Raw { layer_count, .. } => *layer_count,
            Self::Decoded(layers) => layers.len(),
        }
    }

    fn link_count(&self, layer: usize) -> usize {
        match self {
            Self::Raw { layer_count, bytes } => raw_layer_len(bytes, *layer_count, layer),
            Self::Decoded(layers) => layers.get(layer).map_or(0, Vec::len),
        }
    }
}

fn raw_layer_start(bytes: &[u8], layer_count: usize, target_layer: usize) -> Option<usize> {
    if target_layer >= layer_count {
        return None;
    }
    if target_layer == 0 {
        return Some(0);
    }
    let mut off = 0usize;
    for _ in 0..target_layer {
        let count = usize::from(u16::from_le_bytes([bytes[off], bytes[off + 1]]));
        off += 2;
        for _ in 0..count {
            let len = usize::from(u16::from_le_bytes([bytes[off], bytes[off + 1]]));
            off += 2 + len;
        }
    }
    Some(off)
}

fn raw_layer_span(bytes: &[u8], layer_count: usize, target_layer: usize) -> Option<(usize, usize)> {
    let start = raw_layer_start(bytes, layer_count, target_layer)?;
    let count = usize::from(u16::from_le_bytes([bytes[start], bytes[start + 1]]));
    let mut off = start + 2;
    for _ in 0..count {
        let len = usize::from(u16::from_le_bytes([bytes[off], bytes[off + 1]]));
        off += 2 + len;
    }
    Some((start, off))
}

fn raw_layer_len(bytes: &[u8], layer_count: usize, target_layer: usize) -> usize {
    let Some(start) = raw_layer_start(bytes, layer_count, target_layer) else {
        return 0;
    };
    usize::from(u16::from_le_bytes([bytes[start], bytes[start + 1]]))
}

fn raw_has_link(bytes: &[u8], layer_count: usize, target_layer: usize, target_key: &[u8]) -> bool {
    let Some(start) = raw_layer_start(bytes, layer_count, target_layer) else {
        return false;
    };
    let count = usize::from(u16::from_le_bytes([bytes[start], bytes[start + 1]]));
    let mut off = start + 2;
    for _ in 0..count {
        let len = usize::from(u16::from_le_bytes([bytes[off], bytes[off + 1]]));
        off += 2;
        if &bytes[off..off + len] == target_key {
            return true;
        }
        off += len;
    }
    false
}

fn raw_push_link_if_absent(
    bytes: &mut Vec<u8>,
    layer_count: usize,
    target_layer: usize,
    new_key: &[u8],
) -> bool {
    let start = raw_layer_start(bytes, layer_count, target_layer).expect("layer in bounds");
    let count = usize::from(u16::from_le_bytes([bytes[start], bytes[start + 1]]));
    let mut off = start + 2;
    for _ in 0..count {
        let len = usize::from(u16::from_le_bytes([bytes[off], bytes[off + 1]]));
        off += 2;
        if &bytes[off..off + len] == new_key {
            return false;
        }
        off += len;
    }
    let end = off;
    let new_count = (count as u16) + 1;
    bytes[start..start + 2].copy_from_slice(&new_count.to_le_bytes());
    let add = 2 + new_key.len();
    let old_len = bytes.len();
    bytes.resize(old_len + add, 0);
    if end < old_len {
        bytes.copy_within(end..old_len, end + add);
    }
    bytes[end..end + 2].copy_from_slice(&(new_key.len() as u16).to_le_bytes());
    bytes[end + 2..end + add].copy_from_slice(new_key);
    true
}

fn raw_remove_link(
    bytes: &mut Vec<u8>,
    layer_count: usize,
    target_layer: usize,
    target_key: &[u8],
) -> bool {
    let Some(start) = raw_layer_start(bytes, layer_count, target_layer) else {
        return false;
    };
    let orig_count = usize::from(u16::from_le_bytes([bytes[start], bytes[start + 1]]));
    let mut count = orig_count;
    let mut off = start + 2;
    let mut i = 0;
    while i < count {
        let entry_start = off;
        let len = usize::from(u16::from_le_bytes([bytes[off], bytes[off + 1]]));
        let key_start = off + 2;
        let entry_end = key_start + len;
        if &bytes[key_start..entry_end] == target_key {
            bytes.drain(entry_start..entry_end);
            count -= 1;
        } else {
            off = entry_end;
            i += 1;
        }
    }
    if count == orig_count {
        return false;
    }
    bytes[start..start + 2].copy_from_slice(&(count as u16).to_le_bytes());
    true
}

fn raw_replace_layer(
    bytes: &mut Vec<u8>,
    layer_count: usize,
    target_layer: usize,
    new_keys: &[Rc<[u8]>],
) {
    let (start, end) = raw_layer_span(bytes, layer_count, target_layer).expect("layer in bounds");
    let mut replacement =
        Vec::with_capacity(2 + new_keys.iter().map(|k| 2 + k.len()).sum::<usize>());
    replacement.extend_from_slice(&(new_keys.len() as u16).to_le_bytes());
    for key in new_keys {
        replacement.extend_from_slice(&(key.len() as u16).to_le_bytes());
        replacement.extend_from_slice(key);
    }
    bytes.splice(start..end, replacement);
}

struct Node {
    vector: Vec<f32>,
    /// Links on each layer this vector is part of.
    links: NodeLinks,
}

/// A vector the graph knows about, loaded from the store when first needed.
struct Slot {
    key: Rc<[u8]>,
    node: SlotState,
}

enum SlotState {
    NotLoaded,
    /// Linked to, but not in the index.
    Missing,
    Loaded(Node),
}

#[derive(Debug, Clone, Default, PartialEq)]
struct Meta {
    entry_point: Option<Vec<u8>>,
    max_layer: usize,
    node_count: usize,
    metric: VectorMetric,
}

fn read<'a>(src: &mut &'a [u8], n: usize) -> SqlResult<&'a [u8]> {
    let (head, tail) = src
        .split_at_checked(n)
        .ok_or_else(|| SqlError::internal("truncated HNSW index entry"))?;
    *src = tail;
    Ok(head)
}

fn read_u16(src: &mut &[u8]) -> SqlResult<usize> {
    let b = read(src, 2)?;
    Ok(usize::from(u16::from_le_bytes([b[0], b[1]])))
}

impl Meta {
    fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(32);
        out.extend_from_slice(&(self.max_layer as u32).to_le_bytes());
        out.extend_from_slice(&(self.node_count as u64).to_le_bytes());
        let entry_point = self.entry_point.as_deref().unwrap_or_default();
        out.extend_from_slice(&(entry_point.len() as u16).to_le_bytes());
        out.extend_from_slice(entry_point);
        out.push(self.metric.tag());
        out
    }

    fn decode(mut src: &[u8]) -> SqlResult<Self> {
        let src = &mut src;
        let max_layer = u32::from_le_bytes(read(src, 4)?.try_into().unwrap()) as usize;
        let node_count = u64::from_le_bytes(read(src, 8)?.try_into().unwrap()) as usize;
        let len = read_u16(src)?;
        let entry_point = read(src, len)?;
        Ok(Self {
            entry_point: (!entry_point.is_empty()).then(|| entry_point.to_vec()),
            max_layer,
            node_count,
            // Older headers end here. Their graphs were built for L2.
            metric: match src.first() {
                None => VectorMetric::L2,
                Some(tag) => VectorMetric::from_tag(*tag)
                    .ok_or_else(|| SqlError::internal("unknown HNSW distance"))?,
            },
        })
    }
}

/// The parts of a stored vector entry. `links` is called for each link with its layer.
fn decode_entry(
    mut src: &[u8],
    mut links: impl FnMut(usize, &[u8]),
) -> SqlResult<(Vec<f32>, usize)> {
    let src = &mut src;
    let dim = read_u16(src)?;
    let vector = read(src, dim * 4)?
        .as_chunks::<4>()
        .0
        .iter()
        .map(|b| f32::from_le_bytes([b[0], b[1], b[2], b[3]]))
        .collect();
    let layers = usize::from(read(src, 1)?[0]);
    for layer in 0..layers {
        for _ in 0..read_u16(src)? {
            let len = read_u16(src)?;
            links(layer, read(src, len)?);
        }
    }
    Ok((vector, layers))
}

pub fn hnsw_index_prefix(table_id: u32, index_id: u32) -> Vec<u8> {
    let mut k = Vec::with_capacity(10);
    k.push(PREFIX_VEC);
    k.extend_from_slice(&table_id.to_be_bytes());
    k.extend_from_slice(&index_id.to_be_bytes());
    k
}

fn meta_key(table_id: u32, index_id: u32) -> Vec<u8> {
    let mut k = hnsw_index_prefix(table_id, index_id);
    k.push(b'M');
    k
}

fn nodes_prefix(table_id: u32, index_id: u32) -> Vec<u8> {
    let mut k = hnsw_index_prefix(table_id, index_id);
    k.push(b'N');
    k
}

/// A distance and the vector it belongs to. Equal distances are ordered by row key, so results do
/// not depend on how the graph was walked.
#[derive(Clone)]
struct Candidate {
    distance: f64,
    key: Rc<[u8]>,
    id: NodeId,
}

impl Ord for Candidate {
    fn cmp(&self, other: &Self) -> Ordering {
        self.distance
            .total_cmp(&other.distance)
            .then_with(|| self.key.cmp(&other.key))
    }
}

impl PartialOrd for Candidate {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Candidate {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for Candidate {}

/// The highest layer a vector is part of, derived from its key so that rebuilding an index gives
/// the same graph.
fn level_of(row_key: &[u8]) -> usize {
    let mut h = 0xcbf2_9ce4_8422_2325u64;
    for &b in row_key {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x1000_0000_01b3);
    }
    let u = ((h >> 11) as f64) / ((1u64 << 53) as f64);
    let ml = 1.0 / (M as f64).ln();
    ((-u.clamp(1e-9, 1.0 - 1e-9).ln() * ml).floor() as usize).min(MAX_LEVEL)
}

/// The part of an index's graph that was looked at so far, with changes not yet written.
struct Graph<'a, V: KvView + ?Sized> {
    view: &'a V,
    interrupt: &'a Interrupt,
    prefix: Vec<u8>,
    key_buf: Vec<u8>,
    link_scratch: Vec<u8>,
    metric: VectorMetric,
    meta: Meta,
    slots: Vec<Slot>,
    ids: FastMap<Rc<[u8]>, NodeId>,
    changed: BTreeSet<NodeId>,
    visited: Vec<u32>,
    visit_gen: u32,
}

fn id_of_parts(ids: &mut FastMap<Rc<[u8]>, NodeId>, slots: &mut Vec<Slot>, key: &[u8]) -> NodeId {
    if let Some(&id) = ids.get(key) {
        return id;
    }
    let key: Rc<[u8]> = key.into();
    let id = slots.len();
    ids.insert(key.clone(), id);
    slots.push(Slot {
        key,
        node: SlotState::NotLoaded,
    });
    id
}

fn decode_node_parts(
    ids: &mut FastMap<Rc<[u8]>, NodeId>,
    slots: &mut Vec<Slot>,
    raw: &[u8],
) -> SqlResult<Node> {
    let mut links: Vec<Vec<NodeId>> = Vec::new();
    let (vector, layers) = decode_entry(raw, |layer, key| {
        links.resize_with(links.len().max(layer + 1), Vec::new);
        let id = id_of_parts(ids, slots, key);
        links[layer].push(id);
    })?;
    links.resize_with(layers, Vec::new);
    Ok(Node {
        vector,
        links: NodeLinks::Decoded(links),
    })
}

fn decode_node_raw(raw: &[u8]) -> SqlResult<Node> {
    let mut vector = Vec::new();
    let (layer_count, links_bytes) = parse_raw_node(raw, &mut vector)?;
    Ok(Node {
        vector,
        links: NodeLinks::Raw {
            layer_count,
            bytes: links_bytes.to_vec(),
        },
    })
}

impl<'a, V: KvView + ?Sized> Graph<'a, V> {
    fn open(
        view: &'a V,
        table_id: u32,
        index_id: u32,
        interrupt: &'a Interrupt,
    ) -> SqlResult<Option<Self>> {
        let Some(meta) = view.kv_get(&meta_key(table_id, index_id))? else {
            return Ok(None);
        };
        let meta = Meta::decode(&meta)?;
        Ok(Some(Self::with_meta(
            view, table_id, index_id, meta, interrupt,
        )))
    }

    fn with_meta(
        view: &'a V,
        table_id: u32,
        index_id: u32,
        meta: Meta,
        interrupt: &'a Interrupt,
    ) -> Self {
        let prefix = nodes_prefix(table_id, index_id);
        let mut key_buf = Vec::with_capacity(prefix.len() + 32);
        key_buf.extend_from_slice(&prefix);
        Self {
            view,
            interrupt,
            prefix,
            key_buf,
            link_scratch: Vec::new(),
            metric: meta.metric,
            meta,
            slots: Vec::new(),
            ids: FastMap::default(),
            changed: BTreeSet::new(),
            visited: Vec::new(),
            visit_gen: 0,
        }
    }

    fn next_visit_gen(&mut self) -> u32 {
        self.visit_gen = self.visit_gen.wrapping_add(1);
        if self.visit_gen == 0 {
            self.visited.fill(0);
            self.visit_gen = 1;
        }
        if self.visited.len() < self.slots.len() {
            self.visited.resize(self.slots.len(), 0);
        }
        self.visit_gen
    }

    fn mark_visited(&mut self, id: NodeId, visit_gen: u32) -> bool {
        if id >= self.visited.len() {
            self.visited.resize(id + 1, 0);
        }
        let slot = &mut self.visited[id];
        if *slot == visit_gen {
            return false;
        }
        *slot = visit_gen;
        true
    }

    fn id_of(&mut self, key: &[u8]) -> NodeId {
        id_of_parts(&mut self.ids, &mut self.slots, key)
    }

    fn node_key(&self, key: &[u8]) -> Vec<u8> {
        [&self.prefix, key].concat()
    }

    fn decode_node(&mut self, raw: &[u8]) -> SqlResult<Node> {
        #[cfg(test)]
        if FORCE_GRAPH_HNSW_INSERT.get() {
            return decode_node_parts(&mut self.ids, &mut self.slots, raw);
        }
        decode_node_raw(raw)
    }

    /// Reads a vector if needed. `false` means that it is not in the index.
    fn load(&mut self, id: NodeId) -> SqlResult<bool> {
        if matches!(self.slots[id].node, SlotState::NotLoaded) {
            self.key_buf.truncate(self.prefix.len());
            self.key_buf.extend_from_slice(&self.slots[id].key);
            let mut decoded: Option<Node> = None;
            #[cfg(test)]
            let eager_decode = FORCE_GRAPH_HNSW_INSERT.get();
            #[cfg(not(test))]
            let eager_decode = false;
            let ids = &mut self.ids;
            let slots = &mut self.slots;
            let found = self.view.kv_get_with(&self.key_buf, &mut |raw| {
                decoded = Some(if eager_decode {
                    decode_node_parts(ids, slots, raw)?
                } else {
                    decode_node_raw(raw)?
                });
                Ok(())
            })?;
            self.slots[id].node = match found {
                false => SlotState::Missing,
                true => SlotState::Loaded(decoded.unwrap()),
            };
        }
        Ok(matches!(self.slots[id].node, SlotState::Loaded(_)))
    }

    /// A vector that [`Self::load`] found.
    fn node(&self, id: NodeId) -> &Node {
        match &self.slots[id].node {
            SlotState::Loaded(node) => node,
            _ => unreachable!("HNSW node used before it was loaded"),
        }
    }

    fn change(&mut self, id: NodeId) -> &mut Node {
        self.changed.insert(id);
        match &mut self.slots[id].node {
            SlotState::Loaded(node) => node,
            _ => unreachable!("HNSW node changed before it was loaded"),
        }
    }

    fn link_count(&self, id: NodeId, layer: usize) -> usize {
        self.node(id).links.link_count(layer)
    }

    /// Returns the neighbor `NodeId`s of `id` on `layer`, interning keys only for this layer.
    fn layer_link_ids(&mut self, id: NodeId, layer: usize) -> Vec<NodeId> {
        let links = match &self.slots[id].node {
            SlotState::Loaded(node) => &node.links,
            _ => unreachable!("HNSW node used before it was loaded"),
        };
        match links {
            NodeLinks::Decoded(layers) => layers.get(layer).cloned().unwrap_or_default(),
            NodeLinks::Raw { layer_count, bytes } => {
                let Some((start, end)) = raw_layer_span(bytes, *layer_count, layer) else {
                    return Vec::new();
                };
                self.link_scratch.clear();
                self.link_scratch.extend_from_slice(&bytes[start..end]);
                let count = usize::from(u16::from_le_bytes([
                    self.link_scratch[0],
                    self.link_scratch[1],
                ]));
                let mut out = Vec::with_capacity(count);
                let mut off = 2;
                let ids = &mut self.ids;
                let slots = &mut self.slots;
                for _ in 0..count {
                    let len = usize::from(u16::from_le_bytes([
                        self.link_scratch[off],
                        self.link_scratch[off + 1],
                    ]));
                    off += 2;
                    let oid = id_of_parts(ids, slots, &self.link_scratch[off..off + len]);
                    out.push(oid);
                    off += len;
                }
                out
            }
        }
    }

    /// Builds a bitmask of `layer` edges among `nodes` (`nodes.len() <= 64`) in one scan per node,
    /// avoiding repeated O(N^2) raw-link scans in `shrink_one` and `reconnect`.
    fn adjacency_mask(&self, nodes: &[NodeId], layer: usize) -> Vec<u64> {
        debug_assert!(nodes.len() <= 64);
        let mut by_key: Option<FastMap<&[u8], usize>> = None;
        let mut by_id: Option<FastMap<NodeId, usize>> = None;
        let mut adj = vec![0u64; nodes.len()];
        for (i, &nid) in nodes.iter().enumerate() {
            let mut mask = 0u64;
            match &self.node(nid).links {
                NodeLinks::Decoded(layers) => {
                    if let Some(list) = layers.get(layer) {
                        let map = by_id.get_or_insert_with(|| {
                            let mut m =
                                FastMap::with_capacity_and_hasher(nodes.len(), Default::default());
                            for (idx, &id) in nodes.iter().enumerate() {
                                m.insert(id, idx);
                            }
                            m
                        });
                        for &other in list {
                            if let Some(&j) = map.get(&other) {
                                mask |= 1u64 << j;
                            }
                        }
                    }
                }
                NodeLinks::Raw { layer_count, bytes } => {
                    if let Some(start) = raw_layer_start(bytes, *layer_count, layer) {
                        let map = by_key.get_or_insert_with(|| {
                            let mut m =
                                FastMap::with_capacity_and_hasher(nodes.len(), Default::default());
                            for (idx, &id) in nodes.iter().enumerate() {
                                m.insert(&*self.slots[id].key, idx);
                            }
                            m
                        });
                        let count =
                            usize::from(u16::from_le_bytes([bytes[start], bytes[start + 1]]));
                        let mut off = start + 2;
                        for _ in 0..count {
                            let len = usize::from(u16::from_le_bytes([bytes[off], bytes[off + 1]]));
                            off += 2;
                            if let Some(&j) = map.get(&bytes[off..off + len]) {
                                mask |= 1u64 << j;
                            }
                            off += len;
                        }
                    }
                }
            }
            adj[i] = mask;
        }
        adj
    }

    /// The links of `id` that lead to vectors in the index on this layer, loaded.
    fn live_links(&mut self, id: NodeId, layer: usize) -> SqlResult<Vec<NodeId>> {
        let mut live = self.layer_link_ids(id, layer);
        let mut error = None;
        live.retain(|&other| match self.load(other) {
            Ok(found) => found && layer < self.node(other).links.layer_count(),
            Err(e) => {
                error = Some(e);
                false
            }
        });
        error.map_or(Ok(live), Err)
    }

    fn linked(&self, a: NodeId, b: NodeId, layer: usize) -> bool {
        match &self.node(a).links {
            NodeLinks::Decoded(layers) => layers.get(layer).is_some_and(|l| l.contains(&b)),
            NodeLinks::Raw { layer_count, bytes } => {
                raw_has_link(bytes, *layer_count, layer, &self.slots[b].key)
            }
        }
    }

    fn link(&mut self, a: NodeId, b: NodeId, layer: usize) {
        for (from, to) in [(a, b), (b, a)] {
            let to_key = self.slots[to].key.clone();
            let added = match &mut self.slots[from].node {
                SlotState::Loaded(node) => match &mut node.links {
                    NodeLinks::Decoded(layers) => {
                        if layers[layer].contains(&to) {
                            false
                        } else {
                            layers[layer].push(to);
                            true
                        }
                    }
                    NodeLinks::Raw { layer_count, bytes } => {
                        raw_push_link_if_absent(bytes, *layer_count, layer, &to_key)
                    }
                },
                _ => unreachable!("HNSW node changed before it was loaded"),
            };
            if added {
                self.changed.insert(from);
            }
        }
    }

    fn unlink(&mut self, a: NodeId, b: NodeId, layer: usize) {
        for (from, to) in [(a, b), (b, a)] {
            let to_key = self.slots[to].key.clone();
            let removed = match &mut self.slots[from].node {
                SlotState::Loaded(node) => match &mut node.links {
                    NodeLinks::Decoded(layers) => {
                        let before = layers[layer].len();
                        layers[layer].retain(|&other| other != to);
                        layers[layer].len() != before
                    }
                    NodeLinks::Raw { layer_count, bytes } => {
                        raw_remove_link(bytes, *layer_count, layer, &to_key)
                    }
                },
                _ => unreachable!("HNSW node changed before it was loaded"),
            };
            if removed {
                self.changed.insert(from);
            }
        }
    }

    fn set_layer_links(&mut self, id: NodeId, layer: usize, live: Vec<NodeId>) {
        let keys: Option<Vec<Rc<[u8]>>> = match &self.node(id).links {
            NodeLinks::Raw { .. } => Some(
                live.iter()
                    .map(|&oid| self.slots[oid].key.clone())
                    .collect(),
            ),
            NodeLinks::Decoded(_) => None,
        };
        match &mut self.change(id).links {
            NodeLinks::Decoded(layers) => layers[layer] = live,
            NodeLinks::Raw { layer_count, bytes } => {
                raw_replace_layer(bytes, *layer_count, layer, keys.as_deref().unwrap());
            }
        }
    }

    fn distance(&self, a: NodeId, b: NodeId) -> SqlResult<f64> {
        vector_distance(&self.node(a).vector, &self.node(b).vector, self.metric)
    }

    fn candidate(&self, query: &[f32], id: NodeId) -> SqlResult<Candidate> {
        Ok(Candidate {
            distance: vector_distance(query, &self.node(id).vector, self.metric)?,
            key: self.slots[id].key.clone(),
            id,
        })
    }

    /// Every vector of the index, whether or not the graph reaches it.
    fn load_all(&mut self) -> SqlResult<Vec<NodeId>> {
        let mut all = Vec::new();
        for (key, raw) in self.view.kv_scan_prefix(&self.prefix)? {
            self.interrupt.tick()?;
            let id = self.id_of(&key[self.prefix.len()..]);
            if matches!(self.slots[id].node, SlotState::NotLoaded) {
                self.slots[id].node = SlotState::Loaded(self.decode_node(&raw)?);
            }
            if self.load(id)? {
                all.push(id);
            }
        }
        Ok(all)
    }

    /// The entry point. If the header names none that exists, the graph is damaged, and the header
    /// is corrected from the vectors themselves.
    fn entry_point(&mut self) -> SqlResult<Option<NodeId>> {
        if let Some(key) = self.meta.entry_point.clone() {
            let id = self.id_of(&key);
            if self.load(id)? {
                return Ok(Some(id));
            }
        } else if self.meta.node_count == 0 {
            return Ok(None);
        }
        self.elect_entry_point()
    }

    /// Picks the vector on the highest layer as entry point and counts the vectors.
    fn elect_entry_point(&mut self) -> SqlResult<Option<NodeId>> {
        let all = self.load_all()?;
        self.meta.node_count = all.len();
        let best = all.into_iter().max_by_key(|&id| {
            (
                self.node(id).links.layer_count(),
                Reverse(self.slots[id].key.clone()),
            )
        });
        self.set_entry_point(best);
        Ok(best)
    }

    fn set_entry_point(&mut self, id: Option<NodeId>) {
        self.meta.entry_point = id.map(|id| self.slots[id].key.to_vec());
        self.meta.max_layer =
            id.map_or(0, |id| self.node(id).links.layer_count().saturating_sub(1));
    }

    /// Walks to the vector nearest to `query` on one layer, as far as links lead closer.
    fn descend(&mut self, query: &[f32], from: NodeId, layer: usize) -> SqlResult<NodeId> {
        let mut best = self.candidate(query, from)?;
        loop {
            self.interrupt.tick()?;
            let mut next = best.clone();
            for id in self.live_links(best.id, layer)? {
                self.interrupt.tick()?;
                next = next.min(self.candidate(query, id)?);
            }
            if next.id == best.id {
                return Ok(best.id);
            }
            best = next;
        }
    }

    /// Finds about the `ef` nearest vectors on one layer, nearest first.
    fn search_layer(
        &mut self,
        query: &[f32],
        from: &[NodeId],
        ef: usize,
        layer: usize,
    ) -> SqlResult<Vec<Candidate>> {
        let visit_gen = self.next_visit_gen();
        let mut open: BinaryHeap<Reverse<Candidate>> = BinaryHeap::new();
        let mut found: BinaryHeap<Candidate> = BinaryHeap::new();
        let mut neighbors: Vec<NodeId> = Vec::with_capacity(MAX_LINKS);
        for &id in from {
            if self.mark_visited(id, visit_gen) {
                let candidate = self.candidate(query, id)?;
                open.push(Reverse(candidate.clone()));
                found.push(candidate);
            }
        }
        while let Some(Reverse(current)) = open.pop() {
            self.interrupt.tick()?;
            if found.len() >= ef && found.peek().is_some_and(|worst| current > *worst) {
                break;
            }
            neighbors.clear();
            match &self.node(current.id).links {
                NodeLinks::Decoded(layers) => {
                    if let Some(l) = layers.get(layer) {
                        neighbors.extend_from_slice(l);
                    }
                }
                NodeLinks::Raw { .. } => {
                    neighbors.extend(self.layer_link_ids(current.id, layer));
                }
            }
            for &id in &neighbors {
                self.interrupt.tick()?;
                if !self.mark_visited(id, visit_gen) || !self.load(id)? {
                    continue;
                }
                let candidate = self.candidate(query, id)?;
                if found.len() < ef || found.peek().is_some_and(|worst| candidate < *worst) {
                    open.push(Reverse(candidate.clone()));
                    found.push(candidate);
                    if found.len() > ef {
                        found.pop();
                    }
                }
            }
        }
        Ok(found.into_sorted_vec())
    }

    /// Picks up to `M` links from `candidates`, nearest first. Vectors that are closer to an
    /// already picked one than to the new vector come last, so that links lead in all directions.
    fn choose_links(&self, candidates: &[Candidate]) -> SqlResult<Vec<NodeId>> {
        let mut picked: Vec<NodeId> = Vec::with_capacity(M);
        let mut passed_over = Vec::new();
        for candidate in candidates {
            if picked.len() == M {
                break;
            }
            let mut diverse = true;
            for &other in &picked {
                if self.distance(candidate.id, other)? < candidate.distance {
                    diverse = false;
                    break;
                }
            }
            if diverse {
                picked.push(candidate.id);
            } else {
                passed_over.push(candidate.id);
            }
        }
        let missing = M - picked.len();
        picked.extend(passed_over.into_iter().take(missing));
        Ok(picked)
    }

    /// Drops links of `id` above the limit without splitting the layer.
    fn shrink(&mut self, id: NodeId, layer: usize) -> SqlResult<()> {
        // Every round may hand a link to a neighbor that is full too. Finding one with room takes
        // a few rounds at most, unless the graph has hardly any room left.
        const MAX_ROUNDS: usize = 64;

        let mut open = vec![id];
        for _ in 0..MAX_ROUNDS {
            let Some(&id) = open.last() else { break };
            match self.shrink_one(id, layer)? {
                Some(full) => open.push(full),
                None => {
                    open.pop();
                }
            }
        }
        Ok(())
    }

    /// Drops links of `id` above the limit: the longest ones that others make redundant first,
    /// then by moving links to neighbors. Returns a neighbor that has too many links now.
    fn shrink_one(&mut self, id: NodeId, layer: usize) -> SqlResult<Option<NodeId>> {
        if self.link_count(id, layer) <= MAX_LINKS {
            return Ok(None);
        }
        let live = self.live_links(id, layer)?;
        let adj = (live.len() <= 64).then(|| self.adjacency_mask(&live, layer));
        let mut links: Vec<(f64, NodeId, usize)> = Vec::with_capacity(live.len());
        for (pos, &other) in live.iter().enumerate() {
            links.push((self.distance(id, other)?, other, pos));
        }
        if live.len() < self.link_count(id, layer) {
            self.set_layer_links(id, layer, live);
        }
        links.sort_by(|a, b| {
            let keys = || self.slots[b.1].key.cmp(&self.slots[a.1].key);
            b.0.total_cmp(&a.0).then_with(keys)
        });
        // First links with a detour that is shorter at every step, then any with a detour.
        for shorter_only in [true, false] {
            let mut i = 0;
            while i < links.len() && links.len() > MAX_LINKS {
                let (distance, other, other_pos) = links[i];
                let mut redundant = false;
                for &(via_distance, via, via_pos) in &links {
                    if via != other
                        && (!shorter_only || via_distance <= distance)
                        && match &adj {
                            Some(adj) => (adj[other_pos] & (1u64 << via_pos)) != 0,
                            None => self.linked(other, via, layer),
                        }
                        && (!shorter_only || self.distance(other, via)? < distance)
                    {
                        redundant = true;
                        break;
                    }
                }
                if redundant {
                    self.unlink(id, other, layer);
                    links.remove(i);
                } else {
                    i += 1;
                }
            }
        }
        // No two neighbors are linked now. Reach the farthest one through another instead.
        while links.len() > MAX_LINKS {
            let has_room = |id: NodeId| self.link_count(id, layer) < MAX_LINKS;
            let with_room: Vec<NodeId> = (links.iter().map(|l| l.1))
                .filter(|&id| has_room(id))
                .collect();
            let moved = (0..links.len())
                .find(|&i| with_room.iter().any(|&id| id != links[i].1))
                .unwrap_or(0);
            let (_, other, _) = links.remove(moved);
            let mut via: Option<(f64, NodeId)> = None;
            for &(_, id, _) in &links {
                let distance = self.distance(other, id)?;
                if (with_room.is_empty() || with_room.contains(&id))
                    && via.is_none_or(|best| distance < best.0)
                {
                    via = Some((distance, id));
                }
            }
            let Some((_, via)) = via else { break };
            self.link(other, via, layer);
            self.unlink(id, other, layer);
            if self.link_count(via, layer) > MAX_LINKS {
                return Ok(Some(via));
            }
        }
        Ok(None)
    }

    fn insert(&mut self, row_key: &[u8], vector: &[f32]) -> SqlResult<()> {
        self.interrupt.check()?;
        let id = self.id_of(row_key);
        if self.load(id)? {
            self.remove(id)?;
        }
        let entry_point = self.entry_point()?;
        let level = level_of(row_key);
        self.slots[id].node = SlotState::Loaded(Node {
            vector: vector.to_vec(),
            links: NodeLinks::Decoded(vec![Vec::new(); level + 1]),
        });
        self.changed.insert(id);
        self.meta.node_count += 1;
        let Some(mut nearest) = entry_point else {
            self.set_entry_point(Some(id));
            return Ok(());
        };
        let top = self.meta.max_layer;
        for layer in (level + 1..=top).rev() {
            self.interrupt.tick()?;
            nearest = self.descend(vector, nearest, layer)?;
        }
        let mut from = vec![nearest];
        for layer in (0..=level.min(top)).rev() {
            self.interrupt.tick()?;
            let candidates = self.search_layer(vector, &from, EF_CONSTRUCTION, layer)?;
            let links = self.choose_links(&candidates)?;
            for &other in &links {
                self.link(id, other, layer);
            }
            for &other in &links {
                self.interrupt.tick()?;
                self.shrink(other, layer)?;
            }
            from = candidates.into_iter().map(|c| c.id).collect();
        }
        if level > top {
            self.set_entry_point(Some(id));
        }
        Ok(())
    }

    /// Takes a loaded vector out of the graph.
    fn remove(&mut self, id: NodeId) -> SqlResult<()> {
        let was_entry_point = self.meta.entry_point.as_deref() == Some(&*self.slots[id].key);
        let mut heir = None;
        for layer in (0..self.node(id).links.layer_count()).rev() {
            let peers = self.live_links(id, layer)?;
            for &peer in &peers {
                self.unlink(id, peer, layer);
            }
            self.reconnect(&peers, layer)?;
            // Layers are connected, so the first one with a link has the highest vectors left.
            heir = heir.or_else(|| peers.first().copied());
        }
        self.slots[id].node = SlotState::Missing;
        self.changed.insert(id);
        self.meta.node_count = self.meta.node_count.saturating_sub(1);
        match heir {
            Some(heir) if self.meta.node_count > 0 => {
                if was_entry_point {
                    self.set_entry_point(Some(heir));
                }
            }
            // The last vector, unless an old index has counted wrong.
            _ => {
                self.elect_entry_point()?;
            }
        }
        Ok(())
    }

    /// Links the former neighbors of a removed vector so that they still reach each other.
    fn reconnect(&mut self, peers: &[NodeId], layer: usize) -> SqlResult<()> {
        fn root(group: &mut [usize], mut i: usize) -> usize {
            while group[i] != i {
                group[i] = group[group[i]];
                i = group[i];
            }
            i
        }
        let adj = (peers.len() <= 64).then(|| self.adjacency_mask(peers, layer));
        let mut group: Vec<usize> = (0..peers.len()).collect();
        let mut pairs = Vec::new();
        for (i, &a) in peers.iter().enumerate() {
            for (j, &b) in peers.iter().enumerate().skip(i + 1) {
                let is_linked = match &adj {
                    Some(adj) => (adj[i] & (1u64 << j)) != 0,
                    None => self.linked(a, b, layer),
                };
                if is_linked {
                    let (a, b) = (root(&mut group, i), root(&mut group, j));
                    group[a] = b;
                } else {
                    pairs.push((self.distance(a, b)?, i, j));
                }
            }
        }
        // `peers` is ordered the same way in every run, so sorting by distance is deterministic.
        pairs.sort_by(|a, b| a.0.total_cmp(&b.0));
        pairs.retain(|&(_, i, j)| {
            let (a, b) = (root(&mut group, i), root(&mut group, j));
            if a == b {
                return true;
            }
            group[a] = b;
            self.link(peers[i], peers[j], layer);
            false
        });
        // Replace the lost link of peers that have room, or deletes would thin out the graph.
        let mut gained = vec![false; peers.len()];
        for (_, i, j) in pairs {
            let room = |id| self.link_count(id, layer) < MAX_LINKS;
            if (!gained[i] || !gained[j]) && room(peers[i]) && room(peers[j]) {
                self.link(peers[i], peers[j], layer);
                gained[i] = true;
                gained[j] = true;
            }
        }
        for &peer in peers {
            self.shrink(peer, layer)?;
        }
        Ok(())
    }

    /// The changed entries, ready to be written.
    fn into_changes(self) -> GraphChanges {
        self.changed
            .iter()
            .map(|&id| {
                let value = match &self.slots[id].node {
                    SlotState::Loaded(node) => Some(self.encode_node(node)),
                    _ => None,
                };
                (self.node_key(&self.slots[id].key), value)
            })
            .collect()
    }

    fn encode_node(&self, node: &Node) -> Vec<u8> {
        match &node.links {
            NodeLinks::Raw { layer_count, bytes } => {
                let mut out = Vec::with_capacity(2 + node.vector.len() * 4 + 1 + bytes.len());
                out.extend_from_slice(&(node.vector.len() as u16).to_le_bytes());
                for v in &node.vector {
                    out.extend_from_slice(&v.to_le_bytes());
                }
                out.push(*layer_count as u8);
                out.extend_from_slice(bytes);
                out
            }
            NodeLinks::Decoded(layers) => {
                let links_len: usize = layers
                    .iter()
                    .map(|links| {
                        2 + links
                            .iter()
                            .map(|&id| 2 + self.slots[id].key.len())
                            .sum::<usize>()
                    })
                    .sum();
                let mut out = Vec::with_capacity(2 + node.vector.len() * 4 + 1 + links_len);
                out.extend_from_slice(&(node.vector.len() as u16).to_le_bytes());
                for v in &node.vector {
                    out.extend_from_slice(&v.to_le_bytes());
                }
                out.push(layers.len() as u8);
                for links in layers {
                    out.extend_from_slice(&(links.len() as u16).to_le_bytes());
                    for &id in links {
                        let key = &self.slots[id].key;
                        out.extend_from_slice(&(key.len() as u16).to_le_bytes());
                        out.extend_from_slice(key);
                    }
                }
                out
            }
        }
    }
}

/// Empty view for building a fresh HNSW index in memory without store lookups.
struct EmptyView;

impl KvView for EmptyView {
    fn kv_get(&self, _: &[u8]) -> SqlResult<Option<Vec<u8>>> {
        Ok(None)
    }

    fn kv_scan_prefix(&self, _: &[u8]) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        Ok(Vec::new())
    }

    fn kv_range(&self, _: Option<&[u8]>, _: Option<&[u8]>) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        Ok(Vec::new())
    }

    fn kv_rough_size(&self, _: Option<&[u8]>, _: Option<&[u8]>) -> SqlResult<u64> {
        Ok(0)
    }
}

static EMPTY_VIEW: EmptyView = EmptyView;

#[cfg(test)]
thread_local!(static FORCE_HNSW_ROW_BY_ROW: std::cell::Cell<bool> = const { std::cell::Cell::new(false) });

#[cfg(test)]
type FinishNodeHook = Box<dyn FnMut()>;

#[cfg(test)]
thread_local!(
    static ON_HNSW_FINISH_NODE: std::cell::RefCell<Option<FinishNodeHook>> =
        const { std::cell::RefCell::new(None) };
);

/// Test-only switch to force `CREATE INDEX ... USING hnsw` onto the per-row `hnsw_insert` path.
#[inline]
pub(crate) fn hnsw_force_row_by_row() -> bool {
    #[cfg(test)]
    {
        FORCE_HNSW_ROW_BY_ROW.get()
    }
    #[cfg(not(test))]
    {
        false
    }
}

/// Builds a fresh HNSW index in memory and writes each node once at the end.
pub struct HnswBuilder<'a> {
    table_id: u32,
    index_id: u32,
    graph: Graph<'a, EmptyView>,
}

impl<'a> HnswBuilder<'a> {
    pub fn new(
        (table_id, index_id): (u32, u32),
        metric: VectorMetric,
        interrupt: &'a Interrupt,
    ) -> Self {
        let meta = Meta {
            metric,
            ..Meta::default()
        };
        Self {
            table_id,
            index_id,
            graph: Graph::with_meta(&EMPTY_VIEW, table_id, index_id, meta, interrupt),
        }
    }

    /// Adds a vector to the in-memory graph.
    pub fn insert(&mut self, row_key: &[u8], vector: &[f32]) -> SqlResult<()> {
        kvist_store::check_blocking_allowed("hnsw_build")?;
        self.graph.interrupt.check()?;
        // Nodes hold the number of dimensions in 16 bits.
        if vector.len() > MAX_VECTOR_DIM {
            return Err(SqlError::Pg {
                code: "54000",
                message: format!("vector cannot have more than {MAX_VECTOR_DIM} dimensions"),
            });
        }
        self.graph.insert(row_key, vector)
    }

    /// Serializes the finished graph into `batch`, writing the header and each node once.
    /// Does nothing if no vectors were inserted.
    pub fn finish(mut self, batch: &mut WriteBatch) -> SqlResult<()> {
        kvist_store::check_blocking_allowed("hnsw_build")?;
        self.graph.interrupt.check()?;
        if self.graph.meta.node_count == 0 {
            return Ok(());
        }
        self.graph.visited = Vec::new();
        self.graph.ids = FastMap::default();
        let meta = self.graph.meta.encode();
        batch.put(meta_key(self.table_id, self.index_id), meta);
        let changed = std::mem::take(&mut self.graph.changed);
        for id in changed {
            #[cfg(test)]
            ON_HNSW_FINISH_NODE.with(|hook| {
                if let Some(f) = hook.borrow_mut().as_mut() {
                    f();
                }
            });
            self.graph.interrupt.tick()?;
            let key = self.graph.node_key(&self.graph.slots[id].key);
            let value = match &self.graph.slots[id].node {
                SlotState::Loaded(node) => Some(self.graph.encode_node(node)),
                _ => None,
            };
            // Release vector and link buffers as each node moves into `batch`.
            if let SlotState::Loaded(node) = &mut self.graph.slots[id].node {
                node.vector = Vec::new();
                node.links = NodeLinks::Decoded(Vec::new());
            }
            match value {
                Some(value) => batch.put(key, value),
                None => batch.delete(key),
            };
        }
        self.graph.interrupt.check()?;
        Ok(())
    }
}

#[cfg(test)]
thread_local!(static FORCE_GRAPH_HNSW_INSERT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) });

/// Adds a vector to an index built for `metric`, or replaces the one the row had.
pub fn hnsw_insert<V: KvView + ?Sized>(
    view: &V,
    batch: &mut WriteBatch,
    (table_id, index_id): (u32, u32),
    metric: VectorMetric,
    row_key: &[u8],
    vector: &[f32],
    interrupt: &Interrupt,
) -> SqlResult<()> {
    interrupt.check()?;
    // Nodes hold the number of dimensions in 16 bits.
    if vector.len() > MAX_VECTOR_DIM {
        return Err(SqlError::Pg {
            code: "54000",
            message: format!("vector cannot have more than {MAX_VECTOR_DIM} dimensions"),
        });
    }
    batch.enable_lookup_index();
    let (changes, meta) = {
        let view = BatchOverlayView { base: view, batch };
        #[cfg(test)]
        let force_graph = FORCE_GRAPH_HNSW_INSERT.get();
        #[cfg(not(test))]
        let force_graph = false;
        if !force_graph
            && let Some(out) =
                hnsw_insert_fast(&view, (table_id, index_id), row_key, vector, interrupt)?
        {
            out
        } else {
            hnsw_insert_graph(
                &view,
                (table_id, index_id),
                metric,
                row_key,
                vector,
                interrupt,
            )?
        }
    };
    write_changes(batch, changes);
    batch.put(meta_key(table_id, index_id), meta);
    Ok(())
}

fn hnsw_insert_graph<V: KvView + ?Sized>(
    view: &V,
    (table_id, index_id): (u32, u32),
    metric: VectorMetric,
    row_key: &[u8],
    vector: &[f32],
    interrupt: &Interrupt,
) -> SqlResult<(GraphChanges, Vec<u8>)> {
    let mut graph = Graph::open(view, table_id, index_id, interrupt)?.unwrap_or_else(|| {
        let meta = Meta {
            metric,
            ..Meta::default()
        };
        Graph::with_meta(view, table_id, index_id, meta, interrupt)
    });
    graph.insert(row_key, vector)?;
    let meta = graph.meta.encode();
    Ok((graph.into_changes(), meta))
}

struct InsertCandidate {
    distance: f64,
    key: Box<[u8]>,
    vector: Vec<f32>,
    layers: usize,
    all_links: Box<[u8]>,
}

impl Ord for InsertCandidate {
    fn cmp(&self, other: &Self) -> Ordering {
        cmp_dist_key(self.distance, &self.key, other.distance, &other.key)
    }
}

impl PartialOrd for InsertCandidate {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for InsertCandidate {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for InsertCandidate {}

#[allow(clippy::too_many_arguments)]
fn descend_raw<V: KvView + ?Sized>(
    view: &V,
    prefix_len: usize,
    query: &[f32],
    metric: VectorMetric,
    interrupt: &Interrupt,
    key_buf: &mut Vec<u8>,
    scratch: &mut Vec<f32>,
    mut best: StepNode,
    layer: usize,
) -> SqlResult<StepNode> {
    loop {
        interrupt.tick()?;
        let slice = layer_links_slice(&best.links, best.layers, layer)?;
        let mut next: Option<StepNode> = None;
        for_each_slice_link(slice, |neighbor_key| {
            interrupt.tick()?;
            key_buf.truncate(prefix_len);
            key_buf.extend_from_slice(neighbor_key);
            view.kv_get_with(key_buf, &mut |raw| {
                let (n_layers, n_links) = parse_raw_node(raw, scratch)?;
                if n_layers <= layer {
                    return Ok(());
                }
                let n_dist = vector_distance(query, scratch, metric)?;
                let (cur_dist, cur_key) = match next.as_ref() {
                    Some(n) => (n.distance, n.key.as_ref()),
                    None => (best.distance, best.key.as_ref()),
                };
                if cmp_dist_key(n_dist, neighbor_key, cur_dist, cur_key).is_lt() {
                    next = Some(StepNode {
                        key: neighbor_key.into(),
                        distance: n_dist,
                        layers: n_layers,
                        links: n_links.into(),
                    });
                }
                Ok(())
            })?;
            Ok(())
        })?;
        match next {
            Some(better) => best = better,
            None => return Ok(best),
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn search_layer_for_insert<V: KvView + ?Sized>(
    view: &V,
    prefix_len: usize,
    query: &[f32],
    metric: VectorMetric,
    node_count: usize,
    interrupt: &Interrupt,
    key_buf: &mut Vec<u8>,
    scratch: &mut Vec<f32>,
    from: &[InsertCandidate],
    ef: usize,
    layer: usize,
    keep_all_links: bool,
) -> SqlResult<Vec<InsertCandidate>> {
    let initial_cap = ef.saturating_mul(8).min(node_count).min(16_384);
    let mut seen: FastSet<Box<[u8]>> =
        FastSet::with_capacity_and_hasher(initial_cap, Default::default());
    let mut open: BinaryHeap<Reverse<OpenCandidate>> = BinaryHeap::new();
    let mut found: BinaryHeap<InsertCandidate> = BinaryHeap::new();

    for seed in from {
        if seen.insert(seed.key.clone()) {
            let slice: Box<[u8]> = layer_links_slice(&seed.all_links, seed.layers, layer)?.into();
            open.push(Reverse(OpenCandidate {
                distance: seed.distance,
                key: seed.key.clone(),
                links: slice,
            }));
            found.push(InsertCandidate {
                distance: seed.distance,
                key: seed.key.clone(),
                vector: seed.vector.clone(),
                layers: if keep_all_links { seed.layers } else { 0 },
                all_links: if keep_all_links {
                    seed.all_links.clone()
                } else {
                    Box::default()
                },
            });
            if found.len() > ef {
                found.pop();
            }
        }
    }

    while let Some(Reverse(current)) = open.pop() {
        interrupt.tick()?;
        if found.len() >= ef
            && found.peek().is_some_and(|worst| {
                cmp_dist_key(current.distance, &current.key, worst.distance, &worst.key).is_gt()
            })
        {
            break;
        }
        for_each_slice_link(&current.links, |neighbor_key| {
            interrupt.tick()?;
            if seen.contains(neighbor_key) {
                return Ok(());
            }
            seen.insert(neighbor_key.into());
            key_buf.truncate(prefix_len);
            key_buf.extend_from_slice(neighbor_key);
            view.kv_get_with(key_buf, &mut |raw| {
                let (n_layers, n_links) = parse_raw_node(raw, scratch)?;
                let distance = vector_distance(query, scratch, metric)?;
                let keep = found.len() < ef
                    || found.peek().is_some_and(|worst| {
                        cmp_dist_key(distance, neighbor_key, worst.distance, &worst.key).is_lt()
                    });
                if keep {
                    let slice: Box<[u8]> = layer_links_slice(n_links, n_layers, layer)?.into();
                    let key_box: Box<[u8]> = neighbor_key.into();
                    open.push(Reverse(OpenCandidate {
                        distance,
                        key: key_box.clone(),
                        links: slice,
                    }));
                    found.push(InsertCandidate {
                        distance,
                        key: key_box,
                        vector: scratch.clone(),
                        layers: if keep_all_links { n_layers } else { 0 },
                        all_links: if keep_all_links {
                            n_links.into()
                        } else {
                            Box::default()
                        },
                    });
                    if found.len() > ef {
                        found.pop();
                    }
                }
                Ok(())
            })?;
            Ok(())
        })?;
    }
    Ok(found.into_sorted_vec())
}

fn choose_links_raw(
    candidates: &[InsertCandidate],
    metric: VectorMetric,
) -> SqlResult<Vec<Box<[u8]>>> {
    let mut picked: Vec<usize> = Vec::with_capacity(M);
    let mut passed_over: Vec<usize> = Vec::new();
    for (idx, candidate) in candidates.iter().enumerate() {
        if picked.len() == M {
            break;
        }
        let mut diverse = true;
        for &other_idx in &picked {
            if vector_distance(&candidate.vector, &candidates[other_idx].vector, metric)?
                < candidate.distance
            {
                diverse = false;
                break;
            }
        }
        if diverse {
            picked.push(idx);
        } else {
            passed_over.push(idx);
        }
    }
    let missing = M - picked.len();
    picked.extend(passed_over.into_iter().take(missing));
    Ok(picked
        .into_iter()
        .map(|i| candidates[i].key.clone())
        .collect())
}

/// Inserts a new vector without building a full `Graph` during search: descends and searches
/// zero-copy via `kv_get_with`, chooses up to `M` neighbors per layer, then opens a tiny `Graph`
/// only for the chosen neighbors and any neighbor that needs `shrink`.
///
/// Returns `Ok(None)` to fall back to `hnsw_insert_graph` when the index is empty, the header has
/// no valid entry point, or `row_key` is already in the index.
fn hnsw_insert_fast<V: KvView + ?Sized>(
    view: &V,
    (table_id, index_id): (u32, u32),
    row_key: &[u8],
    vector: &[f32],
    interrupt: &Interrupt,
) -> SqlResult<Option<(GraphChanges, Vec<u8>)>> {
    let Some(raw_meta) = view.kv_get(&meta_key(table_id, index_id))? else {
        return Ok(None);
    };
    let meta = Meta::decode(&raw_meta)?;
    let Some(ep_key) = meta.entry_point.as_deref() else {
        return Ok(None);
    };
    let prefix = nodes_prefix(table_id, index_id);
    let prefix_len = prefix.len();
    let mut key_buf = Vec::with_capacity(prefix_len + 32);
    key_buf.extend_from_slice(&prefix);

    // Existing row_key needs `remove` first; let the full Graph path handle it.
    key_buf.extend_from_slice(row_key);
    if view.kv_get_with(&key_buf, &mut |_| Ok(()))? {
        return Ok(None);
    }

    let mut scratch = Vec::with_capacity(vector.len());
    let metric = meta.metric;
    key_buf.truncate(prefix_len);
    key_buf.extend_from_slice(ep_key);
    let mut nearest: Option<StepNode> = None;
    let found_ep = view.kv_get_with(&key_buf, &mut |raw| {
        let (layers, links_bytes) = parse_raw_node(raw, &mut scratch)?;
        let distance = vector_distance(vector, &scratch, metric)?;
        nearest = Some(StepNode {
            key: ep_key.into(),
            distance,
            layers,
            links: links_bytes.into(),
        });
        Ok(())
    })?;
    if !found_ep {
        return Ok(None);
    }
    let mut nearest = nearest.unwrap();

    let level = level_of(row_key);
    let top = meta.max_layer;
    for layer in (level + 1..=top).rev() {
        interrupt.tick()?;
        nearest = descend_raw(
            view,
            prefix_len,
            vector,
            metric,
            interrupt,
            &mut key_buf,
            &mut scratch,
            nearest,
            layer,
        )?;
    }

    // Load `nearest`'s vector once to seed the first search layer.
    key_buf.truncate(prefix_len);
    key_buf.extend_from_slice(&nearest.key);
    let mut seed_vec: Option<Vec<f32>> = None;
    let found_seed = view.kv_get_with(&key_buf, &mut |raw| {
        let _ = parse_raw_node(raw, &mut scratch)?;
        seed_vec = Some(scratch.clone());
        Ok(())
    })?;
    if !found_seed {
        return Ok(None);
    }
    let mut from = vec![InsertCandidate {
        distance: nearest.distance,
        key: nearest.key,
        vector: seed_vec.unwrap(),
        layers: nearest.layers,
        all_links: nearest.links,
    }];

    let mut chosen_per_layer: Vec<(usize, Vec<Box<[u8]>>)> = Vec::with_capacity(level.min(top) + 1);
    for layer in (0..=level.min(top)).rev() {
        interrupt.tick()?;
        let keep_all_links = layer > 0;
        let candidates = search_layer_for_insert(
            view,
            prefix_len,
            vector,
            metric,
            meta.node_count,
            interrupt,
            &mut key_buf,
            &mut scratch,
            &from,
            EF_CONSTRUCTION,
            layer,
            keep_all_links,
        )?;
        let links = choose_links_raw(&candidates, metric)?;
        chosen_per_layer.push((layer, links));
        if keep_all_links {
            from = candidates;
        }
    }

    // Mutate only the new node, its <= M chosen neighbors per layer, and any neighbor that shrinks.
    let mut graph = Graph::with_meta(view, table_id, index_id, meta, interrupt);
    let id = graph.id_of(row_key);
    graph.slots[id].node = SlotState::Loaded(Node {
        vector: vector.to_vec(),
        links: NodeLinks::Decoded(vec![Vec::new(); level + 1]),
    });
    graph.changed.insert(id);
    graph.meta.node_count += 1;

    for (layer, links) in chosen_per_layer {
        let mut other_ids = Vec::with_capacity(links.len());
        for other_key in &links {
            let other_id = graph.id_of(other_key);
            if graph.load(other_id)? {
                other_ids.push(other_id);
            }
        }
        for &other in &other_ids {
            graph.link(id, other, layer);
        }
        for &other in &other_ids {
            graph.interrupt.tick()?;
            graph.shrink(other, layer)?;
        }
    }
    if level > top {
        graph.set_entry_point(Some(id));
    }
    let encoded_meta = graph.meta.encode();
    Ok(Some((graph.into_changes(), encoded_meta)))
}

/// Removes the vector of a row, if it has one.
pub fn hnsw_delete<V: KvView + ?Sized>(
    view: &V,
    batch: &mut WriteBatch,
    table_id: u32,
    index_id: u32,
    row_key: &[u8],
    interrupt: &Interrupt,
) -> SqlResult<()> {
    interrupt.check()?;
    batch.enable_lookup_index();
    let (changes, meta) = {
        let view = BatchOverlayView { base: view, batch };
        let Some(mut graph) = Graph::open(&view, table_id, index_id, interrupt)? else {
            return Ok(());
        };
        let id = graph.id_of(row_key);
        if !graph.load(id)? {
            return Ok(());
        }
        graph.remove(id)?;
        let meta = (graph.meta.node_count > 0).then(|| graph.meta.encode());
        (graph.into_changes(), meta)
    };
    write_changes(batch, changes);
    match meta {
        Some(meta) => batch.put(meta_key(table_id, index_id), meta),
        None => batch.delete(meta_key(table_id, index_id)),
    };
    Ok(())
}

fn write_changes(batch: &mut WriteBatch, changes: GraphChanges) {
    for (key, value) in changes {
        match value {
            Some(value) => batch.put(key, value),
            None => batch.delete(key),
        };
    }
}

#[cfg(test)]
thread_local!(static FORCE_GRAPH_HNSW_SEARCH: std::cell::Cell<bool> = const { std::cell::Cell::new(false) });

/// Validates a stored HNSW node entry without heap allocation, fills `scratch` with its vector,
/// and returns `(layers, links_bytes)` where `links_bytes` starts at layer 0's count.
fn parse_raw_node<'r>(raw: &'r [u8], scratch: &mut Vec<f32>) -> SqlResult<(usize, &'r [u8])> {
    let mut src = raw;
    let dim = read_u16(&mut src)?;
    let vec_bytes = read(&mut src, dim * 4)?;
    let layers = usize::from(read(&mut src, 1)?[0]);
    let links_bytes = src;
    let mut scan = links_bytes;
    for _ in 0..layers {
        let count = read_u16(&mut scan)?;
        for _ in 0..count {
            let len = read_u16(&mut scan)?;
            let _ = read(&mut scan, len)?;
        }
    }
    scratch.clear();
    scratch.extend(
        vec_bytes
            .as_chunks::<4>()
            .0
            .iter()
            .map(|b| f32::from_le_bytes(*b)),
    );
    Ok((layers, links_bytes))
}

/// Returns the encoded slice `[count: u16, (len: u16, key)...]` for `target_layer`, or `&[]`.
fn layer_links_slice(links_bytes: &[u8], layers: usize, target_layer: usize) -> SqlResult<&[u8]> {
    if target_layer >= layers {
        return Ok(&[]);
    }
    let mut src = links_bytes;
    for layer in 0..=target_layer {
        let start = src;
        let count = read_u16(&mut src)?;
        for _ in 0..count {
            let len = read_u16(&mut src)?;
            let _ = read(&mut src, len)?;
        }
        if layer == target_layer {
            return Ok(&start[..start.len() - src.len()]);
        }
    }
    Ok(&[])
}

/// Calls `f` for each neighbor key encoded in a slice returned by [`layer_links_slice`].
fn for_each_slice_link(
    mut slice: &[u8],
    mut f: impl FnMut(&[u8]) -> SqlResult<()>,
) -> SqlResult<()> {
    if slice.is_empty() {
        return Ok(());
    }
    let count = read_u16(&mut slice)?;
    for _ in 0..count {
        let len = read_u16(&mut slice)?;
        let key = read(&mut slice, len)?;
        f(key)?;
    }
    Ok(())
}

#[inline]
fn cmp_dist_key(da: f64, ka: &[u8], db: f64, kb: &[u8]) -> Ordering {
    da.total_cmp(&db).then_with(|| ka.cmp(kb))
}

struct SearchCandidate {
    distance: f64,
    key: Box<[u8]>,
}

impl Ord for SearchCandidate {
    fn cmp(&self, other: &Self) -> Ordering {
        cmp_dist_key(self.distance, &self.key, other.distance, &other.key)
    }
}

impl PartialOrd for SearchCandidate {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for SearchCandidate {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for SearchCandidate {}

struct OpenCandidate {
    distance: f64,
    key: Box<[u8]>,
    /// Encoded layer-0 neighbor list `[count: u16, (len: u16, key)...]`.
    links: Box<[u8]>,
}

impl Ord for OpenCandidate {
    fn cmp(&self, other: &Self) -> Ordering {
        cmp_dist_key(self.distance, &self.key, other.distance, &other.key)
    }
}

impl PartialOrd for OpenCandidate {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for OpenCandidate {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for OpenCandidate {}

/// Loaded node snapshot used while descending upper layers or seeding layer 0.
struct StepNode {
    key: Box<[u8]>,
    distance: f64,
    layers: usize,
    links: Box<[u8]>,
}

/// A nearest-neighbor search that can be asked for more and more results.
pub struct HnswSearch<'a, V: KvView + ?Sized> {
    view: &'a V,
    #[cfg(test)]
    table_id: u32,
    #[cfg(test)]
    index_id: u32,
    prefix: Vec<u8>,
    /// `None` when the index is empty.
    meta: Option<Meta>,
    query: &'a [f32],
    metric: VectorMetric,
    interrupt: &'a Interrupt,
    key_buf: Vec<u8>,
    scratch_vec: Vec<f32>,
}

impl<'a, V: KvView + ?Sized> HnswSearch<'a, V> {
    pub fn new(
        view: &'a V,
        table_id: u32,
        index_id: u32,
        query: &'a [f32],
        metric: VectorMetric,
        interrupt: &'a Interrupt,
    ) -> SqlResult<Self> {
        let meta = view
            .kv_get(&meta_key(table_id, index_id))?
            .map(|raw| Meta::decode(&raw))
            .transpose()?;
        let prefix = nodes_prefix(table_id, index_id);
        let mut key_buf = Vec::with_capacity(prefix.len() + 32);
        key_buf.extend_from_slice(&prefix);
        Ok(Self {
            view,
            #[cfg(test)]
            table_id,
            #[cfg(test)]
            index_id,
            prefix,
            meta,
            query,
            metric,
            interrupt,
            key_buf,
            scratch_vec: Vec::with_capacity(query.len()),
        })
    }

    /// Number of vectors in the index.
    pub fn len(&self) -> usize {
        self.meta.as_ref().map_or(0, |m| m.node_count)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// About the `ef` nearest vectors, nearest first. All of them, exactly, when there are no
    /// more than that or when the index was built for another distance.
    pub fn nearest(&mut self, ef: usize) -> SqlResult<Nearest> {
        self.interrupt.check()?;
        #[cfg(test)]
        if FORCE_GRAPH_HNSW_SEARCH.get() {
            return self.nearest_via_graph(ef);
        }
        let Some(meta) = self.meta.as_ref() else {
            return Ok(Vec::new());
        };
        if ef == 0 {
            return Ok(Vec::new());
        }
        let count = meta.node_count;
        let index_metric = meta.metric;
        if ef < count
            && index_metric == self.metric
            && let Some(mut cur) = self.entry_point()?
        {
            let max_layer = self.meta.as_ref().map_or(0, |m| m.max_layer);
            for layer in (1..=max_layer).rev() {
                self.interrupt.tick()?;
                cur = self.descend(cur, layer)?;
            }
            let found = self.search_layer(cur, ef)?;
            let expected = ef.min(self.meta.as_ref().map_or(0, |m| m.node_count));
            // A graph that yields fewer is damaged and cannot be trusted.
            if found.len() >= expected {
                return Ok(found
                    .into_iter()
                    .map(|c| (c.key.into_vec(), c.distance))
                    .collect());
            }
        }
        self.exact(ef)
    }

    #[cfg(test)]
    fn nearest_via_graph(&mut self, ef: usize) -> SqlResult<Nearest> {
        let Some(mut graph) = Graph::open(self.view, self.table_id, self.index_id, self.interrupt)?
        else {
            return Ok(Vec::new());
        };
        let count = graph.meta.node_count;
        if ef < count
            && graph.metric == self.metric
            && let Some(mut from) = graph.entry_point()?
        {
            for layer in (1..=graph.meta.max_layer).rev() {
                graph.interrupt.tick()?;
                from = graph.descend(self.query, from, layer)?;
            }
            let found = graph.search_layer(self.query, &[from], ef, 0)?;
            if found.len() >= ef.min(graph.meta.node_count) {
                return Ok(found
                    .into_iter()
                    .map(|c| (c.key.to_vec(), c.distance))
                    .collect());
            }
        }
        self.exact(ef)
    }

    fn load_step_node(&mut self, row_key: &[u8]) -> SqlResult<Option<StepNode>> {
        self.key_buf.truncate(self.prefix.len());
        self.key_buf.extend_from_slice(row_key);
        let mut out: Option<StepNode> = None;
        let query = self.query;
        let metric = self.metric;
        let scratch = &mut self.scratch_vec;
        let found = self.view.kv_get_with(&self.key_buf, &mut |raw| {
            let (layers, links_bytes) = parse_raw_node(raw, scratch)?;
            let distance = vector_distance(query, scratch, metric)?;
            out = Some(StepNode {
                key: row_key.into(),
                distance,
                layers,
                links: links_bytes.into(),
            });
            Ok(())
        })?;
        Ok(found.then(|| out.unwrap()))
    }

    fn entry_point(&mut self) -> SqlResult<Option<StepNode>> {
        let (ep_key, node_count) = match self.meta.as_ref() {
            Some(m) => (m.entry_point.clone(), m.node_count),
            None => return Ok(None),
        };
        if let Some(key) = ep_key {
            if let Some(node) = self.load_step_node(&key)? {
                return Ok(Some(node));
            }
        } else if node_count == 0 {
            return Ok(None);
        }
        self.elect_entry_point()
    }

    fn elect_entry_point(&mut self) -> SqlResult<Option<StepNode>> {
        let mut count = 0usize;
        let mut best: Option<StepNode> = None;
        for (key, raw) in self.view.kv_scan_prefix(&self.prefix)? {
            self.interrupt.tick()?;
            let row_key = &key[self.prefix.len()..];
            let (layers, links_bytes) = parse_raw_node(&raw, &mut self.scratch_vec)?;
            count += 1;
            let better = best
                .as_ref()
                .is_none_or(|b| (layers, Reverse(row_key)) > (b.layers, Reverse(b.key.as_ref())));
            if better {
                let distance = vector_distance(self.query, &self.scratch_vec, self.metric)?;
                best = Some(StepNode {
                    key: row_key.into(),
                    distance,
                    layers,
                    links: links_bytes.into(),
                });
            }
        }
        if let Some(meta) = self.meta.as_mut() {
            meta.node_count = count;
            meta.entry_point = best.as_ref().map(|b| b.key.to_vec());
            meta.max_layer = best.as_ref().map_or(0, |b| b.layers.saturating_sub(1));
        }
        Ok(best)
    }

    fn descend(&mut self, best: StepNode, layer: usize) -> SqlResult<StepNode> {
        descend_raw(
            self.view,
            self.prefix.len(),
            self.query,
            self.metric,
            self.interrupt,
            &mut self.key_buf,
            &mut self.scratch_vec,
            best,
            layer,
        )
    }

    fn search_layer(&mut self, from: StepNode, ef: usize) -> SqlResult<Vec<SearchCandidate>> {
        let initial_cap = ef
            .saturating_mul(8)
            .min(self.meta.as_ref().map_or(0, |m| m.node_count))
            .min(16_384);
        let mut seen: FastSet<Box<[u8]>> =
            FastSet::with_capacity_and_hasher(initial_cap, Default::default());
        let mut open: BinaryHeap<Reverse<OpenCandidate>> = BinaryHeap::new();
        let mut found: BinaryHeap<SearchCandidate> = BinaryHeap::new();

        let from_l0: Box<[u8]> = layer_links_slice(&from.links, from.layers, 0)?.into();
        seen.insert(from.key.clone());
        open.push(Reverse(OpenCandidate {
            distance: from.distance,
            key: from.key.clone(),
            links: from_l0,
        }));
        found.push(SearchCandidate {
            distance: from.distance,
            key: from.key,
        });

        let view = self.view;
        let prefix_len = self.prefix.len();
        let key_buf = &mut self.key_buf;
        let scratch = &mut self.scratch_vec;
        let query = self.query;
        let metric = self.metric;
        let interrupt = self.interrupt;

        while let Some(Reverse(current)) = open.pop() {
            interrupt.tick()?;
            if found.len() >= ef
                && found.peek().is_some_and(|worst| {
                    cmp_dist_key(current.distance, &current.key, worst.distance, &worst.key).is_gt()
                })
            {
                break;
            }
            for_each_slice_link(&current.links, |neighbor_key| {
                interrupt.tick()?;
                if seen.contains(neighbor_key) {
                    return Ok(());
                }
                seen.insert(neighbor_key.into());
                key_buf.truncate(prefix_len);
                key_buf.extend_from_slice(neighbor_key);
                view.kv_get_with(key_buf, &mut |raw| {
                    let (n_layers, n_links) = parse_raw_node(raw, scratch)?;
                    let distance = vector_distance(query, scratch, metric)?;
                    let keep = found.len() < ef
                        || found.peek().is_some_and(|worst| {
                            cmp_dist_key(distance, neighbor_key, worst.distance, &worst.key).is_lt()
                        });
                    if keep {
                        let l0: Box<[u8]> = layer_links_slice(n_links, n_layers, 0)?.into();
                        let key_box: Box<[u8]> = neighbor_key.into();
                        open.push(Reverse(OpenCandidate {
                            distance,
                            key: key_box.clone(),
                            links: l0,
                        }));
                        found.push(SearchCandidate {
                            distance,
                            key: key_box,
                        });
                        if found.len() > ef {
                            found.pop();
                        }
                    }
                    Ok(())
                })?;
                Ok(())
            })?;
        }
        Ok(found.into_sorted_vec())
    }

    /// The `limit` nearest vectors, by comparing all of them.
    fn exact(&mut self, limit: usize) -> SqlResult<Nearest> {
        self.interrupt.check()?;
        if self.meta.is_none() || limit == 0 {
            return Ok(Vec::new());
        }
        let mut all = Nearest::new();
        for (key, raw) in self.view.kv_scan_prefix(&self.prefix)? {
            self.interrupt.tick()?;
            let _ = parse_raw_node(&raw, &mut self.scratch_vec)?;
            let distance = vector_distance(self.query, &self.scratch_vec, self.metric)?;
            all.push((key[self.prefix.len()..].to_vec(), distance));
        }
        all.sort_by(|a, b| a.1.total_cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
        all.truncate(limit);
        Ok(all)
    }
}

/// The candidates a search for `k` results looks at.
pub fn hnsw_search_width(k: usize) -> usize {
    k.saturating_mul(8).max(64)
}

/// The `k` nearest vectors.
pub fn hnsw_search<V: KvView + ?Sized>(
    view: &V,
    table_id: u32,
    index_id: u32,
    query: &[f32],
    k: usize,
    metric: VectorMetric,
    interrupt: &Interrupt,
) -> SqlResult<Nearest> {
    let mut search = HnswSearch::new(view, table_id, index_id, query, metric, interrupt)?;
    let mut nearest = search.nearest(hnsw_search_width(k))?;
    nearest.truncate(k);
    Ok(nearest)
}

#[cfg(test)]
mod tests;
