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

use std::borrow::Borrow;
use std::cmp::{Ordering, Reverse};
use std::collections::{BTreeSet, BinaryHeap, HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::ops::Deref;
use std::rc::Rc;
use std::sync::Arc;

use kvist_store::WriteBatch;

use super::{BatchOverlayView, VectorMetric, vector_distance, vector_distance_le_bytes};
use crate::catalog::{KvView, PREFIX_VEC};
use crate::error::{SqlError, SqlResult};
use crate::interrupt::Interrupt;
use crate::memory::QueryMemoryBudget;
use crate::types::MAX_VECTOR_DIM;

/// Links a new vector gets on each layer.
const M: usize = 16;
/// Links a vector keeps on each layer. A new one always has room to take over a link from each
/// neighbor that it fills up.
const MAX_LINKS: usize = 2 * M;
/// Candidates considered when linking a new vector.
const EF_CONSTRUCTION: usize = 64;
const MAX_LEVEL: usize = 4;

/// Prototype toggle for PR B delete comparison (`KVIST_HNSW_DELETE_MODE=eager|no_shrink|lazy`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HnswDeleteMode {
    Eager,
    NoShrink,
    Lazy,
}

#[cfg(test)]
thread_local!(static TEST_DELETE_MODE: std::cell::Cell<Option<HnswDeleteMode>> = const { std::cell::Cell::new(None) });

pub fn current_delete_mode() -> HnswDeleteMode {
    #[cfg(test)]
    if let Some(m) = TEST_DELETE_MODE.get() {
        return m;
    }
    static MODE: std::sync::OnceLock<HnswDeleteMode> = std::sync::OnceLock::new();
    *MODE.get_or_init(
        || match std::env::var("KVIST_HNSW_DELETE_MODE").as_deref() {
            Ok("no_shrink") => HnswDeleteMode::NoShrink,
            Ok("lazy") => HnswDeleteMode::Lazy,
            _ => HnswDeleteMode::Eager,
        },
    )
}

/// Row keys with their distances, nearest first.
pub type Nearest = Vec<(Vec<u8>, f64)>;

type NodeId = usize;
type FastMap<K, V> = HashMap<K, V, foldhash::fast::RandomState>;
type FastSet<K> = HashSet<K, foldhash::fast::RandomState>;
type GraphChanges = Vec<(Vec<u8>, Option<Vec<u8>>)>;

/// Stack-inline key up to 22 bytes (covers INT/BIGINT/UUID row keys with zero heap allocation).
#[derive(Clone)]
enum InlineKey {
    Inline { len: u8, buf: [u8; 22] },
    Heap(Box<[u8]>),
}

impl InlineKey {
    #[inline]
    fn from_slice(s: &[u8]) -> Self {
        if s.len() <= 22 {
            let mut buf = [0u8; 22];
            buf[..s.len()].copy_from_slice(s);
            Self::Inline {
                len: s.len() as u8,
                buf,
            }
        } else {
            Self::Heap(s.into())
        }
    }

    #[inline]
    fn as_slice(&self) -> &[u8] {
        match self {
            Self::Inline { len, buf } => &buf[..usize::from(*len)],
            Self::Heap(b) => b,
        }
    }

    #[inline]
    fn into_vec(self) -> Vec<u8> {
        match self {
            Self::Inline { len, buf } => buf[..usize::from(len)].to_vec(),
            Self::Heap(b) => b.into_vec(),
        }
    }
}

impl Deref for InlineKey {
    type Target = [u8];

    #[inline]
    fn deref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl AsRef<[u8]> for InlineKey {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl Borrow<[u8]> for InlineKey {
    #[inline]
    fn borrow(&self) -> &[u8] {
        self.as_slice()
    }
}

impl PartialEq for InlineKey {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl Eq for InlineKey {}

impl Hash for InlineKey {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.as_slice().hash(state);
    }
}

impl PartialOrd for InlineKey {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for InlineKey {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        self.as_slice().cmp(other.as_slice())
    }
}

enum NodeLinks {
    /// Validated raw link bytes `[count: u16, (len: u16, key)...]` for `layer_count` layers.
    /// Avoids interning untouched neighbor keys into `Graph::ids` on read-only nodes.
    Raw {
        layer_count: u8,
        /// Set on the first pop in `Graph::search_layer`; a second pop upgrades to `Decoded`.
        popped: bool,
        bytes: Vec<u8>,
    },
    Decoded(Vec<Vec<NodeId>>),
}

impl NodeLinks {
    fn layer_count(&self) -> usize {
        match self {
            Self::Raw { layer_count, .. } => usize::from(*layer_count),
            Self::Decoded(layers) => layers.len(),
        }
    }

    fn link_count(&self, layer: usize) -> usize {
        match self {
            Self::Raw {
                layer_count, bytes, ..
            } => raw_layer_len(bytes, usize::from(*layer_count), layer),
            Self::Decoded(layers) => layers.get(layer).map_or(0, Vec::len),
        }
    }

    fn heap_bytes(&self) -> usize {
        match self {
            Self::Raw { bytes, .. } => bytes.capacity(),
            Self::Decoded(layers) => {
                layers.capacity() * std::mem::size_of::<Vec<NodeId>>()
                    + layers
                        .iter()
                        .map(|l| l.capacity() * std::mem::size_of::<NodeId>())
                        .sum::<usize>()
            }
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

impl Node {
    fn heap_bytes(&self) -> usize {
        self.vector.capacity() * std::mem::size_of::<f32>() + self.links.heap_bytes()
    }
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

/// Owned in-memory portion of an index's graph, reusable across multiple operations in one
/// statement while tracking its actual heap footprint.
struct GraphState {
    table_id: u32,
    index_id: u32,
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
    dirty_meta: bool,
    /// Heap bytes of `Rc<[u8]>` keys held in `slots` (including Rc strong/weak header).
    slot_keys_bytes: usize,
    /// Heap bytes of `Node` vectors and link buffers currently held in `slots`.
    nodes_bytes: usize,
}

/// The part of an index's graph that was looked at so far, with changes not yet written.
struct Graph<'a, 's, V: KvView + ?Sized> {
    view: &'a V,
    interrupt: &'a Interrupt,
    s: &'s mut GraphState,
}

fn id_of_parts(
    ids: &mut FastMap<Rc<[u8]>, NodeId>,
    slots: &mut Vec<Slot>,
    slot_keys_bytes: &mut usize,
    key: &[u8],
) -> NodeId {
    if let Some(&id) = ids.get(key) {
        return id;
    }
    let key: Rc<[u8]> = key.into();
    let id = slots.len();
    *slot_keys_bytes = slot_keys_bytes.saturating_add(key.len() + 2 * std::mem::size_of::<usize>());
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
    slot_keys_bytes: &mut usize,
    raw: &[u8],
) -> SqlResult<Node> {
    let mut links: Vec<Vec<NodeId>> = Vec::new();
    let (vector, layers) = decode_entry(raw, |layer, key| {
        links.resize_with(links.len().max(layer + 1), Vec::new);
        let id = id_of_parts(ids, slots, slot_keys_bytes, key);
        links[layer].push(id);
    })?;
    links.resize_with(layers, Vec::new);
    Ok(Node {
        vector,
        links: NodeLinks::Decoded(links),
    })
}

fn decode_node_raw(raw: &[u8]) -> SqlResult<Node> {
    let (vec_bytes, layer_count, links_bytes) = parse_raw_header(raw)?;
    validate_raw_links(links_bytes, layer_count)?;
    Ok(Node {
        vector: decode_le_f32s(vec_bytes),
        links: NodeLinks::Raw {
            layer_count: layer_count as u8,
            popped: false,
            bytes: links_bytes.to_vec(),
        },
    })
}

impl GraphState {
    fn open<V: KvView + ?Sized>(view: &V, table_id: u32, index_id: u32) -> SqlResult<Option<Self>> {
        let Some(meta) = view.kv_get(&meta_key(table_id, index_id))? else {
            return Ok(None);
        };
        let meta = Meta::decode(&meta)?;
        Ok(Some(Self::with_meta(table_id, index_id, meta)))
    }

    fn with_meta(table_id: u32, index_id: u32, meta: Meta) -> Self {
        let prefix = nodes_prefix(table_id, index_id);
        let mut key_buf = Vec::with_capacity(prefix.len() + 32);
        key_buf.extend_from_slice(&prefix);
        Self {
            table_id,
            index_id,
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
            dirty_meta: false,
            slot_keys_bytes: 0,
            nodes_bytes: 0,
        }
    }

    fn id_of(&mut self, key: &[u8]) -> NodeId {
        id_of_parts(
            &mut self.ids,
            &mut self.slots,
            &mut self.slot_keys_bytes,
            key,
        )
    }

    fn node_key(&self, key: &[u8]) -> Vec<u8> {
        [&self.prefix, key].concat()
    }

    fn set_slot_node(&mut self, id: NodeId, new_state: SlotState) {
        if let SlotState::Loaded(old) = &self.slots[id].node {
            self.nodes_bytes = self.nodes_bytes.saturating_sub(old.heap_bytes());
        }
        if let SlotState::Loaded(new) = &new_state {
            self.nodes_bytes = self.nodes_bytes.saturating_add(new.heap_bytes());
        }
        self.slots[id].node = new_state;
    }

    /// Real heap + inline footprint of this graph state (no fixed per-node guess).
    fn estimated_bytes(&self) -> usize {
        let slots_bytes = self.slots.capacity() * std::mem::size_of::<Slot>();
        let ids_bytes = self.ids.capacity() * (std::mem::size_of::<(Rc<[u8]>, NodeId)>() + 1);
        let visited_bytes = self.visited.capacity() * std::mem::size_of::<u32>();
        let changed_bytes = self.changed.len() * (std::mem::size_of::<NodeId>() + 16);
        let scratch_bytes = self.prefix.capacity()
            + self.key_buf.capacity()
            + self.link_scratch.capacity()
            + self.meta.entry_point.as_ref().map_or(0, Vec::capacity);
        std::mem::size_of::<Self>()
            + slots_bytes
            + self.slot_keys_bytes
            + self.nodes_bytes
            + ids_bytes
            + visited_bytes
            + changed_bytes
            + scratch_bytes
    }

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
            NodeLinks::Raw {
                layer_count, bytes, ..
            } => {
                let mut out = Vec::with_capacity(2 + node.vector.len() * 4 + 1 + bytes.len());
                out.extend_from_slice(&(node.vector.len() as u16).to_le_bytes());
                for v in &node.vector {
                    out.extend_from_slice(&v.to_le_bytes());
                }
                out.push(*layer_count);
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

impl<'a, 's, V: KvView + ?Sized> Graph<'a, 's, V> {
    fn attach(view: &'a V, interrupt: &'a Interrupt, s: &'s mut GraphState) -> Self {
        Self { view, interrupt, s }
    }

    fn next_visit_gen(&mut self) -> u32 {
        self.s.visit_gen = self.s.visit_gen.wrapping_add(1);
        if self.s.visit_gen == 0 {
            self.s.visited.fill(0);
            self.s.visit_gen = 1;
        }
        if self.s.visited.len() < self.s.slots.len() {
            self.s.visited.resize(self.s.slots.len(), 0);
        }
        self.s.visit_gen
    }

    fn mark_visited(&mut self, id: NodeId, visit_gen: u32) -> bool {
        if id >= self.s.visited.len() {
            self.s.visited.resize(id + 1, 0);
        }
        let slot = &mut self.s.visited[id];
        if *slot == visit_gen {
            return false;
        }
        *slot = visit_gen;
        true
    }

    fn id_of(&mut self, key: &[u8]) -> NodeId {
        self.s.id_of(key)
    }

    fn decode_node(&mut self, raw: &[u8]) -> SqlResult<Node> {
        #[cfg(test)]
        if FORCE_GRAPH_HNSW_INSERT.get() {
            return decode_node_parts(
                &mut self.s.ids,
                &mut self.s.slots,
                &mut self.s.slot_keys_bytes,
                raw,
            );
        }
        decode_node_raw(raw)
    }

    /// Reads a vector if needed. `false` means that it is not in the index.
    fn load(&mut self, id: NodeId) -> SqlResult<bool> {
        if matches!(self.s.slots[id].node, SlotState::NotLoaded) {
            self.s.key_buf.truncate(self.s.prefix.len());
            self.s.key_buf.extend_from_slice(&self.s.slots[id].key);
            let mut decoded: Option<Node> = None;
            #[cfg(test)]
            let eager_decode = FORCE_GRAPH_HNSW_INSERT.get();
            #[cfg(not(test))]
            let eager_decode = false;
            let ids = &mut self.s.ids;
            let slots = &mut self.s.slots;
            let slot_keys_bytes = &mut self.s.slot_keys_bytes;
            let found = self.view.kv_get_with(&self.s.key_buf, &mut |raw| {
                decoded = Some(if eager_decode {
                    decode_node_parts(ids, slots, slot_keys_bytes, raw)?
                } else {
                    decode_node_raw(raw)?
                });
                Ok(())
            })?;
            let state = match found {
                false => SlotState::Missing,
                true => SlotState::Loaded(decoded.unwrap()),
            };
            self.s.set_slot_node(id, state);
        }
        Ok(matches!(self.s.slots[id].node, SlotState::Loaded(_)))
    }

    /// Upgrades a loaded `Raw` node's links to `Decoded` once when traversed repeatedly during
    /// search, avoiding re-parsing var-length link bytes and re-hashing neighbor keys on hot hubs.
    fn ensure_decoded(&mut self, id: NodeId) {
        let is_raw = matches!(
            &self.s.slots[id].node,
            SlotState::Loaded(Node {
                links: NodeLinks::Raw { .. },
                ..
            })
        );
        if !is_raw {
            return;
        }
        let (layer_count, raw_bytes) = match &mut self.s.slots[id].node {
            SlotState::Loaded(node) => match &mut node.links {
                NodeLinks::Raw {
                    layer_count, bytes, ..
                } => {
                    let lc = usize::from(*layer_count);
                    self.s.nodes_bytes = self.s.nodes_bytes.saturating_sub(bytes.capacity());
                    (lc, std::mem::take(bytes))
                }
                NodeLinks::Decoded(_) => unreachable!(),
            },
            _ => unreachable!(),
        };
        let mut layers = Vec::with_capacity(layer_count);
        let mut off = 0usize;
        for _ in 0..layer_count {
            let count = usize::from(u16::from_le_bytes([raw_bytes[off], raw_bytes[off + 1]]));
            off += 2;
            let mut list = Vec::with_capacity(count);
            for _ in 0..count {
                let len = usize::from(u16::from_le_bytes([raw_bytes[off], raw_bytes[off + 1]]));
                off += 2;
                let oid = self.s.id_of(&raw_bytes[off..off + len]);
                list.push(oid);
                off += len;
            }
            layers.push(list);
        }
        let new_links = NodeLinks::Decoded(layers);
        self.s.nodes_bytes = self.s.nodes_bytes.saturating_add(new_links.heap_bytes());
        if let SlotState::Loaded(node) = &mut self.s.slots[id].node {
            node.links = new_links;
        }
    }

    /// A vector that [`Self::load`] found.
    fn node(&self, id: NodeId) -> &Node {
        match &self.s.slots[id].node {
            SlotState::Loaded(node) => node,
            _ => unreachable!("HNSW node used before it was loaded"),
        }
    }

    fn link_count(&self, id: NodeId, layer: usize) -> usize {
        self.node(id).links.link_count(layer)
    }

    /// Returns the neighbor `NodeId`s of `id` on `layer`, interning keys only for this layer.
    fn fill_layer_link_ids(&mut self, id: NodeId, layer: usize, out: &mut Vec<NodeId>) {
        out.clear();
        let links = match &self.s.slots[id].node {
            SlotState::Loaded(node) => &node.links,
            _ => unreachable!("HNSW node used before it was loaded"),
        };
        match links {
            NodeLinks::Decoded(layers) => {
                if let Some(l) = layers.get(layer) {
                    out.extend_from_slice(l);
                }
            }
            NodeLinks::Raw {
                layer_count, bytes, ..
            } => {
                let Some((start, end)) = raw_layer_span(bytes, usize::from(*layer_count), layer)
                else {
                    return;
                };
                self.s.link_scratch.clear();
                self.s.link_scratch.extend_from_slice(&bytes[start..end]);
                let count = usize::from(u16::from_le_bytes([
                    self.s.link_scratch[0],
                    self.s.link_scratch[1],
                ]));
                out.reserve(count);
                let mut off = 2;
                let ids = &mut self.s.ids;
                let slots = &mut self.s.slots;
                let slot_keys_bytes = &mut self.s.slot_keys_bytes;
                for _ in 0..count {
                    let len = usize::from(u16::from_le_bytes([
                        self.s.link_scratch[off],
                        self.s.link_scratch[off + 1],
                    ]));
                    off += 2;
                    let oid = id_of_parts(
                        ids,
                        slots,
                        slot_keys_bytes,
                        &self.s.link_scratch[off..off + len],
                    );
                    out.push(oid);
                    off += len;
                }
            }
        }
    }

    fn layer_link_ids(&mut self, id: NodeId, layer: usize) -> Vec<NodeId> {
        let mut out = Vec::new();
        self.fill_layer_link_ids(id, layer, &mut out);
        out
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
                NodeLinks::Raw {
                    layer_count, bytes, ..
                } => {
                    if let Some(start) = raw_layer_start(bytes, usize::from(*layer_count), layer) {
                        let map = by_key.get_or_insert_with(|| {
                            let mut m =
                                FastMap::with_capacity_and_hasher(nodes.len(), Default::default());
                            for (idx, &id) in nodes.iter().enumerate() {
                                m.insert(&*self.s.slots[id].key, idx);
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
            NodeLinks::Raw {
                layer_count, bytes, ..
            } => raw_has_link(
                bytes,
                usize::from(*layer_count),
                layer,
                &self.s.slots[b].key,
            ),
        }
    }

    fn link(&mut self, a: NodeId, b: NodeId, layer: usize) {
        for (from, to) in [(a, b), (b, a)] {
            let to_key = self.s.slots[to].key.clone();
            let (added, before, after) = match &mut self.s.slots[from].node {
                SlotState::Loaded(node) => {
                    let before = node.links.heap_bytes();
                    let added = match &mut node.links {
                        NodeLinks::Decoded(layers) => {
                            if layers[layer].contains(&to) {
                                false
                            } else {
                                layers[layer].push(to);
                                true
                            }
                        }
                        NodeLinks::Raw {
                            layer_count, bytes, ..
                        } => raw_push_link_if_absent(
                            bytes,
                            usize::from(*layer_count),
                            layer,
                            &to_key,
                        ),
                    };
                    let after = node.links.heap_bytes();
                    (added, before, after)
                }
                _ => unreachable!("HNSW node changed before it was loaded"),
            };
            self.s.nodes_bytes = self
                .s
                .nodes_bytes
                .saturating_sub(before)
                .saturating_add(after);
            if added {
                self.s.changed.insert(from);
            }
        }
    }

    fn unlink(&mut self, a: NodeId, b: NodeId, layer: usize) {
        for (from, to) in [(a, b), (b, a)] {
            let to_key = self.s.slots[to].key.clone();
            let (removed, before, after) = match &mut self.s.slots[from].node {
                SlotState::Loaded(node) => {
                    let before = node.links.heap_bytes();
                    let removed = match &mut node.links {
                        NodeLinks::Decoded(layers) => {
                            let before_len = layers[layer].len();
                            layers[layer].retain(|&other| other != to);
                            layers[layer].len() != before_len
                        }
                        NodeLinks::Raw {
                            layer_count, bytes, ..
                        } => raw_remove_link(bytes, usize::from(*layer_count), layer, &to_key),
                    };
                    let after = node.links.heap_bytes();
                    (removed, before, after)
                }
                _ => unreachable!("HNSW node changed before it was loaded"),
            };
            self.s.nodes_bytes = self
                .s
                .nodes_bytes
                .saturating_sub(before)
                .saturating_add(after);
            if removed {
                self.s.changed.insert(from);
            }
        }
    }

    fn set_layer_links(&mut self, id: NodeId, layer: usize, live: Vec<NodeId>) {
        let keys: Option<Vec<Rc<[u8]>>> = match &self.node(id).links {
            NodeLinks::Raw { .. } => Some(
                live.iter()
                    .map(|&oid| self.s.slots[oid].key.clone())
                    .collect(),
            ),
            NodeLinks::Decoded(_) => None,
        };
        self.s.changed.insert(id);
        let (before, after) = match &mut self.s.slots[id].node {
            SlotState::Loaded(node) => {
                let before = node.links.heap_bytes();
                match &mut node.links {
                    NodeLinks::Decoded(layers) => layers[layer] = live,
                    NodeLinks::Raw {
                        layer_count, bytes, ..
                    } => {
                        raw_replace_layer(
                            bytes,
                            usize::from(*layer_count),
                            layer,
                            keys.as_deref().unwrap(),
                        );
                    }
                }
                (before, node.links.heap_bytes())
            }
            _ => unreachable!("HNSW node changed before it was loaded"),
        };
        self.s.nodes_bytes = self
            .s
            .nodes_bytes
            .saturating_sub(before)
            .saturating_add(after);
    }

    fn distance(&self, a: NodeId, b: NodeId) -> SqlResult<f64> {
        vector_distance(&self.node(a).vector, &self.node(b).vector, self.s.metric)
    }

    fn candidate(&self, query: &[f32], id: NodeId) -> SqlResult<Candidate> {
        Ok(Candidate {
            distance: vector_distance(query, &self.node(id).vector, self.s.metric)?,
            key: self.s.slots[id].key.clone(),
            id,
        })
    }

    /// Every vector of the index, whether or not the graph reaches it (including nodes added
    /// in-memory during the current batch and excluding nodes removed in-memory).
    fn load_all(&mut self) -> SqlResult<Vec<NodeId>> {
        for (key, raw) in self.view.kv_scan_prefix(&self.s.prefix)? {
            self.interrupt.tick()?;
            let id = self.id_of(&key[self.s.prefix.len()..]);
            if matches!(self.s.slots[id].node, SlotState::NotLoaded) {
                let node = self.decode_node(&raw)?;
                self.s.set_slot_node(id, SlotState::Loaded(node));
            }
        }
        let all = self
            .s
            .slots
            .iter()
            .enumerate()
            .filter_map(|(id, slot)| matches!(slot.node, SlotState::Loaded(_)).then_some(id))
            .collect();
        Ok(all)
    }

    /// The entry point. If the header names none that exists, the graph is damaged, and the header
    /// is corrected from the vectors themselves.
    fn entry_point(&mut self) -> SqlResult<Option<NodeId>> {
        if let Some(key) = self.s.meta.entry_point.clone() {
            let id = self.id_of(&key);
            if self.load(id)? {
                return Ok(Some(id));
            }
        } else if self.s.meta.node_count == 0 {
            return Ok(None);
        }
        self.elect_entry_point()
    }

    /// Picks the vector on the highest layer as entry point and counts the vectors.
    fn elect_entry_point(&mut self) -> SqlResult<Option<NodeId>> {
        let all = self.load_all()?;
        self.s.meta.node_count = all.len();
        let best = all.into_iter().max_by_key(|&id| {
            (
                self.node(id).links.layer_count(),
                Reverse(self.s.slots[id].key.clone()),
            )
        });
        self.set_entry_point(best);
        self.s.dirty_meta = true;
        Ok(best)
    }

    fn set_entry_point(&mut self, id: Option<NodeId>) {
        self.s.meta.entry_point = id.map(|id| self.s.slots[id].key.to_vec());
        self.s.meta.max_layer =
            id.map_or(0, |id| self.node(id).links.layer_count().saturating_sub(1));
        self.s.dirty_meta = true;
    }

    /// Walks to the vector nearest to `query` on one layer, as far as links lead closer.
    fn descend(&mut self, query: &[f32], from: NodeId, layer: usize) -> SqlResult<NodeId> {
        let mut best_id = from;
        let mut best_dist = vector_distance(query, &self.node(from).vector, self.s.metric)?;
        loop {
            self.interrupt.tick()?;
            self.ensure_decoded(best_id);
            let mut next_id = best_id;
            let mut next_dist = best_dist;
            for id in self.live_links(best_id, layer)? {
                self.interrupt.tick()?;
                let d = vector_distance(query, &self.node(id).vector, self.s.metric)?;
                if cmp_dist_key(
                    d,
                    &self.s.slots[id].key,
                    next_dist,
                    &self.s.slots[next_id].key,
                )
                .is_lt()
                {
                    next_id = id;
                    next_dist = d;
                }
            }
            if next_id == best_id {
                return Ok(best_id);
            }
            best_id = next_id;
            best_dist = next_dist;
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
            // Upgrade `Raw` -> `Decoded` only on a second pop so small batches (e.g. 2-row
            // INSERT) avoid interning all layers of hubs visited only once.
            let should_decode = match &mut self.s.slots[current.id].node {
                SlotState::Loaded(Node {
                    links: NodeLinks::Raw { popped, .. },
                    ..
                }) => {
                    if *popped {
                        true
                    } else {
                        *popped = true;
                        false
                    }
                }
                _ => false,
            };
            if should_decode {
                self.ensure_decoded(current.id);
            }
            self.fill_layer_link_ids(current.id, layer, &mut neighbors);
            for &id in &neighbors {
                self.interrupt.tick()?;
                if !self.mark_visited(id, visit_gen) || !self.load(id)? {
                    continue;
                }
                let distance = vector_distance(query, &self.node(id).vector, self.s.metric)?;
                let keep = found.len() < ef
                    || found.peek().is_some_and(|worst| {
                        cmp_dist_key(distance, &self.s.slots[id].key, worst.distance, &worst.key)
                            .is_lt()
                    });
                if keep {
                    let candidate = Candidate {
                        distance,
                        key: self.s.slots[id].key.clone(),
                        id,
                    };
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
            let keys = || self.s.slots[b.1].key.cmp(&self.s.slots[a.1].key);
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
        self.s.set_slot_node(
            id,
            SlotState::Loaded(Node {
                vector: vector.to_vec(),
                links: NodeLinks::Decoded(vec![Vec::new(); level + 1]),
            }),
        );
        self.s.changed.insert(id);
        self.s.meta.node_count += 1;
        self.s.dirty_meta = true;
        let Some(mut nearest) = entry_point else {
            self.set_entry_point(Some(id));
            return Ok(());
        };
        let top = self.s.meta.max_layer;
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
        self.remove_with_mode(id, HnswDeleteMode::Eager)
    }

    fn remove_with_mode(&mut self, id: NodeId, mode: HnswDeleteMode) -> SqlResult<()> {
        let was_entry_point = self.s.meta.entry_point.as_deref() == Some(&*self.s.slots[id].key);
        let mut heir = None;
        for layer in (0..self.node(id).links.layer_count()).rev() {
            let peers = self.live_links(id, layer)?;
            for &peer in &peers {
                self.unlink(id, peer, layer);
            }
            self.reconnect_with_mode(&peers, layer, mode == HnswDeleteMode::NoShrink)?;
            // Layers are connected, so the first one with a link has the highest vectors left.
            heir = heir.or_else(|| peers.first().copied());
        }
        self.s.set_slot_node(id, SlotState::Missing);
        self.s.changed.insert(id);
        self.s.meta.node_count = self.s.meta.node_count.saturating_sub(1);
        self.s.dirty_meta = true;
        match heir {
            Some(heir) if self.s.meta.node_count > 0 => {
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
    fn reconnect_with_mode(
        &mut self,
        peers: &[NodeId],
        layer: usize,
        avoid_shrink: bool,
    ) -> SqlResult<()> {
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
        if avoid_shrink {
            // Pass 1: merge components preferring pairs where both peers have room (< MAX_LINKS),
            // avoiding degree overflow and second-hop `shrink` cascades.
            pairs.retain(|&(_, i, j)| {
                let (a, b) = (root(&mut group, i), root(&mut group, j));
                if a == b {
                    return true;
                }
                if self.link_count(peers[i], layer) < MAX_LINKS
                    && self.link_count(peers[j], layer) < MAX_LINKS
                {
                    group[a] = b;
                    self.link(peers[i], peers[j], layer);
                    return false;
                }
                true
            });
        }
        // Merge any remaining disconnected components.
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
            if !avoid_shrink || self.link_count(peer, layer) > MAX_LINKS {
                self.shrink(peer, layer)?;
            }
        }
        Ok(())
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
    state: GraphState,
    interrupt: &'a Interrupt,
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
            state: GraphState::with_meta(table_id, index_id, meta),
            interrupt,
        }
    }

    /// Adds a vector to the in-memory graph.
    pub fn insert(&mut self, row_key: &[u8], vector: &[f32]) -> SqlResult<()> {
        kvist_store::check_blocking_allowed("hnsw_build")?;
        self.interrupt.check()?;
        // Nodes hold the number of dimensions in 16 bits.
        if vector.len() > MAX_VECTOR_DIM {
            return Err(SqlError::Pg {
                code: "54000",
                message: format!("vector cannot have more than {MAX_VECTOR_DIM} dimensions"),
            });
        }
        Graph::attach(&EMPTY_VIEW, self.interrupt, &mut self.state).insert(row_key, vector)
    }

    /// Serializes the finished graph into `batch`, writing the header and each node once.
    /// Does nothing if no vectors were inserted.
    pub fn finish(mut self, batch: &mut WriteBatch) -> SqlResult<()> {
        kvist_store::check_blocking_allowed("hnsw_build")?;
        self.interrupt.check()?;
        if self.state.meta.node_count == 0 {
            return Ok(());
        }
        self.state.visited = Vec::new();
        self.state.ids = FastMap::default();
        self.state.link_scratch = Vec::new();
        let meta = self.state.meta.encode();
        batch.put(meta_key(self.state.table_id, self.state.index_id), meta);
        let changed = std::mem::take(&mut self.state.changed);
        for id in changed {
            #[cfg(test)]
            ON_HNSW_FINISH_NODE.with(|hook| {
                if let Some(f) = hook.borrow_mut().as_mut() {
                    f();
                }
            });
            self.interrupt.tick()?;
            let key = self.state.node_key(&self.state.slots[id].key);
            let value = match &self.state.slots[id].node {
                SlotState::Loaded(node) => Some(self.state.encode_node(node)),
                _ => None,
            };
            // Release vector and link buffers as each node moves into `batch`.
            if let SlotState::Loaded(node) = &mut self.state.slots[id].node {
                node.vector = Vec::new();
                node.links = NodeLinks::Decoded(Vec::new());
            }
            match value {
                Some(value) => batch.put(key, value),
                None => batch.delete(key),
            };
        }
        self.interrupt.check()?;
        Ok(())
    }
}

/// Default cap on in-memory HNSW graph state per statement before spilling to the statement overlay.
const DEFAULT_HNSW_BATCH_SPILL_BYTES: usize = 128 * 1024 * 1024;
const MIN_HNSW_BATCH_SPILL_BYTES: usize = 16 * 1024;
/// After this many consecutive spills that each held at most one row, disable `HnswBatch` for the
/// remainder of the statement so high-dim / tight-budget workloads fall back to `hnsw_insert_fast`.
const MAX_CONSECUTIVE_SINGLE_ROW_SPILLS: u8 = 2;

#[cfg(test)]
thread_local!(static HNSW_BATCH_SPILLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) });

#[cfg(test)]
pub(crate) fn record_hnsw_batch_spill() {
    HNSW_BATCH_SPILLS.set(HNSW_BATCH_SPILLS.get() + 1);
}

#[cfg(test)]
pub(crate) fn hnsw_batch_spills() -> usize {
    HNSW_BATCH_SPILLS.get()
}

#[cfg(test)]
pub(crate) fn reset_hnsw_batch_spills() {
    HNSW_BATCH_SPILLS.set(0);
}

/// Statement-scoped HNSW graph cache: keeps touched nodes in memory across rows of one DML
/// statement, writing each modified node once on flush (or on spill when `spill_limit_bytes` or
/// global/query memory headroom is exceeded).
pub struct HnswBatch {
    graphs: FastMap<(u32, u32), GraphState>,
    /// Indexes bypassed for this statement because even one `EF_CONSTRUCTION` working set cannot
    /// fit in `spill_limit_bytes` (so `hnsw_insert_fast` avoids thrashing on tiny `work_mem`).
    bypassed: FastSet<(u32, u32)>,
    spill_limit_bytes: usize,
    budget: Option<Arc<QueryMemoryBudget>>,
    reserved_bytes: usize,
    row_touched: bool,
    rows_since_spill: usize,
    consecutive_single_row_spills: u8,
}

impl Drop for HnswBatch {
    fn drop(&mut self) {
        self.release_reservation();
    }
}

impl HnswBatch {
    pub fn new(enforced_work_mem_bytes: u64) -> Self {
        let spill_limit_bytes = if enforced_work_mem_bytes > 0 {
            usize::try_from(enforced_work_mem_bytes / 2)
                .unwrap_or(DEFAULT_HNSW_BATCH_SPILL_BYTES)
                .clamp(MIN_HNSW_BATCH_SPILL_BYTES, DEFAULT_HNSW_BATCH_SPILL_BYTES)
        } else {
            DEFAULT_HNSW_BATCH_SPILL_BYTES
        };
        let budget = crate::memory::is_tracking_active()
            .then(crate::memory::current_query)
            .flatten();
        Self {
            graphs: FastMap::default(),
            bypassed: FastSet::default(),
            spill_limit_bytes,
            budget,
            reserved_bytes: 0,
            row_touched: false,
            rows_since_spill: 0,
            consecutive_single_row_spills: 0,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.graphs.is_empty()
    }

    pub fn is_bypassed(&self, index: (u32, u32)) -> bool {
        self.bypassed.contains(&index)
    }

    /// Returns `true` if `index` should use `HnswBatch` for an insert of `dim` floats.
    /// When the index is not yet cached and even `EF_CONSTRUCTION` vectors exceed
    /// `spill_limit_bytes`, marks `index` bypassed so every row uses `hnsw_insert_fast` directly.
    pub fn accepts_insert(&mut self, index: (u32, u32), dim: usize) -> bool {
        if self.bypassed.contains(&index) {
            return false;
        }
        if !self.graphs.contains_key(&index) {
            let min_working_set = dim.saturating_mul(std::mem::size_of::<f32>() * EF_CONSTRUCTION);
            if min_working_set > self.spill_limit_bytes {
                self.bypassed.insert(index);
                return false;
            }
        }
        true
    }

    /// Real heap + inline footprint of all cached graph states.
    pub fn total_bytes(&self) -> usize {
        self.graphs.values().map(GraphState::estimated_bytes).sum()
    }

    pub fn needs_spill(&self) -> bool {
        !self.graphs.is_empty() && self.total_bytes() >= self.spill_limit_bytes
    }

    /// Marks the end of a table row and returns `true` if any HNSW index was touched by that row.
    pub fn note_row(&mut self) -> bool {
        if !std::mem::replace(&mut self.row_touched, false) {
            return false;
        }
        self.rows_since_spill += 1;
        true
    }

    /// Records a completed spill and returns `true` if repeated single-row spills indicate that
    /// the remaining rows of this statement should fall back to `hnsw_insert_fast` / `hnsw_delete`.
    pub fn record_spill_and_check_fallback(&mut self) -> bool {
        if self.rows_since_spill <= 1 {
            self.consecutive_single_row_spills =
                self.consecutive_single_row_spills.saturating_add(1);
        } else {
            self.consecutive_single_row_spills = 0;
        }
        self.rows_since_spill = 0;
        self.consecutive_single_row_spills >= MAX_CONSECUTIVE_SINGLE_ROW_SPILLS
    }

    /// Speculatively aligns the query/global memory reservation with [`Self::total_bytes`] without
    /// shedding other queries or incrementing OOM counters. Returns `false` when memory is tight
    /// and the caller should spill instead.
    pub fn try_sync_reservation(&mut self) -> bool {
        let Some(ref budget) = self.budget else {
            return true;
        };
        let target = self.total_bytes();
        if target > self.reserved_bytes {
            let add = target - self.reserved_bytes;
            if !budget.try_reserve_direct_no_oom(add as u64) {
                return false;
            }
            self.reserved_bytes = target;
        } else if self.reserved_bytes > target {
            let freed = self.reserved_bytes - target;
            budget.release_direct(freed as u64);
            self.reserved_bytes = target;
        }
        true
    }

    fn release_reservation(&mut self) {
        let freed = std::mem::take(&mut self.reserved_bytes);
        if freed > 0
            && let Some(ref budget) = self.budget
        {
            budget.release_direct(freed as u64);
        }
    }

    /// Adds a vector to `(table_id, index_id)` in memory (or replaces an existing entry for
    /// `row_key`).
    pub fn insert<V: KvView + ?Sized>(
        &mut self,
        view: &V,
        (table_id, index_id): (u32, u32),
        metric: VectorMetric,
        row_key: &[u8],
        vector: &[f32],
        interrupt: &Interrupt,
    ) -> SqlResult<()> {
        interrupt.check()?;
        if vector.len() > MAX_VECTOR_DIM {
            return Err(SqlError::Pg {
                code: "54000",
                message: format!("vector cannot have more than {MAX_VECTOR_DIM} dimensions"),
            });
        }
        let state = match self.graphs.entry((table_id, index_id)) {
            std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
            std::collections::hash_map::Entry::Vacant(e) => {
                let opened = GraphState::open(view, table_id, index_id)?.unwrap_or_else(|| {
                    let meta = Meta {
                        metric,
                        ..Meta::default()
                    };
                    GraphState::with_meta(table_id, index_id, meta)
                });
                e.insert(opened)
            }
        };
        Graph::attach(view, interrupt, state).insert(row_key, vector)?;
        self.row_touched = true;
        Ok(())
    }

    /// Removes `row_key` from `(table_id, index_id)` in memory if present.
    pub fn delete<V: KvView + ?Sized>(
        &mut self,
        view: &V,
        table_id: u32,
        index_id: u32,
        row_key: &[u8],
        interrupt: &Interrupt,
    ) -> SqlResult<()> {
        self.delete_ex(view, table_id, index_id, row_key, false, interrupt)
    }

    /// Removes `row_key` from `(table_id, index_id)` honoring `KVIST_HNSW_DELETE_MODE` (`UPDATE`
    /// stays eager so reused row keys never retain stale incoming links to another vector).
    pub fn delete_ex<V: KvView + ?Sized>(
        &mut self,
        view: &V,
        table_id: u32,
        index_id: u32,
        row_key: &[u8],
        for_update: bool,
        interrupt: &Interrupt,
    ) -> SqlResult<()> {
        interrupt.check()?;
        let mode = match (current_delete_mode(), for_update) {
            (HnswDeleteMode::Lazy, true) => HnswDeleteMode::NoShrink,
            (m, _) => m,
        };
        let state = match self.graphs.entry((table_id, index_id)) {
            std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
            std::collections::hash_map::Entry::Vacant(e) => {
                let Some(opened) = GraphState::open(view, table_id, index_id)? else {
                    return Ok(());
                };
                e.insert(opened)
            }
        };
        if mode == HnswDeleteMode::Lazy && state.meta.entry_point.as_deref() != Some(row_key) {
            let id = state.id_of(row_key);
            let exists = match &state.slots[id].node {
                SlotState::Loaded(_) => true,
                SlotState::Missing => false,
                SlotState::NotLoaded => {
                    state.key_buf.truncate(state.prefix.len());
                    state.key_buf.extend_from_slice(row_key);
                    view.kv_get_with(&state.key_buf, &mut |_| Ok(()))?
                }
            };
            if !exists {
                return Ok(());
            }
            state.set_slot_node(id, SlotState::Missing);
            state.changed.insert(id);
            state.meta.node_count = state.meta.node_count.saturating_sub(1);
            state.dirty_meta = true;
            self.row_touched = true;
            return Ok(());
        }
        let mut graph = Graph::attach(view, interrupt, state);
        let id = graph.id_of(row_key);
        if !graph.load(id)? {
            return Ok(());
        }
        let remove_mode = if mode == HnswDeleteMode::Lazy {
            HnswDeleteMode::NoShrink
        } else {
            mode
        };
        graph.remove_with_mode(id, remove_mode)?;
        self.row_touched = true;
        Ok(())
    }

    /// Encodes every modified node and header into `batch`, releasing in-memory buffers as it goes.
    pub fn flush_to_batch(
        &mut self,
        batch: &mut WriteBatch,
        interrupt: &Interrupt,
    ) -> SqlResult<()> {
        if self.graphs.is_empty() {
            self.release_reservation();
            return Ok(());
        }
        interrupt.check()?;
        let graphs = std::mem::take(&mut self.graphs);
        self.release_reservation();
        let mut ordered: Vec<((u32, u32), GraphState)> = graphs.into_iter().collect();
        ordered.sort_by_key(|(key, _)| *key);
        for (_, mut state) in ordered {
            interrupt.check()?;
            if !state.dirty_meta && state.changed.is_empty() {
                continue;
            }
            state.visited = Vec::new();
            state.ids = FastMap::default();
            state.link_scratch = Vec::new();
            let changed = std::mem::take(&mut state.changed);
            batch.reserve(changed.len() + 1);
            for id in changed {
                interrupt.tick()?;
                let key = state.node_key(&state.slots[id].key);
                let value = match &state.slots[id].node {
                    SlotState::Loaded(node) => Some(state.encode_node(node)),
                    _ => None,
                };
                if let SlotState::Loaded(node) = &mut state.slots[id].node {
                    node.vector = Vec::new();
                    node.links = NodeLinks::Decoded(Vec::new());
                }
                match value {
                    Some(value) => batch.put(key, value),
                    None => batch.delete(key),
                };
            }
            if state.meta.node_count > 0 {
                batch.put(
                    meta_key(state.table_id, state.index_id),
                    state.meta.encode(),
                );
            } else if state.dirty_meta {
                batch.delete(meta_key(state.table_id, state.index_id));
            }
        }
        interrupt.check()?;
        Ok(())
    }

    /// Drains all buffered HNSW changes into a fresh `WriteBatch` for mid-statement overlay spills.
    pub fn drain_into_step(
        &mut self,
        branch: &str,
        interrupt: &Interrupt,
    ) -> SqlResult<WriteBatch> {
        let mut step = WriteBatch::new(branch);
        self.flush_to_batch(&mut step, interrupt)?;
        Ok(step)
    }
}

#[cfg(test)]
thread_local!(static FORCE_GRAPH_HNSW_INSERT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) });

/// Test-only switch to force the non-batched graph oracle path for HNSW writes.
#[inline]
pub(crate) fn hnsw_force_graph_insert() -> bool {
    #[cfg(test)]
    {
        FORCE_GRAPH_HNSW_INSERT.get()
    }
    #[cfg(not(test))]
    {
        false
    }
}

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
    let mut state = GraphState::open(view, table_id, index_id)?.unwrap_or_else(|| {
        let meta = Meta {
            metric,
            ..Meta::default()
        };
        GraphState::with_meta(table_id, index_id, meta)
    });
    Graph::attach(view, interrupt, &mut state).insert(row_key, vector)?;
    let meta = state.meta.encode();
    Ok((state.into_changes(), meta))
}

struct InsertCandidate {
    distance: f64,
    key: InlineKey,
    vector: Vec<f32>,
    layers: usize,
    all_links: Vec<u8>,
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
                let (vec_bytes, n_layers, n_links) = parse_raw_header(raw)?;
                if n_layers <= layer {
                    return Ok(());
                }
                let n_dist = vector_distance_le_bytes(query, vec_bytes, metric)?;
                let (cur_dist, cur_key) = match next.as_ref() {
                    Some(n) => (n.distance, n.key.as_slice()),
                    None => (best.distance, best.key.as_slice()),
                };
                if cmp_dist_key(n_dist, neighbor_key, cur_dist, cur_key).is_lt() {
                    validate_raw_links(n_links, n_layers)?;
                    next = Some(StepNode {
                        key: InlineKey::from_slice(neighbor_key),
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

/// Cap on evicted `InsertCandidate`s kept for `Graph::shrink` reuse during `hnsw_insert_fast`.
const INSERT_REUSE_BUDGET_BYTES: usize = 256 * 1024;

#[allow(clippy::too_many_arguments)]
fn search_layer_for_insert<V: KvView + ?Sized>(
    view: &V,
    prefix_len: usize,
    query: &[f32],
    metric: VectorMetric,
    node_count: usize,
    interrupt: &Interrupt,
    key_buf: &mut Vec<u8>,
    from: &[InsertCandidate],
    ef: usize,
    layer: usize,
    reusable: &mut Vec<InsertCandidate>,
    reuse_bytes: &mut usize,
) -> SqlResult<Vec<InsertCandidate>> {
    let initial_cap = ef.saturating_mul(8).min(node_count).min(16_384);
    let mut seen: FastSet<InlineKey> =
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
                layers: seed.layers,
                all_links: seed.all_links.clone(),
            });
            if found.len() > ef
                && let Some(evicted) = found.pop()
            {
                let cost = evicted.vector.len() * 4 + evicted.all_links.len();
                if *reuse_bytes + cost <= INSERT_REUSE_BUDGET_BYTES {
                    *reuse_bytes += cost;
                    reusable.push(evicted);
                }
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
            seen.insert(InlineKey::from_slice(neighbor_key));
            key_buf.truncate(prefix_len);
            key_buf.extend_from_slice(neighbor_key);
            view.kv_get_with(key_buf, &mut |raw| {
                let (vec_bytes, n_layers, n_links) = parse_raw_header(raw)?;
                let distance = vector_distance_le_bytes(query, vec_bytes, metric)?;
                let keep = found.len() < ef
                    || found.peek().is_some_and(|worst| {
                        cmp_dist_key(distance, neighbor_key, worst.distance, &worst.key).is_lt()
                    });
                if keep {
                    validate_raw_links(n_links, n_layers)?;
                    let slice: Box<[u8]> = layer_links_slice(n_links, n_layers, layer)?.into();
                    let key_inline = InlineKey::from_slice(neighbor_key);
                    open.push(Reverse(OpenCandidate {
                        distance,
                        key: key_inline.clone(),
                        links: slice,
                    }));
                    found.push(InsertCandidate {
                        distance,
                        key: key_inline,
                        vector: decode_le_f32s(vec_bytes),
                        layers: n_layers,
                        all_links: n_links.to_vec(),
                    });
                    if found.len() > ef
                        && let Some(evicted) = found.pop()
                    {
                        let cost = evicted.vector.len() * 4 + evicted.all_links.len();
                        if *reuse_bytes + cost <= INSERT_REUSE_BUDGET_BYTES {
                            *reuse_bytes += cost;
                            reusable.push(evicted);
                        }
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
) -> SqlResult<Vec<InlineKey>> {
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
/// zero-copy via `kv_get_with`, chooses up to `M` neighbors per layer, then seeds a tiny `Graph`
/// directly from the candidates already loaded during search before linking and shrinking.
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

    let metric = meta.metric;
    key_buf.truncate(prefix_len);
    key_buf.extend_from_slice(ep_key);
    let mut nearest: Option<StepNode> = None;
    let found_ep = view.kv_get_with(&key_buf, &mut |raw| {
        let (vec_bytes, layers, links_bytes) = parse_raw_header(raw)?;
        validate_raw_links(links_bytes, layers)?;
        let distance = vector_distance_le_bytes(vector, vec_bytes, metric)?;
        nearest = Some(StepNode {
            key: InlineKey::from_slice(ep_key),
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
            nearest,
            layer,
        )?;
    }

    // Load `nearest`'s vector once to seed the first search layer.
    key_buf.truncate(prefix_len);
    key_buf.extend_from_slice(&nearest.key);
    let mut seed_vec: Option<Vec<f32>> = None;
    let found_seed = view.kv_get_with(&key_buf, &mut |raw| {
        let (vec_bytes, _, _) = parse_raw_header(raw)?;
        seed_vec = Some(decode_le_f32s(vec_bytes));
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
        all_links: nearest.links.into_vec(),
    }];

    let mut chosen_per_layer: Vec<(usize, Vec<InlineKey>)> = Vec::with_capacity(level.min(top) + 1);
    let mut preloaded: Vec<InsertCandidate> = Vec::new();
    let mut reuse_bytes = 0usize;
    for layer in (0..=level.min(top)).rev() {
        interrupt.tick()?;
        let candidates = search_layer_for_insert(
            view,
            prefix_len,
            vector,
            metric,
            meta.node_count,
            interrupt,
            &mut key_buf,
            &from,
            EF_CONSTRUCTION,
            layer,
            &mut preloaded,
            &mut reuse_bytes,
        )?;
        let links = choose_links_raw(&candidates, metric)?;
        chosen_per_layer.push((layer, links));
        if layer > 0 {
            from = candidates;
        } else {
            preloaded.extend(candidates);
        }
    }
    preloaded.extend(from);

    // Seed `GraphState` directly with nodes already loaded during search so `link` and `shrink`
    // avoid redundant B+Tree lookups for chosen neighbors and overlapping second-hop neighbors.
    let mut state = GraphState::with_meta(table_id, index_id, meta);
    for c in preloaded {
        let cid = state.id_of(&c.key);
        if matches!(state.slots[cid].node, SlotState::NotLoaded) {
            state.set_slot_node(
                cid,
                SlotState::Loaded(Node {
                    vector: c.vector,
                    links: NodeLinks::Raw {
                        layer_count: c.layers as u8,
                        popped: false,
                        bytes: c.all_links,
                    },
                }),
            );
        }
    }
    let mut graph = Graph::attach(view, interrupt, &mut state);
    let id = graph.id_of(row_key);
    graph.s.set_slot_node(
        id,
        SlotState::Loaded(Node {
            vector: vector.to_vec(),
            links: NodeLinks::Decoded(vec![Vec::new(); level + 1]),
        }),
    );
    graph.s.changed.insert(id);
    graph.s.meta.node_count += 1;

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
    let encoded_meta = state.meta.encode();
    Ok(Some((state.into_changes(), encoded_meta)))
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
    hnsw_delete_ex(view, batch, table_id, index_id, row_key, false, interrupt)
}

/// Removes the vector of a row honoring `KVIST_HNSW_DELETE_MODE` (`for_update` stays eager).
pub fn hnsw_delete_ex<V: KvView + ?Sized>(
    view: &V,
    batch: &mut WriteBatch,
    table_id: u32,
    index_id: u32,
    row_key: &[u8],
    for_update: bool,
    interrupt: &Interrupt,
) -> SqlResult<()> {
    interrupt.check()?;
    let mode = match (current_delete_mode(), for_update) {
        (HnswDeleteMode::Lazy, true) => HnswDeleteMode::NoShrink,
        (m, _) => m,
    };
    batch.enable_lookup_index();
    let (changes, meta) = {
        let view = BatchOverlayView { base: view, batch };
        let Some(mut state) = GraphState::open(&view, table_id, index_id)? else {
            return Ok(());
        };
        if mode == HnswDeleteMode::Lazy && state.meta.entry_point.as_deref() != Some(row_key) {
            state.key_buf.truncate(state.prefix.len());
            state.key_buf.extend_from_slice(row_key);
            if !view.kv_get_with(&state.key_buf, &mut |_| Ok(()))? {
                return Ok(());
            }
            let del_key = state.key_buf.clone();
            state.meta.node_count = state.meta.node_count.saturating_sub(1);
            let meta = (state.meta.node_count > 0).then(|| state.meta.encode());
            (vec![(del_key, None)], meta)
        } else {
            let mut graph = Graph::attach(&view, interrupt, &mut state);
            let id = graph.id_of(row_key);
            if !graph.load(id)? {
                return Ok(());
            }
            let remove_mode = if mode == HnswDeleteMode::Lazy {
                HnswDeleteMode::NoShrink
            } else {
                mode
            };
            graph.remove_with_mode(id, remove_mode)?;
            let meta = (state.meta.node_count > 0).then(|| state.meta.encode());
            (state.into_changes(), meta)
        }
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

/// Reads the header of a stored HNSW node in O(1) without scanning links or copying the vector.
/// Returns `(vec_bytes, layers, links_bytes)` where `links_bytes` starts at layer 0's count.
#[inline]
fn parse_raw_header(raw: &[u8]) -> SqlResult<(&[u8], usize, &[u8])> {
    let mut src = raw;
    let dim = read_u16(&mut src)?;
    let vec_bytes = read(&mut src, dim * 4)?;
    let layers = usize::from(read(&mut src, 1)?[0]);
    Ok((vec_bytes, layers, src))
}

/// Validates that `links_bytes` holds `layers` well-formed `[count: u16, (len: u16, key)...]`
/// sections without allocating.
#[inline]
fn validate_raw_links(links_bytes: &[u8], layers: usize) -> SqlResult<()> {
    let total = links_bytes.len();
    let mut off = 0usize;
    for _ in 0..layers {
        if off + 2 > total {
            return Err(SqlError::internal("truncated HNSW index entry"));
        }
        let count = usize::from(u16::from_le_bytes([links_bytes[off], links_bytes[off + 1]]));
        off += 2;
        for _ in 0..count {
            if off + 2 > total {
                return Err(SqlError::internal("truncated HNSW index entry"));
            }
            let len = usize::from(u16::from_le_bytes([links_bytes[off], links_bytes[off + 1]]));
            off = off.saturating_add(2).saturating_add(len);
            if off > total {
                return Err(SqlError::internal("truncated HNSW index entry"));
            }
        }
    }
    Ok(())
}

/// Decodes little-endian `f32` bytes into a `Vec<f32>` (single `memcpy` on little-endian targets).
#[inline]
fn decode_le_f32s(vec_bytes: &[u8]) -> Vec<f32> {
    #[cfg(target_endian = "little")]
    {
        let n = vec_bytes.len() / 4;
        let mut out = vec![0.0f32; n];
        // SAFETY: `n * 4 == vec_bytes.len()`, `out` is freshly allocated and non-overlapping.
        unsafe {
            std::ptr::copy_nonoverlapping(vec_bytes.as_ptr(), out.as_mut_ptr().cast::<u8>(), n * 4);
        }
        out
    }
    #[cfg(not(target_endian = "little"))]
    {
        vec_bytes
            .as_chunks::<4>()
            .0
            .iter()
            .map(|b| f32::from_le_bytes(*b))
            .collect()
    }
}

/// Returns the encoded slice `[count: u16, (len: u16, key)...]` for `target_layer`, or `&[]`.
fn layer_links_slice(links_bytes: &[u8], layers: usize, target_layer: usize) -> SqlResult<&[u8]> {
    if target_layer >= layers {
        return Ok(&[]);
    }
    let total = links_bytes.len();
    let mut off = 0usize;
    for layer in 0..=target_layer {
        let start = off;
        if off + 2 > total {
            return Err(SqlError::internal("truncated HNSW index entry"));
        }
        let count = usize::from(u16::from_le_bytes([links_bytes[off], links_bytes[off + 1]]));
        off += 2;
        for _ in 0..count {
            if off + 2 > total {
                return Err(SqlError::internal("truncated HNSW index entry"));
            }
            let len = usize::from(u16::from_le_bytes([links_bytes[off], links_bytes[off + 1]]));
            off = off.saturating_add(2).saturating_add(len);
            if off > total {
                return Err(SqlError::internal("truncated HNSW index entry"));
            }
        }
        if layer == target_layer {
            return Ok(&links_bytes[start..off]);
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
    key: InlineKey,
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
    key: InlineKey,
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
    key: InlineKey,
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
        let Some(mut state) = GraphState::open(self.view, self.table_id, self.index_id)? else {
            return Ok(Vec::new());
        };
        let mut graph = Graph::attach(self.view, self.interrupt, &mut state);
        let count = graph.s.meta.node_count;
        if ef < count
            && graph.s.metric == self.metric
            && let Some(mut from) = graph.entry_point()?
        {
            for layer in (1..=graph.s.meta.max_layer).rev() {
                graph.interrupt.tick()?;
                from = graph.descend(self.query, from, layer)?;
            }
            let found = graph.search_layer(self.query, &[from], ef, 0)?;
            if found.len() >= ef.min(graph.s.meta.node_count) {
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
        let found = self.view.kv_get_with(&self.key_buf, &mut |raw| {
            let (vec_bytes, layers, links_bytes) = parse_raw_header(raw)?;
            validate_raw_links(links_bytes, layers)?;
            let distance = vector_distance_le_bytes(query, vec_bytes, metric)?;
            out = Some(StepNode {
                key: InlineKey::from_slice(row_key),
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
            let (vec_bytes, layers, links_bytes) = parse_raw_header(&raw)?;
            validate_raw_links(links_bytes, layers)?;
            count += 1;
            let better = best
                .as_ref()
                .is_none_or(|b| (layers, Reverse(row_key)) > (b.layers, Reverse(b.key.as_slice())));
            if better {
                let distance = vector_distance_le_bytes(self.query, vec_bytes, self.metric)?;
                best = Some(StepNode {
                    key: InlineKey::from_slice(row_key),
                    distance,
                    layers,
                    links: links_bytes.into(),
                });
            }
        }
        if let Some(meta) = self.meta.as_mut() {
            meta.node_count = count;
            meta.entry_point = best.as_ref().map(|b| b.key.as_slice().to_vec());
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
            best,
            layer,
        )
    }

    fn search_layer(&mut self, from: StepNode, ef: usize) -> SqlResult<Vec<SearchCandidate>> {
        let initial_cap = ef
            .saturating_mul(8)
            .min(self.meta.as_ref().map_or(0, |m| m.node_count))
            .min(16_384);
        let mut seen: FastSet<InlineKey> =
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
                seen.insert(InlineKey::from_slice(neighbor_key));
                key_buf.truncate(prefix_len);
                key_buf.extend_from_slice(neighbor_key);
                view.kv_get_with(key_buf, &mut |raw| {
                    let (vec_bytes, n_layers, n_links) = parse_raw_header(raw)?;
                    let distance = vector_distance_le_bytes(query, vec_bytes, metric)?;
                    let keep = found.len() < ef
                        || found.peek().is_some_and(|worst| {
                            cmp_dist_key(distance, neighbor_key, worst.distance, &worst.key).is_lt()
                        });
                    if keep {
                        let l0: Box<[u8]> = layer_links_slice(n_links, n_layers, 0)?.into();
                        let key_inline = InlineKey::from_slice(neighbor_key);
                        open.push(Reverse(OpenCandidate {
                            distance,
                            key: key_inline.clone(),
                            links: l0,
                        }));
                        found.push(SearchCandidate {
                            distance,
                            key: key_inline,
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
            let (vec_bytes, layers, links_bytes) = parse_raw_header(&raw)?;
            validate_raw_links(links_bytes, layers)?;
            let distance = vector_distance_le_bytes(self.query, vec_bytes, self.metric)?;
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
