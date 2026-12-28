//! Rows of a table in memory, to look them up by a key, and how much memory they may take.
//!
//! They are made once and only read after that, so several threads can share them.

use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use super::*;

/// What the hash tables of joins may take.
#[doc(hidden)]
pub struct JoinMemory {
    pub per_query: AtomicUsize,
    pub per_server: AtomicUsize,
    /// What they take now.
    pub used: AtomicUsize,
}

/// Only tests change the limits.
#[doc(hidden)]
pub static JOIN_MEMORY: JoinMemory = JoinMemory {
    per_query: AtomicUsize::new(64 << 20),
    per_server: AtomicUsize::new(256 << 20),
    used: AtomicUsize::new(0),
};

/// How many bytes to count at once.
pub(super) const COUNTED_BYTES: usize = 16 * 1024;

/// About what the allocator adds to a value.
pub(super) const PER_ALLOCATION: usize = 16;

/// The memory that the hash tables of one query hold. It counts until this is dropped.
pub(super) struct Held {
    bytes: AtomicUsize,
    budget: Option<Arc<crate::memory::QueryMemoryBudget>>,
}

impl Default for Held {
    fn default() -> Self {
        Self {
            bytes: AtomicUsize::new(0),
            budget: crate::memory::is_tracking_active()
                .then(crate::memory::current_query)
                .flatten(),
        }
    }
}

impl Held {
    /// Returns whether that is still within the limits.
    pub(super) fn add(&self, bytes: usize) -> bool {
        if let Some(ref budget) = self.budget
            && budget.reserve_direct(bytes as u64).is_err()
        {
            return false;
        }
        let own = self.bytes.fetch_add(bytes, Relaxed) + bytes;
        let all = JOIN_MEMORY.used.fetch_add(bytes, Relaxed) + bytes;
        own <= JOIN_MEMORY.per_query.load(Relaxed) && all <= JOIN_MEMORY.per_server.load(Relaxed)
    }

    /// What it holds now.
    pub(super) fn now(&self) -> usize {
        self.bytes.load(Relaxed)
    }

    pub(super) fn free(&self, bytes: usize) {
        self.bytes.fetch_sub(bytes, Relaxed);
        JOIN_MEMORY.used.fetch_sub(bytes, Relaxed);
        if let Some(ref budget) = self.budget {
            budget.release_direct(bytes as u64);
        }
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        let held = *self.bytes.get_mut();
        JOIN_MEMORY.used.fetch_sub(held, Relaxed);
        if let Some(ref budget) = self.budget {
            budget.release_direct(held as u64);
        }
    }
}

/// What a value has allocated. `None` for types whose size is not known here.
pub(super) fn allocated(value: &Value) -> Option<usize> {
    fn json(value: &serde_json::Value) -> usize {
        use serde_json::Value::*;
        const ITEM: usize = size_of::<serde_json::Value>();
        match value {
            Null | Bool(_) | Number(_) => 0,
            String(s) => s.capacity() + PER_ALLOCATION,
            Array(items) => {
                items.capacity() * ITEM + PER_ALLOCATION + items.iter().map(json).sum::<usize>()
            }
            Object(map) => (map.iter())
                .map(|(k, v)| k.capacity() + size_of::<std::string::String>() + ITEM + json(v))
                .map(|bytes| bytes + 2 * PER_ALLOCATION)
                .sum(),
        }
    }
    Some(match value {
        Value::Text(s) => s.capacity() + PER_ALLOCATION,
        Value::Bytea(b) => b.capacity() + PER_ALLOCATION,
        Value::Numeric(n) => 2 * n.digits.capacity() + PER_ALLOCATION,
        Value::Vector(v) => 4 * v.capacity() + PER_ALLOCATION,
        Value::Jsonb(v) => json(v),
        Value::Array(items) => {
            let own = items.capacity() * size_of::<Value>() + PER_ALLOCATION;
            (items.iter()).try_fold(own, |sum, v| Some(sum + allocated(v)?))?
        }
        Value::Row(_) | Value::TsVector(_) | Value::TsQuery(_) | Value::Spatial(_) => return None,
        _ => 0,
    })
}

pub(super) const NONE: u32 = u32::MAX;

/// The rows of a table by their key, without those that have NULL there.
pub(super) struct HashedRows {
    /// How many values a row has.
    pub(super) width: usize,
    /// All rows, one after the other.
    pub(super) values: Vec<Value>,
    /// The first row with each key.
    pub(super) first: HashMap<HashableValue, u32>,
    /// For each row, the next one with the same key, or `NONE`.
    pub(super) next: Vec<u32>,
}

impl HashedRows {
    /// The first row with `key`. The others follow in `next`.
    pub(super) fn find(&self, key: &HashableValue) -> Option<u32> {
        self.first.get(key).copied()
    }

    /// How many rows there are.
    pub(super) fn len(&self) -> usize {
        self.next.len()
    }

    pub(super) fn row(&self, row: u32) -> &[Value] {
        let start = row as usize * self.width;
        &self.values[start..start + self.width]
    }
}

/// What a key has allocated.
pub(super) fn key_size(key: &HashableValue) -> usize {
    match key {
        HashableValue::Text(s) => s.capacity() + PER_ALLOCATION,
        HashableValue::Bytes(b) => b.capacity() + PER_ALLOCATION,
        HashableValue::List(items) => {
            let own = items.capacity() * size_of::<HashableValue>() + PER_ALLOCATION;
            own + items.iter().map(key_size).sum::<usize>()
        }
        _ => 0,
    }
}
