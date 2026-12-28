//! Making the entries of a new B-tree index on several cores.
//!
//! Each thread reads only the columns of the index, and puts the keys one after the other into
//! blocks, which it sorts when they are full. That needs no memory for the rows, and no allocation
//! per key. A loser tree merges the sorted blocks directly into the `WriteBatch` while freeing
//! finished blocks, checking interrupts, and catching duplicate keys in unique indexes.

use super::*;

/// How many keys a block has at most, and after how many bytes no other one is added.
const KEYS_PER_BLOCK: usize = if cfg!(debug_assertions) { 50 } else { 1 << 16 };
const BYTES_PER_BLOCK: usize = 8 << 20;

/// Sentinel for an exhausted block in the loser tree.
const DONE: usize = usize::MAX;

/// An entry, as a part of the bytes of its block.
#[derive(Clone, Copy)]
struct Entry {
    /// The first bytes of what differs between the keys. Mostly that is enough to compare them.
    head: u128,
    start: u32,
    /// The end of the values that no other entry may have, or `start` if others may.
    unique_end: u32,
    end: u32,
}

#[derive(Default)]
struct Block {
    bytes: Vec<u8>,
    entries: Vec<Entry>,
}

impl Block {
    #[inline]
    fn key(&self, entry: &Entry) -> &[u8] {
        &self.bytes[entry.start as usize..entry.end as usize]
    }

    /// Adds the entry that is at the end of `bytes`, from `start`.
    fn add(&mut self, start: usize, unique_end: usize) {
        let mut head = [0; 16];
        let key = &self.bytes[start + INDEX_PREFIX_LEN..];
        let len = key.len().min(head.len());
        head[..len].copy_from_slice(&key[..len]);
        self.entries.push(Entry {
            head: u128::from_be_bytes(head),
            start: start as u32,
            unique_end: unique_end as u32,
            end: self.bytes.len() as u32,
        });
    }

    fn is_full(&self) -> bool {
        self.entries.len() >= KEYS_PER_BLOCK || self.bytes.len() >= BYTES_PER_BLOCK
    }

    fn sort(&mut self) {
        let mut entries = std::mem::take(&mut self.entries);
        entries.sort_unstable_by(|a, b| {
            (a.head.cmp(&b.head)).then_with(|| self.key(a).cmp(self.key(b)))
        });
        self.entries = entries;
    }
}

/// Cursor over a sorted [`Block`]. Frees the block's memory once exhausted.
struct Cursor {
    block: Block,
    pos: usize,
}

impl Cursor {
    fn new(block: Block) -> Self {
        Self { block, pos: 0 }
    }

    #[inline]
    fn current(&self) -> &Entry {
        &self.block.entries[self.pos]
    }

    #[inline]
    fn current_key(&self) -> &[u8] {
        self.block.key(&self.block.entries[self.pos])
    }

    /// Move to the next entry; returns `false` and drops the block's buffers when done.
    #[inline]
    fn advance(&mut self) -> bool {
        self.pos += 1;
        if self.pos < self.block.entries.len() {
            true
        } else {
            self.block = Block::default();
            false
        }
    }
}

/// Whether active cursor `a`'s current key is strictly less than active cursor `b`'s.
#[inline]
fn cursor_less(cursors: &[Cursor], a: usize, b: usize) -> bool {
    let ea = cursors[a].current();
    let eb = cursors[b].current();
    match ea.head.cmp(&eb.head) {
        std::cmp::Ordering::Less => true,
        std::cmp::Ordering::Greater => false,
        std::cmp::Ordering::Equal => cursors[a].current_key() < cursors[b].current_key(),
    }
}

/// Tournament (loser) tree merging `cursors` in ascending key order with one comparison per level.
struct LoserTree {
    cursors: Vec<Cursor>,
    losers: Vec<usize>,
    size: usize,
    winner: usize,
}

impl LoserTree {
    fn new(blocks: Vec<Block>) -> Self {
        let k = blocks.len();
        debug_assert!(k >= 2);
        let size = k.next_power_of_two();
        let cursors: Vec<Cursor> = blocks.into_iter().map(Cursor::new).collect();
        let mut winners = vec![DONE; 2 * size];
        for (i, slot) in winners[size..size + k].iter_mut().enumerate() {
            *slot = i;
        }
        let mut losers = vec![DONE; size];
        for p in (1..size).rev() {
            let left = winners[2 * p];
            let right = winners[2 * p + 1];
            let left_wins = match (left, right) {
                (_, DONE) => true,
                (DONE, _) => false,
                (l, r) => !cursor_less(&cursors, r, l),
            };
            if left_wins {
                winners[p] = left;
                losers[p] = right;
            } else {
                winners[p] = right;
                losers[p] = left;
            }
        }
        Self {
            cursors,
            losers,
            size,
            winner: winners[1],
        }
    }

    /// Advance the current winner and replay up to the root to find the next smallest cursor.
    #[inline]
    fn advance_winner(&mut self) {
        let mut p = (self.size + self.winner) >> 1;
        let mut champ = if self.cursors[self.winner].advance() {
            self.winner
        } else {
            DONE
        };
        while p > 0 {
            let challenger = self.losers[p];
            if challenger != DONE
                && (champ == DONE || cursor_less(&self.cursors, challenger, champ))
            {
                self.losers[p] = champ;
                champ = challenger;
            }
            p >>= 1;
        }
        self.winner = champ;
    }
}

/// Whether [`Session::add_index_entries`] can make this index. All others need the session to
/// evaluate something, or make several entries for a row.
pub(super) fn is_simple(schema: &TableSchema, idx: &IndexSchema) -> bool {
    // A number of an older version may have another key than the same one of this version.
    let may_have_other_keys = |&c: &usize| {
        matches!(
            schema.columns[c].data_type,
            DataType::Numeric | DataType::Float8
        )
    };
    idx.method == IndexMethod::BTree
        && !idx.is_expression_index()
        && idx.where_clause.is_none()
        && !(idx.unique && idx.columns.iter().any(may_have_other_keys))
}

impl Session {
    /// Add an entry for each row of the table to `wb`, in key order. Only if [`is_simple`].
    pub(super) fn add_index_entries(
        &self,
        wb: &mut WriteBatch,
        schema: &TableSchema,
        idx: &IndexSchema,
    ) -> SqlResult<()> {
        let mut wanted = vec![false; schema.columns.len()];
        for &c in &idx.columns {
            wanted[c] = true;
        }
        let columns = Columns::new(schema.id, wanted);
        let decoder = RowDecoder::new(schema);
        let prefix = index_prefix(schema.id, idx.id);
        let start = row_prefix(schema.id);
        let end = next_prefix(&start);
        let db_prefix = self.db_prefix.len();
        let interrupt = &*self.interrupt;
        let parts = self.fold_keyed_range(
            (Some(start), end),
            None,
            Some(&columns),
            4,
            || {
                let row = row_not_loaded(schema.id, schema.columns.len());
                (row, Block::default(), Vec::new())
            },
            |(row, block, full), key, raw| {
                decoder.decode_into_mask(raw, &columns.wanted, columns.end, row)?;
                let start = block.bytes.len();
                block.bytes.extend_from_slice(&prefix);
                let mut is_unique = idx.unique;
                for &c in &idx.columns {
                    is_unique &= idx.nulls_not_distinct || !row[c].is_null();
                    encode_sort_key(std::slice::from_ref(&row[c]), &mut block.bytes);
                }
                let unique_end = if is_unique { block.bytes.len() } else { start };
                block.bytes.extend_from_slice(&key[db_prefix..]);
                block.add(start, unique_end);
                if block.is_full() {
                    interrupt.check()?;
                    block.sort();
                    interrupt.check()?;
                    full.push(std::mem::take(block));
                }
                Ok(())
            },
        )?;

        let mut blocks = Vec::new();
        for (_, mut last, full) in parts {
            blocks.extend(full);
            if !last.entries.is_empty() {
                self.interrupt.check()?;
                last.sort();
                self.interrupt.check()?;
                blocks.push(last);
            }
        }
        self.merge_index_blocks(wb, schema, idx, blocks)
    }

    /// Merge already-sorted `blocks` into `wb`, checking interrupts and uniqueness along the way.
    fn merge_index_blocks(
        &self,
        wb: &mut WriteBatch,
        schema: &TableSchema,
        idx: &IndexSchema,
        blocks: Vec<Block>,
    ) -> SqlResult<()> {
        debug_assert!(!wb.has_lookup_index());
        let total: usize = blocks.iter().map(|b| b.entries.len()).sum();
        if total == 0 {
            return Ok(());
        }
        // +1 for the catalog update that `exec_create_index` appends right after.
        wb.reserve(total + 1);

        let mut last_unique_len = 0usize;
        let mut emit = |key: &[u8], unique_len: usize| -> SqlResult<()> {
            self.interrupt.tick()?;
            if unique_len > 0
                && unique_len == last_unique_len
                && let Some(prev) = wb.ops().last()
                && prev.key()[..unique_len] == key[..unique_len]
            {
                let row = self.with_view(|v| v.kv_get(&key[unique_len..]))?;
                let row = row.ok_or_else(|| SqlError::internal("a row is gone"))?;
                return Err(self.duplicate_key(schema, idx, &schema.decode_row(&row)?)?);
            }
            wb.put(key, Vec::new());
            last_unique_len = unique_len;
            Ok(())
        };

        if blocks.len() == 1 {
            let block = &blocks[0];
            for entry in &block.entries {
                let unique_len = (entry.unique_end - entry.start) as usize;
                emit(block.key(entry), unique_len)?;
            }
            return Ok(());
        }

        let mut tree = LoserTree::new(blocks);
        while tree.winner != DONE {
            let cursor = &tree.cursors[tree.winner];
            let entry = cursor.current();
            let unique_len = (entry.unique_end - entry.start) as usize;
            emit(cursor.current_key(), unique_len)?;
            tree.advance_winner();
        }
        Ok(())
    }

    /// The error if `row` has the same key in a new unique index as another one.
    pub(super) fn duplicate_key(
        &self,
        schema: &TableSchema,
        idx: &IndexSchema,
        row: &[Value],
    ) -> SqlResult<SqlError> {
        let key = describe_index_key(self, schema, idx, row)?;
        Ok(SqlError::Pg {
            code: "23505",
            message: format!("could not create unique index \"{}\"", idx.name),
        }
        .with_detail(format!("Key {key} is duplicated."))
        .on_constraint(schema, &idx.name))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kvist_store::{KvistStore, SimIo, StoreConfig, SystemClock};

    fn make_block(keys: &[Vec<u8>]) -> Block {
        let mut block = Block::default();
        for key in keys {
            let start = block.bytes.len();
            block.bytes.extend_from_slice(key);
            block.add(start, start);
        }
        block.sort();
        block
    }

    #[test]
    fn loser_tree_merges_various_block_counts() {
        let prefix = index_prefix(1, 1);
        for num_blocks in [2, 3, 4, 5, 7, 16, 17] {
            let mut expected = Vec::new();
            let mut blocks = Vec::new();
            for b in 0..num_blocks {
                let len = (b * 7 + 1) % 23 + 1;
                let mut keys = Vec::with_capacity(len);
                for i in 0..len {
                    let mut k = prefix.clone();
                    match (b + i) % 3 {
                        // Short key (< 16 bytes after prefix).
                        0 => k.extend_from_slice(&[0x01, (i & 1) as u8, b as u8]),
                        // Shared >16-byte prefix, differing only in the tail.
                        1 => {
                            k.extend_from_slice(b"0123456789abcdef_same_");
                            k.extend_from_slice(&((i * 31 + b * 13) as u32).to_be_bytes());
                        }
                        // Plain integer-like keys.
                        _ => k.extend_from_slice(&((i * 19 + b * 5) as u64).to_be_bytes()),
                    }
                    expected.push(k.clone());
                    keys.push(k);
                }
                blocks.push(make_block(&keys));
            }
            expected.sort();

            let mut tree = LoserTree::new(blocks);
            let mut got = Vec::new();
            while tree.winner != DONE {
                got.push(tree.cursors[tree.winner].current_key().to_vec());
                tree.advance_winner();
            }
            assert_eq!(got, expected, "num_blocks={num_blocks}");
        }
    }

    #[test]
    fn merge_stops_on_cancel_and_timeout() {
        let store = KvistStore::open_with_io(
            Arc::new(SimIo::new()),
            Arc::new(SimIo::new()),
            Arc::new(SystemClock),
            StoreConfig::default(),
        )
        .unwrap();
        let mut session = Session::new(store, "main");
        session
            .execute_sql("CREATE TABLE t (id INT PRIMARY KEY, a INT)")
            .unwrap();
        let schema = session.require_table(None, "t").unwrap();
        let idx = IndexSchema {
            id: 1,
            name: "t_a".into(),
            columns: vec![1],
            unique: false,
            method: IndexMethod::BTree,
            expressions: Vec::new(),
            expression_types: Vec::new(),
            where_clause: None,
            finds_rows: false,
            metric: VectorMetric::default(),
            text_expression: false,
            access_method: None,
            operator_classes: Vec::new(),
            trigram_keys: Vec::new(),
            include_columns: Vec::new(),
            nulls_not_distinct: false,
            deferrable: false,
            initially_deferred: false,
        };

        let make_blocks = || {
            let prefix = index_prefix(schema.id, idx.id);
            (0..4)
                .map(|b| {
                    let keys: Vec<Vec<u8>> = (0..1000u64)
                        .map(|i| {
                            let mut k = prefix.clone();
                            k.extend_from_slice(&(i * 4 + b).to_be_bytes());
                            k
                        })
                        .collect();
                    make_block(&keys)
                })
                .collect::<Vec<_>>()
        };

        // Cancel during merge.
        let mut wb = WriteBatch::new("main");
        session.interrupt.start(0, 0, 0, 0);
        assert!(session.interrupt.cancel());
        let err = session
            .merge_index_blocks(&mut wb, &schema, &idx, make_blocks())
            .unwrap_err();
        session.interrupt.finish();
        assert_eq!(err.sqlstate(), "57014");
        assert!(wb.len() < 4000, "stopped early: {}", wb.len());

        // Statement timeout during merge.
        let mut wb = WriteBatch::new("main");
        session.interrupt.start(1, 0, 0, 0);
        std::thread::sleep(std::time::Duration::from_millis(5));
        let err = session
            .merge_index_blocks(&mut wb, &schema, &idx, make_blocks())
            .unwrap_err();
        session.interrupt.finish();
        assert_eq!(err.sqlstate(), "57014");
        assert!(wb.len() < 4000, "stopped early: {}", wb.len());
    }
}
