//! Pure-Rust Elle (`list-append` cycle checker) + Full-Stack SQL Crash DST.
//!
//! 1. Self-contained Elle `list-append` dependency-graph analyzer (Tarjan SCC on Adya's DSG)
//!    with synthetic unit tests proving detection of `G0`, `G1a`, `G1b`, `G1c`, `G-single`,
//!    `G-SIb`, `G2-item`, `G2`, diverged version forks, and lost updates.
//! 2. Live concurrent `SERIALIZABLE` & `REPEATABLE READ` Elle suites over `KvistDb` (`Session`
//!    deterministic interleaving) and multi-client `kvist-wire` (`tokio-postgres`).
//! 3. Full-stack SQL Crash DST wiring `KvistStore` + `SimIo` + `SimClock` + `SimFaultConfig`
//!    (`sync_drop`, `short_write`, `EIO`, `EROFS`, torn power cuts) underneath `kvist-sql`,
//!    verifying `store.audit()`, zero lost acknowledged commits, bank-transfer sum conservation
//!    across all branches, secondary-index vs sequential-scan equivalence, and cross-crash Elle.
//!
//! Configure seed counts for soak runs via `KVIST_ELLE_SEEDS` / `KVIST_ELLE_SEED`.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use kvist_db::KvistDb;
use kvist_sql::{Session, Value};
use kvist_store::{
    KvistStore, OnlineCheckpoint, SimClock, SimFaultConfig, SimIo, StoreConfig, StoreError,
};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use tokio::net::TcpListener;
use tokio::sync::{Mutex, watch};
use tokio_postgres::NoTls;

fn elle_seeds(default_count: u64) -> std::ops::Range<u64> {
    let env_u64 = |name: &str, fallback: u64| {
        std::env::var(name)
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(fallback)
    };
    let start = env_u64("KVIST_ELLE_SEED", 1);
    let count = env_u64("KVIST_ELLE_SEEDS", default_count);
    start..start + count
}

// =============================================================================
// Part 1: Pure-Rust Elle `list-append` Cycle Checker
// =============================================================================

mod elle {
    use super::*;

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum IsolationLevel {
        Serializable,
        RepeatableRead,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum TxOutcome {
        Committed,
        Aborted,
        Indeterminate,
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub enum ElleOp {
        Append { key: i64, elem: u64 },
        Read { key: i64, observed: Vec<u64> },
    }

    #[derive(Debug, Clone)]
    pub struct ElleTx {
        pub id: u64,
        pub outcome: TxOutcome,
        pub ops: Vec<ElleOp>,
        /// Elements appended inside this tx and rolled back via `ROLLBACK TO SAVEPOINT`.
        pub reverted_appends: Vec<(i64, u64)>,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub enum EdgeKind {
        Ww,
        Wr,
        Rw,
    }

    pub type CycleStep = (u64, EdgeKind, i64, u64);

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub enum Anomaly {
        G1aAbortedRead {
            tx_id: Option<u64>,
            key: i64,
            elem: u64,
            detail: String,
        },
        G1bIntermediateRead {
            reader: u64,
            writer: u64,
            key: i64,
            elem: u64,
        },
        DuplicateElement {
            tx_id: Option<u64>,
            key: i64,
            elem: u64,
        },
        IncompatibleVersionOrder {
            key: i64,
            a: Vec<u64>,
            b: Vec<u64>,
        },
        LostUpdate {
            tx_id: u64,
            key: i64,
            elem: u64,
        },
        NonMonotonicSelfRead {
            tx_id: u64,
            key: i64,
            earlier: Vec<u64>,
            later: Vec<u64>,
        },
        G0DirtyWrite {
            cycle: Vec<CycleStep>,
        },
        G1cCircularInfoFlow {
            cycle: Vec<CycleStep>,
        },
        GSingleReadSkew {
            cycle: Vec<CycleStep>,
        },
        GSiNonAdjacentRw {
            cycle: Vec<CycleStep>,
        },
        G2ItemWriteSkew {
            cycle: Vec<CycleStep>,
        },
        G2AntiDependencyCycle {
            cycle: Vec<CycleStep>,
        },
    }

    impl Anomaly {
        pub fn is_forbidden(&self, level: IsolationLevel) -> bool {
            match level {
                IsolationLevel::Serializable => true,
                IsolationLevel::RepeatableRead => !matches!(
                    self,
                    Anomaly::G2ItemWriteSkew { .. } | Anomaly::G2AntiDependencyCycle { .. }
                ),
            }
        }
    }

    #[derive(Debug, Default, Clone)]
    pub struct ElleHistory {
        pub txs: Vec<ElleTx>,
        pub final_state: Option<BTreeMap<i64, Vec<u64>>>,
    }

    #[derive(Debug, Clone)]
    pub struct ElleReport {
        pub committed_txs: usize,
        pub aborted_txs: usize,
        pub dsg_edges: usize,
        pub anomalies: Vec<Anomaly>,
    }

    impl ElleHistory {
        pub fn analyze(&self) -> ElleReport {
            let mut anomalies = Vec::new();

            // 1. Collect all observed lists (from committed reads + optional final state) so we
            //    can resolve Indeterminate outcomes atomically (all-or-nothing).
            let mut observed_elems: HashSet<u64> = HashSet::new();
            for tx in &self.txs {
                if tx.outcome == TxOutcome::Committed {
                    for op in &tx.ops {
                        if let ElleOp::Read { observed, .. } = op {
                            observed_elems.extend(observed.iter().copied());
                        }
                    }
                }
            }
            if let Some(final_map) = &self.final_state {
                for vals in final_map.values() {
                    observed_elems.extend(vals.iter().copied());
                }
            }

            // 2. Classify each tx into effective Committed vs Aborted, checking atomic visibility
            //    of Indeterminate txs and building writer/aborted element maps.
            let mut committed: Vec<&ElleTx> = Vec::new();
            let mut aborted_count = 0usize;
            let mut writer_of: HashMap<u64, (u64, i64)> = HashMap::new();
            let mut aborted_elems: HashMap<u64, String> = HashMap::new();
            // For each (tx_id, key), ordered list of committed appends by that tx.
            let mut tx_key_appends: HashMap<(u64, i64), Vec<u64>> = HashMap::new();

            for tx in &self.txs {
                for &(key, elem) in &tx.reverted_appends {
                    aborted_elems.insert(
                        elem,
                        format!("savepoint-reverted append on key {key} in tx {}", tx.id),
                    );
                }
                match tx.outcome {
                    TxOutcome::Committed => {
                        committed.push(tx);
                        for op in &tx.ops {
                            if let ElleOp::Append { key, elem } = *op {
                                writer_of.insert(elem, (tx.id, key));
                                tx_key_appends.entry((tx.id, key)).or_default().push(elem);
                            }
                        }
                    }
                    TxOutcome::Aborted => {
                        aborted_count += 1;
                        for op in &tx.ops {
                            if let ElleOp::Append { key, elem } = *op {
                                aborted_elems.insert(
                                    elem,
                                    format!("aborted tx {} append on key {key}", tx.id),
                                );
                            }
                        }
                    }
                    TxOutcome::Indeterminate => {
                        let appends: Vec<(i64, u64)> = tx
                            .ops
                            .iter()
                            .filter_map(|op| match *op {
                                ElleOp::Append { key, elem } => Some((key, elem)),
                                ElleOp::Read { .. } => None,
                            })
                            .collect();
                        let seen: Vec<(i64, u64)> = appends
                            .iter()
                            .copied()
                            .filter(|(_, e)| observed_elems.contains(e))
                            .collect();
                        if seen.is_empty() {
                            aborted_count += 1;
                            for (key, elem) in appends {
                                aborted_elems.insert(
                                    elem,
                                    format!("unpersisted indeterminate tx {} on key {key}", tx.id),
                                );
                            }
                        } else if seen.len() == appends.len() {
                            committed.push(tx);
                            for (key, elem) in appends {
                                writer_of.insert(elem, (tx.id, key));
                                tx_key_appends.entry((tx.id, key)).or_default().push(elem);
                            }
                        } else {
                            // Half-applied indeterminate transaction!
                            let seen_count = seen.len();
                            for (key, elem) in seen {
                                anomalies.push(Anomaly::G1aAbortedRead {
                                    tx_id: Some(tx.id),
                                    key,
                                    elem,
                                    detail: format!(
                                        "partial commit of indeterminate tx {} ({seen_count} of {} appends visible)",
                                        tx.id,
                                        appends.len()
                                    ),
                                });
                            }
                        }
                    }
                }
            }

            // 3. Check G1a (aborted/unknown reads), duplicates, G1b (intermediate reads),
            //    intra-tx read monotonicity, and collect all observed versions per key.
            let mut key_observations: BTreeMap<i64, Vec<Vec<u64>>> = BTreeMap::new();

            let mut check_list = |anomalies: &mut Vec<Anomaly>,
                                  tx_id: Option<u64>,
                                  key: i64,
                                  list: &[u64]| {
                let mut seen_in_list = HashSet::new();
                for &elem in list {
                    if !seen_in_list.insert(elem) {
                        anomalies.push(Anomaly::DuplicateElement { tx_id, key, elem });
                    }
                    if let Some(detail) = aborted_elems.get(&elem) {
                        anomalies.push(Anomaly::G1aAbortedRead {
                            tx_id,
                            key,
                            elem,
                            detail: detail.clone(),
                        });
                    } else if let Some(&(w_tx, w_key)) = writer_of.get(&elem) {
                        if w_key != key {
                            anomalies.push(Anomaly::G1aAbortedRead {
                                tx_id,
                                key,
                                elem,
                                detail: format!(
                                    "element {elem} written to key {w_key} by tx {w_tx} appeared on key {key}"
                                ),
                            });
                        }
                    } else {
                        anomalies.push(Anomaly::G1aAbortedRead {
                            tx_id,
                            key,
                            elem,
                            detail: format!("unknown/unrecorded element {elem}"),
                        });
                    }
                }
                // G1b: external read ending on a non-final append of another committed tx.
                if let (Some(reader), Some(&last)) = (tx_id, list.last())
                    && let Some(&(writer, w_key)) = writer_of.get(&last)
                    && writer != reader
                    && w_key == key
                    && let Some(writes) = tx_key_appends.get(&(writer, key))
                    && writes.last().copied() != Some(last)
                {
                    anomalies.push(Anomaly::G1bIntermediateRead {
                        reader,
                        writer,
                        key,
                        elem: last,
                    });
                }
                key_observations.entry(key).or_default().push(list.to_vec());
            };

            for tx in &committed {
                let mut last_read_by_key: HashMap<i64, Vec<u64>> = HashMap::new();
                let mut own_appends_so_far: HashMap<i64, Vec<u64>> = HashMap::new();
                for op in &tx.ops {
                    match op {
                        ElleOp::Append { key, elem } => {
                            own_appends_so_far.entry(*key).or_default().push(*elem);
                        }
                        ElleOp::Read { key, observed } => {
                            check_list(&mut anomalies, Some(tx.id), *key, observed);
                            if let Some(own) = own_appends_so_far.get(key) {
                                for &e in own {
                                    if !observed.contains(&e) {
                                        anomalies.push(Anomaly::LostUpdate {
                                            tx_id: tx.id,
                                            key: *key,
                                            elem: e,
                                        });
                                    }
                                }
                            }
                            if let Some(prev) = last_read_by_key.get(key)
                                && observed.len() < prev.len()
                                && prev.starts_with(observed)
                            {
                                anomalies.push(Anomaly::NonMonotonicSelfRead {
                                    tx_id: tx.id,
                                    key: *key,
                                    earlier: prev.clone(),
                                    later: observed.clone(),
                                });
                            }
                            last_read_by_key.insert(*key, observed.clone());
                        }
                    }
                }
            }
            if let Some(final_map) = &self.final_state {
                for (&key, vals) in final_map {
                    check_list(&mut anomalies, None, key, vals);
                }
            }

            // 4. Reconstruct total version order V(k) per key and verify strict prefix chain
            //    (no diverged forks) + zero lost updates against final_state.
            let mut version_order: BTreeMap<i64, Vec<u64>> = BTreeMap::new();
            for (key, mut lists) in key_observations {
                lists.sort_by_key(Vec::len);
                let longest = lists.last().cloned().unwrap_or_default();
                let mut diverged = false;
                for list in &lists {
                    if !longest.starts_with(list) {
                        anomalies.push(Anomaly::IncompatibleVersionOrder {
                            key,
                            a: list.clone(),
                            b: longest.clone(),
                        });
                        diverged = true;
                        break;
                    }
                }
                if !diverged {
                    version_order.insert(key, longest);
                }
            }

            // Verify each tx's own appends to the same key appear in the exact order issued.
            for (&(_tx_id, key), elems) in &tx_key_appends {
                if elems.len() > 1
                    && let Some(versions) = version_order.get(&key)
                {
                    let mut last_pos = None;
                    for &elem in elems {
                        if let Some(pos) = versions.iter().position(|&e| e == elem) {
                            if last_pos.is_some_and(|prev| pos <= prev) {
                                anomalies.push(Anomaly::IncompatibleVersionOrder {
                                    key,
                                    a: elems.clone(),
                                    b: versions.clone(),
                                });
                                break;
                            }
                            last_pos = Some(pos);
                        }
                    }
                }
            }

            if let Some(final_map) = &self.final_state {
                for (&(tx_id, key), elems) in &tx_key_appends {
                    let present: HashSet<u64> = final_map
                        .get(&key)
                        .map(|v| v.iter().copied().collect())
                        .unwrap_or_default();
                    for &elem in elems {
                        if !present.contains(&elem) {
                            anomalies.push(Anomaly::LostUpdate { tx_id, key, elem });
                        }
                    }
                }
            }

            // 5. Build Direct Serialization Graph (DSG) over committed transactions.
            let tx_ids: Vec<u64> = committed.iter().map(|t| t.id).collect();
            let id_to_idx: HashMap<u64, usize> =
                tx_ids.iter().enumerate().map(|(i, &id)| (id, i)).collect();
            let n = tx_ids.len();
            let mut adj: Vec<Vec<(usize, EdgeKind, i64)>> = vec![Vec::new(); n];
            let mut edge_dedup: HashSet<(usize, usize, EdgeKind)> = HashSet::new();
            let mut add_edge = |from_id: u64, to_id: u64, kind: EdgeKind, key: i64| {
                if from_id == to_id {
                    return;
                }
                if let (Some(&u), Some(&v)) = (id_to_idx.get(&from_id), id_to_idx.get(&to_id))
                    && edge_dedup.insert((u, v, kind))
                {
                    adj[u].push((v, kind, key));
                }
            };

            // 5a. ww edges from adjacent elements in V(k)
            for (&key, versions) in &version_order {
                for win in versions.windows(2) {
                    if let (Some(&(t1, _)), Some(&(t2, _))) =
                        (writer_of.get(&win[0]), writer_of.get(&win[1]))
                    {
                        add_edge(t1, t2, EdgeKind::Ww, key);
                    }
                }
            }

            // 5b. wr & rw edges from every committed Read
            for tx in &committed {
                for op in &tx.ops {
                    let ElleOp::Read { key, observed } = op else {
                        continue;
                    };
                    // wr: last element written by another tx -> tx
                    if let Some(&(writer, _)) = observed
                        .iter()
                        .rev()
                        .find_map(|e| writer_of.get(e).filter(|&&(w, _)| w != tx.id))
                    {
                        add_edge(writer, tx.id, EdgeKind::Wr, *key);
                    }
                    // rw: if this read did not end on tx's own append, the next element in V(k)
                    //     written by another tx is an anti-dependency tx -rw-> next_writer.
                    let ended_on_self = observed
                        .last()
                        .and_then(|e| writer_of.get(e))
                        .is_some_and(|&(w, _)| w == tx.id);
                    if !ended_on_self
                        && let Some(versions) = version_order.get(key)
                        && versions.starts_with(observed)
                        && let Some(&next_elem) = versions.get(observed.len())
                        && let Some(&(next_writer, _)) = writer_of.get(&next_elem)
                    {
                        add_edge(tx.id, next_writer, EdgeKind::Rw, *key);
                    }
                }
            }

            let dsg_edges: usize = adj.iter().map(Vec::len).sum();

            // 6. Tarjan SCC on full DSG and precise cycle classification per SCC.
            let full_sccs = tarjan_scc(n, |u| adj[u].iter().map(|&(v, _, _)| v));
            for scc in full_sccs {
                if scc.len() <= 1 {
                    continue;
                }
                let in_scc: HashSet<usize> = scc.iter().copied().collect();
                let mut found_si_violation = false;

                // 6a. G0: pure ww cycle inside SCC
                let ww_sccs = tarjan_scc_subset(&scc, &in_scc, &adj, |k| k == EdgeKind::Ww);
                for sub in ww_sccs {
                    if sub.len() > 1
                        && let Some(cycle) = find_cycle(&sub, &adj, &tx_ids, |k| k == EdgeKind::Ww)
                    {
                        anomalies.push(Anomaly::G0DirtyWrite { cycle });
                        found_si_violation = true;
                        break;
                    }
                }

                // 6b. G1c: cycle of ww+wr edges containing at least one wr edge
                'g1c: for &u in &scc {
                    for &(v, kind, key) in &adj[u] {
                        if kind == EdgeKind::Wr
                            && in_scc.contains(&v)
                            && let Some(mut path) =
                                find_path(v, u, &in_scc, &adj, &tx_ids, |k| k != EdgeKind::Rw)
                        {
                            let mut cycle = vec![(tx_ids[u], EdgeKind::Wr, key, tx_ids[v])];
                            cycle.append(&mut path);
                            anomalies.push(Anomaly::G1cCircularInfoFlow { cycle });
                            found_si_violation = true;
                            break 'g1c;
                        }
                    }
                }

                // 6c. G-single: cycle with exactly ONE rw edge and a ww+wr path back
                'gsingle: for &u in &scc {
                    for &(v, kind, key) in &adj[u] {
                        if kind == EdgeKind::Rw
                            && in_scc.contains(&v)
                            && let Some(mut path) =
                                find_path(v, u, &in_scc, &adj, &tx_ids, |k| k != EdgeKind::Rw)
                        {
                            let mut cycle = vec![(tx_ids[u], EdgeKind::Rw, key, tx_ids[v])];
                            cycle.append(&mut path);
                            anomalies.push(Anomaly::GSingleReadSkew { cycle });
                            found_si_violation = true;
                            break 'gsingle;
                        }
                    }
                }

                // 6d. G-SIb: cycle with >= 2 rw edges but NO two consecutive rw edges.
                //     2-state graph: (u,0)=arrived via ww/wr, (u,1)=arrived via rw; no rw from (_,1).
                if !found_si_violation {
                    let local_idx: HashMap<usize, usize> =
                        scc.iter().enumerate().map(|(i, &u)| (u, i)).collect();
                    let m = scc.len();
                    let mut adj2: Vec<Vec<(usize, EdgeKind, i64)>> = vec![Vec::new(); 2 * m];
                    for (i, &u) in scc.iter().enumerate() {
                        for &(v, kind, key) in &adj[u] {
                            let Some(&j) = local_idx.get(&v) else {
                                continue;
                            };
                            match kind {
                                EdgeKind::Ww | EdgeKind::Wr => {
                                    adj2[2 * i].push((2 * j, kind, key));
                                    adj2[2 * i + 1].push((2 * j, kind, key));
                                }
                                EdgeKind::Rw => {
                                    adj2[2 * i].push((2 * j + 1, kind, key));
                                }
                            }
                        }
                    }
                    let sccs2 = tarjan_scc(2 * m, |u| adj2[u].iter().map(|&(v, _, _)| v));
                    for sub2 in sccs2 {
                        if sub2.len() > 1 {
                            let tx2: Vec<u64> = (0..2 * m).map(|k| tx_ids[scc[k / 2]]).collect();
                            if let Some(cycle) = find_cycle(&sub2, &adj2, &tx2, |_| true) {
                                anomalies.push(Anomaly::GSiNonAdjacentRw { cycle });
                                found_si_violation = true;
                                break;
                            }
                        }
                    }
                }

                // 6e. G2-item (2-tx write skew) or G2 (3+ tx anti-dependency cycle).
                if !found_si_violation
                    && let Some(cycle) = find_shortest_cycle(&scc, &in_scc, &adj, &tx_ids)
                {
                    if cycle.len() == 2 {
                        anomalies.push(Anomaly::G2ItemWriteSkew { cycle });
                    } else {
                        anomalies.push(Anomaly::G2AntiDependencyCycle { cycle });
                    }
                }
            }

            ElleReport {
                committed_txs: committed.len(),
                aborted_txs: aborted_count,
                dsg_edges,
                anomalies,
            }
        }

        pub fn check(&self, level: IsolationLevel) -> Result<ElleReport, Vec<Anomaly>> {
            let report = self.analyze();
            let bad: Vec<Anomaly> = report
                .anomalies
                .iter()
                .filter(|a| a.is_forbidden(level))
                .cloned()
                .collect();
            if bad.is_empty() { Ok(report) } else { Err(bad) }
        }
    }

    /// Standard Tarjan's Strongly Connected Components algorithm.
    fn tarjan_scc<F, I>(n: usize, neighbors: F) -> Vec<Vec<usize>>
    where
        F: Fn(usize) -> I,
        I: IntoIterator<Item = usize>,
    {
        struct State {
            index: usize,
            indices: Vec<Option<usize>>,
            lowlink: Vec<usize>,
            on_stack: Vec<bool>,
            stack: Vec<usize>,
            sccs: Vec<Vec<usize>>,
        }

        fn dfs<F, I>(v: usize, neighbors: &F, st: &mut State)
        where
            F: Fn(usize) -> I,
            I: IntoIterator<Item = usize>,
        {
            let idx = st.index;
            st.index += 1;
            st.indices[v] = Some(idx);
            st.lowlink[v] = idx;
            st.stack.push(v);
            st.on_stack[v] = true;

            for w in neighbors(v) {
                if st.indices[w].is_none() {
                    dfs(w, neighbors, st);
                    st.lowlink[v] = st.lowlink[v].min(st.lowlink[w]);
                } else if st.on_stack[w] {
                    st.lowlink[v] = st.lowlink[v].min(st.indices[w].unwrap());
                }
            }

            if st.lowlink[v] == st.indices[v].unwrap() {
                let mut comp = Vec::new();
                while let Some(w) = st.stack.pop() {
                    st.on_stack[w] = false;
                    comp.push(w);
                    if w == v {
                        break;
                    }
                }
                st.sccs.push(comp);
            }
        }

        let mut st = State {
            index: 0,
            indices: vec![None; n],
            lowlink: vec![0; n],
            on_stack: vec![false; n],
            stack: Vec::new(),
            sccs: Vec::new(),
        };
        for v in 0..n {
            if st.indices[v].is_none() {
                dfs(v, &neighbors, &mut st);
            }
        }
        st.sccs
    }

    fn tarjan_scc_subset(
        nodes: &[usize],
        in_set: &HashSet<usize>,
        adj: &[Vec<(usize, EdgeKind, i64)>],
        pred: impl Fn(EdgeKind) -> bool,
    ) -> Vec<Vec<usize>> {
        let local: HashMap<usize, usize> = nodes.iter().enumerate().map(|(i, &u)| (u, i)).collect();
        let raw = tarjan_scc(nodes.len(), |i| {
            let u = nodes[i];
            adj[u]
                .iter()
                .filter(|&&(v, k, _)| in_set.contains(&v) && pred(k))
                .filter_map(|&(v, _, _)| local.get(&v).copied())
                .collect::<Vec<_>>()
        });
        raw.into_iter()
            .map(|c| c.into_iter().map(|i| nodes[i]).collect())
            .collect()
    }

    fn find_path(
        start: usize,
        goal: usize,
        allowed: &HashSet<usize>,
        adj: &[Vec<(usize, EdgeKind, i64)>],
        tx_ids: &[u64],
        pred: impl Fn(EdgeKind) -> bool,
    ) -> Option<Vec<CycleStep>> {
        let mut parent: HashMap<usize, (usize, EdgeKind, i64)> = HashMap::new();
        let mut q = VecDeque::new();
        q.push_back(start);
        parent.insert(start, (start, EdgeKind::Ww, 0));
        while let Some(u) = q.pop_front() {
            for &(v, kind, key) in &adj[u] {
                if !allowed.contains(&v) || !pred(kind) {
                    continue;
                }
                if v == goal {
                    let mut steps = vec![(tx_ids[u], kind, key, tx_ids[v])];
                    let mut cur = u;
                    while cur != start {
                        let (prev, pk, pkey) = parent[&cur];
                        steps.push((tx_ids[prev], pk, pkey, tx_ids[cur]));
                        cur = prev;
                    }
                    steps.reverse();
                    return Some(steps);
                }
                if let std::collections::hash_map::Entry::Vacant(e) = parent.entry(v) {
                    e.insert((u, kind, key));
                    q.push_back(v);
                }
            }
        }
        None
    }

    fn find_cycle(
        scc: &[usize],
        adj: &[Vec<(usize, EdgeKind, i64)>],
        tx_ids: &[u64],
        pred: impl Fn(EdgeKind) -> bool,
    ) -> Option<Vec<CycleStep>> {
        let allowed: HashSet<usize> = scc.iter().copied().collect();
        for &u in scc {
            for &(v, kind, key) in &adj[u] {
                if allowed.contains(&v)
                    && pred(kind)
                    && let Some(mut path) = find_path(v, u, &allowed, adj, tx_ids, &pred)
                {
                    let mut cycle = vec![(tx_ids[u], kind, key, tx_ids[v])];
                    cycle.append(&mut path);
                    return Some(cycle);
                }
            }
        }
        None
    }

    fn find_shortest_cycle(
        scc: &[usize],
        allowed: &HashSet<usize>,
        adj: &[Vec<(usize, EdgeKind, i64)>],
        tx_ids: &[u64],
    ) -> Option<Vec<CycleStep>> {
        let mut best: Option<Vec<CycleStep>> = None;
        for &u in scc {
            for &(v, kind, key) in &adj[u] {
                if allowed.contains(&v)
                    && let Some(mut path) = find_path(v, u, allowed, adj, tx_ids, |_| true)
                {
                    let mut cycle = vec![(tx_ids[u], kind, key, tx_ids[v])];
                    cycle.append(&mut path);
                    if best.as_ref().is_none_or(|b| cycle.len() < b.len()) {
                        best = Some(cycle);
                        if best.as_ref().is_some_and(|b| b.len() == 2) {
                            return best;
                        }
                    }
                }
            }
        }
        best
    }
}

use elle::{Anomaly, ElleHistory, ElleOp, ElleTx, IsolationLevel, TxOutcome};

// -----------------------------------------------------------------------------
// Unit tests proving the Elle analyzer catches every synthetic anomaly class
// -----------------------------------------------------------------------------

#[test]
fn elle_checker_accepts_valid_serializable_history() {
    let mut final_state = BTreeMap::new();
    final_state.insert(1, vec![1, 2]);
    final_state.insert(2, vec![3]);
    let hist = ElleHistory {
        txs: vec![
            ElleTx {
                id: 1,
                outcome: TxOutcome::Committed,
                ops: vec![
                    ElleOp::Read {
                        key: 1,
                        observed: vec![],
                    },
                    ElleOp::Append { key: 1, elem: 1 },
                ],
                reverted_appends: vec![(1, 99)],
            },
            ElleTx {
                id: 2,
                outcome: TxOutcome::Aborted,
                ops: vec![ElleOp::Append { key: 1, elem: 88 }],
                reverted_appends: vec![],
            },
            ElleTx {
                id: 3,
                outcome: TxOutcome::Committed,
                ops: vec![
                    ElleOp::Read {
                        key: 1,
                        observed: vec![1],
                    },
                    ElleOp::Append { key: 1, elem: 2 },
                    ElleOp::Append { key: 2, elem: 3 },
                ],
                reverted_appends: vec![],
            },
        ],
        final_state: Some(final_state),
    };
    let rep = hist
        .check(IsolationLevel::Serializable)
        .expect("valid serializable history must pass");
    assert_eq!(rep.committed_txs, 2);
    assert_eq!(rep.aborted_txs, 1);
    assert!(rep.dsg_edges > 0);
    assert!(hist.check(IsolationLevel::RepeatableRead).is_ok());
}

#[test]
fn elle_checker_catches_synthetic_g0_dirty_write() {
    // Two-key G0: T1 appends (k1:1, k2:3), T2 appends (k1:2, k2:4); k1=[1,2], k2=[4,3]
    let mut final_state = BTreeMap::new();
    final_state.insert(1, vec![1, 2]);
    final_state.insert(2, vec![4, 3]);
    let hist = ElleHistory {
        txs: vec![
            ElleTx {
                id: 1,
                outcome: TxOutcome::Committed,
                ops: vec![
                    ElleOp::Append { key: 1, elem: 1 },
                    ElleOp::Append { key: 2, elem: 3 },
                ],
                reverted_appends: vec![],
            },
            ElleTx {
                id: 2,
                outcome: TxOutcome::Committed,
                ops: vec![
                    ElleOp::Append { key: 1, elem: 2 },
                    ElleOp::Append { key: 2, elem: 4 },
                ],
                reverted_appends: vec![],
            },
        ],
        final_state: Some(final_state),
    };
    let err_ser = hist.check(IsolationLevel::Serializable).unwrap_err();
    assert!(
        err_ser
            .iter()
            .any(|a| matches!(a, Anomaly::G0DirtyWrite { .. })),
        "expected G0DirtyWrite, got {err_ser:?}"
    );
    assert!(hist.check(IsolationLevel::RepeatableRead).is_err());

    // Single-key interleaved G0: T1 appends [1, 3], T2 interleaves [2] -> [1, 2, 3]
    let mut single_final = BTreeMap::new();
    single_final.insert(1, vec![1, 2, 3]);
    let single = ElleHistory {
        txs: vec![
            ElleTx {
                id: 1,
                outcome: TxOutcome::Committed,
                ops: vec![
                    ElleOp::Append { key: 1, elem: 1 },
                    ElleOp::Append { key: 1, elem: 3 },
                ],
                reverted_appends: vec![],
            },
            ElleTx {
                id: 2,
                outcome: TxOutcome::Committed,
                ops: vec![ElleOp::Append { key: 1, elem: 2 }],
                reverted_appends: vec![],
            },
        ],
        final_state: Some(single_final),
    };
    let err_single = single.check(IsolationLevel::RepeatableRead).unwrap_err();
    assert!(
        err_single
            .iter()
            .any(|a| matches!(a, Anomaly::G0DirtyWrite { .. })),
        "expected single-key G0DirtyWrite, got {err_single:?}"
    );
}

#[test]
fn elle_checker_catches_synthetic_g1a_aborted_read_and_partial_crash() {
    // Classic G1a: T2 observes T1's aborted append
    let hist = ElleHistory {
        txs: vec![
            ElleTx {
                id: 1,
                outcome: TxOutcome::Aborted,
                ops: vec![ElleOp::Append { key: 1, elem: 10 }],
                reverted_appends: vec![],
            },
            ElleTx {
                id: 2,
                outcome: TxOutcome::Committed,
                ops: vec![ElleOp::Read {
                    key: 1,
                    observed: vec![10],
                }],
                reverted_appends: vec![],
            },
        ],
        final_state: None,
    };
    let err = hist.check(IsolationLevel::RepeatableRead).unwrap_err();
    assert!(
        err.iter()
            .any(|a| matches!(a, Anomaly::G1aAbortedRead { elem: 10, .. })),
        "expected G1aAbortedRead, got {err:?}"
    );

    // Partial commit of an indeterminate (crashed) tx: 1 of 2 appends survived
    let mut partial_final = BTreeMap::new();
    partial_final.insert(1, vec![20]);
    partial_final.insert(2, vec![]);
    let partial = ElleHistory {
        txs: vec![ElleTx {
            id: 3,
            outcome: TxOutcome::Indeterminate,
            ops: vec![
                ElleOp::Append { key: 1, elem: 20 },
                ElleOp::Append { key: 2, elem: 21 },
            ],
            reverted_appends: vec![],
        }],
        final_state: Some(partial_final),
    };
    let err_partial = partial.check(IsolationLevel::RepeatableRead).unwrap_err();
    assert!(
        err_partial
            .iter()
            .any(|a| matches!(a, Anomaly::G1aAbortedRead { .. })),
        "expected partial commit G1a, got {err_partial:?}"
    );
}

#[test]
fn elle_checker_catches_synthetic_g1b_intermediate_read() {
    let mut final_state = BTreeMap::new();
    final_state.insert(1, vec![1, 2]);
    let hist = ElleHistory {
        txs: vec![
            ElleTx {
                id: 1,
                outcome: TxOutcome::Committed,
                ops: vec![
                    ElleOp::Append { key: 1, elem: 1 },
                    ElleOp::Append { key: 1, elem: 2 },
                ],
                reverted_appends: vec![],
            },
            ElleTx {
                id: 2,
                outcome: TxOutcome::Committed,
                ops: vec![ElleOp::Read {
                    key: 1,
                    observed: vec![1],
                }],
                reverted_appends: vec![],
            },
        ],
        final_state: Some(final_state),
    };
    let err = hist.check(IsolationLevel::RepeatableRead).unwrap_err();
    assert!(
        err.iter().any(|a| matches!(
            a,
            Anomaly::G1bIntermediateRead {
                reader: 2,
                writer: 1,
                elem: 1,
                ..
            }
        )),
        "expected G1bIntermediateRead, got {err:?}"
    );
}

#[test]
fn elle_checker_catches_synthetic_g1c_circular_info_flow() {
    let mut final_state = BTreeMap::new();
    final_state.insert(1, vec![1]);
    final_state.insert(2, vec![2]);
    let hist = ElleHistory {
        txs: vec![
            ElleTx {
                id: 1,
                outcome: TxOutcome::Committed,
                ops: vec![
                    ElleOp::Append { key: 1, elem: 1 },
                    ElleOp::Read {
                        key: 2,
                        observed: vec![2],
                    },
                ],
                reverted_appends: vec![],
            },
            ElleTx {
                id: 2,
                outcome: TxOutcome::Committed,
                ops: vec![
                    ElleOp::Append { key: 2, elem: 2 },
                    ElleOp::Read {
                        key: 1,
                        observed: vec![1],
                    },
                ],
                reverted_appends: vec![],
            },
        ],
        final_state: Some(final_state),
    };
    let err = hist.check(IsolationLevel::RepeatableRead).unwrap_err();
    assert!(
        err.iter()
            .any(|a| matches!(a, Anomaly::G1cCircularInfoFlow { .. })),
        "expected G1cCircularInfoFlow, got {err:?}"
    );
}

#[test]
fn elle_checker_catches_synthetic_g_single_read_skew() {
    // T1 reads k1=[] (before T2) and k2=[2] (after T2); T2 appends k1:1 and k2:2
    let mut final_state = BTreeMap::new();
    final_state.insert(1, vec![1]);
    final_state.insert(2, vec![2]);
    let hist = ElleHistory {
        txs: vec![
            ElleTx {
                id: 1,
                outcome: TxOutcome::Committed,
                ops: vec![
                    ElleOp::Read {
                        key: 1,
                        observed: vec![],
                    },
                    ElleOp::Read {
                        key: 2,
                        observed: vec![2],
                    },
                ],
                reverted_appends: vec![],
            },
            ElleTx {
                id: 2,
                outcome: TxOutcome::Committed,
                ops: vec![
                    ElleOp::Append { key: 1, elem: 1 },
                    ElleOp::Append { key: 2, elem: 2 },
                ],
                reverted_appends: vec![],
            },
        ],
        final_state: Some(final_state),
    };
    let err = hist.check(IsolationLevel::RepeatableRead).unwrap_err();
    assert!(
        err.iter()
            .any(|a| matches!(a, Anomaly::GSingleReadSkew { .. })),
        "expected GSingleReadSkew, got {err:?}"
    );
}

#[test]
fn elle_checker_catches_synthetic_g_si_non_adjacent_rw() {
    // T1 -rw-> T2 -wr-> T3 -rw-> T4 -wr-> T1 (2 rw edges, but non-adjacent: impossible under SI!)
    let mut final_state = BTreeMap::new();
    final_state.insert(1, vec![1]);
    final_state.insert(2, vec![2]);
    final_state.insert(3, vec![3]);
    final_state.insert(4, vec![4]);
    let hist = ElleHistory {
        txs: vec![
            ElleTx {
                id: 1,
                outcome: TxOutcome::Committed,
                ops: vec![
                    ElleOp::Read {
                        key: 1,
                        observed: vec![],
                    },
                    ElleOp::Read {
                        key: 4,
                        observed: vec![4],
                    },
                ],
                reverted_appends: vec![],
            },
            ElleTx {
                id: 2,
                outcome: TxOutcome::Committed,
                ops: vec![
                    ElleOp::Append { key: 1, elem: 1 },
                    ElleOp::Append { key: 2, elem: 2 },
                ],
                reverted_appends: vec![],
            },
            ElleTx {
                id: 3,
                outcome: TxOutcome::Committed,
                ops: vec![
                    ElleOp::Read {
                        key: 2,
                        observed: vec![2],
                    },
                    ElleOp::Read {
                        key: 3,
                        observed: vec![],
                    },
                ],
                reverted_appends: vec![],
            },
            ElleTx {
                id: 4,
                outcome: TxOutcome::Committed,
                ops: vec![
                    ElleOp::Append { key: 3, elem: 3 },
                    ElleOp::Append { key: 4, elem: 4 },
                ],
                reverted_appends: vec![],
            },
        ],
        final_state: Some(final_state),
    };
    let err = hist.check(IsolationLevel::RepeatableRead).unwrap_err();
    assert!(
        err.iter()
            .any(|a| matches!(a, Anomaly::GSiNonAdjacentRw { .. })),
        "expected GSiNonAdjacentRw, got {err:?}"
    );
    assert!(hist.check(IsolationLevel::Serializable).is_err());
}

#[test]
fn elle_checker_catches_synthetic_g2_item_write_skew() {
    // Classic 2-tx write skew: T1 reads k2=[], appends k1:1; T2 reads k1=[], appends k2:2
    let mut final_state = BTreeMap::new();
    final_state.insert(1, vec![1]);
    final_state.insert(2, vec![2]);
    let hist = ElleHistory {
        txs: vec![
            ElleTx {
                id: 1,
                outcome: TxOutcome::Committed,
                ops: vec![
                    ElleOp::Read {
                        key: 1,
                        observed: vec![],
                    },
                    ElleOp::Read {
                        key: 2,
                        observed: vec![],
                    },
                    ElleOp::Append { key: 1, elem: 1 },
                ],
                reverted_appends: vec![],
            },
            ElleTx {
                id: 2,
                outcome: TxOutcome::Committed,
                ops: vec![
                    ElleOp::Read {
                        key: 1,
                        observed: vec![],
                    },
                    ElleOp::Read {
                        key: 2,
                        observed: vec![],
                    },
                    ElleOp::Append { key: 2, elem: 2 },
                ],
                reverted_appends: vec![],
            },
        ],
        final_state: Some(final_state),
    };
    // Forbidden under SERIALIZABLE
    let err = hist.check(IsolationLevel::Serializable).unwrap_err();
    assert!(
        err.iter()
            .any(|a| matches!(a, Anomaly::G2ItemWriteSkew { .. })),
        "expected G2ItemWriteSkew, got {err:?}"
    );
    // Permitted under REPEATABLE READ (Snapshot Isolation)
    assert!(hist.check(IsolationLevel::RepeatableRead).is_ok());
}

#[test]
fn elle_checker_catches_synthetic_g2_three_tx_cycle() {
    // 3-tx anti-dependency cycle: T1 -rw-> T2 -rw-> T3 -rw-> T1
    let mut final_state = BTreeMap::new();
    final_state.insert(1, vec![1]);
    final_state.insert(2, vec![2]);
    final_state.insert(3, vec![3]);
    let hist = ElleHistory {
        txs: vec![
            ElleTx {
                id: 1,
                outcome: TxOutcome::Committed,
                ops: vec![
                    ElleOp::Read {
                        key: 2,
                        observed: vec![],
                    },
                    ElleOp::Append { key: 1, elem: 1 },
                ],
                reverted_appends: vec![],
            },
            ElleTx {
                id: 2,
                outcome: TxOutcome::Committed,
                ops: vec![
                    ElleOp::Read {
                        key: 3,
                        observed: vec![],
                    },
                    ElleOp::Append { key: 2, elem: 2 },
                ],
                reverted_appends: vec![],
            },
            ElleTx {
                id: 3,
                outcome: TxOutcome::Committed,
                ops: vec![
                    ElleOp::Read {
                        key: 1,
                        observed: vec![],
                    },
                    ElleOp::Append { key: 3, elem: 3 },
                ],
                reverted_appends: vec![],
            },
        ],
        final_state: Some(final_state),
    };
    let err = hist.check(IsolationLevel::Serializable).unwrap_err();
    assert!(
        err.iter()
            .any(|a| matches!(a, Anomaly::G2AntiDependencyCycle { .. })),
        "expected G2AntiDependencyCycle, got {err:?}"
    );
    // Permitted under REPEATABLE READ (has >= 2 consecutive rw edges)
    assert!(hist.check(IsolationLevel::RepeatableRead).is_ok());
}

#[test]
fn elle_checker_catches_diverged_fork_and_lost_update() {
    // Diverged version fork: [1] and [2] are not prefix-comparable
    let forked = ElleHistory {
        txs: vec![
            ElleTx {
                id: 1,
                outcome: TxOutcome::Committed,
                ops: vec![ElleOp::Append { key: 1, elem: 1 }],
                reverted_appends: vec![],
            },
            ElleTx {
                id: 2,
                outcome: TxOutcome::Committed,
                ops: vec![ElleOp::Append { key: 1, elem: 2 }],
                reverted_appends: vec![],
            },
            ElleTx {
                id: 3,
                outcome: TxOutcome::Committed,
                ops: vec![ElleOp::Read {
                    key: 1,
                    observed: vec![1],
                }],
                reverted_appends: vec![],
            },
            ElleTx {
                id: 4,
                outcome: TxOutcome::Committed,
                ops: vec![ElleOp::Read {
                    key: 1,
                    observed: vec![2],
                }],
                reverted_appends: vec![],
            },
        ],
        final_state: None,
    };
    let err_fork = forked.check(IsolationLevel::RepeatableRead).unwrap_err();
    assert!(
        err_fork
            .iter()
            .any(|a| matches!(a, Anomaly::IncompatibleVersionOrder { key: 1, .. })),
        "expected IncompatibleVersionOrder, got {err_fork:?}"
    );

    // Lost update: committed append 2 missing from final_state
    let mut final_state = BTreeMap::new();
    final_state.insert(1, vec![1]);
    let lost = ElleHistory {
        txs: vec![
            ElleTx {
                id: 1,
                outcome: TxOutcome::Committed,
                ops: vec![ElleOp::Append { key: 1, elem: 1 }],
                reverted_appends: vec![],
            },
            ElleTx {
                id: 2,
                outcome: TxOutcome::Committed,
                ops: vec![ElleOp::Append { key: 1, elem: 2 }],
                reverted_appends: vec![],
            },
        ],
        final_state: Some(final_state),
    };
    let err_lost = lost.check(IsolationLevel::RepeatableRead).unwrap_err();
    assert!(
        err_lost.iter().any(|a| matches!(
            a,
            Anomaly::LostUpdate {
                tx_id: 2,
                elem: 2,
                ..
            }
        )),
        "expected LostUpdate, got {err_lost:?}"
    );
}

// =============================================================================
// Shared SQL Helpers for `list-append` Workloads
// =============================================================================

fn parse_list(csv: &str) -> Vec<u64> {
    if csv.is_empty() {
        return Vec::new();
    }
    csv.split(',')
        .map(|s| {
            s.parse::<u64>()
                .unwrap_or_else(|e| panic!("corrupt list element '{s}' in '{csv}': {e}"))
        })
        .collect()
}

fn value_as_text(val: &Value) -> &str {
    match val {
        Value::Text(s) => s.as_str(),
        other => panic!("expected Value::Text, got {other:?}"),
    }
}

fn value_as_i64(val: &Value) -> i64 {
    val.as_i64()
        .unwrap_or_else(|e| panic!("expected integer value, got {val:?}: {e}"))
        .expect("unexpected NULL integer")
}

/// Tracks an in-progress Elle transaction with optional nested savepoint rollback.
struct ActiveElleTx {
    id: u64,
    ops: Vec<ElleOp>,
    reverted_appends: Vec<(i64, u64)>,
    /// Index in `ops` where the active savepoint `sp1` began (if any).
    savepoint_op_idx: Option<usize>,
    /// Appends currently live (unreverted) inside this tx, per key.
    live_appends: HashMap<i64, Vec<u64>>,
}

impl ActiveElleTx {
    fn new(id: u64) -> Self {
        Self {
            id,
            ops: Vec::new(),
            reverted_appends: Vec::new(),
            savepoint_op_idx: None,
            live_appends: HashMap::new(),
        }
    }

    fn record_append(&mut self, key: i64, elem: u64) {
        self.ops.push(ElleOp::Append { key, elem });
        self.live_appends.entry(key).or_default().push(elem);
    }

    /// Record a read observed inside this transaction. Verifies that any appends currently live
    /// in this tx appear at the tail of `observed`, and stores the observed list.
    fn record_read(&mut self, key: i64, observed: Vec<u64>) {
        if let Some(live) = self.live_appends.get(&key)
            && !live.is_empty()
        {
            assert!(
                observed.ends_with(live),
                "tx {} failed to read its own live writes on key {key}: live={live:?}, observed={observed:?}",
                self.id
            );
        }
        self.ops.push(ElleOp::Read { key, observed });
    }

    fn begin_savepoint(&mut self) {
        self.savepoint_op_idx = Some(self.ops.len());
    }

    fn release_savepoint(&mut self) {
        self.savepoint_op_idx = None;
    }

    fn rollback_to_savepoint(&mut self) {
        let Some(sp_idx) = self.savepoint_op_idx.take() else {
            return;
        };
        let tail = self.ops.split_off(sp_idx);
        let mut rolled_back_set: HashSet<u64> = HashSet::new();
        for op in &tail {
            if let ElleOp::Append { key, elem } = *op {
                self.reverted_appends.push((key, elem));
                rolled_back_set.insert(elem);
                if let Some(live) = self.live_appends.get_mut(&key) {
                    live.retain(|e| *e != elem);
                }
            }
        }
        // Keep external prefix of any read performed before ROLLBACK TO SAVEPOINT so external
        // anomalies inside the savepoint are still checked, while stripping this tx's own
        // just-reverted appends from the tail.
        for op in tail {
            if let ElleOp::Read { key, mut observed } = op {
                while observed.last().is_some_and(|e| rolled_back_set.contains(e)) {
                    observed.pop();
                }
                self.ops.push(ElleOp::Read { key, observed });
            }
        }
    }

    fn finish(self, outcome: TxOutcome) -> ElleTx {
        ElleTx {
            id: self.id,
            outcome,
            ops: self.ops,
            reverted_appends: self.reverted_appends,
        }
    }
}

fn read_all_lists_session(s: &mut Session, table: &str) -> BTreeMap<i64, Vec<u64>> {
    let res = s
        .execute_sql(&format!("SELECT k, vals FROM {table} ORDER BY k"))
        .unwrap();
    let mut map = BTreeMap::new();
    for row in &res[0].rows {
        let k = value_as_i64(&row[0]);
        let vals = parse_list(value_as_text(&row[1]));
        map.insert(k, vals);
    }
    map
}

// =============================================================================
// Part 2: Live Concurrent `SERIALIZABLE` & `REPEATABLE READ` Elle Suite
// =============================================================================

fn run_interleaved_elle_seed(seed: u64, level: IsolationLevel) -> (usize, usize) {
    let mut rng = StdRng::seed_from_u64(seed);
    let db = KvistDb::open_in_memory().unwrap();
    {
        let mut setup = db.session();
        setup
            .execute_sql(
                "CREATE TABLE lists (k INT PRIMARY KEY, vals TEXT NOT NULL);
                 INSERT INTO lists VALUES (1, ''), (2, ''), (3, ''), (4, '');",
            )
            .unwrap();
    }

    const NUM_SESSIONS: usize = 4;
    const KEY_MAX: i64 = 6; // Keys 1..=4 pre-seeded, 5..=6 created dynamically via ON CONFLICT!
    let begin_sql = match level {
        IsolationLevel::Serializable => "BEGIN ISOLATION LEVEL SERIALIZABLE",
        IsolationLevel::RepeatableRead => "BEGIN ISOLATION LEVEL REPEATABLE READ",
    };

    let mut sessions: Vec<Session> = (0..NUM_SESSIONS).map(|_| db.session()).collect();
    let mut active: Vec<Option<ActiveElleTx>> = (0..NUM_SESSIONS).map(|_| None).collect();
    let mut history = ElleHistory::default();
    let mut next_tx_id = 1u64;
    let mut next_elem = 1u64;

    for _step in 0..140 {
        let who = rng.random_range(0..NUM_SESSIONS);
        let s = &mut sessions[who];
        if active[who].is_none() {
            s.execute_sql(begin_sql).unwrap();
            let tid = next_tx_id;
            next_tx_id += 1;
            active[who] = Some(ActiveElleTx::new(tid));
            continue;
        }

        let tx = active[who].as_mut().unwrap();
        // Decide whether to finish (COMMIT / explicit ROLLBACK), manage savepoints, or execute an op.
        if tx.ops.len() >= 2 && rng.random_bool(0.32) {
            if rng.random_bool(0.15) {
                // Explicit ROLLBACK
                s.execute_sql("ROLLBACK").unwrap();
                let finished = active[who].take().unwrap().finish(TxOutcome::Aborted);
                history.txs.push(finished);
            } else {
                match s.execute_sql("COMMIT") {
                    Ok(_) => {
                        let finished = active[who].take().unwrap().finish(TxOutcome::Committed);
                        history.txs.push(finished);
                    }
                    Err(e) => {
                        assert!(
                            matches!(e.sqlstate(), "40001" | "40P01"),
                            "seed={seed} level={level:?}: unexpected COMMIT error: {e}"
                        );
                        let _ = s.execute_sql("ROLLBACK");
                        let finished = active[who].take().unwrap().finish(TxOutcome::Aborted);
                        history.txs.push(finished);
                    }
                }
            }
            continue;
        }

        // Occasionally toggle a savepoint
        if tx.savepoint_op_idx.is_none() && rng.random_bool(0.16) {
            s.execute_sql("SAVEPOINT sp1").unwrap();
            tx.begin_savepoint();
            continue;
        }
        if tx.savepoint_op_idx.is_some() && rng.random_bool(0.45) {
            if rng.random_bool(0.6) {
                s.execute_sql("ROLLBACK TO SAVEPOINT sp1").unwrap();
                tx.rollback_to_savepoint();
            } else {
                s.execute_sql("RELEASE SAVEPOINT sp1").unwrap();
                tx.release_savepoint();
            }
            continue;
        }

        // Execute a read or append statement
        let key = rng.random_range(1..=KEY_MAX);
        let choice = rng.random_range(0..10);
        match choice {
            // Point SELECT
            0..=3 => match s.execute_sql(&format!("SELECT vals FROM lists WHERE k = {key}")) {
                Ok(res) => {
                    let obs = res[0]
                        .rows
                        .first()
                        .map(|r| parse_list(value_as_text(&r[0])))
                        .unwrap_or_default();
                    tx.record_read(key, obs);
                }
                Err(e) => {
                    assert!(
                        matches!(e.sqlstate(), "40001" | "40P01"),
                        "seed={seed}: unexpected SELECT error: {e}"
                    );
                    let _ = s.execute_sql("ROLLBACK");
                    history
                        .txs
                        .push(active[who].take().unwrap().finish(TxOutcome::Aborted));
                }
            },
            // Range SELECT (exercises predicate reads / phantoms!)
            4 => {
                let lo = rng.random_range(1..=KEY_MAX);
                let hi = rng.random_range(lo..=KEY_MAX);
                match s.execute_sql(&format!(
                    "SELECT k, vals FROM lists WHERE k >= {lo} AND k <= {hi} ORDER BY k"
                )) {
                    Ok(res) => {
                        let mut found = HashMap::new();
                        for row in &res[0].rows {
                            found.insert(value_as_i64(&row[0]), parse_list(value_as_text(&row[1])));
                        }
                        for rk in lo..=hi {
                            let obs = found.remove(&rk).unwrap_or_default();
                            tx.record_read(rk, obs);
                        }
                    }
                    Err(e) => {
                        assert!(
                            matches!(e.sqlstate(), "40001" | "40P01"),
                            "seed={seed}: unexpected range SELECT error: {e}"
                        );
                        let _ = s.execute_sql("ROLLBACK");
                        history
                            .txs
                            .push(active[who].take().unwrap().finish(TxOutcome::Aborted));
                    }
                }
            }
            // UPDATE ... RETURNING
            5..=6 => {
                let elem = next_elem;
                next_elem += 1;
                let sql = format!(
                    "UPDATE lists SET vals = CASE WHEN vals = '' THEN '{elem}' ELSE vals || ',{elem}' END WHERE k = {key} RETURNING vals"
                );
                match s.execute_sql(&sql) {
                    Ok(res) => {
                        if let Some(row) = res[0].rows.first() {
                            tx.record_append(key, elem);
                            let after = parse_list(value_as_text(&row[0]));
                            tx.record_read(key, after);
                        } else {
                            // Row did not exist: record as reverted/unwritten so it must never appear
                            tx.reverted_appends.push((key, elem));
                            tx.record_read(key, Vec::new());
                        }
                    }
                    Err(e) => {
                        assert!(
                            matches!(e.sqlstate(), "40001" | "40P01"),
                            "seed={seed}: unexpected UPDATE error: {e}"
                        );
                        let _ = s.execute_sql("ROLLBACK");
                        let mut finished = active[who].take().unwrap();
                        finished.reverted_appends.push((key, elem));
                        history.txs.push(finished.finish(TxOutcome::Aborted));
                    }
                }
            }
            // INSERT ... ON CONFLICT DO UPDATE RETURNING
            _ => {
                let elem = next_elem;
                next_elem += 1;
                let sql = format!(
                    "INSERT INTO lists (k, vals) VALUES ({key}, '{elem}') \
                     ON CONFLICT (k) DO UPDATE SET vals = CASE WHEN lists.vals = '' THEN EXCLUDED.vals ELSE lists.vals || ',' || EXCLUDED.vals END \
                     RETURNING vals"
                );
                match s.execute_sql(&sql) {
                    Ok(res) => {
                        tx.record_append(key, elem);
                        let after = parse_list(value_as_text(&res[0].rows[0][0]));
                        tx.record_read(key, after);
                    }
                    Err(e) => {
                        assert!(
                            matches!(e.sqlstate(), "40001" | "40P01" | "23505"),
                            "seed={seed}: unexpected UPSERT error: {e}"
                        );
                        let _ = s.execute_sql("ROLLBACK");
                        let mut finished = active[who].take().unwrap();
                        finished.reverted_appends.push((key, elem));
                        history.txs.push(finished.finish(TxOutcome::Aborted));
                    }
                }
            }
        }
    }

    // Drain any still-open transactions cleanly.
    for who in 0..NUM_SESSIONS {
        if let Some(tx) = active[who].take() {
            match sessions[who].execute_sql("COMMIT") {
                Ok(_) => history.txs.push(tx.finish(TxOutcome::Committed)),
                Err(e) => {
                    assert!(
                        matches!(e.sqlstate(), "40001" | "40P01"),
                        "seed={seed} level={level:?}: unexpected drain COMMIT error: {e}"
                    );
                    let _ = sessions[who].execute_sql("ROLLBACK");
                    history.txs.push(tx.finish(TxOutcome::Aborted));
                }
            }
        }
    }

    let mut verify = db.session();
    history.final_state = Some(read_all_lists_session(&mut verify, "lists"));
    let report = history.check(level).unwrap_or_else(|anomalies| {
        panic!("seed={seed} level={level:?}: Elle detected forbidden anomalies: {anomalies:#?}")
    });
    (report.committed_txs, report.aborted_txs)
}

#[test]
fn elle_interleaved_serializable_has_zero_cycles() {
    let seeds = elle_seeds(6);
    let seed_count = seeds.clone().count().max(1);
    let mut total_committed = 0usize;
    let mut total_aborted = 0usize;
    for seed in seeds {
        let (c, a) = run_interleaved_elle_seed(seed, IsolationLevel::Serializable);
        total_committed += c;
        total_aborted += a;
    }
    assert!(
        total_committed >= seed_count * 6,
        "expected meaningful commits under SERIALIZABLE, got {total_committed} across {seed_count} seeds"
    );
    assert!(
        total_aborted >= seed_count * 2,
        "expected genuine contention/aborts under SERIALIZABLE, got {total_aborted} across {seed_count} seeds"
    );
}

#[test]
fn elle_interleaved_repeatable_read_satisfies_snapshot_isolation() {
    let seeds = elle_seeds(6);
    let seed_count = seeds.clone().count().max(1);
    let mut total_committed = 0usize;
    let mut total_aborted = 0usize;
    for seed in seeds {
        let (c, a) = run_interleaved_elle_seed(seed, IsolationLevel::RepeatableRead);
        total_committed += c;
        total_aborted += a;
    }
    assert!(
        total_committed >= seed_count * 8,
        "expected meaningful commits under REPEATABLE READ, got {total_committed} across {seed_count} seeds"
    );
    assert!(
        total_aborted >= seed_count,
        "expected write-conflict/explicit aborts under REPEATABLE READ, got {total_aborted} across {seed_count} seeds"
    );
}

async fn run_pgwire_concurrent_elle(seed: u64, level: IsolationLevel) -> (usize, usize) {
    let vdb = KvistDb::open_in_memory().unwrap();
    {
        let mut setup = vdb.session();
        setup
            .execute_sql(
                "CREATE TABLE lists (k INT PRIMARY KEY, vals TEXT NOT NULL);
                 INSERT INTO lists VALUES (1, ''), (2, ''), (3, ''), (4, ''), (5, '');",
            )
            .unwrap();
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let srv = kvist_wire::PgWireServer::new(vdb.store().clone());
    let server_handle = tokio::spawn(async move {
        let _ = srv.serve_listener(listener, &mut shutdown_rx).await;
    });

    const NUM_CLIENTS: u64 = 4;
    const TXS_PER_CLIENT: usize = 20;
    const KEY_MAX: i64 = 6;
    let begin_sql = match level {
        IsolationLevel::Serializable => "BEGIN ISOLATION LEVEL SERIALIZABLE",
        IsolationLevel::RepeatableRead => "BEGIN ISOLATION LEVEL REPEATABLE READ",
    };

    let next_tx_id = Arc::new(AtomicU64::new(1));
    let next_elem = Arc::new(AtomicU64::new(1));
    let recorded = Arc::new(Mutex::new(Vec::<ElleTx>::new()));
    let committed_cnt = Arc::new(AtomicUsize::new(0));
    let aborted_cnt = Arc::new(AtomicUsize::new(0));

    let mut joins = Vec::new();
    for client_idx in 0..NUM_CLIENTS {
        let next_tx_id = next_tx_id.clone();
        let next_elem = next_elem.clone();
        let recorded = recorded.clone();
        let committed_cnt = committed_cnt.clone();
        let aborted_cnt = aborted_cnt.clone();

        joins.push(tokio::spawn(async move {
            let (client, conn) = tokio_postgres::connect(
                &format!("host=127.0.0.1 port={port} user=postgres dbname=postgres"),
                NoTls,
            )
            .await
            .unwrap();
            tokio::spawn(async move {
                let _ = conn.await;
            });

            let mut rng = StdRng::seed_from_u64(
                seed.wrapping_mul(0x9E37_79B9_7F4A_7C15)
                    .wrapping_add(client_idx + 1),
            );

            for _ in 0..TXS_PER_CLIENT {
                let tid = next_tx_id.fetch_add(1, Ordering::Relaxed);
                let mut tx = ActiveElleTx::new(tid);
                client.batch_execute(begin_sql).await.unwrap();

                let mut failed = false;
                let op_count = rng.random_range(2..=5);
                for op_i in 0..op_count {
                    // Optional savepoint mid-transaction
                    if op_i == 1 && tx.savepoint_op_idx.is_none() && rng.random_bool(0.25) {
                        client
                            .batch_execute("SAVEPOINT sp1")
                            .await
                            .unwrap_or_else(|e| panic!("seed={seed} wire SAVEPOINT error: {e}"));
                        tx.begin_savepoint();
                    }

                    let key = rng.random_range(1..=KEY_MAX);
                    let kind = rng.random_range(0..10);
                    match kind {
                        0..=3 => {
                            let sql = format!("SELECT vals FROM lists WHERE k = {key}");
                            match client.query(&sql, &[]).await {
                                Ok(rows) => {
                                    let obs = rows
                                        .first()
                                        .map(|r| parse_list(r.get::<_, &str>(0)))
                                        .unwrap_or_default();
                                    tx.record_read(key, obs);
                                }
                                Err(e) => {
                                    let code = e.code().map(|c| c.code());
                                    assert!(
                                        matches!(code, Some("40001") | Some("40P01")),
                                        "seed={seed} wire SELECT error: {e}"
                                    );
                                    failed = true;
                                    break;
                                }
                            }
                        }
                        4..=5 => {
                            let elem = next_elem.fetch_add(1, Ordering::Relaxed);
                            let sql = format!(
                                "UPDATE lists SET vals = CASE WHEN vals = '' THEN '{elem}' ELSE vals || ',{elem}' END WHERE k = {key} RETURNING vals"
                            );
                            match client.query(&sql, &[]).await {
                                Ok(rows) => {
                                    if let Some(row) = rows.first() {
                                        tx.record_append(key, elem);
                                        tx.record_read(key, parse_list(row.get::<_, &str>(0)));
                                    } else {
                                        tx.reverted_appends.push((key, elem));
                                        tx.record_read(key, Vec::new());
                                    }
                                }
                                Err(e) => {
                                    let code = e.code().map(|c| c.code());
                                    assert!(
                                        matches!(code, Some("40001") | Some("40P01")),
                                        "seed={seed} wire UPDATE error: {e}"
                                    );
                                    tx.reverted_appends.push((key, elem));
                                    failed = true;
                                    break;
                                }
                            }
                        }
                        _ => {
                            let elem = next_elem.fetch_add(1, Ordering::Relaxed);
                            let sql = format!(
                                "INSERT INTO lists (k, vals) VALUES ({key}, '{elem}') \
                                 ON CONFLICT (k) DO UPDATE SET vals = CASE WHEN lists.vals = '' THEN EXCLUDED.vals ELSE lists.vals || ',' || EXCLUDED.vals END \
                                 RETURNING vals"
                            );
                            match client.query(&sql, &[]).await {
                                Ok(rows) => {
                                    tx.record_append(key, elem);
                                    tx.record_read(key, parse_list(rows[0].get::<_, &str>(0)));
                                }
                                Err(e) => {
                                    let code = e.code().map(|c| c.code());
                                    assert!(
                                        matches!(
                                            code,
                                            Some("40001") | Some("40P01") | Some("23505")
                                        ),
                                        "seed={seed} wire UPSERT error: {e}"
                                    );
                                    tx.reverted_appends.push((key, elem));
                                    failed = true;
                                    break;
                                }
                            }
                        }
                    }

                    if tx.savepoint_op_idx.is_some() && op_i >= 2 && rng.random_bool(0.6) {
                        if rng.random_bool(0.65) {
                            client
                                .batch_execute("ROLLBACK TO SAVEPOINT sp1")
                                .await
                                .unwrap_or_else(|e| {
                                    panic!("seed={seed} wire ROLLBACK TO SAVEPOINT error: {e}")
                                });
                            tx.rollback_to_savepoint();
                        } else {
                            client
                                .batch_execute("RELEASE SAVEPOINT sp1")
                                .await
                                .unwrap_or_else(|e| {
                                    panic!("seed={seed} wire RELEASE SAVEPOINT error: {e}")
                                });
                            tx.release_savepoint();
                        }
                    }
                }

                let explicit_rollback = !failed && rng.random_bool(0.12);
                let outcome = if failed || explicit_rollback {
                    let _ = client.batch_execute("ROLLBACK").await;
                    aborted_cnt.fetch_add(1, Ordering::Relaxed);
                    TxOutcome::Aborted
                } else {
                    match client.batch_execute("COMMIT").await {
                        Ok(()) => {
                            committed_cnt.fetch_add(1, Ordering::Relaxed);
                            TxOutcome::Committed
                        }
                        Err(e) => {
                            let code = e.code().map(|c| c.code());
                            assert!(
                                matches!(code, Some("40001") | Some("40P01")),
                                "seed={seed} wire COMMIT error: {e}"
                            );
                            let _ = client.batch_execute("ROLLBACK").await;
                            aborted_cnt.fetch_add(1, Ordering::Relaxed);
                            TxOutcome::Aborted
                        }
                    }
                };
                recorded.lock().await.push(tx.finish(outcome));
            }
        }));
    }

    for j in joins {
        j.await.unwrap();
    }

    let _ = shutdown_tx.send(true);
    let _ = server_handle.await;

    let txs = std::mem::take(&mut *recorded.lock().await);
    let mut verify = vdb.session();
    let final_state = read_all_lists_session(&mut verify, "lists");
    let history = ElleHistory {
        txs,
        final_state: Some(final_state),
    };
    let report = history.check(level).unwrap_or_else(|anomalies| {
        panic!(
            "seed={seed} wire level={level:?}: Elle detected forbidden anomalies: {anomalies:#?}"
        )
    });
    assert_eq!(report.committed_txs, committed_cnt.load(Ordering::Relaxed));
    (
        committed_cnt.load(Ordering::Relaxed),
        aborted_cnt.load(Ordering::Relaxed),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn elle_pgwire_concurrent_serializable_and_repeatable_read() {
    let seeds = elle_seeds(3);
    let seed_count = seeds.clone().count().max(1);
    let mut ser_committed = 0usize;
    let mut rr_committed = 0usize;
    for seed in seeds {
        let (c_ser, _) = run_pgwire_concurrent_elle(seed, IsolationLevel::Serializable).await;
        let (c_rr, _) = run_pgwire_concurrent_elle(seed, IsolationLevel::RepeatableRead).await;
        ser_committed += c_ser;
        rr_committed += c_rr;
    }
    assert!(
        ser_committed >= seed_count * 12,
        "wire SERIALIZABLE committed too few txs: {ser_committed} across {seed_count} seeds"
    );
    assert!(
        rr_committed >= seed_count * 15,
        "wire REPEATABLE READ committed too few txs: {rr_committed} across {seed_count} seeds"
    );
}

// =============================================================================
// Part 3: Full-Stack SQL Crash DST (`SimIo` + `SimFaultConfig` + Branching + Elle)
// =============================================================================

const INITIAL_ACCOUNTS: i64 = 8;
const INITIAL_BALANCE_PER_ACCOUNT: i64 = 1_000;
const EXPECTED_TOTAL_BALANCE: i64 = INITIAL_ACCOUNTS * INITIAL_BALANCE_PER_ACCOUNT;

fn assert_store_audit_clean(store: &KvistStore, ctx: &str) {
    let audit = store
        .audit()
        .unwrap_or_else(|e| panic!("{ctx}: store.audit() failed: {e}"));
    assert!(
        audit.leaked.is_empty(),
        "{ctx}: store.audit() reported leaked pages: {audit:?}"
    );
}

/// Verify that `EXPLAIN` actually chooses `IndexScan` / `IndexRangeScan` on secondary indexes.
fn assert_secondary_indexes_are_planned(session: &mut Session) {
    for (sql, want) in [
        (
            "EXPLAIN SELECT k, vals, grp FROM elle_lists WHERE grp = 1",
            "IndexScan",
        ),
        (
            "EXPLAIN SELECT id, owner, bucket, balance FROM accounts WHERE bucket = 1",
            "IndexScan",
        ),
        (
            "EXPLAIN SELECT id, code, grp, score FROM items WHERE grp = 1",
            "IndexScan",
        ),
        (
            "EXPLAIN SELECT id, code, grp, score FROM items WHERE score >= 10 AND score <= 50",
            "IndexRangeScan",
        ),
    ] {
        let res = session.execute_sql(sql).unwrap();
        let plan: String = res[0]
            .rows
            .iter()
            .map(|r| r[0].to_pg_text())
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            plan.contains(want),
            "expected {want} in plan for `{sql}`, got:\n{plan}"
        );
    }
}

/// Verify secondary-index scan == full sequential scan equivalence on EVERY table and index
/// on the given branch, plus bank-transfer balance conservation.
fn verify_branch_sql_invariants(store: &KvistStore, branch: &str, ctx: &str) {
    let mut s = Session::new(store.clone(), branch);

    // 1. Bank-transfer invariants on `accounts`
    let agg = s
        .execute_sql("SELECT COUNT(*), SUM(balance), MIN(balance) FROM accounts")
        .unwrap_or_else(|e| panic!("{ctx} branch={branch}: accounts aggregate failed: {e}"));
    let cnt = value_as_i64(&agg[0].rows[0][0]);
    let total = value_as_i64(&agg[0].rows[0][1]);
    let min_bal = value_as_i64(&agg[0].rows[0][2]);
    assert_eq!(
        cnt, INITIAL_ACCOUNTS,
        "{ctx} branch={branch}: account count mismatch"
    );
    assert_eq!(
        total, EXPECTED_TOTAL_BALANCE,
        "{ctx} branch={branch}: bank transfer sum violated (half-applied tx!)"
    );
    assert!(
        min_bal >= 0,
        "{ctx} branch={branch}: negative account balance {min_bal}"
    );

    // 2. Secondary index == sequential scan on `accounts` (`idx_accounts_bucket`, `idx_accounts_owner`)
    let acc_seq = s
        .execute_sql("SELECT id, owner, bucket, balance FROM accounts ORDER BY id")
        .unwrap()[0]
        .rows
        .clone();
    let mut buckets: BTreeSet<i64> = acc_seq.iter().map(|r| value_as_i64(&r[2])).collect();
    buckets.extend(0..4); // probe full workload domain (including emptied buckets) + non-existent
    buckets.insert(99);
    for b in buckets {
        let idx_rows = s
            .execute_sql(&format!(
                "SELECT id, owner, bucket, balance FROM accounts WHERE bucket = {b} ORDER BY id"
            ))
            .unwrap()[0]
            .rows
            .clone();
        let expected: Vec<_> = acc_seq
            .iter()
            .filter(|r| value_as_i64(&r[2]) == b)
            .cloned()
            .collect();
        assert_eq!(
            idx_rows, expected,
            "{ctx} branch={branch}: accounts idx_accounts_bucket mismatch for bucket={b}"
        );
    }
    let mut owners: BTreeSet<String> = acc_seq
        .iter()
        .map(|r| value_as_text(&r[1]).to_string())
        .collect();
    owners.insert("nobody".into());
    for owner in owners {
        let idx_rows = s
            .execute_sql(&format!(
                "SELECT id, owner, bucket, balance FROM accounts WHERE owner = '{owner}' ORDER BY id"
            ))
            .unwrap()[0]
            .rows
            .clone();
        let expected: Vec<_> = acc_seq
            .iter()
            .filter(|r| value_as_text(&r[1]) == owner)
            .cloned()
            .collect();
        assert_eq!(
            idx_rows, expected,
            "{ctx} branch={branch}: accounts idx_accounts_owner mismatch for owner={owner}"
        );
    }

    // 3. Secondary index == sequential scan on `elle_lists` (`idx_elle_grp`)
    let elle_seq = s
        .execute_sql("SELECT k, vals, grp FROM elle_lists ORDER BY k")
        .unwrap()[0]
        .rows
        .clone();
    let mut elle_grps: BTreeSet<i64> = elle_seq.iter().map(|r| value_as_i64(&r[2])).collect();
    elle_grps.extend(0..3);
    elle_grps.insert(99);
    for g in elle_grps {
        let idx_rows = s
            .execute_sql(&format!(
                "SELECT k, vals, grp FROM elle_lists WHERE grp = {g} ORDER BY k"
            ))
            .unwrap()[0]
            .rows
            .clone();
        let expected: Vec<_> = elle_seq
            .iter()
            .filter(|r| value_as_i64(&r[2]) == g)
            .cloned()
            .collect();
        assert_eq!(
            idx_rows, expected,
            "{ctx} branch={branch}: elle_lists idx_elle_grp mismatch for grp={g}"
        );
    }

    // 4. Secondary index == sequential scan on `items` (`idx_items_grp`, `idx_items_score`, UNIQUE `code`)
    let item_seq = s
        .execute_sql("SELECT id, code, grp, score, payload FROM items ORDER BY id")
        .unwrap()[0]
        .rows
        .clone();
    let mut item_grps: BTreeSet<i64> = item_seq.iter().map(|r| value_as_i64(&r[2])).collect();
    item_grps.extend(0..5);
    item_grps.insert(99);
    for g in item_grps {
        let idx_rows = s
            .execute_sql(&format!(
                "SELECT id, code, grp, score, payload FROM items WHERE grp = {g} ORDER BY id"
            ))
            .unwrap()[0]
            .rows
            .clone();
        let expected: Vec<_> = item_seq
            .iter()
            .filter(|r| value_as_i64(&r[2]) == g)
            .cloned()
            .collect();
        assert_eq!(
            idx_rows, expected,
            "{ctx} branch={branch}: items idx_items_grp mismatch for grp={g}"
        );
    }
    // Range index scan on `score`
    for (lo, hi) in [(0, 30), (20, 70), (50, 100)] {
        let idx_rows = s
            .execute_sql(&format!(
                "SELECT id, code, grp, score, payload FROM items WHERE score >= {lo} AND score <= {hi} ORDER BY id"
            ))
            .unwrap()[0]
            .rows
            .clone();
        let expected: Vec<_> = item_seq
            .iter()
            .filter(|r| {
                let sc = value_as_i64(&r[3]);
                sc >= lo && sc <= hi
            })
            .cloned()
            .collect();
        assert_eq!(
            idx_rows, expected,
            "{ctx} branch={branch}: items idx_items_score range [{lo}, {hi}] mismatch"
        );
    }
    // Unique index lookup on `code`
    for row in &item_seq {
        let code = value_as_text(&row[1]);
        let idx_rows = s
            .execute_sql(&format!(
                "SELECT id, code, grp, score, payload FROM items WHERE code = '{code}' ORDER BY id"
            ))
            .unwrap()[0]
            .rows
            .clone();
        assert_eq!(
            idx_rows,
            vec![row.clone()],
            "{ctx} branch={branch}: items UNIQUE(code) lookup mismatch for code={code}"
        );
    }
}

struct SqlCrashDstStats {
    acked_elle_txs: usize,
    acked_transfers: usize,
    branches_created: usize,
    branches_dropped: usize,
    vacuums: usize,
    checkpoints: usize,
    crashes: usize,
    immediate_clean_audits: usize,
    data_sync_drops: u64,
    wal_sync_drops: u64,
    short_writes: u64,
    io_errors: u64,
}

fn run_full_stack_sql_crash_dst(seed: u64, rounds: usize) -> SqlCrashDstStats {
    let mut rng = StdRng::seed_from_u64(seed);
    let data_io = Arc::new(SimIo::new());
    let wal_io = Arc::new(SimIo::new());
    let clock = Arc::new(SimClock::new(1_700_000_000_000));

    let config = StoreConfig {
        cache_pages: Some(64), // Small cache forces heavy eviction & Writeback flushes!
        auto_checkpoint_wal_bytes: 24 * 1024,
        background_checkpoints: false,
        history_retention: Some(Duration::from_secs(2)),
        online_checkpoint: OnlineCheckpoint::EARLY,
        max_replay_steps: 100,
        ..StoreConfig::default()
    };

    // Bootstrap schema cleanly on `main`.
    {
        let store = KvistStore::open_with_io(
            data_io.clone(),
            wal_io.clone(),
            clock.clone(),
            config.clone(),
        )
        .expect("bootstrap store");
        let mut s = Session::new(store.clone(), "main");
        s.execute_sql(
            "CREATE TABLE elle_lists (
                k INT PRIMARY KEY,
                vals TEXT NOT NULL,
                grp INT NOT NULL
             );
             CREATE INDEX idx_elle_grp ON elle_lists (grp);
             INSERT INTO elle_lists VALUES
                (1, '', 0), (2, '', 1), (3, '', 2), (4, '', 0), (5, '', 1);

             CREATE TABLE accounts (
                id INT PRIMARY KEY,
                owner TEXT NOT NULL,
                bucket INT NOT NULL,
                balance INT NOT NULL CHECK (balance >= 0)
             );
             CREATE INDEX idx_accounts_bucket ON accounts (bucket);
             CREATE INDEX idx_accounts_owner ON accounts (owner);

             CREATE TABLE items (
                id INT PRIMARY KEY,
                code TEXT NOT NULL UNIQUE,
                grp INT NOT NULL,
                score INT NOT NULL,
                payload TEXT NOT NULL
             );
             CREATE INDEX idx_items_grp ON items (grp);
             CREATE INDEX idx_items_score ON items (score);",
        )
        .unwrap();

        let mut ins = String::from("INSERT INTO accounts VALUES ");
        for i in 1..=INITIAL_ACCOUNTS {
            if i > 1 {
                ins.push_str(", ");
            }
            ins.push_str(&format!(
                "({i}, 'owner_{i}', {}, {INITIAL_BALANCE_PER_ACCOUNT})",
                i % 3
            ));
        }
        s.execute_sql(&ins).unwrap();
        assert_secondary_indexes_are_planned(&mut s);
        store.checkpoint().unwrap();
    }

    // Cross-crash Elle history on `main`.
    let mut main_elle_history = ElleHistory::default();
    let mut acked_main_elems: BTreeMap<i64, Vec<u64>> = BTreeMap::new();
    let mut next_tx_id = 1u64;
    let mut next_elem = 1u64;
    let mut next_branch_num = 1u64;
    let mut next_item_code = 1u64;

    // Track branches whose creation or deletion was acknowledged.
    let mut must_exist_branches: BTreeSet<String> = BTreeSet::from(["main".to_string()]);
    let mut must_not_exist_branches: BTreeSet<String> = BTreeSet::new();
    let mut stats = SqlCrashDstStats {
        acked_elle_txs: 0,
        acked_transfers: 0,
        branches_created: 0,
        branches_dropped: 0,
        vacuums: 0,
        checkpoints: 0,
        crashes: 0,
        immediate_clean_audits: 0,
        data_sync_drops: 0,
        wal_sync_drops: 0,
        short_writes: 0,
        io_errors: 0,
    };

    for round in 0..rounds {
        data_io.set_faults(None);
        wal_io.set_faults(None);

        let store = KvistStore::open_with_io(
            data_io.clone(),
            wal_io.clone(),
            clock.clone(),
            config.clone(),
        )
        .unwrap_or_else(|e| panic!("seed={seed} round={round}: reopen failed: {e}"));

        // Enable SimFaultConfig on alternating rounds (and partial rounds) so both clean
        // power-cut torn writes AND Linux fsyncgate sync_drop/short_write/EIO/EROFS are hammered!
        let fault_round = round % 2 == 1;
        if fault_round {
            wal_io.set_faults(Some(SimFaultConfig {
                seed: seed.wrapping_mul(131).wrapping_add(round as u64 * 2 + 1),
                sync_drop_prob: 0.05,
                short_write_prob: 0.025,
                eio_prob: 0.012,
                erofs_prob: 0.012,
            }));
            data_io.set_faults(Some(SimFaultConfig {
                seed: seed.wrapping_mul(131).wrapping_add(round as u64 * 2 + 2),
                sync_drop_prob: 0.05,
                short_write_prob: 0.02,
                eio_prob: 0.01,
                erofs_prob: 0.01,
            }));
        }

        // Maintain 2 concurrent `SERIALIZABLE` sessions on `main` for Elle `list-append`,
        // plus a work session for bank transfers / secondary-indexed CRUD / VACUUM on any branch.
        let mut main_elle_sessions = [
            Session::new(store.clone(), "main"),
            Session::new(store.clone(), "main"),
        ];
        let mut active_elle: [Option<ActiveElleTx>; 2] = [None, None];
        let mut round_indeterminate_indices: Vec<usize> = Vec::new();
        let mut poisoned = false;
        let mut vacuum_interrupted = false;

        let ops_in_round = rng.random_range(28..=45);
        for step in 0..ops_in_round {
            if poisoned {
                break;
            }
            clock.advance(rng.random_range(10..120));

            let live_branches: Vec<String> =
                store.list_branches().into_iter().map(|b| b.name).collect();
            let chosen_branch = live_branches[rng.random_range(0..live_branches.len())].clone();

            let action = rng.random_range(0..100);
            match action {
                // 0..42: Interleaved SERIALIZABLE Elle `list-append` step on `main`
                0..42 => {
                    let who = rng.random_range(0..2);
                    let s = &mut main_elle_sessions[who];
                    if active_elle[who].is_none() {
                        match s.execute_sql("BEGIN ISOLATION LEVEL SERIALIZABLE") {
                            Ok(_) => {
                                let tid = next_tx_id;
                                next_tx_id += 1;
                                active_elle[who] = Some(ActiveElleTx::new(tid));
                            }
                            Err(e) => {
                                assert!(
                                    fault_round && is_expected_fault_sql_err(&e),
                                    "seed={seed} round={round} step={step}: unexpected BEGIN error: {e}"
                                );
                                poisoned = true;
                            }
                        }
                        continue;
                    }

                    let tx = active_elle[who].as_mut().unwrap();
                    if tx.ops.len() >= 2 && rng.random_bool(0.45) {
                        if rng.random_bool(0.15) {
                            let _ = s.execute_sql("ROLLBACK");
                            let done = active_elle[who].take().unwrap().finish(TxOutcome::Aborted);
                            main_elle_history.txs.push(done);
                        } else {
                            let commit_res = s.execute_sql("COMMIT");
                            let finished = active_elle[who].take().unwrap();
                            match commit_res {
                                Ok(_) => {
                                    for op in &finished.ops {
                                        if let ElleOp::Append { key, elem } = *op {
                                            acked_main_elems.entry(key).or_default().push(elem);
                                        }
                                    }
                                    main_elle_history
                                        .txs
                                        .push(finished.finish(TxOutcome::Committed));
                                    stats.acked_elle_txs += 1;
                                }
                                Err(e) => {
                                    let _ = s.execute_sql("ROLLBACK");
                                    if matches!(e.sqlstate(), "40001" | "40P01") {
                                        main_elle_history
                                            .txs
                                            .push(finished.finish(TxOutcome::Aborted));
                                    } else {
                                        assert!(
                                            fault_round && is_expected_fault_sql_err(&e),
                                            "seed={seed} round={round} step={step}: unexpected elle COMMIT error: {e}"
                                        );
                                        // Under SimFaultConfig (sync_drop/EIO), a failed COMMIT may
                                        // or may not have landed in memory/WAL; resolve atomically
                                        // after recovery!
                                        let idx = main_elle_history.txs.len();
                                        main_elle_history
                                            .txs
                                            .push(finished.finish(TxOutcome::Indeterminate));
                                        round_indeterminate_indices.push(idx);
                                        poisoned = true;
                                    }
                                }
                            }
                        }
                        continue;
                    }

                    // Optional savepoint
                    if tx.savepoint_op_idx.is_none() && rng.random_bool(0.15) {
                        if s.execute_sql("SAVEPOINT sp1").is_ok() {
                            tx.begin_savepoint();
                        }
                        continue;
                    }
                    if tx.savepoint_op_idx.is_some() && rng.random_bool(0.5) {
                        if rng.random_bool(0.6) {
                            if s.execute_sql("ROLLBACK TO SAVEPOINT sp1").is_ok() {
                                tx.rollback_to_savepoint();
                            }
                        } else if s.execute_sql("RELEASE SAVEPOINT sp1").is_ok() {
                            tx.release_savepoint();
                        }
                        continue;
                    }

                    let key = rng.random_range(1..=6i64);
                    let grp = rng.random_range(0..3i64);
                    if rng.random_bool(0.45) {
                        match s.execute_sql(&format!("SELECT vals FROM elle_lists WHERE k = {key}"))
                        {
                            Ok(res) => {
                                let obs = res[0]
                                    .rows
                                    .first()
                                    .map(|r| parse_list(value_as_text(&r[0])))
                                    .unwrap_or_default();
                                tx.record_read(key, obs);
                            }
                            Err(e) => {
                                let _ = s.execute_sql("ROLLBACK");
                                main_elle_history.txs.push(
                                    active_elle[who].take().unwrap().finish(TxOutcome::Aborted),
                                );
                                if fault_round && is_expected_fault_sql_err(&e) {
                                    poisoned = true;
                                } else {
                                    assert!(
                                        matches!(e.sqlstate(), "40001" | "40P01"),
                                        "seed={seed} round={round} step={step}: unexpected elle SELECT error: {e}"
                                    );
                                }
                            }
                        }
                    } else {
                        let elem = next_elem;
                        next_elem += 1;
                        let sql = format!(
                            "INSERT INTO elle_lists (k, vals, grp) VALUES ({key}, '{elem}', {grp}) \
                             ON CONFLICT (k) DO UPDATE SET \
                                vals = CASE WHEN elle_lists.vals = '' THEN EXCLUDED.vals ELSE elle_lists.vals || ',' || EXCLUDED.vals END, \
                                grp = {grp} \
                             RETURNING vals"
                        );
                        match s.execute_sql(&sql) {
                            Ok(res) => {
                                tx.record_append(key, elem);
                                tx.record_read(key, parse_list(value_as_text(&res[0].rows[0][0])));
                            }
                            Err(e) => {
                                let _ = s.execute_sql("ROLLBACK");
                                let mut finished = active_elle[who].take().unwrap();
                                finished.reverted_appends.push((key, elem));
                                main_elle_history
                                    .txs
                                    .push(finished.finish(TxOutcome::Aborted));
                                if fault_round && is_expected_fault_sql_err(&e) {
                                    poisoned = true;
                                } else {
                                    assert!(
                                        matches!(e.sqlstate(), "40001" | "40P01" | "23505"),
                                        "seed={seed} round={round} step={step}: unexpected elle UPSERT error: {e}"
                                    );
                                }
                            }
                        }
                    }
                }

                // 42..62: Atomic bank transfer (updating balances + indexed bucket) on any branch
                42..62 => {
                    let mut s = Session::new(store.clone(), &chosen_branch);
                    let src = rng.random_range(1..=INITIAL_ACCOUNTS);
                    let mut dst = rng.random_range(1..=INITIAL_ACCOUNTS);
                    if dst == src {
                        dst = (src % INITIAL_ACCOUNTS) + 1;
                    }
                    let amt = rng.random_range(1..=150i64);
                    let new_bucket = rng.random_range(0..4i64);
                    let rollback_after = rng.random_bool(0.15);

                    let res = (|| -> Result<bool, kvist_sql::SqlError> {
                        s.execute_sql("BEGIN")?;
                        s.execute_sql(&format!(
                            "UPDATE accounts SET balance = balance - {amt}, bucket = {new_bucket} WHERE id = {src}"
                        ))?;
                        s.execute_sql(&format!(
                            "UPDATE accounts SET balance = balance + {amt} WHERE id = {dst}"
                        ))?;
                        if rollback_after {
                            s.execute_sql("ROLLBACK")?;
                            Ok(false)
                        } else {
                            s.execute_sql("COMMIT")?;
                            Ok(true)
                        }
                    })();

                    match res {
                        Ok(true) => stats.acked_transfers += 1,
                        Ok(false) => {}
                        Err(e) => {
                            let _ = s.execute_sql("ROLLBACK");
                            if fault_round && is_expected_fault_sql_err(&e) {
                                poisoned = true;
                            } else {
                                assert!(
                                    matches!(e.sqlstate(), "23514" | "40001" | "40P01"),
                                    "seed={seed} round={round} step={step}: unexpected transfer error: {e}"
                                );
                            }
                        }
                    }
                }

                // 62..80: Secondary-indexed `items` CRUD (INSERT/UPDATE/DELETE + overflow payloads)
                62..80 => {
                    let mut s = Session::new(store.clone(), &chosen_branch);
                    let id = rng.random_range(1..=20i64);
                    let grp = rng.random_range(0..5i64);
                    let score = rng.random_range(0..100i64);
                    let code_num = next_item_code;
                    next_item_code += 1;
                    // Occasionally write a >4KB payload to exercise overflow pages + crash recovery!
                    let payload = if rng.random_bool(0.12) {
                        "x".repeat(rng.random_range(4_500..6_500))
                    } else {
                        format!("p_{round}_{step}_{id}")
                    };

                    let sql = match rng.random_range(0..4) {
                        0..=1 => format!(
                            "INSERT INTO items (id, code, grp, score, payload) \
                             VALUES ({id}, 'c_{code_num}', {grp}, {score}, '{payload}') \
                             ON CONFLICT (id) DO UPDATE SET \
                                code = EXCLUDED.code, grp = EXCLUDED.grp, \
                                score = EXCLUDED.score, payload = EXCLUDED.payload"
                        ),
                        2 => format!(
                            "UPDATE items SET grp = {grp}, score = {score}, payload = '{payload}' WHERE id = {id}"
                        ),
                        _ => format!("DELETE FROM items WHERE id = {id}"),
                    };
                    if let Err(e) = s.execute_sql(&sql) {
                        if fault_round && is_expected_fault_sql_err(&e) {
                            poisoned = true;
                        } else {
                            assert!(
                                matches!(e.sqlstate(), "40001" | "40P01"),
                                "seed={seed} round={round} step={step}: unexpected items CRUD error: {e}"
                            );
                        }
                    }
                }

                // 80..87: CREATE BRANCH
                80..87 if live_branches.len() < 5 => {
                    let name = format!("br_{next_branch_num}");
                    next_branch_num += 1;
                    match store.create_branch(&name, &chosen_branch) {
                        Ok(_) => {
                            must_exist_branches.insert(name);
                            stats.branches_created += 1;
                        }
                        Err(e) => {
                            assert!(
                                fault_round && is_expected_fault_store_err(&e),
                                "seed={seed} round={round} step={step}: unexpected create_branch error: {e}"
                            );
                            poisoned = true;
                        }
                    }
                }

                // 87..92: DROP BRANCH (non-main)
                87..92 if live_branches.len() > 2 => {
                    let removable: Vec<&String> = live_branches
                        .iter()
                        .filter(|b| b.as_str() != "main")
                        .collect();
                    if !removable.is_empty() {
                        let victim = removable[rng.random_range(0..removable.len())].clone();
                        // Once we attempt deletion, it is no longer guaranteed to exist after crash.
                        must_exist_branches.remove(&victim);
                        match store.delete_branch(&victim) {
                            Ok(()) => {
                                must_not_exist_branches.insert(victim);
                                stats.branches_dropped += 1;
                            }
                            Err(e) => {
                                assert!(
                                    fault_round && is_expected_fault_store_err(&e),
                                    "seed={seed} round={round} step={step}: unexpected delete_branch error: {e}"
                                );
                                poisoned = true;
                            }
                        }
                    }
                }

                // 92..96: SQL VACUUM (triggers store.vacuum() history & page reclamation!)
                92..96 => {
                    let mut s = Session::new(store.clone(), "main");
                    match s.execute_sql("VACUUM") {
                        Ok(_) => stats.vacuums += 1,
                        Err(e) => {
                            assert!(
                                fault_round && is_expected_fault_sql_err(&e),
                                "seed={seed} round={round} step={step}: unexpected VACUUM error: {e}"
                            );
                            vacuum_interrupted = true;
                            poisoned = true;
                        }
                    }
                }

                // 96..100: Explicit CHECKPOINT
                _ => match store.checkpoint() {
                    Ok(()) => stats.checkpoints += 1,
                    Err(e) => {
                        assert!(
                            fault_round && is_expected_fault_store_err(&e),
                            "seed={seed} round={round} step={step}: unexpected checkpoint error: {e}"
                        );
                        poisoned = true;
                    }
                },
            }
        }

        // Leave any still-active Elle txs uncommitted (aborted by power cut!), AND occasionally
        // open one extra half-finished bank transfer right before cutting power!
        if !poisoned && rng.random_bool(0.5) {
            let mut half_tx = Session::new(store.clone(), "main");
            let _ = half_tx.execute_sql("BEGIN");
            let _ = half_tx.execute_sql("UPDATE accounts SET balance = balance - 500 WHERE id = 1");
            // Deliberately do NOT update account 2 and do NOT commit -> power cut mid-tx!
            drop(half_tx);
        }
        for tx in active_elle.into_iter().flatten() {
            main_elle_history.txs.push(tx.finish(TxOutcome::Aborted));
        }
        drop(main_elle_sessions);

        // Record fault stats accumulated so far, disable faults, simulate sudden power cut!
        data_io.set_faults(None);
        wal_io.set_faults(None);
        drop(store);

        data_io.simulate_crash(&mut rng);
        wal_io.simulate_crash(&mut rng);
        stats.crashes += 1;

        // Reopen cleanly after power cut and run ALL FOUR post-recovery verifications!
        let recovered = KvistStore::open_with_io(
            data_io.clone(),
            wal_io.clone(),
            clock.clone(),
            config.clone(),
        )
        .unwrap_or_else(|e| panic!("seed={seed} round={round}: crash recovery failed: {e}"));

        let ctx = format!("seed={seed} round={round} post-crash");

        // Verification 1: `store.audit()` reports zero double-allocated pages & intact B+trees.
        // If a two-phase VACUUM was interrupted between checkpoint 1 (commit prune) and
        // checkpoint 2 (free-list publish), its unreferenced garbage pages are expected to be
        // reclaimed cleanly by the next `vacuum()`, after which `leaked` must be strictly empty.
        if vacuum_interrupted {
            recovered.audit().unwrap_or_else(|e| {
                panic!("{ctx}: store.audit() failed after interrupted vacuum: {e}")
            });
            recovered
                .vacuum()
                .unwrap_or_else(|e| panic!("{ctx}: post-crash vacuum failed: {e}"));
            assert_store_audit_clean(&recovered, &format!("{ctx} post-vacuum"));
        } else {
            assert_store_audit_clean(&recovered, &ctx);
            stats.immediate_clean_audits += 1;
        }

        // Verification 2a: Every acknowledged branch survived, and every acknowledged deletion stayed deleted
        let recovered_branches: BTreeSet<String> = recovered
            .list_branches()
            .into_iter()
            .map(|b| b.name)
            .collect();
        for required in &must_exist_branches {
            assert!(
                recovered_branches.contains(required),
                "{ctx}: acknowledged branch '{required}' lost after crash! present={recovered_branches:?}"
            );
        }
        for deleted in &must_not_exist_branches {
            assert!(
                !recovered_branches.contains(deleted),
                "{ctx}: acknowledged deleted branch '{deleted}' resurrected after crash! present={recovered_branches:?}"
            );
        }

        // Verification 2b & 3: Bank-transfer exact sum & secondary-index == seq-scan equivalence
        // across EVERY surviving branch!
        for bname in &recovered_branches {
            verify_branch_sql_invariants(&recovered, bname, &ctx);
        }

        // Verification 2c & 4: Resolve indeterminate txs from this round atomically, assert zero
        // lost acknowledged Elle commits, and run Elle checker across entire history so far!
        let mut main_sess = Session::new(recovered.clone(), "main");
        let recovered_lists = read_all_lists_session(&mut main_sess, "elle_lists");

        for (key, expected_elems) in &acked_main_elems {
            let actual: HashSet<u64> = recovered_lists
                .get(key)
                .map(|v| v.iter().copied().collect())
                .unwrap_or_default();
            for &elem in expected_elems {
                assert!(
                    actual.contains(&elem),
                    "{ctx}: LOST ACKNOWLEDGED COMMIT! elem={elem} missing from main.elle_lists[{key}]={:?}",
                    recovered_lists.get(key)
                );
            }
        }

        // Atomically resolve indeterminate commits from the crashed round.
        for idx in round_indeterminate_indices {
            let tx = &mut main_elle_history.txs[idx];
            let appends: Vec<(i64, u64)> = tx
                .ops
                .iter()
                .filter_map(|op| match *op {
                    ElleOp::Append { key, elem } => Some((key, elem)),
                    ElleOp::Read { .. } => None,
                })
                .collect();
            let survived_count = appends
                .iter()
                .filter(|(k, e)| recovered_lists.get(k).is_some_and(|vals| vals.contains(e)))
                .count();
            if survived_count == 0 {
                tx.outcome = TxOutcome::Aborted;
            } else if survived_count == appends.len() {
                tx.outcome = TxOutcome::Committed;
                for (k, e) in appends {
                    acked_main_elems.entry(k).or_default().push(e);
                }
            } else {
                panic!(
                    "{ctx}: HALF-APPLIED TRANSACTION SURVIVED CRASH! tx {} had {survived_count}/{} appends survive",
                    tx.id,
                    appends.len()
                );
            }
        }

        main_elle_history.final_state = Some(recovered_lists);
        main_elle_history
            .check(IsolationLevel::Serializable)
            .unwrap_or_else(|anomalies| {
                panic!("{ctx}: cross-crash Elle detected anomalies: {anomalies:#?}")
            });
    }

    let d_faults = data_io.fault_stats();
    let w_faults = wal_io.fault_stats();
    stats.data_sync_drops = d_faults.sync_drops;
    stats.wal_sync_drops = w_faults.sync_drops;
    stats.short_writes = d_faults.short_writes + w_faults.short_writes;
    stats.io_errors =
        d_faults.eio_errors + w_faults.eio_errors + d_faults.erofs_errors + w_faults.erofs_errors;
    stats
}

fn is_expected_fault_store_err(err: &StoreError) -> bool {
    matches!(err, StoreError::Io(_) | StoreError::Poisoned(_))
}

fn is_expected_fault_sql_err(err: &kvist_sql::SqlError) -> bool {
    matches!(err, kvist_sql::SqlError::Store(e) if is_expected_fault_store_err(e))
}

#[test]
fn full_stack_sql_crash_dst_with_sync_drop_branching_and_elle() {
    let seeds = elle_seeds(5);
    let seed_count = seeds.clone().count().max(1);
    let mut total_elle = 0usize;
    let mut total_transfers = 0usize;
    let mut total_branches = 0usize;
    let mut total_vacuums = 0usize;
    let mut total_checkpoints = 0usize;
    let mut total_crashes = 0usize;
    let mut total_immediate_clean_audits = 0usize;
    let mut total_sync_drops = 0u64;
    let mut total_short_writes = 0u64;
    let mut total_io_errors = 0u64;

    for seed in seeds {
        let s = run_full_stack_sql_crash_dst(seed, 6);
        total_elle += s.acked_elle_txs;
        total_transfers += s.acked_transfers;
        total_branches += s.branches_created;
        total_vacuums += s.vacuums;
        total_checkpoints += s.checkpoints;
        total_crashes += s.crashes;
        total_immediate_clean_audits += s.immediate_clean_audits;
        total_sync_drops += s.data_sync_drops + s.wal_sync_drops;
        total_short_writes += s.short_writes;
        total_io_errors += s.io_errors;
    }

    assert!(
        total_elle >= seed_count * 5,
        "too few acked Elle txs: {total_elle} across {seed_count} seeds"
    );
    assert!(
        total_transfers >= seed_count * 5,
        "too few acked bank transfers: {total_transfers} across {seed_count} seeds"
    );
    assert!(
        total_branches >= seed_count,
        "too few branches created: {total_branches} across {seed_count} seeds"
    );
    assert!(
        total_immediate_clean_audits >= seed_count * 3,
        "too few immediate clean post-crash audits: {total_immediate_clean_audits}"
    );
    assert_eq!(total_crashes, seed_count * 6);
    if seed_count >= 2 {
        assert!(total_vacuums > 0, "VACUUM never ran");
        assert!(total_checkpoints > 0, "CHECKPOINT never ran");
        assert!(
            total_sync_drops > 0,
            "SimFaultConfig sync_drop never fired across SQL crash DST"
        );
        assert!(
            total_short_writes > 0 || total_io_errors > 0,
            "SimFaultConfig short_write/EIO/EROFS never fired across SQL crash DST"
        );
    }
}
