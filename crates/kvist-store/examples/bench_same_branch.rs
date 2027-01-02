//! Reproducible same-branch concurrent write benchmark (1-client vs 8-client vs 16-client).
//!
//! Run with: `cargo run --release -p kvist-store --example bench_same_branch`

use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use kvist_store::{KvistStore, StoreConfig, StoreError, WriteBatch};

fn seed_tree(store: &KvistStore, rows: u32) {
    let mut wb = WriteBatch::new("main").with_message("seed");
    for i in 0..rows {
        wb.put(
            format!("accounts:{i:08}"),
            format!("bal=0000000000;filler=kvist-same-branch-bench-{i:08}"),
        );
    }
    store.commit(wb).unwrap();
    store.checkpoint().unwrap();
}

fn run_case(
    label: &str,
    threads: usize,
    ops_per_thread: usize,
    sync_wal: bool,
    validated: bool,
    ops_per_tx: usize,
) {
    let dir = std::env::temp_dir().join(format!(
        "kvist-same-branch-bench-{}-{}-{}-{}",
        std::process::id(),
        threads,
        sync_wal as u8,
        validated as u8
    ));
    let _ = std::fs::remove_dir_all(&dir);

    let store = KvistStore::open(
        &dir,
        StoreConfig {
            cache_pages: Some(32_768),
            sync_wal_on_commit: sync_wal,
            auto_checkpoint_wal_bytes: 256 * 1024 * 1024,
            ..StoreConfig::default()
        },
    )
    .expect("open store");
    seed_tree(&store, 50_000);

    let pages_before = store.stats().next_page_id;
    let commits_before = store.stats().commits;
    let barrier = Arc::new(Barrier::new(threads));

    let t0 = Instant::now();
    let latencies: Vec<Vec<u64>> = thread::scope(|s| {
        let handles: Vec<_> = (0..threads)
            .map(|tid| {
                let st = &store;
                let bar = Arc::clone(&barrier);
                s.spawn(move || {
                    let mut lats = Vec::with_capacity(ops_per_thread);
                    let stride = 50_000 / threads.max(1);
                    let base = tid * stride;
                    bar.wait();
                    for i in 0..ops_per_thread {
                        let start = Instant::now();
                        let mut wb = WriteBatch::new("main");
                        for j in 0..ops_per_tx {
                            let idx = base + ((i * 7 + j * 13) % stride);
                            wb.put(
                                format!("accounts:{idx:08}"),
                                format!("bal={i:010};tid={tid:02};j={j};pad=kvist-same-branch"),
                            );
                        }
                        if validated {
                            let check_key =
                                format!("accounts:{:08}", base + ((i * 7) % stride)).into_bytes();
                            st.commit_validated(
                                wb,
                                |head, _ops| {
                                    // Simulate OLTP OCC point-check on updated key.
                                    let _ = head.get(&check_key)?;
                                    Ok::<_, StoreError>(())
                                },
                                || {},
                            )
                            .unwrap();
                        } else {
                            st.commit(wb).unwrap();
                        }
                        lats.push(start.elapsed().as_nanos() as u64);
                    }
                    lats
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    let elapsed = t0.elapsed();

    let pages_after = store.stats().next_page_id;
    let commits_after = store.stats().commits;
    let total_tx = threads * ops_per_thread;
    let tps = total_tx as f64 / elapsed.as_secs_f64();
    let pages_delta = pages_after.saturating_sub(pages_before);
    let pages_per_tx = pages_delta as f64 / total_tx as f64;
    let commits_delta = commits_after.saturating_sub(commits_before);

    let mut all_lats: Vec<u64> = latencies.into_iter().flatten().collect();
    all_lats.sort_unstable();
    let p50_us = all_lats[all_lats.len() / 2] as f64 / 1_000.0;
    let p99_us = all_lats[(all_lats.len() * 99) / 100] as f64 / 1_000.0;

    println!(
        "{label:<42} | {:8.0} TPS | p50={:7.1} us | p99={:7.1} us | pages/tx={:4.2} | commits={:5} | {:.1} ms",
        tps,
        p50_us,
        p99_us,
        pages_per_tx,
        commits_delta,
        elapsed.as_secs_f64() * 1000.0,
    );

    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
    thread::sleep(Duration::from_millis(20));
}

fn main() {
    println!(
        "=== KvistStore Same-Branch Concurrent Write Benchmark (50k-key B+Tree on `main`) ==="
    );
    // 1. In-memory WAL (sync=false): isolates pure CoW B+Tree + lock + DAG + WAL encoding overhead
    run_case(
        "1-client commit() [nosync, 4 ops/tx]",
        1,
        2_000,
        false,
        false,
        4,
    );
    run_case(
        "1-client validated [nosync, 4 ops/tx]",
        1,
        2_000,
        false,
        true,
        4,
    );
    run_case(
        "8-client commit() [nosync, 4 ops/tx]",
        8,
        1_500,
        false,
        false,
        4,
    );
    run_case(
        "8-client validated [nosync, 4 ops/tx]",
        8,
        1_500,
        false,
        true,
        4,
    );
    run_case(
        "16-client commit() [nosync, 4 ops/tx]",
        16,
        1_000,
        false,
        false,
        4,
    );
    run_case(
        "16-client validated [nosync, 4 ops/tx]",
        16,
        1_000,
        false,
        true,
        4,
    );

    // 2. Durable WAL (sync=true, real APFS/NVMe fdatasync + group commit)
    run_case(
        "1-client commit() [fsync, 4 ops/tx]",
        1,
        100,
        true,
        false,
        4,
    );
    run_case(
        "1-client validated [fsync, 4 ops/tx]",
        1,
        100,
        true,
        true,
        4,
    );
    run_case(
        "8-client commit() [fsync, 4 ops/tx]",
        8,
        200,
        true,
        false,
        4,
    );
    run_case(
        "8-client validated [fsync, 4 ops/tx]",
        8,
        200,
        true,
        true,
        4,
    );
    run_case(
        "32-client commit() [fsync, 4 ops/tx]",
        32,
        150,
        true,
        false,
        4,
    );
    run_case(
        "32-client validated [fsync, 4 ops/tx]",
        32,
        150,
        true,
        true,
        4,
    );
}
