# Architecture Decisions

Settled design choices and things we explicitly decided **not** to build, so future work does not re-research them.

## Won't Do (Settled Rejections)

- **No 3-way SQL branch merge (data row merging):** Branches are disposable sandboxes; Git owns migrations. Storage-level KV 3-way merge is blind to SQL secondary indexes, FKs, sequences, and triggers, and OLTP row merges break invariants. Keep `merge_base` only if useful for read-only schema diffing; retire unwired KV merge paths while keeping old-WAL replay compatibility.
- **No `jemalloc` on macOS:** Measured on M1 (`#342` / `#358`): without background threads (unsupported on macOS), jemalloc held *more* peak and idle RSS than Apple's system malloc (`1,849 MB` vs `1,035–1,306 MB`). Keep `jemalloc` on Linux only (with `lg_page = 16` on `aarch64` for 4/16/64 KB kernels).
- **No sleeping/throttling inside `interrupt.tick()`:** Queries run inside `tokio::task::block_in_place` and can hold `ReadSnapshot`, `TableLocks`, or `point_reads` locks (which GC waits on under `write_state`). Mid-query sleeping causes priority inversion and freezes `main`. Gate asynchronously *before* `block_in_place` and bypass admission for lock-holders.
- **No embedded Raft or mandatory etcd/Consul for HA:** Raft forces a 3-node cost floor and heavy snapshot/membership complexity; Patroni forces operating an external DCS. Use PacificA primary-standby + S3 conditional writes (`If-Match` / `If-None-Match`) instead.
- **No mandatory VM-per-branch default:** Destroys 13 ms branching and single-binary density. Use in-process blast-radius walls by default, plus optional dedicated `main` + CoW page-stream branch-pool split for strict prod SLAs.
- **No ML predictive test selection (arXiv 1810.05286):** Too much complexity for a ~3–5 min CI suite. Deterministic `just test-affected` + parallel CI shards (`#325`) capture the real win.
- **No speculative optimistic off-lock CoW on the *same* branch:** Under 8-client `main` contention, 7/8 speculative CoW builds fail head CAS and livelock. Use per-branch `branch_lock` + `prep_gate` for cross-branch parallelism, and optional leader/follower batch-coalescing within a branch.

## Chosen Architectures (Settled Plans)

- **Multi-tenant noisy-neighbor isolation:** Branch QoS tiers (`Protected` vs `Standard`): async `mClock`/burstable admission *before* `block_in_place` with lock-holder boost, thread-local batched `MemoryTracker` (`work_mem` → `53200`), server-enforced timeout ceilings + PG 17 `transaction_timeout` (`25P04`), tiered dirty-page writeback headroom (`dev` 50% / `main` 100%), S3-FIFO cache, and `--max-branch-bytes` (`53100`).
- **Parallel CoW writes:** Shrink `write_state` first (drop redundant `pinned_readers` / `schema_deps` / locked-row `still_valid`, async autocommit `WalSyncFuture`), then move `validate` + CoW `apply_ops` + WAL encoding under `prep_gate.read()` + per-branch `branch_lock` so `write_state` is only a <500 ns `(CommitId, LSN)` stamp.
- **Zero-RPO HA & failover:** PacificA (`Superblock`/`WAL` `term` + `StoreRole`) + S3 `If-Match`/`If-None-Match` `ConfigStore` (`#384`) + compact deterministic WAL-frame sync `KACK` + existing 4 KB CoW page streaming for bootstrap/branch pools + `s3-wal-fallback` degraded mode + `pg_is_in_recovery()` for automatic driver failover (`target_session_attrs=read-write`).
- **Lightweight `ANALYZE` & CBO:** Store compact per-table `TableStats` (`row_count`, `null_frac`, `n_distinct`, top-32 MCVs, 64-bucket histogram, `correlation`) in the CoW B+Tree (`\x01cat/stat/`) so branches inherit stats in O(1) zero-copy; populate via explicit O(log N) leaf-sampled `ANALYZE` + lazy auto-analyze (never mutate on OLTP DML).
