//! PacificA term/role fencing, Superblock HA trailer backward compatibility, WAL v1/v2
//! term-stamping, crash recovery, and standby WAL-frame ingestion tests.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use kvist_store::page::{PAGE_SIZE, checksum64};
use kvist_store::superblock::{
    HA_TRAILER_MAGIC, SUPERBLOCK_A_PAGE, SUPERBLOCK_B_PAGE, StoreRole, Superblock, SuperblockRole,
};
use kvist_store::wal::{
    WAL_HEADER_SIZE, WAL_HEADER_SIZE_V2, WAL_MAGIC, WAL_MAGIC_V2, Wal, WalOp, WalReader,
    decode_wal_frame,
};
use kvist_store::{
    KvOp, KvistStore, SimClock, SimIo, StorageIo, StoreConfig, StoreError, WalFrame, WriteBatch,
};

#[test]
fn superblock_backward_compat_and_ha_trailer_fencing() {
    // 1. Default superblock (v0.3.x compat) leaves bytes [72..120] all zeros.
    let mut legacy = Superblock::initial();
    legacy.generation = 1;
    let raw_legacy = legacy.encode();
    assert!(raw_legacy[72..120].iter().all(|&b| b == 0));
    let decoded = Superblock::decode(&raw_legacy).unwrap();
    assert_eq!(decoded.cluster_id, 0);
    assert_eq!(decoded.term, 0);
    assert_eq!(decoded.fenced_term, 0);
    assert_eq!(decoded.role, SuperblockRole::Primary);
    assert_eq!(decoded.store_role(), StoreRole::Primary { term: 0 });

    // 2. Populated HA fields encode into [72..120] with KVHA magic + bound checksum.
    let mut ha_sb = legacy.clone();
    ha_sb.generation = 2;
    ha_sb.cluster_id = 0x0123_4567_89ab_cdef_fedc_ba98_7654_3210;
    ha_sb.term = 7;
    ha_sb.fenced_term = 5;
    ha_sb.role = SuperblockRole::Standby;
    let raw_ha = ha_sb.encode();
    assert_eq!(&raw_ha[72..76], &HA_TRAILER_MAGIC);
    // Core [0..72] checksum remains valid for v0.3.x compatibility.
    assert_eq!(
        u64::from_le_bytes(raw_ha[64..72].try_into().unwrap()),
        checksum64(&raw_ha[0..64])
    );
    let decoded_ha = Superblock::decode(&raw_ha).unwrap();
    assert_eq!(decoded_ha, ha_sb);
    assert_eq!(decoded_ha.store_role(), StoreRole::Standby { term: 7 });

    // 3. Corrupting any byte in the HA trailer fails decode cleanly.
    let mut corrupt = raw_ha;
    corrupt[96] ^= 0x01; // flip bit in `term`
    assert!(matches!(
        Superblock::decode(&corrupt),
        Err(StoreError::CorruptSuperblock(_))
    ));

    // 4. Torn HA trailer in slot B (generation 2) cleanly falls back to intact slot A (gen 1)!
    let io = SimIo::new();
    let mut sb_a = legacy.clone();
    sb_a.generation = 2; // slot A
    sb_a.term = 3;
    sb_a.role = SuperblockRole::Primary;
    sb_a.write_to(&io).unwrap();

    let mut sb_b = sb_a.clone();
    sb_b.generation = 3; // slot B
    sb_b.term = 4;
    let mut torn_b = sb_b.encode();
    // Simulate power cut mid-trailer write: [0..80] written, [80..120] zeroed.
    torn_b[80..120].fill(0);
    io.write_at(SUPERBLOCK_B_PAGE * PAGE_SIZE as u64, &torn_b)
        .unwrap();
    io.sync().unwrap();

    let loaded = Superblock::load_latest(&io).unwrap().unwrap();
    assert_eq!(loaded.generation, 2);
    assert_eq!(loaded.term, 3);

    // 4b. Byte-72 torn write over an older pre-HA slot (`[0..72]` written with flags=1,
    //     `[72..120]` still all zeros) MUST NOT decode as v0.3.x `Primary { term: 0 }` and
    //     must cleanly fall back to the intact dual-superblock slot!
    let mut byte72_torn_b = sb_b.encode();
    byte72_torn_b[72..120].fill(0);
    assert!(matches!(
        Superblock::decode(&byte72_torn_b),
        Err(StoreError::CorruptSuperblock(_))
    ));
    io.write_at(SUPERBLOCK_B_PAGE * PAGE_SIZE as u64, &byte72_torn_b)
        .unwrap();
    io.sync().unwrap();
    let loaded_fallback = Superblock::load_latest(&io).unwrap().unwrap();
    assert_eq!(loaded_fallback.generation, 2);
    assert_eq!(loaded_fallback.term, 3);

    // 5. Intact newer HA trailer version fails closed (never silently falls back to older slot!).
    let mut future_b = sb_b.encode();
    future_b[76..78].copy_from_slice(&99u16.to_le_bytes());
    let ha_csum = checksum64(&future_b[0..112]);
    future_b[112..120].copy_from_slice(&ha_csum.to_le_bytes());
    io.write_at(SUPERBLOCK_B_PAGE * PAGE_SIZE as u64, &future_b)
        .unwrap();
    io.sync().unwrap();
    assert!(matches!(
        Superblock::load_latest(&io),
        Err(StoreError::CorruptSuperblock(_))
    ));

    // Clean check on slot A alone
    let _ = SUPERBLOCK_A_PAGE;
}

#[test]
fn wal_v1_and_v2_mixed_records_and_frame_decoding() {
    let io = SimIo::new();
    let mut wal = Wal::new(1, 0);
    assert_eq!(wal.current_term(), 0);

    // Record 1 written at term 0 -> uses v1 (`VLWL`, 24B header) for backward compatibility.
    let op1 = WalOp::CommitBatch {
        branch: "main".into(),
        ops: vec![KvOp::Put {
            key: b"k1".to_vec(),
            value: b"v1".to_vec(),
        }],
        timestamp_ms: 1000,
        message: "legacy".into(),
    };
    let mut frame1 = Vec::new();
    let (lsn1, off1) = wal.encode_op_into(&op1, &mut frame1).unwrap();
    assert_eq!((lsn1, off1), (1, 0));
    assert_eq!(&frame1[0..4], &WAL_MAGIC);
    assert!(frame1.len() > WAL_HEADER_SIZE);

    // Advance to term 5 -> uses v2 (`VLW2`, 32B header carrying `term`).
    wal.set_term(5);
    let op2 = WalOp::CommitBatch {
        branch: "main".into(),
        ops: vec![KvOp::Put {
            key: b"k2".to_vec(),
            value: b"v2".to_vec(),
        }],
        timestamp_ms: 2000,
        message: "term-5".into(),
    };
    let mut frame2 = Vec::new();
    let (lsn2, off2) = wal.encode_op_into(&op2, &mut frame2).unwrap();
    assert_eq!(lsn2, 2);
    assert_eq!(off2, frame1.len() as u64);
    assert_eq!(&frame2[0..4], &WAL_MAGIC_V2);
    assert!(frame2.len() > WAL_HEADER_SIZE_V2);

    // Verify single-frame decoding & tamper detection.
    let (rec1, len1) = decode_wal_frame(&frame1).unwrap();
    assert_eq!((rec1.lsn, rec1.term, len1), (1, 0, frame1.len()));
    let (rec2, len2) = decode_wal_frame(&frame2).unwrap();
    assert_eq!((rec2.lsn, rec2.term, len2), (2, 5, frame2.len()));

    let mut tampered = frame2.clone();
    tampered[16] ^= 0x01; // flip bit in `term`
    assert!(matches!(
        decode_wal_frame(&tampered),
        Err(StoreError::CorruptWal { .. })
    ));

    // Write both v1 + v2 records to WAL file and read back via WalReader.
    io.write_at(0, &frame1).unwrap();
    io.write_at(off2, &frame2).unwrap();
    io.sync().unwrap();
    assert!(!Wal::is_blank(&io).unwrap());

    let mut reader = WalReader::new(&io, 0).unwrap();
    let r1 = reader.next_record().unwrap().unwrap();
    assert_eq!((r1.lsn, r1.term), (1, 0));
    let r2 = reader.next_record().unwrap().unwrap();
    assert_eq!((r2.lsn, r2.term), (2, 5));
    assert!(reader.next_record().unwrap().is_none());
    assert_eq!(reader.last_term(), 5);
}

#[test]
fn role_transitions_persist_across_restart_and_enforce_monotonic_terms() {
    let data = Arc::new(SimIo::new());
    let wal = Arc::new(SimIo::new());
    let clock = Arc::new(SimClock::new(10_000));
    let open = || {
        KvistStore::open_with_io(
            data.clone(),
            wal.clone(),
            clock.clone(),
            StoreConfig::default(),
        )
        .unwrap()
    };

    // Initial store starts as Primary { term: 0 }.
    let store = open();
    assert_eq!(store.role(), StoreRole::Primary { term: 0 });
    assert!(!store.is_in_recovery());

    let cid = 0xdead_beef_cafe_babe_0102_0304_0506_0708u128;
    store.set_cluster_id(cid).unwrap();
    assert_eq!(store.cluster_id(), cid);
    // Changing cluster_id to a different non-zero ID must fail.
    assert!(store.set_cluster_id(cid + 1).is_err());

    // Promote to term 1 and write a key.
    store.promote_to_primary(1).unwrap();
    assert_eq!(store.role(), StoreRole::Primary { term: 1 });
    store.put("main", b"a".to_vec(), b"1".to_vec()).unwrap();

    // Monotonic term invariant: cannot re-promote to same or lower term.
    assert!(matches!(
        store.promote_to_primary(1),
        Err(StoreError::Fenced { .. })
    ));
    assert!(matches!(
        store.promote_to_primary(0),
        Err(StoreError::Fenced { .. })
    ));

    // Restart preserves Primary { term: 1 }, cluster_id, and term-1 WAL records.
    drop(store);
    let store = open();
    assert_eq!(store.role(), StoreRole::Primary { term: 1 });
    assert_eq!(store.cluster_id(), cid);
    assert_eq!(store.get("main", b"a").unwrap(), Some(b"1".to_vec()));

    // Demote to Standby { term: 2 } -> writes rejected fail-closed with ReadOnly.
    store.demote_to_standby(2).unwrap();
    assert_eq!(store.role(), StoreRole::Standby { term: 2 });
    assert!(store.is_in_recovery());
    assert!(matches!(
        store.put("main", b"b".to_vec(), b"2".to_vec()),
        Err(StoreError::ReadOnly)
    ));
    // Stale demote rejected.
    assert!(matches!(
        store.demote_to_standby(1),
        Err(StoreError::Fenced { .. })
    ));

    // Restart preserves Standby { term: 2 }!
    drop(store);
    let store = open();
    assert_eq!(store.role(), StoreRole::Standby { term: 2 });
    assert!(store.is_in_recovery());
    assert!(matches!(
        store.put("main", b"b".to_vec(), b"2".to_vec()),
        Err(StoreError::ReadOnly)
    ));

    // Fence at term 5 -> writes rejected with Fenced, persists across restart.
    store.fence(5).unwrap();
    assert_eq!(store.role(), StoreRole::Fenced { fenced_term: 5 });
    assert_eq!(store.fenced_term(), 5);
    assert!(store.is_in_recovery());
    assert!(matches!(
        store.put("main", b"b".to_vec(), b"2".to_vec()),
        Err(StoreError::Fenced {
            current_term: 2,
            fenced_term: 5
        })
    ));

    // Cannot promote to term <= fenced_term (5).
    assert!(matches!(
        store.promote_to_primary(5),
        Err(StoreError::Fenced { .. })
    ));

    // Restart preserves Fenced { fenced_term: 5 }!
    drop(store);
    let store = open();
    assert_eq!(store.role(), StoreRole::Fenced { fenced_term: 5 });
    assert_eq!(store.fenced_term(), 5);
    assert!(matches!(
        store.promote_to_primary(5),
        Err(StoreError::Fenced { .. })
    ));

    // Promote to term 6 (> fenced_term 5) succeeds, enables writes, and persists across restart!
    store.promote_to_primary(6).unwrap();
    assert_eq!(store.role(), StoreRole::Primary { term: 6 });
    assert!(!store.is_in_recovery());
    store.put("main", b"c".to_vec(), b"3".to_vec()).unwrap();

    drop(store);
    let store = open();
    assert_eq!(store.role(), StoreRole::Primary { term: 6 });
    assert_eq!(store.get("main", b"a").unwrap(), Some(b"1".to_vec()));
    assert_eq!(store.get("main", b"c").unwrap(), Some(b"3".to_vec()));
}

/// Custom `StorageIo` wrapper that pauses `sync()` / `sync_data()` until released, allowing a
/// deterministic test of `fence()` aborting an in-flight `WalSyncFuture`.
struct BlockingSyncIo {
    inner: Arc<SimIo>,
    block_sync: AtomicBool,
    in_sync: AtomicBool,
}

impl StorageIo for BlockingSyncIo {
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> kvist_store::Result<usize> {
        self.inner.read_at(offset, buf)
    }

    fn write_at(&self, offset: u64, data: &[u8]) -> kvist_store::Result<()> {
        self.inner.write_at(offset, data)
    }

    fn sync(&self) -> kvist_store::Result<()> {
        if self.block_sync.load(Ordering::Acquire) {
            self.in_sync.store(true, Ordering::Release);
            while self.block_sync.load(Ordering::Acquire) {
                std::thread::sleep(Duration::from_millis(5));
            }
        }
        self.inner.sync()
    }

    fn sync_data(&self) -> kvist_store::Result<()> {
        self.sync()
    }

    fn len(&self) -> kvist_store::Result<u64> {
        self.inner.len()
    }

    fn truncate(&self, len: u64) -> kvist_store::Result<()> {
        self.inner.truncate(len)
    }
}

#[test]
fn fence_immediately_aborts_inflight_wal_sync_and_recovers_cleanly_on_promote() {
    let data = Arc::new(SimIo::new());
    let raw_wal = Arc::new(SimIo::new());
    let wal = Arc::new(BlockingSyncIo {
        inner: raw_wal.clone(),
        block_sync: AtomicBool::new(false),
        in_sync: AtomicBool::new(false),
    });
    let clock = Arc::new(SimClock::new(10_000));
    let store = KvistStore::open_with_io(
        data.clone(),
        wal.clone(),
        clock.clone(),
        StoreConfig::default(),
    )
    .unwrap();
    store.promote_to_primary(1).unwrap();
    store.put("main", b"k0".to_vec(), b"v0".to_vec()).unwrap();

    // Pause WAL fsync and stage a commit whose `WalSyncFuture` is in flight.
    wal.block_sync.store(true, Ordering::Release);
    let mut wb = WriteBatch::new("main");
    wb.put(b"k1".to_vec(), b"v1".to_vec());
    let (_cid, fut) = store
        .stage_commit::<StoreError>(wb, |_, _| Ok(()), || {})
        .unwrap();

    // Wait briefly until flusher enters blocked sync, then fence the store at term 1.
    for _ in 0..200 {
        if wal.in_sync.load(Ordering::Acquire) {
            break;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    store.fence(1).unwrap();

    // The in-flight `WalSyncFuture` must abort IMMEDIATELY with `StoreError::Fenced`
    // WITHOUT waiting for `wal.block_sync` to unblock!
    let res = fut.wait();
    assert!(
        matches!(res, Err(StoreError::Fenced { fenced_term: 1, .. })),
        "expected Fenced error, got {res:?}"
    );

    // Because `fence(1)` aborted an unsynced in-memory ELR write, the dirty in-memory handle MUST
    // refuse in-place promotion (poisoned fail-closed) so `k1` can never be resurrected!
    assert!(matches!(
        store.promote_to_primary(2),
        Err(StoreError::Poisoned(_))
    ));

    // Unblock background sync, close dirty handle, reopen cleanly from disk -> opens as Fenced(1),
    // promote to term 2, write `k2`, and verify clean persistence across restart.
    wal.block_sync.store(false, Ordering::Release);
    drop(store);
    let reopened = KvistStore::open_with_io(
        data.clone(),
        raw_wal.clone(),
        clock.clone(),
        StoreConfig::default(),
    )
    .unwrap();
    assert_eq!(reopened.role(), StoreRole::Fenced { fenced_term: 1 });
    reopened.promote_to_primary(2).unwrap();
    reopened
        .put("main", b"k2".to_vec(), b"v2".to_vec())
        .unwrap();

    drop(reopened);
    let reopened2 = KvistStore::open_with_io(data, raw_wal, clock, StoreConfig::default()).unwrap();
    assert_eq!(reopened2.role(), StoreRole::Primary { term: 2 });
    assert_eq!(reopened2.get("main", b"k0").unwrap(), Some(b"v0".to_vec()));
    assert_eq!(reopened2.get("main", b"k2").unwrap(), Some(b"v2".to_vec()));
}

#[test]
fn demote_to_standby_after_clean_fence_preserves_wal_contiguity() {
    let dir = std::env::temp_dir().join(format!(
        "kvist-store-fence-demote-test-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let prim_dir = dir.join("primary");
    let stby_dir = dir.join("standby");

    let primary = KvistStore::open(&prim_dir, StoreConfig::default()).unwrap();
    primary.promote_to_primary(1).unwrap();
    let tapped = Arc::new(parking_lot::Mutex::new(Vec::<WalFrame>::new()));
    let tapped_clone = Arc::clone(&tapped);
    let tap_id = primary.register_wal_tap(Arc::new(move |frames| {
        tapped_clone.lock().extend_from_slice(frames);
    }));
    primary
        .put("main", b"rep-k1".to_vec(), b"rep-v1".to_vec())
        .unwrap();
    primary.wait_durable().unwrap();
    primary.unregister_wal_tap(tap_id);
    let frames = tapped.lock().clone();

    // Standby starts at term 1, fences cleanly at term 1, then demotes to standby at term 1 and
    // applies replicated WAL frames -> must unfence flusher cleanly and persist across restart!
    let standby = KvistStore::open(&stby_dir, StoreConfig::default()).unwrap();
    standby.promote_to_primary(1).unwrap();
    standby.fence(1).unwrap();
    standby.demote_to_standby(1).unwrap();
    assert_eq!(standby.role(), StoreRole::Standby { term: 1 });
    let (flush_lsn, _) = standby.apply_replicated_wal_frames(&frames).unwrap();
    assert_eq!(flush_lsn, frames.last().unwrap().lsn);
    drop(standby);

    let reopened = KvistStore::open(&stby_dir, StoreConfig::default()).unwrap();
    assert_eq!(reopened.role(), StoreRole::Standby { term: 1 });
    assert_eq!(
        reopened.get("main", b"rep-k1").unwrap(),
        Some(b"rep-v1".to_vec())
    );
    drop(primary);
    drop(reopened);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn standby_apply_replicated_wal_frames_fences_stale_terms() {
    let dir = std::env::temp_dir().join(format!("kvist-store-fencing-test-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let prim_dir = dir.join("primary");
    let stby_dir = dir.join("standby");

    let primary = KvistStore::open(&prim_dir, StoreConfig::default()).unwrap();
    primary.promote_to_primary(2).unwrap();

    let tapped = Arc::new(parking_lot::Mutex::new(Vec::<WalFrame>::new()));
    let tapped_clone = Arc::clone(&tapped);
    let tap_id = primary.register_wal_tap(Arc::new(move |frames| {
        tapped_clone.lock().extend_from_slice(frames);
    }));

    primary
        .put("main", b"key1".to_vec(), b"val1".to_vec())
        .unwrap();
    primary
        .put("main", b"key2".to_vec(), b"val2".to_vec())
        .unwrap();
    primary.wait_durable().unwrap();
    primary.unregister_wal_tap(tap_id);

    let frames = tapped.lock().clone();
    assert_eq!(frames.len(), 2);
    assert!(frames.iter().all(|f| f.term == 2));

    // Create a standby at term 3 -> applying term-2 frames MUST be rejected with Fenced!
    let standby = KvistStore::open(&stby_dir, StoreConfig::default()).unwrap();
    standby.demote_to_standby(3).unwrap();
    let err = standby.apply_replicated_wal_frames(&frames).unwrap_err();
    assert!(
        matches!(
            err,
            StoreError::Fenced {
                current_term: 2,
                fenced_term: 3
            }
        ),
        "expected Fenced error for stale term-2 frames on term-3 standby, got {err:?}"
    );
    assert_eq!(standby.get("main", b"key1").unwrap(), None);

    // Standby at term 1 accepts term-2 frames, advances its persisted term to 2, and persists data!
    let stby2_dir = dir.join("standby2");
    let standby2 = KvistStore::open(&stby2_dir, StoreConfig::default()).unwrap();
    standby2.demote_to_standby(1).unwrap();
    let (flush_lsn, _) = standby2.apply_replicated_wal_frames(&frames).unwrap();
    assert_eq!(flush_lsn, frames.last().unwrap().lsn);
    assert_eq!(standby2.role(), StoreRole::Standby { term: 2 });
    assert_eq!(
        standby2.get("main", b"key1").unwrap(),
        Some(b"val1".to_vec())
    );
    assert_eq!(
        standby2.get("main", b"key2").unwrap(),
        Some(b"val2".to_vec())
    );

    // Idempotent re-application succeeds without duplicating commits.
    let (flush_lsn2, _) = standby2.apply_replicated_wal_frames(&frames).unwrap();
    assert_eq!(flush_lsn2, flush_lsn);
    drop(primary);
    drop(standby);
    drop(standby2);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn wait_durable_observes_flushed_wal_tap_frames_before_returning() {
    let dir = std::env::temp_dir().join(format!(
        "kvist-store-wal-tap-order-test-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);

    let store = KvistStore::open(&dir, StoreConfig::default()).unwrap();
    store.promote_to_primary(1).unwrap();

    let tapped = Arc::new(parking_lot::Mutex::new(Vec::<WalFrame>::new()));
    let tapped_clone = Arc::clone(&tapped);
    let tap_id = store.register_wal_tap(Arc::new(move |frames| {
        // Deliberately slow tap: if `wait_durable()` woke before `notify_taps`, the caller would
        // unregister the tap and read 0 frames.
        std::thread::sleep(std::time::Duration::from_millis(20));
        tapped_clone.lock().extend_from_slice(frames);
    }));

    store
        .put("main", b"order-k1".to_vec(), b"order-v1".to_vec())
        .unwrap();
    store.wait_durable().unwrap();
    store.unregister_wal_tap(tap_id);

    let frames = tapped.lock().clone();
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].term, 1);

    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn read_wal_frames_since_never_returns_none_during_concurrent_elr_writes() {
    let dir = std::env::temp_dir().join(format!(
        "kvist-store-wal-frames-concurrent-test-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);

    let cfg = StoreConfig {
        // Pipeline commits so `ws.wal.current_lsn()` regularly runs ahead of `flusher.synced_lsn()`
        // while `read_wal_frames_since` runs concurrently.
        sync_wal_on_commit: false,
        auto_checkpoint_wal_bytes: 64 * 1024 * 1024,
        background_checkpoints: false,
        ..StoreConfig::default()
    };
    let store = KvistStore::open(&dir, cfg).unwrap();
    store.promote_to_primary(1).unwrap();
    let start_lsn = store.current_lsn();

    const WRITERS: usize = 4;
    const PER_WRITER: usize = 40;
    const TOTAL: usize = WRITERS * PER_WRITER;
    let writers: Vec<_> = (0..WRITERS)
        .map(|w| {
            let writer_store = store.clone();
            std::thread::spawn(move || {
                for i in 0..PER_WRITER {
                    writer_store
                        .put(
                            "main",
                            format!("k-{w}-{i:04}").into_bytes(),
                            format!("v-{w}-{i:04}").into_bytes(),
                        )
                        .unwrap();
                }
            })
        })
        .collect();

    fn record_frames(
        frames: &[WalFrame],
        cursor: &mut u64,
        total_ops_seen: &mut usize,
        seen_keys: &mut std::collections::HashSet<Vec<u8>>,
    ) {
        for f in frames {
            assert_eq!(f.lsn, *cursor + 1);
            *cursor = f.lsn;
            let (rec, _) = decode_wal_frame(&f.bytes).expect("WAL frame must decode cleanly");
            if let WalOp::CommitBatch { ops, .. } = rec.op {
                for kv in ops {
                    if let KvOp::Put { key, .. } = kv {
                        assert!(
                            seen_keys.insert(key),
                            "duplicate key observed across WAL frames"
                        );
                        *total_ops_seen += 1;
                    }
                }
            }
        }
    }
    let mut cursor = start_lsn;
    let mut total_ops_seen = 0usize;
    let mut seen_keys = std::collections::HashSet::new();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while total_ops_seen < TOTAL {
        assert!(
            std::time::Instant::now() < deadline,
            "timed out reading WAL frames: saw {total_ops_seen}/{TOTAL} ops"
        );
        let frames = store
            .read_wal_frames_since(cursor)
            .expect("read_wal_frames_since must not error")
            .expect("read_wal_frames_since must never return None without a checkpoint");
        record_frames(&frames, &mut cursor, &mut total_ops_seen, &mut seen_keys);
        if frames.is_empty() {
            if writers.iter().all(|w| w.is_finished()) && total_ops_seen < TOTAL {
                // One final read after all writers finished must observe all remaining frames.
                let tail = store
                    .read_wal_frames_since(cursor)
                    .expect("final read_wal_frames_since must not error")
                    .expect("final read_wal_frames_since must not return None");
                record_frames(&tail, &mut cursor, &mut total_ops_seen, &mut seen_keys);
                assert_eq!(
                    total_ops_seen, TOTAL,
                    "writers exited before producing all {TOTAL} put ops in WAL frames"
                );
                break;
            }
            std::thread::yield_now();
        }
    }
    for w in writers {
        w.join().unwrap();
    }
    assert_eq!(total_ops_seen, TOTAL);
    assert_eq!(cursor, store.current_lsn());

    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}
