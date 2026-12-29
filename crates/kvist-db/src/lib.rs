//! KvistDB: Embeddable Rust SQL database, standalone Postgres-wire server,
//! immutable CoW page tiering to S3-compatible object storage, and Kvist control-plane manager.

pub mod admin;
pub mod allocator;
pub mod auto_analyze;
pub mod cdc;
pub mod cli;
pub mod client;
pub mod embed;
pub mod ha_coordinator;
pub mod ha_http;
pub mod ha_lease;
pub mod ha_wal_fallback;
pub mod handoff;
pub mod history;
mod http;
pub mod manager;
pub mod observability;
pub mod pack;
pub mod replication;
pub mod tiering;

pub use auto_analyze::{AUTO_ANALYZE_ENV_VAR, AutoAnalyzeConfig, AutoAnalyzeStats, AutoAnalyzer};
pub use cdc::{CdcEvent, CdcHub, CdcOp, poll_cdc_changes};
pub use client::{
    ActiveSession, BranchObservability, DASHBOARD_APP, DatabaseInfo, DiskUsage, LogEntry,
    MAX_SQL_BYTES, MAX_SQL_ROWS, OrphanGcReport, QueryStatRow, QueryStatsResult, RoleInfo,
    SchemaColumn, TableInfo, TableRowsPage, WireQueryResult, check_syntax, connect_local,
    create_database, create_role, delete_database, delete_role, disk_usage_for_path, execute_sql,
    execute_sql_at_commit, execute_sql_url, get_table_rows, is_mutating_sql, list_databases,
    list_databases_detailed, list_roles, list_schemas, list_tables, reset_role_password,
    sha256_path, sha256_path_unless, verify_backup_sha256, verify_backup_sha256_unless,
};
pub use embed::KvistDb;
pub use ha_coordinator::{HaCoordinator, HaCoordinatorConfig, HaInitialRole, HaRole, HaStatus};
pub use ha_http::HaHttpServer;
pub use ha_lease::{
    BootstrapParams, CasOutcome, ClusterState, ConfigStore, FallbackTransitionOutcome, HaSyncMode,
    LeaseRenewalOutcome, LocalLeaseGuard, NodeEndpoint, PromotionOutcome, PromotionParams,
    S3CasConfigStore, TermHistoryEntry, VersionedClusterState, bootstrap_primary,
    renew_primary_lease, surrender_primary_lease, transition_to_s3_wal_fallback,
    try_promote_standby, validate_transition,
};
pub use ha_wal_fallback::{
    DecodedS3WalSegment, S3WalFallbackStore, S3WalReplayReport, S3WalSegmentEntry, S3WalTermIndex,
    S3WalUploadOutcome, S3WalWatermark, decode_wal_segment, encode_wal_segment,
};
pub use kvist_core::PgError;
pub use kvist_sql::{
    BranchDiff, BranchTier, Change, DEFAULT_WORK_MEM_BYTES, DataType, DiffBaseMode, DiffOptions,
    GlobalMemoryBudget, MAX_SAMPLES, MemoryStats, QueryMemoryBudget, QueryResult, RowSample,
    SchemaChange, SchemaDiffSql, Session, SessionLimits, SqlError, SqlResult, TableDiff,
    TierMemoryBudget, Value,
};
pub use kvist_store::{
    BranchInfo, CommitId, DEFAULT_PROTECTED_ACTIVE_WINDOW, DEFAULT_STANDARD_DIRTY_LIMIT_PCT,
    DiffEntry, HistoryPolicy, KvistStore, PAGE_SIZE, RetentionTier, SnapshotInfo, StoreConfig,
    StoreError, StoreRole, StoreStats, SuperblockRole, TieredRetention, WalFrame, WriteTier,
    share_part_of_memory,
};
pub use kvist_wire::telemetry::{CancelOutcome, MAX_LOG_ENTRIES, MAX_STATEMENTS};
pub use kvist_wire::{
    AdmissionConfig, AdmissionStats, CommitDurabilityError, CommitDurabilityFuture,
    CommitDurabilityHook, DEFAULT_MAX_ACTIVE_QUERIES_PER_STANDARD_BRANCH, Drain, QueryAdmission,
    redact_sql, server_runtime,
};
pub use manager::{
    BackupExport, BranchBackend, KvistDbBenchStep, KvistDbBranchCreated, KvistDbManager,
    PreparedRestore, check_disk_space, interrupted_restore, partial_backup_id,
};
pub use replication::{
    ReplicaFollower, ReplicaHandle, ReplicaStatus, ReplicaSyncReport, ReplicationClientTls,
    ReplicationPrimary, ReplicationReplica, ReplicationServerTls, StandbyWatermark,
    WalStandbyFollower, WalStandbyHandle, WalStandbyReplica, WalStandbyStatus,
};
pub use tiering::{
    CasPutOutcome, InMemoryObjectStore, LocalObjectStore, ObjectStore, RemoteBranchRef, S3Config,
    S3HttpObjectStore, TierError, TierManifest, TierSyncReport, TieredIoStats, TieredStorageIo,
    cold_recover_from_object_store, open_lazy_from_object_store, pull_branch_delta,
    push_branch_delta, push_tiered_branch_delta, push_to_object_store, sign_s3_sigv4,
    sign_s3_sigv4_with_headers,
};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn embedded_api_multimodal_branching_and_s3_cold_recovery() {
        let base = std::env::temp_dir().join(format!("kvistdb-tier-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        let src_dir = base.join("src");
        let obj_dir = base.join("s3-bucket");
        let recovered_dir = base.join("recovered");

        let db = KvistDb::open(&src_dir).unwrap();
        db.execute(
            "CREATE TABLE articles (
                id SERIAL PRIMARY KEY,
                title TEXT NOT NULL,
                tags JSONB,
                emb VECTOR(4)
             );
             CREATE INDEX idx_art_fts ON articles USING bm25 (title);
             CREATE INDEX idx_art_vec ON articles USING hnsw (emb);
             INSERT INTO articles (title, tags, emb) VALUES
                ('Instant Rust Database Branching', '{\"topic\":\"db\",\"star\":true}', '[1.0, 0.0, 0.0, 0.0]'),
                ('Zero Copy Vector Search', '{\"topic\":\"ai\",\"star\":true}', '[0.0, 1.0, 0.0, 0.0]');",
        )
        .unwrap();

        // Branch containing Relational + JSONB + BM25 FTS + HNSW Vectors in microseconds!
        // No wall-clock assertion: branch creation waits for fsync, which is slow on shared CI disks.
        db.create_branch("ai-agent-1", "main").unwrap();

        db.execute_on(
            "ai-agent-1",
            "INSERT INTO articles (title, tags, emb) VALUES
                ('Agent Experimental Embedding', '{\"topic\":\"agent\"}', '[0.98, 0.02, 0.0, 0.0]');",
        )
        .unwrap();

        // Push immutable 4KB CoW pages to S3-compatible object store
        let bucket = LocalObjectStore::new(&obj_dir).unwrap();
        let rep1 = push_to_object_store(db.store(), "prod-db", &bucket).unwrap();
        assert!(rep1.uploaded_pages > 0);

        // Second sync with zero changes skips 100% of immutable pages!
        let rep2 = push_to_object_store(db.store(), "prod-db", &bucket).unwrap();
        assert_eq!(rep2.uploaded_pages, 0);
        assert!(rep2.skipped_immutable_pages > 0);

        // Cold-recover entire multi-branch, multi-modal database from object store into fresh dir!
        let recovered_store =
            cold_recover_from_object_store("prod-db", &bucket, &recovered_dir).unwrap();

        let mut s_main = Session::new(recovered_store.clone(), "main");
        let cnt_main = s_main
            .execute_sql("SELECT COUNT(*) FROM articles;")
            .unwrap();
        assert_eq!(cnt_main[0].rows[0][0], Value::Int64(2));

        let mut s_agent = Session::new(recovered_store, "ai-agent-1");
        let cnt_agent = s_agent
            .execute_sql("SELECT COUNT(*) FROM articles;")
            .unwrap();
        assert_eq!(cnt_agent[0].rows[0][0], Value::Int64(3));

        // Verify HNSW vector index survived cold recovery intact on the agent branch!
        let nn = s_agent
            .execute_sql(
                "SELECT title FROM articles ORDER BY emb <-> '[0.97, 0.03, 0.0, 0.0]' LIMIT 1;",
            )
            .unwrap();
        assert_eq!(
            nn[0].rows[0][0],
            Value::Text("Agent Experimental Embedding".into())
        );

        let _ = std::fs::remove_dir_all(&base);
    }
}
