use chrono::{DateTime, Utc};
use kvist_core::PhaseTimings;
use serde::{Deserialize, Serialize};
use ts_rs::TS;
use uuid::Uuid;

use crate::db::{Branch, BranchCloneStrategy, BranchEvent, BranchEventType, BranchStatus};
use crate::ops::BranchConnectionInfo;

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
#[serde(rename_all = "camelCase")]
pub struct BranchView {
    pub branch: Branch,
    pub project_slug: String,
    pub parent_slug: Option<String>,
    pub active_connections: u32,
    pub total_connections: u64,
    pub wake_count: u64,
    pub snapshot_count: i64,
    pub warm_standby_ready: bool,
    pub connection: BranchConnectionInfo,
}

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
#[serde(rename_all = "camelCase")]
pub struct ListBranchesInput {
    #[serde(default)]
    #[ts(optional)]
    pub project_id: Option<Uuid>,
}

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
#[serde(rename_all = "camelCase")]
pub struct ListBranchesOutput {
    pub branches: Vec<BranchView>,
}

/// Every branch, as the dashboard lists them. Each page loads this, so it is much smaller than
/// [`ListBranchesOutput`]: connection strings, which are long and hold the password, are only in
/// the answer about one branch.
#[derive(Debug, Clone, Serialize, Deserialize, TS)]
#[serde(rename_all = "camelCase")]
pub struct BranchOverview {
    pub branches: Vec<BranchListItem>,
    /// Branches have a password of their own, see `BranchConnectionInfo`.
    pub has_passwords: bool,
}

/// The part of [`BranchView`] that a list shows.
#[derive(Debug, Clone, Serialize, Deserialize, TS)]
#[serde(rename_all = "camelCase")]
pub struct BranchListItem {
    pub branch: ListedBranch,
    pub project_slug: String,
    pub parent_slug: Option<String>,
    pub active_connections: u32,
    pub snapshot_count: i64,
    pub warm_standby_ready: bool,
}

/// The columns of [`Branch`] that a list shows.
#[derive(Debug, Clone, Serialize, Deserialize, TS)]
#[serde(rename_all = "camelCase")]
pub struct ListedBranch {
    pub id: Uuid,
    pub project_id: Uuid,
    pub parent_branch_id: Option<Uuid>,
    pub slug: String,
    pub name: String,
    pub is_root: bool,
    pub status: BranchStatus,
    pub clone_strategy: BranchCloneStrategy,
    pub last_create_ms: Option<f64>,
    pub last_wake_ms: Option<f64>,
    pub expires_at: Option<DateTime<Utc>>,
    pub last_active_at: DateTime<Utc>,
    pub created_at: DateTime<Utc>,
    pub protected: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
#[serde(rename_all = "camelCase")]
pub struct BranchIdInput {
    pub id: Uuid,
}

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
#[serde(rename_all = "camelCase")]
pub struct CreateBranchInput {
    pub project_id: Uuid,
    pub name: String,
    #[serde(default)]
    #[ts(optional)]
    pub parent_branch_id: Option<Uuid>,
    #[serde(default)]
    #[ts(optional)]
    pub from_snapshot_id: Option<Uuid>,
    #[serde(default)]
    #[ts(optional)]
    pub strategy: Option<BranchCloneStrategy>,
    #[serde(default)]
    #[ts(optional)]
    pub ttl_hours: Option<f64>,
    #[serde(default)]
    #[ts(optional)]
    pub auto_scale_to_zero: Option<bool>,
    /// Opt in to crash-safe `fsync=on` durability on a child branch.
    #[serde(default)]
    #[ts(optional)]
    pub durable: Option<bool>,
    /// Copy the parent as it was at this time.
    #[serde(default)]
    #[ts(optional)]
    pub at_timestamp: Option<DateTime<Utc>>,
    /// Copy the parent as it was at this commit in its history.
    #[serde(default)]
    #[ts(optional)]
    pub at_commit: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
#[serde(rename_all = "camelCase")]
pub struct CreateBranchOutput {
    pub branch: BranchView,
    pub timings: PhaseTimings,
}

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
#[serde(rename_all = "camelCase")]
pub struct ResetBranchOutput {
    pub branch: BranchView,
    pub timings: PhaseTimings,
}

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
#[serde(rename_all = "camelCase")]
pub struct WakeBranchOutput {
    pub branch: BranchView,
    pub wake_ms: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
#[serde(rename_all = "camelCase")]
pub struct DeleteBranchOutput {
    pub deleted: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
#[serde(rename_all = "camelCase")]
pub struct RotateBranchPasswordOutput {
    pub branch: BranchView,
}

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
#[serde(rename_all = "camelCase")]
pub struct UpdateBranchExpiryInput {
    pub id: Uuid,
    #[serde(default)]
    #[ts(optional)]
    pub expires_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
#[serde(rename_all = "camelCase")]
pub struct SetBranchProtectedInput {
    pub id: Uuid,
    pub protected: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
#[serde(rename_all = "camelCase")]
pub struct SetBranchDurableInput {
    pub id: Uuid,
    pub durable: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
#[serde(rename_all = "camelCase")]
pub struct ListEventsInput {
    #[serde(default)]
    #[ts(optional)]
    pub project_id: Option<Uuid>,
    #[serde(default)]
    #[ts(optional)]
    pub branch_id: Option<Uuid>,
    /// Only these types. All if empty.
    #[serde(default)]
    #[ts(optional)]
    pub types: Option<Vec<BranchEventType>>,
    /// Every word has to be in the branch name, type, strategy or detail.
    #[serde(default)]
    #[ts(optional)]
    pub search: Option<String>,
    #[serde(default)]
    #[ts(optional)]
    pub limit: Option<i64>,
    #[serde(default)]
    #[ts(optional)]
    pub offset: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
#[serde(rename_all = "camelCase")]
pub struct ListEventsOutput {
    pub events: Vec<BranchEvent>,
    /// Events that match, on all pages.
    pub total: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
#[serde(rename_all = "camelCase")]
pub struct HistoryInput {
    pub branch_id: Uuid,
    /// Only commits older than this one. Give the `next` of a page here to get the page after it.
    #[serde(default)]
    #[ts(optional)]
    pub before_commit: Option<i64>,
    /// Only commits before this time.
    #[serde(default)]
    #[ts(optional)]
    pub before: Option<DateTime<Utc>>,
    /// Only commits at or after this time.
    #[serde(default)]
    #[ts(optional)]
    pub since: Option<DateTime<Utc>>,
    /// 50 if not given, 200 at most.
    #[serde(default)]
    #[ts(optional)]
    pub limit: Option<i64>,
    /// Only commits that a named snapshot was taken of.
    #[serde(default)]
    #[ts(optional)]
    pub snapshots_only: Option<bool>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum HistoryCommitKind {
    Write,
    /// It changed the definition of a table, view, type, function or the like.
    Schema,
    /// It gave the branch the content of an earlier commit or a backup again.
    Restore,
}

/// A commit, which is a point that a branch can be recovered to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "camelCase")]
pub struct HistoryCommit {
    pub id: i64,
    pub parent: Option<i64>,
    pub at: DateTime<Utc>,
    pub message: String,
    pub kind: HistoryCommitKind,
    /// Names of the snapshots that were taken of it.
    pub snapshots: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
#[serde(rename_all = "camelCase")]
pub struct HistoryOutput {
    /// Newest first.
    pub commits: Vec<HistoryCommit>,
    /// Where the next page starts, or null on the last one.
    pub next: Option<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum HistoryBucket {
    Minute,
    Hour,
}

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
#[serde(rename_all = "camelCase")]
pub struct HistoryGroupsInput {
    pub branch_id: Uuid,
    /// Only commits older than this one. Give the `next` of a page here to get the page after it.
    #[serde(default)]
    #[ts(optional)]
    pub before_commit: Option<i64>,
    /// Only commits before this time.
    #[serde(default)]
    #[ts(optional)]
    pub before: Option<DateTime<Utc>>,
    /// Only commits at or after this time.
    #[serde(default)]
    #[ts(optional)]
    pub since: Option<DateTime<Utc>>,
    pub bucket: HistoryBucket,
    /// 30 if not given, 100 at most.
    #[serde(default)]
    #[ts(optional)]
    pub limit: Option<i64>,
}

/// The commits of one minute or hour.
#[derive(Debug, Clone, Serialize, Deserialize, TS)]
#[serde(rename_all = "camelCase")]
pub struct HistoryGroup {
    pub start: DateTime<Utc>,
    pub commits: i64,
    pub newest: HistoryCommit,
    /// Schema changes, restores and snapshots, newest first. A few of each at most.
    pub highlights: Vec<HistoryCommit>,
}

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
#[serde(rename_all = "camelCase")]
pub struct HistoryGroupsOutput {
    /// Newest first. Times without commits have no group.
    pub groups: Vec<HistoryGroup>,
    /// Where the next page starts, or null on the last one.
    pub next: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
#[serde(rename_all = "camelCase")]
pub struct HistoryHeadInput {
    pub branch_id: Uuid,
    /// The commit to count from.
    #[serde(default)]
    #[ts(optional)]
    pub since_commit: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
#[serde(rename_all = "camelCase")]
pub struct HistoryHeadOutput {
    /// The newest commit of the branch.
    pub commit: i64,
    pub at: DateTime<Utc>,
    /// Commits after `since_commit`.
    pub newer: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
#[serde(rename_all = "camelCase")]
pub struct RecoveryPointInput {
    pub branch_id: Uuid,
    /// The time to recover to.
    pub at: DateTime<Utc>,
}

/// What recovering a branch to a time gives.
#[derive(Debug, Clone, Serialize, Deserialize, TS)]
#[serde(rename_all = "camelCase")]
pub struct RecoveryPointOutput {
    /// The nearest saved point: the newest one from that time or before. Null if the history does
    /// not go back that far.
    pub point: Option<HistoryCommit>,
    /// The history of the branch starts here.
    pub earliest_at: Option<DateTime<Utc>>,
    /// The newest saved point.
    pub latest_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
#[serde(rename_all = "camelCase")]
pub struct DataDiffInput {
    pub source_branch_id: Uuid,
    pub target_branch_id: Uuid,
}

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
#[serde(rename_all = "camelCase")]
pub struct DataDiffRowView {
    pub kind: String,
    pub table_name: String,
    pub change: String,
    pub old_value: Option<String>,
    pub new_value: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
#[serde(rename_all = "camelCase")]
pub struct DataDiffOutput {
    pub available: bool,
    pub source_slug: String,
    pub target_slug: String,
    /// The commits the branches were at. The rows may include a later one that landed meanwhile.
    pub source_commit: i64,
    pub target_commit: i64,
    pub duration_ms: f64,
    pub rows: Vec<DataDiffRowView>,
    /// There are more changes than `rows` lists.
    pub truncated: bool,
}

/// The commits two branches are at now, to tell whether a diff of them is still right.
#[derive(Debug, Clone, Serialize, Deserialize, TS)]
#[serde(rename_all = "camelCase")]
pub struct DiffCommitsOutput {
    pub source_commit: i64,
    pub target_commit: i64,
}
