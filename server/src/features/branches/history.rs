//! The history of one branch, in pages, and what recovering it to a time gives.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use chrono::{DateTime, Utc};
use kvist_db::CommitId;
use kvist_db::history::{self, BranchHistory, CommitKind, HistoryRange};
use northstack::{Ctx, RpcError, RpcResult};
use uuid::Uuid;

use super::procedures::load_branch;
use super::types::*;
use crate::AppState;
use crate::db::Branch;
use crate::errors::map_kvist_err;
use crate::security::require_auth;

/// Names of the snapshots of each commit in a project.
type SnapshotNames = HashMap<CommitId, Vec<String>>;

pub async fn commits(ctx: Ctx<AppState>, input: HistoryInput) -> RpcResult<HistoryOutput> {
    let branch = open(&ctx, input.branch_id).await?;
    let snapshots = named_snapshots(&ctx.state, &branch).await?;
    let range = range(input.before_commit, input.before, input.since)?;
    let limit = limit(input.limit, 50, 200);
    let snapshots_only = input.snapshots_only.unwrap_or(false);
    read(&ctx.state, branch, move |history, slug| {
        let names = by_commit(history, snapshots);
        let page = if snapshots_only {
            let wanted: BTreeSet<_> = names.keys().copied().collect();
            history.commits_among(slug, range, limit, &wanted)
        } else {
            history.commits(slug, range, limit)
        }?;
        let commits = page.commits.into_iter();
        Ok(HistoryOutput {
            commits: commits.map(|commit| view(commit, &names)).collect(),
            next: page.next.map(id),
        })
    })
    .await
}

pub async fn groups(
    ctx: Ctx<AppState>,
    input: HistoryGroupsInput,
) -> RpcResult<HistoryGroupsOutput> {
    let branch = open(&ctx, input.branch_id).await?;
    let snapshots = named_snapshots(&ctx.state, &branch).await?;
    let range = range(input.before_commit, input.before, input.since)?;
    let limit = limit(input.limit, 30, 100);
    let bucket_ms = match input.bucket {
        HistoryBucket::Minute => 60_000,
        HistoryBucket::Hour => 3_600_000,
    };
    read(&ctx.state, branch, move |history, slug| {
        let names = by_commit(history, snapshots);
        let marked = names.keys().copied().collect();
        let page = history.groups(slug, range, bucket_ms, limit, &marked)?;
        let groups = page.groups.into_iter().map(|group| HistoryGroup {
            start: time(group.start_ms),
            commits: group.commits as i64,
            newest: view(group.newest, &names),
            highlights: (group.highlights.into_iter())
                .map(|commit| view(commit, &names))
                .collect(),
        });
        Ok(HistoryGroupsOutput {
            groups: groups.collect(),
            next: page.next.map(id),
        })
    })
    .await
}

pub async fn head(ctx: Ctx<AppState>, input: HistoryHeadInput) -> RpcResult<HistoryHeadOutput> {
    let branch = open(&ctx, input.branch_id).await?;
    let since = input.since_commit.map(commit_id).transpose()?;
    read(&ctx.state, branch, move |history, slug| {
        let head = history.head(slug, since)?;
        Ok(HistoryHeadOutput {
            commit: id(head.commit),
            at: time(head.timestamp_ms),
            newer: head.newer as i64,
        })
    })
    .await
}

pub async fn recovery_point(
    ctx: Ctx<AppState>,
    input: RecoveryPointInput,
) -> RpcResult<RecoveryPointOutput> {
    let branch = open(&ctx, input.branch_id).await?;
    let snapshots = named_snapshots(&ctx.state, &branch).await?;
    read(&ctx.state, branch, move |history, slug| {
        let names = by_commit(history, snapshots);
        let point = history.commit_at(slug, millis(input.at))?;
        Ok(RecoveryPointOutput {
            point: point.map(|commit| view(commit, &names)),
            earliest_at: history.earliest_ms(slug, 0)?.map(time),
            latest_at: time(history.head(slug, None)?.timestamp_ms),
        })
    })
    .await
}

async fn open(ctx: &Ctx<AppState>, branch_id: Uuid) -> RpcResult<Branch> {
    require_auth(ctx).await?;
    load_branch(&ctx.state, branch_id, "branch").await
}

/// The first look at a long history takes a while, so this does not hold up an async thread.
async fn read<T: Send + 'static>(
    state: &AppState,
    branch: Branch,
    read: impl FnOnce(&BranchHistory, &str) -> kvist_core::Result<T> + Send + 'static,
) -> RpcResult<T> {
    let kvistdb = Arc::clone(&state.kvistdb);
    tokio::task::spawn_blocking(move || {
        let history = kvistdb.history(&branch.project_id.to_string())?;
        read(&history, &branch.slug)
    })
    .await
    .map_err(RpcError::internal)?
    .map_err(map_kvist_err)
}

struct NamedSnapshot {
    slot_id: String,
    name: String,
}

async fn named_snapshots(state: &AppState, branch: &Branch) -> RpcResult<Vec<NamedSnapshot>> {
    // Branches share the history from before they split up, and with it the snapshots.
    let snapshots = sqlx::query_as!(
        NamedSnapshot,
        r#"SELECT slot_id, name FROM snapshots WHERE project_id = $1 ORDER BY created_at"#,
        branch.project_id
    );
    Ok(snapshots.fetch_all(&state.db).await?)
}

fn by_commit(history: &BranchHistory, snapshots: Vec<NamedSnapshot>) -> SnapshotNames {
    let mut names = SnapshotNames::new();
    if snapshots.is_empty() {
        return names;
    }
    let commits = history.snapshots();
    for snapshot in snapshots {
        if let Some(commit) = commits.get(&snapshot.slot_id) {
            names.entry(*commit).or_default().push(snapshot.name);
        }
    }
    names
}

fn range(
    before_commit: Option<i64>,
    before: Option<DateTime<Utc>>,
    since: Option<DateTime<Utc>>,
) -> RpcResult<HistoryRange> {
    Ok(HistoryRange {
        before_commit: before_commit.map(commit_id).transpose()?,
        before_ms: before.map(millis),
        since_ms: since.map(millis),
    })
}

fn limit(wanted: Option<i64>, default: i64, max: i64) -> usize {
    wanted.unwrap_or(default).clamp(1, max) as usize
}

fn commit_id(id: i64) -> RpcResult<CommitId> {
    let id = u64::try_from(id).map_err(|_| RpcError::bad_request("a commit id is never negative"));
    id.map(CommitId)
}

fn id(commit: CommitId) -> i64 {
    commit.0 as i64
}

fn millis(at: DateTime<Utc>) -> u64 {
    at.timestamp_millis().max(0) as u64
}

fn time(ms: u64) -> DateTime<Utc> {
    DateTime::from_timestamp_millis(ms as i64).unwrap_or_default()
}

fn view(commit: history::HistoryCommit, names: &SnapshotNames) -> HistoryCommit {
    HistoryCommit {
        id: id(commit.id),
        parent: commit.parent.map(id),
        at: time(commit.timestamp_ms),
        message: commit.message,
        kind: match commit.kind {
            CommitKind::Write => HistoryCommitKind::Write,
            CommitKind::Schema => HistoryCommitKind::Schema,
            CommitKind::Restore => HistoryCommitKind::Restore,
        },
        snapshots: names.get(&commit.id).cloned().unwrap_or_default(),
    }
}
