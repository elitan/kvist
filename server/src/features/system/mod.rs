//! Engine overview, live telemetry, and interactive on-demand branching benchmark.

mod jobs;
mod procedures;
pub mod types;

use northstack::{Cron, Jobs, Rpc};

use crate::AppState;

pub fn rpc() -> Rpc<AppState> {
    Rpc::new()
        .query("system.authStatus", procedures::auth_status)
        .mutation("system.setupAdmin", procedures::setup_admin)
        .query("system.overview", procedures::overview)
        .query("system.auditLogs", procedures::audit_logs)
        .query("system.auditActions", procedures::audit_actions)
        .mutation("system.gcOrphans", procedures::gc_orphans)
        .mutation("system.runBenchmark", procedures::run_benchmark)
}

pub fn jobs() -> Jobs<AppState> {
    Jobs::new().register(jobs::prune_activity)
}

pub fn cron() -> Cron {
    // Every hour, so that a server that does not run all day gets to it as well.
    Cron::new().add("system.prune_activity", "0 17 * * * *", |_| {
        jobs::PruneActivity
    })
}
