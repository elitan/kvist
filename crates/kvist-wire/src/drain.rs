//! Ending the sessions of a server that stops, without breaking off what they are doing.

use std::time::Duration;

use tokio::sync::watch;
use tokio::time::{Instant, sleep, sleep_until, timeout};

/// How long clients that connected just before the drain may take to log in, and how long after that
/// they may stay. Many connect for a few queries and would not expect them to fail.
pub const NEW_CLIENT_GRACE: Duration = Duration::from_secs(1);
/// How long sessions that were told to end may take for it.
const GOODBYE: Duration = Duration::from_secs(2);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Phase {
    Serving,
    /// Sessions end as soon as they are idle.
    Draining,
    /// All sessions end now.
    Ending,
}

/// Ends the sessions of all [`PgWireServer`](crate::PgWireServer)s that have a clone of it.
#[derive(Clone)]
pub struct Drain {
    phase: watch::Sender<Phase>,
    connections: watch::Sender<usize>,
}

impl Default for Drain {
    fn default() -> Self {
        Self {
            phase: watch::Sender::new(Phase::Serving),
            connections: watch::Sender::new(0),
        }
    }
}

impl Drain {
    fn advance(&self, to: Phase) {
        self.phase.send_if_modified(|phase| {
            let later = to > *phase;
            *phase = to.max(*phase);
            later
        });
    }

    /// Accept no more connections, and end every session once it is idle: not inside of a
    /// transaction, and without a running statement.
    pub fn start(&self) {
        self.advance(Phase::Draining);
    }

    /// End all sessions now. Running statements are cancelled, open transactions rolled back.
    pub fn end_sessions(&self) {
        self.advance(Phase::Ending);
    }

    /// [`Self::start`], and [`Self::end_sessions`] for those that take longer than `limit`.
    /// Returns when all connections are closed, or shortly after `limit` at the latest.
    pub async fn finish(&self, limit: Duration) {
        self.start();
        if limit.is_zero() || timeout(limit, self.no_connections()).await.is_err() {
            self.end_sessions();
            let _ = timeout(GOODBYE, self.no_connections()).await;
        }
    }

    async fn no_connections(&self) {
        let _ = self.connections.subscribe().wait_for(|n| *n == 0).await;
    }

    /// Resolves once [`Self::start`] was called.
    pub async fn started(&self) {
        self.reached(Phase::Draining).await;
    }

    async fn reached(&self, phase: Phase) {
        // It can't fail: `self` has a sender.
        let _ = self.phase.subscribe().wait_for(|p| *p >= phase).await;
    }

    /// Resolves when a client that still logs in has to go.
    pub(crate) async fn login_cut_off(&self) {
        let grace = async {
            self.started().await;
            sleep(NEW_CLIENT_GRACE).await;
        };
        tokio::select! {
            () = grace => {}
            () = self.reached(Phase::Ending) => {}
        }
    }

    pub(crate) fn watch(&self) -> DrainWatch {
        DrainWatch(self.phase.subscribe())
    }

    /// Counts as a connection until it is dropped.
    pub(crate) fn connection(&self) -> Connected {
        self.connections.send_modify(|n| *n += 1);
        Connected(self.clone())
    }
}

pub(crate) struct Connected(Drain);

impl Drop for Connected {
    fn drop(&mut self) {
        self.0.connections.send_modify(|n| *n -= 1);
    }
}

/// The view of one session.
#[derive(Clone)]
pub(crate) struct DrainWatch(watch::Receiver<Phase>);

impl DrainWatch {
    pub fn is_ending(&self) -> bool {
        *self.0.borrow() == Phase::Ending
    }

    /// Resolves once the session has to end. `idle_from` is set while it is idle: a drain leaves
    /// it alone until then. Can be dropped and called again.
    pub async fn wait(&mut self, idle_from: Option<Instant>) {
        let Some(idle_from) = idle_from else {
            return self.reached(Phase::Ending).await;
        };
        self.reached(Phase::Draining).await;
        tokio::select! {
            () = sleep_until(idle_from) => {}
            () = self.reached(Phase::Ending) => {}
        }
    }

    async fn reached(&mut self, phase: Phase) {
        if self.0.wait_for(|p| *p >= phase).await.is_err() {
            // Nobody is left who could start a drain.
            std::future::pending().await
        }
    }
}
