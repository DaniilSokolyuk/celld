// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! The logs of dead sessions, as the readiness gate of a new node sees them.
//!
//! The gate asks the bucket once a second, and gives up on a look that hangs
//! ([`celld_logic::drain::gate_look_ms`]). A recovery that a look asks for is no part
//! of the look: it copies up to a whole log and can take minutes. One that is cut off
//! starts again from the beginning, and until its claim is stale no other node goes on
//! with it. So each recovery runs on a task of its own, for as long as the gate does.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use tokio::task::JoinSet;

use super::NodeLogManager;
use crate::asyncrt::Elapsed;

/// How long a look waits for the recoveries: most are over by then, and the gate need not
/// wait for the next look.
const RECOVERY_PATIENCE: Duration = Duration::from_secs(1);

/// An open log of a dead session that a live node other than this one still follows.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct DeadLog {
    /// `<node>/<generation>`, or what the bucket says instead of it.
    pub(super) session: String,
    /// The lease is over, so any node may recover the log.
    pub(super) recoverable: bool,
}

/// Why a new node is not ready.
#[derive(Debug, PartialEq, Eq)]
pub enum OpenLog {
    /// This node recovers the log now, for the first time.
    Recovering(String),
    /// Nobody does, or a recovery has ended and the log is still open.
    Open(String),
}

/// Drop it, and its recoveries end.
pub struct GateLogs {
    manager: Arc<NodeLogManager>,
    /// Each task returns its session, and whether the log is sealed.
    tasks: JoinSet<(String, bool)>,
    running: BTreeSet<String>,
    /// The logs that a recovery left open. They are recovered again and again, but that
    /// must not hold a rollout for ever.
    left_open: BTreeSet<String>,
    #[cfg(test)]
    pub(super) begun: usize,
}

impl GateLogs {
    pub fn new(manager: Arc<NodeLogManager>) -> Self {
        Self {
            manager,
            tasks: JoinSet::new(),
            running: BTreeSet::new(),
            left_open: BTreeSet::new(),
            #[cfg(test)]
            begun: 0,
        }
    }

    /// Look for a log that a node of `live` is needed for, for `bound` at most, and
    /// recover each of these whose lease is over.
    pub async fn look(
        &mut self,
        live: &BTreeSet<String>,
        bound: Duration,
    ) -> Result<Option<OpenLog>, Elapsed> {
        let looked = crate::asyncrt::timeout(bound, self.manager.dead_logs(live)).await;
        while let Some(ended) = self.tasks.try_join_next() {
            self.ended(ended);
        }
        let mut open = looked?;
        for log in open.iter().filter(|log| log.recoverable) {
            if self.running.insert(log.session.clone()) {
                #[cfg(test)]
                {
                    self.begun += 1;
                }
                let (manager, session) = (self.manager.clone(), log.session.clone());
                (self.tasks).spawn(async move {
                    let sealed = manager.recover_dead_log(&session).await;
                    (session, sealed)
                });
            }
        }
        let _ = crate::asyncrt::timeout(RECOVERY_PATIENCE, async {
            while let Some(ended) = self.tasks.join_next().await {
                if let Some(sealed) = self.ended(ended) {
                    open.retain(|log| log.session != sealed);
                }
            }
        })
        .await;
        let first = |session: &&String| !self.left_open.contains(*session);
        // Also one that the last look saw, and this one did not.
        if let Some(session) = self.running.iter().find(first) {
            return Ok(Some(OpenLog::Recovering(session.clone())));
        }
        Ok(open.into_iter().next().map(|DeadLog { session, .. }| {
            // The maintenance of this node can have it.
            match self.manager.recovers(&session) && first(&&session) {
                true => OpenLog::Recovering(session),
                false => OpenLog::Open(session),
            }
        }))
    }

    /// Take note of the end of a recovery. Returns the session if its log is sealed.
    fn ended(&mut self, ended: Result<(String, bool), tokio::task::JoinError>) -> Option<String> {
        let (session, sealed) = match ended {
            Ok(ended) => ended,
            Err(error) => {
                // Which one it was is not known. The next look starts them all again,
                // and one that still runs has the lock of its session.
                tracing::error!(%error, "the recovery of a dead session's log has failed");
                self.running.clear();
                return None;
            }
        };
        self.running.remove(&session);
        if sealed {
            self.left_open.remove(&session);
            return Some(session);
        }
        // Another part of this node recovers it, and this pass had nothing to add.
        if !self.manager.recovers(&session) {
            self.left_open.insert(session);
        }
        None
    }
}
