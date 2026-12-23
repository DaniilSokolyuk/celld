// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! The followers of a dead session hold the last copy of the writes that it
//! had not brought to the bucket. A pod takes its disk with it, so nobody may
//! remove a follower before the log of the dead session is sealed:
//!
//! - a node that stops recovers the logs that its own disk is needed for
//!   ([`NodeLogManager::keep_last_copies`]);
//! - a node that starts is not ready while another node is needed for one
//!   ([`NodeLogManager::log_on_a_live_follower`]), because its readiness is
//!   the signal to stop that other node.
//!
//! Both have a bound of the caller. A log that its live leader still ships
//! needs nobody's help: the leader has the rows.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::Mutex;

use futures_util::StreamExt;
use tracing::info;
use tracing::warn;

use super::member_answered;
use super::read_record;
use super::FoldedRead;
use super::FollowerStore;
use super::NodeLogManager;
use super::TailReq;
use crate::asyncrt::mono_ms;
use celld_logic::log_tier::LogState;

/// A leader sends something to every follower at least every two seconds, and
/// gives each request less than two (`probe_followers`). A session that was
/// silent for longer has ended or is cut off.
const LEADER_SILENCE_MS: u64 = 5_000;
/// How long one question to a leader may take.
const LEADER_ANSWER: std::time::Duration = std::time::Duration::from_secs(2);
/// The pause between two looks at the logs.
const LOOK_AGAIN: std::time::Duration = std::time::Duration::from_millis(200);
const READ_CONCURRENCY: usize = 16;

/// The sessions whose log still needs a node that stops: `None` until it has
/// looked once.
pub type LastCopies = Arc<Mutex<Option<Vec<String>>>>;

/// When each session last sent something to this follower.
#[derive(Default)]
pub(super) struct Heard(Mutex<BTreeMap<String, u64>>);

impl Heard {
    pub(super) fn note(&self, session: &str) {
        let mut heard = self.0.lock().unwrap();
        match heard.get_mut(session) {
            Some(at) => *at = mono_ms(),
            None => {
                heard.insert(session.to_string(), mono_ms());
            }
        }
    }

    fn lately(&self, session: &str) -> bool {
        let heard = self.0.lock().unwrap();
        (heard.get(session)).is_some_and(|at| mono_ms().saturating_sub(*at) < LEADER_SILENCE_MS)
    }
}

/// The expiry of each session's lease after the last question that its leader
/// did not answer. A later expiry proves that the leader lived after that
/// question, so it is only this node that cannot reach it.
#[derive(Default)]
pub(super) struct Unanswered(Mutex<BTreeMap<String, u64>>);

/// Whether followers can hold acknowledged writes that the bucket lacks.
fn needs_followers(folded: &FoldedRead) -> bool {
    folded.record.state != LogState::Sealed && folded.may_have_fleet_acks
}

impl NodeLogManager {
    /// Until the caller drops the returned future, keep `open` up to date and
    /// recover each of these logs as soon as the lease of its node is over.
    pub async fn keep_last_copies(self: Arc<Self>, store: Arc<FollowerStore>, open: LastCopies) {
        // The questions of the readiness gate were long ago.
        self.unanswered.0.lock().unwrap().clear();
        loop {
            let sessions = self.last_copies(&store).await;
            *open.lock().unwrap() = Some(sessions);
            crate::asyncrt::sleep(LOOK_AGAIN).await;
        }
    }

    /// The followed sessions that this node cannot leave yet.
    pub(super) async fn last_copies(&self, store: &FollowerStore) -> Vec<String> {
        futures_util::stream::iter(store.followed_sessions())
            .map(|session| async move {
                let needed = self.last_copy(store, &session).await;
                needed.then_some(session)
            })
            .buffer_unordered(READ_CONCURRENCY)
            .filter_map(|session| async move { session })
            .collect()
            .await
    }

    async fn last_copy(&self, store: &FollowerStore, session: &str) -> bool {
        // A record that cannot be read proves nothing. An absent one, or one
        // of a later session, means that this log is complete.
        let folded = match read_record(&self.bucket, session).await {
            Ok(Some(folded)) => folded,
            Ok(None) => return false,
            Err(_) => return true,
        };
        if !needs_followers(&folded) || !folded.record.ensemble.contains(&self.node) {
            return false;
        }
        // A process that was restarted answers for its node, but it is another
        // session, and its boot needs this disk.
        let sends = store.heard.lately(session);
        if self.leader_lives(session, &folded, sends).await {
            return false;
        }
        !self.recovered(session, &folded).await
    }

    /// A session that is dead, or whose leader does not answer, with an open
    /// log that a live node other than this one still follows.
    pub async fn log_on_a_live_follower(&self, live: &BTreeSet<String>) -> Option<String> {
        let nodes = match self.bucket.list("nodes/").await {
            Ok(nodes) => nodes,
            Err(error) => return Some(format!("nodes/ (unreadable: {error})")),
        };
        let nodes = nodes.into_iter().filter_map(|meta| {
            let name = meta.location.as_ref().strip_prefix("nodes/")?;
            let name = name.strip_suffix(".json")?;
            (!name.contains('/') && name != self.node).then(|| name.to_string())
        });
        let mut open = std::pin::pin!(futures_util::stream::iter(nodes)
            .map(|node| async move {
                let folded = read_record(&self.bucket, &node).await.ok()??;
                let followed = |member: &String| *member != self.node && live.contains(member);
                if !needs_followers(&folded) || !folded.record.ensemble.iter().any(followed) {
                    return None;
                }
                let session = format!("{node}/{}", folded.wire.generation);
                if self.leader_lives(&session, &folded, true).await {
                    return None;
                }
                (!self.recovered(&session, &folded).await).then_some(session)
            })
            .buffer_unordered(READ_CONCURRENCY)
            .filter_map(|session| async move { session }));
        open.next().await
    }

    /// Whether the leader of `session` lives now. `sends`: it can be this
    /// session that answers, and not a later process of the same node.
    ///
    /// Each look decides anew. A renewal that this node saw once says nothing
    /// about a leader that was killed since, and its lease stays live for long.
    async fn leader_lives(&self, session: &str, folded: &FoldedRead, sends: bool) -> bool {
        let expires_ms = folded.wire.expires_ms;
        // A leader without a lease acknowledges nothing and fences itself.
        if expires_ms <= crate::ownership_store::now_ms() {
            return false;
        }
        if self.leader_answers(session, folded).await && sends {
            self.unanswered.0.lock().unwrap().remove(session);
            return true;
        }
        // Read again: the leader can have renewed before the question.
        let after = match read_record(&self.bucket, session).await {
            Ok(Some(after)) => after.wire.expires_ms,
            _ => expires_ms,
        };
        let mut unanswered = self.unanswered.0.lock().unwrap();
        let before = unanswered.insert(session.to_string(), after);
        before.is_some_and(|before| before < expires_ms)
    }

    async fn leader_answers(&self, session: &str, folded: &FoldedRead) -> bool {
        let question = TailReq {
            leader: session.to_string(),
        };
        let answer = self.post_tail(&folded.wire.node, &folded.wire.addr, &question);
        match crate::asyncrt::timeout(LEADER_ANSWER, answer).await {
            Ok(Ok(_)) => true,
            Ok(Err(error)) => member_answered(&error),
            Err(_) => false,
        }
    }

    /// Recover the log if the lease of its node is over. Returns whether the
    /// log is sealed.
    async fn recovered(&self, session: &str, folded: &FoldedRead) -> bool {
        if folded.wire.expires_ms > crate::ownership_store::now_ms() {
            return false;
        }
        info!(session, "a dead session's log is open; recovering it now");
        if let Err(error) = self.recover(session).await {
            warn!(session, %error, "the log of a dead session is still open");
            return false;
        }
        // The recovery leaves the log to another node that has claimed it.
        match read_record(&self.bucket, session).await {
            Ok(Some(folded)) => !needs_followers(&folded),
            Ok(None) => true,
            Err(_) => false,
        }
    }
}
