// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! The followers of a dead session hold the last copy of the writes that it
//! had not brought to the bucket. A pod takes its disk with it, so nobody may
//! remove a follower before the log of the dead session is sealed:
//!
//! - a node that stops recovers the logs that its own disk is needed for
//!   ([`NodeLogManager::keep_last_copies`]), also when it is stopped before it
//!   serves ([`NodeLogManager::last_copies_are_safe`]);
//! - a node that starts is not ready while another node is needed for one
//!   ([`super::GateLogs`]), because its readiness is the signal to stop that other
//!   node.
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

use super::gate_logs::DeadLog;
use super::read_record;
use super::FoldedRead;
use super::FollowerStore;
use super::NodeLogManager;
use super::PeerHttpError;
use super::Speaker;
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
/// The question which session a node runs. Only a process that has started
/// answers it.
pub const SESSION_PATH: &str = "/peer/log/session";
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

    /// When this process heard the session last, if that is not long ago.
    fn lately(&self, session: &str) -> Option<u64> {
        let heard = self.0.lock().unwrap();
        let at = *heard.get(session)?;
        (mono_ms().saturating_sub(at) < LEADER_SILENCE_MS).then_some(at)
    }
}

/// The last question that the leader of a session did not answer.
#[derive(Clone, Copy)]
struct Silence {
    at_mono_ms: u64,
    /// The expiry of its lease after that. A later one proves that the leader
    /// lived after the question, so it is only this node that cannot reach it.
    expires_ms: u64,
}

#[derive(Default)]
pub(super) struct Unanswered(Mutex<BTreeMap<String, Silence>>);

#[derive(serde::Serialize, serde::Deserialize)]
pub struct SessionResp {
    pub session: String,
}

/// Who answers at the address of a leader.
enum Answer {
    Session(String),
    /// A node of before `SESSION_PATH`. It runs, but it cannot say as which
    /// session.
    Unnamed,
    /// Nobody, a stranger, or a process that still recovers its predecessor and
    /// so is a later session.
    Nobody,
}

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
            *open.lock().unwrap() = sessions
                .inspect_err(|error| warn!(%error, "cannot look for the logs on this disk"))
                .ok();
            crate::asyncrt::sleep(LOOK_AGAIN).await;
        }
    }

    /// Recover the logs that need this node, and return when none does.
    pub async fn last_copies_are_safe(self: Arc<Self>, store: Arc<FollowerStore>) {
        while !matches!(self.last_copies(&store).await, Ok(open) if open.is_empty()) {
            crate::asyncrt::sleep(LOOK_AGAIN).await;
        }
    }

    /// The followed sessions that this node cannot leave yet. An error says that
    /// the disk did not tell.
    pub(super) async fn last_copies(&self, store: &FollowerStore) -> std::io::Result<Vec<String>> {
        let open = futures_util::stream::iter(store.followed_sessions()?)
            .map(|session| async move {
                let needed = self.last_copy(store, &session).await;
                needed.then_some(session)
            })
            .buffer_unordered(READ_CONCURRENCY)
            .filter_map(|session| async move { session })
            .collect()
            .await;
        Ok(open)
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
        let heard = || store.heard.lately(session);
        if self.leader_lives(session, &folded, heard).await {
            return false;
        }
        !self.recovered(session, &folded).await
    }

    /// The sessions that are dead, or whose leader does not answer, with an open
    /// log that a live node other than this one still follows.
    pub(super) async fn dead_logs(&self, live: &BTreeSet<String>) -> Vec<DeadLog> {
        let unreadable = |what: &str, error: anyhow::Error| DeadLog {
            session: format!("{what} (unreadable: {error})"),
            recoverable: false,
        };
        let nodes = match self.bucket.list("nodes/").await {
            Ok(nodes) => nodes,
            Err(error) => return vec![unreadable("nodes/", error)],
        };
        let nodes = nodes.into_iter().filter_map(|meta| {
            let name = meta.location.as_ref().strip_prefix("nodes/")?;
            let name = name.strip_suffix(".json")?;
            (!name.contains('/') && name != self.node).then(|| name.to_string())
        });
        futures_util::stream::iter(nodes)
            .map(|node| async move {
                // A record that cannot be read can be the one of a dead log. The
                // caller asks again, and its deadline bounds that.
                let folded = match read_record(&self.bucket, &node).await {
                    Ok(folded) => folded?,
                    Err(error) => return Some(unreadable(&node, error)),
                };
                let followed = |member: &String| *member != self.node && live.contains(member);
                if !needs_followers(&folded) || !folded.record.ensemble.iter().any(followed) {
                    return None;
                }
                let session = format!("{node}/{}", folded.wire.generation);
                // This node follows nobody yet, so it takes the word of a node
                // that cannot name its session.
                let heard = || Some(mono_ms().saturating_add(1));
                if self.leader_lives(&session, &folded, heard).await {
                    return None;
                }
                let recoverable = folded.wire.expires_ms <= crate::ownership_store::now_ms();
                Some(DeadLog {
                    session,
                    recoverable,
                })
            })
            .buffer_unordered(READ_CONCURRENCY)
            .filter_map(|log| async move { log })
            .collect()
            .await
    }

    /// Whether the leader of `session` lives now.
    ///
    /// A process that was restarted answers for its node, but it is another
    /// session, and its boot needs the followers of this one. A node that
    /// cannot name its session counts only if this one was `heard` after the
    /// last question that nobody answered.
    ///
    /// Each look decides anew. A renewal that this node saw once says nothing
    /// about a leader that was killed since, and its lease stays live for long.
    async fn leader_lives(
        &self,
        session: &str,
        folded: &FoldedRead,
        heard: impl Fn() -> Option<u64>,
    ) -> bool {
        let expires_ms = folded.wire.expires_ms;
        // A leader without a lease acknowledges nothing and fences itself.
        if expires_ms <= crate::ownership_store::now_ms() {
            return false;
        }
        let silence = self.unanswered.0.lock().unwrap().get(session).copied();
        let answers = match self.ask_for_session(folded).await {
            Answer::Session(speaker) => speaker == session,
            Answer::Unnamed => {
                heard().is_some_and(|at| silence.is_none_or(|silence| at > silence.at_mono_ms))
            }
            Answer::Nobody => false,
        };
        if answers {
            return true;
        }
        // Read again: the leader can have renewed before the question.
        let after = match read_record(&self.bucket, session).await {
            Ok(Some(after)) => after.wire.expires_ms,
            _ => expires_ms,
        };
        let now = Silence {
            at_mono_ms: mono_ms(),
            expires_ms: after,
        };
        self.unanswered
            .0
            .lock()
            .unwrap()
            .insert(session.to_string(), now);
        silence.is_some_and(|silence| silence.expires_ms < expires_ms)
    }

    async fn ask_for_session(&self, folded: &FoldedRead) -> Answer {
        let (node, addr) = (&folded.wire.node, &folded.wire.addr);
        let deadline = Some(LEADER_ANSWER);
        let question = self
            .transport
            .post(node, addr, SESSION_PATH, b"{}".to_vec(), deadline);
        match crate::asyncrt::timeout(LEADER_ANSWER, question).await {
            Ok(Ok(answer)) => match serde_json::from_slice(&answer) {
                Ok(SessionResp { session }) => Answer::Session(session),
                Err(_) => Answer::Nobody,
            },
            // The normal listener of an older node does not know the path. A
            // node that recovers its predecessor refuses it, in every release.
            Ok(Err(error)) => match error.downcast_ref::<PeerHttpError>() {
                Some(http)
                    if http.speaker == Speaker::Member
                        && http.status == reqwest::StatusCode::BAD_REQUEST =>
                {
                    Answer::Unnamed
                }
                _ => Answer::Nobody,
            },
            Err(_) => Answer::Nobody,
        }
    }

    /// Recover the log if the lease of its node is over. Returns whether the
    /// log is sealed.
    async fn recovered(&self, session: &str, folded: &FoldedRead) -> bool {
        folded.wire.expires_ms <= crate::ownership_store::now_ms()
            && self.recover_dead_log(session).await
    }

    /// Recover the log of a session whose lease is over. Returns whether the log is
    /// sealed.
    pub(super) async fn recover_dead_log(&self, session: &str) -> bool {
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
