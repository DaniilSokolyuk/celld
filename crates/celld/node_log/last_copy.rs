// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! The followers of a dead session hold the last copy of the writes that it
//! had not brought to the bucket. A pod takes its disk with it, so nobody may
//! remove a follower before the log of the dead session is sealed:
//!
//! - a node that stops waits until no log needs its disk
//!   ([`NodeLogManager::keep_last_copies`]), also when it is stopped before it
//!   serves ([`NodeLogManager::last_copies_are_safe`]). It recovers the logs of
//!   the dead leaders. It tells the live ones that it leaves, and each of them
//!   brings its rows to the bucket and goes on without this node;
//! - a node that starts is not ready while another node is needed for one
//!   ([`super::GateLogs`]), because its readiness is the signal to stop that other
//!   node.
//!
//! Both have a bound of the caller.
//!
//! A live leader has its rows itself, but it can die right after its follower,
//! while the bucket is slow. So its record decides and not its life: it no longer
//! names the follower, or it says that no follower holds what the bucket lacks.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;

use anyhow::Context as _;
use futures_util::StreamExt;
use tracing::info;
use tracing::warn;

use super::folded_read;
use super::gate_logs::DeadLog;
use super::log_from_wire;
use super::read_record;
use super::FoldedRead;
use super::FollowerStore;
use super::NodeLogManager;
use super::PeerHttpError;
use super::Speaker;
use crate::asyncrt::mono_ms;
use crate::old_leases::{Lease, Listed, Seen};
use celld_logic::log_tier::LogState;

/// For how long a leader believes a follower that said that it leaves. One that
/// waits says it again with each look, and one that stays after all does not.
const LEAVES_MS: u64 = 5_000;
/// How long one question to a leader may take.
const LEADER_ANSWER: std::time::Duration = std::time::Duration::from_secs(2);
/// The pause between two looks at the logs, and what it grows to while they all
/// stay as they are.
const LOOK_AGAIN: std::time::Duration = std::time::Duration::from_millis(200);
const LOOK_AGAIN_MAX: std::time::Duration = std::time::Duration::from_secs(1);
/// The question which session a node runs. Only a process that has started
/// answers it.
pub const SESSION_PATH: &str = "/peer/log/session";
const READ_CONCURRENCY: usize = 16;

/// The sessions whose log still needs a node that stops: `None` until it has
/// looked once.
pub type LastCopies = Arc<Mutex<Option<Vec<String>>>>;

/// The followers that leave, and when each of them said so last.
#[derive(Default)]
pub struct Leaving(pub(super) Mutex<BTreeMap<String, u64>>);

impl Leaving {
    fn note(&self, node: String) {
        self.0.lock().unwrap().insert(node, mono_ms());
    }

    pub(super) fn has(&self, node: &str) -> bool {
        let at = self.0.lock().unwrap().get(node).copied();
        at.is_some_and(|at| mono_ms().saturating_sub(at) < LEAVES_MS)
    }
}

/// The expiry of the lease of a leader after the last question that it did not
/// answer. A later one proves that the leader lived after the question, so it is
/// only this node that cannot reach it.
#[derive(Default)]
pub(super) struct Unanswered(Mutex<BTreeMap<String, u64>>);

/// The question which session a node runs.
#[derive(Default, serde::Serialize, serde::Deserialize)]
struct SessionReq {
    /// The follower that asks, if it leaves.
    #[serde(default)]
    leaves: Option<String>,
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct SessionResp {
    pub session: String,
    /// The node that said it leaves still follows the current epoch. A follower that
    /// has just taken the first rows of an epoch knows it from here alone: the record
    /// says so only before the leader answers the first write.
    #[serde(default)]
    pub(super) counts_on_you: bool,
}

impl FollowerStore {
    /// Each session with the number of its rows here, if this process knows it. It
    /// reads no disk: a node asks this at the end of the time that it has.
    pub fn with_rows(&self, sessions: &[String]) -> Vec<(String, Option<u64>)> {
        let logs = self.logs.lock().unwrap();
        let rows = |session: &String| {
            let state = logs.get(session).map(|log| log.state);
            let rows = state.map(|state| state.end.saturating_sub(state.base));
            (session.clone(), rows)
        };
        sessions.iter().map(rows).collect()
    }

    /// Answer [`SESSION_PATH`].
    pub fn answer_session(&self, body: &[u8]) -> anyhow::Result<SessionResp> {
        let asked: SessionReq = serde_json::from_slice(body)?;
        let session = self.session().context("this node runs no session")?;
        let mut counts_on_you = false;
        if let Some(node) = asked.leaves {
            let shipper = self.shipper.get();
            let shipper = shipper.and_then(|shipper| shipper.lock().unwrap().clone());
            counts_on_you = shipper.is_some_and(|shipper| {
                !shipper.retired.load(Ordering::SeqCst)
                    && shipper.members.iter().any(|member| member.node == node)
            });
            self.leaving.note(node);
        }
        Ok(SessionResp {
            session: session.to_owned(),
            counts_on_you,
        })
    }

    /// Take no rows of any leader from now on, or take them again. A leader that is
    /// refused goes on without this node.
    pub fn follow_nobody(&self, nobody: bool) {
        self.follows_nobody.store(nobody, Ordering::SeqCst);
    }
}

/// Who answers at the address of a leader.
enum Answer {
    Session(SessionResp),
    /// A node of before `SESSION_PATH`. It runs, but it cannot say as which
    /// session.
    Unnamed,
    /// Nobody, a stranger, or a process that still recovers its predecessor and
    /// so is a later session.
    Nobody,
}

/// Whether followers can hold acknowledged writes that the bucket lacks.
pub(super) fn needs_followers(folded: &FoldedRead) -> bool {
    folded.record.state != LogState::Sealed && folded.may_have_fleet_acks
}

impl NodeLogManager {
    /// Until the caller drops the returned future, keep `open` up to date and
    /// recover each of these logs as soon as the lease of its node is over.
    pub async fn keep_last_copies(self: Arc<Self>, store: Arc<FollowerStore>, open: LastCopies) {
        let mut pause = LOOK_AGAIN;
        loop {
            let sessions = (self.last_copies(&store).await)
                .inspect_err(|error| warn!(%error, "cannot look for the logs on this disk"))
                .ok();
            let before = std::mem::replace(&mut *open.lock().unwrap(), sessions.clone());
            pause = match before == sessions {
                true => (pause * 2).min(LOOK_AGAIN_MAX),
                false => LOOK_AGAIN,
            };
            crate::asyncrt::sleep(pause).await;
        }
    }

    /// Recover the logs that need this node, and return when none does.
    pub async fn last_copies_are_safe(self: Arc<Self>, store: Arc<FollowerStore>) {
        let mut pause = LOOK_AGAIN;
        while !matches!(self.last_copies(&store).await, Ok(open) if open.is_empty()) {
            crate::asyncrt::sleep(pause).await;
            pause = (pause * 2).min(LOOK_AGAIN_MAX);
        }
    }

    /// The log of this node stays open although it stops, and the bucket lacks rows
    /// that a follower acknowledged: from now on only the followers have them.
    pub(super) fn report_open_log(&self) {
        let open = self.ownership.own_log().is_some_and(|log| {
            log.may_have_fleet_acks
                && log_from_wire(&log).is_ok_and(|log| log.state != LogState::Sealed)
        });
        let rows = self.ltx.rows_not_tiered();
        if open && rows > 0 && !self.reported_open.swap(true, Ordering::SeqCst) {
            tracing::error!(
                event = "shutdown_leaves_the_last_copy",
                sessions = ?[(&self.session, Some(rows))],
                own = true,
                "this node stops with an open log, and only its followers and its disk have \
                 these rows; acknowledged writes are lost if both go before a node recovers it"
            );
        }
    }

    /// The followed sessions that this node cannot leave yet. An error says that
    /// the disk did not tell.
    pub async fn last_copies(&self, store: &FollowerStore) -> std::io::Result<Vec<String>> {
        let open = futures_util::stream::iter(store.followed_sessions()?)
            .map(|session| async move {
                let needed = self.last_copy(&session).await;
                needed.then_some(session)
            })
            .buffer_unordered(READ_CONCURRENCY)
            .filter_map(|session| async move { session })
            .collect()
            .await;
        Ok(open)
    }

    async fn last_copy(&self, session: &str) -> bool {
        // A record that cannot be read proves nothing. An absent one, or one
        // of a later session, means that this log is complete.
        let folded = match read_record(&self.bucket, session).await {
            Ok(Some(folded)) => folded,
            Ok(None) => return false,
            Err(_) => return true,
        };
        let mut needed = needs_followers(&folded) && folded.record.ensemble.contains(&self.node);
        let lives = folded.wire.expires_ms > crate::ownership_store::now_ms();
        if lives && folded.record.state == LogState::Open {
            // Also when it does not need this node, or it would choose it again.
            let leaves = SessionReq {
                leaves: Some(self.node.clone()),
            };
            if let Answer::Session(answer) = self.ask_for_session(&folded, leaves).await {
                needed |= answer.session == session && answer.counts_on_you;
            }
        }
        // Whether the leader hears it or not, the log needs this disk until the
        // record or the end of the lease says otherwise.
        needed && (lives || !self.recovered(session, &folded).await)
    }

    /// The sessions that are dead, or whose leader does not answer, with an open
    /// log that a live node other than this one still follows.
    pub(super) async fn dead_logs(&self, live: &BTreeSet<String>) -> Vec<DeadLog> {
        let unreadable = |what: &str, error: anyhow::Error| DeadLog {
            session: format!("{what} (unreadable: {error})"),
            recoverable: false,
        };
        let mut listed = match Listed::read(&self.bucket, |node, _| node != self.node).await {
            Ok(listed) => listed,
            Err(error) => return vec![unreadable("nodes/", error)],
        };
        let dead_log = async |Seen { node, lease, .. }: Seen| {
            // A record that cannot be read can be the one of a dead log. The
            // caller asks again, and its deadline bounds that.
            let folded = match lease {
                Ok(Lease::Old(_)) => return None,
                Ok(Lease::Other(wire, token)) => folded_read(*wire, token),
                Err(error) => Err(error),
            };
            let folded = match folded {
                Ok(folded) => folded?,
                Err(error) => return Some(unreadable(&node, error)),
            };
            let followed = |member: &String| *member != self.node && live.contains(member);
            if !needs_followers(&folded) || !folded.record.ensemble.iter().any(followed) {
                return None;
            }
            let session = format!("{node}/{}", folded.wire.generation);
            if self.leader_lives(&session, &folded).await {
                return None;
            }
            let recoverable = folded.wire.expires_ms <= crate::ownership_store::now_ms();
            Some(DeadLog {
                session,
                recoverable,
            })
        };
        // A look that is given up has read a part, and the next one goes on from there.
        let (old_leases, mut dead) = (&self.ownership.old_leases, Vec::new());
        while let Some(seen) = old_leases.next(&self.bucket, &mut listed).await {
            let mut logs = futures_util::stream::iter(seen)
                .map(&dead_log)
                .buffer_unordered(READ_CONCURRENCY);
            while let Some(log) = logs.next().await {
                dead.extend(log);
            }
        }
        dead
    }

    /// Whether the leader of `session` lives now.
    ///
    /// A process that was restarted answers for its node, but it is another
    /// session, and its boot needs the followers of this one. This node takes the
    /// word of one that cannot name its session.
    ///
    /// Each look decides anew. A renewal that this node saw once says nothing
    /// about a leader that was killed since, and its lease stays live for long.
    async fn leader_lives(&self, session: &str, folded: &FoldedRead) -> bool {
        let expires_ms = folded.wire.expires_ms;
        // A leader without a lease acknowledges nothing and fences itself.
        if expires_ms <= crate::ownership_store::now_ms() {
            return false;
        }
        let silence = self.unanswered.0.lock().unwrap().get(session).copied();
        let answers = match self.ask_for_session(folded, SessionReq::default()).await {
            Answer::Session(answer) => answer.session == session,
            Answer::Unnamed => true,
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
        (self.unanswered.0.lock().unwrap()).insert(session.to_string(), after);
        silence.is_some_and(|before| before < expires_ms)
    }

    async fn ask_for_session(&self, folded: &FoldedRead, asked: SessionReq) -> Answer {
        let (node, addr) = (&folded.wire.node, &folded.wire.addr);
        let body = serde_json::to_vec(&asked).expect("a question serializes");
        let deadline = Some(LEADER_ANSWER);
        let question = self
            .transport
            .post(node, addr, SESSION_PATH, body, deadline);
        match crate::asyncrt::timeout(LEADER_ANSWER, question).await {
            Ok(Ok(answer)) => match serde_json::from_slice(&answer) {
                Ok(answer) => Answer::Session(answer),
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
