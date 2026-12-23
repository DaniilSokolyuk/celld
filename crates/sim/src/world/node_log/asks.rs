//! How long the followers of a dead session were silent while a node asked
//! them (`FollowerAsks` in `node_log.rs`).
//!
//! Recovery gives up on a follower only after its lease has been over for the
//! grace, and after this node itself has found it silent for as long: the sum
//! of the intervals between two asks in a row, each counted as five seconds at
//! most. A pass that fails before it asks breaks the interval, and so does the
//! wait behind the claim of another node. What a node knows about the log of
//! its own predecessor is on its disk and outlives the process.
//!
//! Not modelled: the end of a boot that counts no silence for six lease
//! lifetimes. Here it tries for ever.

use std::collections::BTreeMap;

use super::super::{shutdown, Work, World};
use super::recovery::{Runner, Waiter};
use super::LogWork;

/// The pause before a silent follower is asked again (`FOLLOWER_ASK_PAUSE`).
pub(super) const ASK_PAUSE_MS: u64 = 2_000;
/// The most that one interval counts (`FOLLOWER_ASK_GAP_MS`).
const ASK_GAP_MS: u64 = 5_000;

#[derive(Default)]
pub(in crate::world) struct Asks {
    silent_ms: BTreeMap<usize, u64>,
    last: BTreeMap<usize, u64>,
    /// The maintenance loop will ask again.
    scheduled: bool,
}

impl World {
    /// A pass begins: the interval of every follower ends, unless the pass
    /// gets to the end of the asking.
    pub(super) fn break_asks(&mut self, by: usize, session: &str) -> BTreeMap<usize, u64> {
        (self.asks.get_mut(&(by, session.to_string())))
            .map(|asks| std::mem::take(&mut asks.last))
            .unwrap_or_default()
    }

    /// Ask every follower of `session`. Returns the silent ones that `by`
    /// stops waiting for.
    pub(super) fn ask_followers(
        &mut self,
        by: usize,
        owner: &str,
        session: &str,
        before: BTreeMap<usize, u64>,
    ) -> Vec<usize> {
        let (t, now, grace) = (self.t, self.wall(by), self.member_grace_ms());
        let dead_expired_ms = (self.store.read_lease(owner)).map_or(0, |lease| lease.expires_ms);
        let absent_is_gone = dead_expired_ms + grace < now;
        let mut asks = (self.asks.remove(&(by, session.to_string()))).unwrap_or_default();
        let mut gone = Vec::new();
        for member in self.session(session).ensemble.clone() {
            let m = &self.machines[member];
            let live = (self.store.read_lease(&m.name)).is_some_and(|l| l.expires_ms > now);
            if live || m.serves_follower_disk() {
                asks.silent_ms.remove(&member);
                continue;
            }
            let gap = before.get(&member).map_or(0, |at| (t - at).min(ASK_GAP_MS));
            let silent = asks.silent_ms.entry(member).or_default();
            *silent += gap;
            asks.last.insert(member, t);
            if *silent >= grace && self.past_grace(by, member, absent_is_gone) {
                gone.push(member);
            }
        }
        self.asks.insert((by, session.to_string()), asks);
        gone
    }

    /// Whether the last pass of `by` found a follower silent whose grace is not
    /// over.
    pub(super) fn counting(&self, by: usize, session: &str, gone: &[usize]) -> bool {
        (self.asks.get(&(by, session.to_string())))
            .is_some_and(|asks| asks.last.keys().any(|member| !gone.contains(member)))
    }

    /// The pass left a silent follower: a running process asks again. A boot
    /// does so by its own retries.
    pub(super) fn schedule_ask(&mut self, by: usize, owner: &str, session: &str) {
        let asks = self.asks.entry((by, session.to_string())).or_default();
        if !self.machines[by].up() || asks.last.is_empty() || asks.scheduled {
            return;
        }
        asks.scheduled = true;
        let (owner, session) = (owner.to_string(), session.to_string());
        let work = Work::Log(LogWork::AskAgain { owner, session });
        self.work(by, ASK_PAUSE_MS, work);
    }

    pub(super) fn ask_again(&mut self, node: usize, owner: String, session: String) {
        let Some(asks) = self.asks.get_mut(&(node, session.clone())) else {
            return;
        };
        asks.scheduled = false;
        let current = (self.store.read_lease(&owner)).is_some_and(|l| l.generation == session);
        if current {
            let runner = Runner::Process(self.machines[node].inc);
            let waiter = Waiter {
                op: None,
                answer_ms: None,
            };
            self.recover(node, runner, &owner, waiter);
            self.schedule_ask(node, &owner, &session);
        }
    }

    /// The process on `node` ended. Only the silence about its own
    /// predecessor is on the disk.
    pub(in crate::world) fn forget_asks(&mut self, node: usize, wiped: bool) {
        let own = shutdown::generations_of(node);
        self.asks.retain(|(by, session), asks| {
            if *by != node {
                return true;
            }
            asks.last.clear();
            asks.scheduled = false;
            !wiped && session.starts_with(&own)
        });
    }
}
