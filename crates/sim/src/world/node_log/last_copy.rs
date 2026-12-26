//! The last copy of a dead session's log (`last_copy.rs` in `crates/celld`).
//!
//! A follower that stops first recovers every open log that it follows and
//! whose leader is dead, and a new pod is not ready while such a log needs
//! another live node. Production learns that a leader is dead from the end of its
//! lease or from a request; here the world knows it at once.
//!
//! It tells the leaders that live that it leaves, and waits until their record goes
//! on without it. The world has no epoch that goes on with it while the bucket takes
//! nothing (`resume_blocked_epoch`): then its deadline ends the wait.

use celld_logic::log_tier::LogState;

use super::super::{Work, World};
use super::recovery::{Runner, Waiter};
use super::{Activation, LogWork, Posture};
use crate::Mutation;

/// For how long a leader believes a follower that said that it leaves (`LEAVES_MS`).
const LEAVES_MS: u64 = 5_000;

impl World {
    /// The nodes with an open log that may have fleet acks, whose session has
    /// no process any more, and that `follower` accepts a follower of.
    fn dead_logs(&self, follower: impl Fn(usize) -> bool) -> Vec<String> {
        if self.config.mutation == Some(Mutation::LeaveLastCopy) {
            return Vec::new();
        }
        (self.sessions.iter())
            .filter(|(_, entry)| entry.proved && entry.ensemble.iter().any(|&m| follower(m)))
            .filter(|(_, entry)| {
                let m = &self.machines[entry.node];
                m.inc != entry.inc || !m.up()
            })
            .filter_map(|(session, entry)| {
                let name = &self.machines[entry.node].name;
                let lease = self.store.read_lease(name)?;
                let open = lease.generation == *session
                    && matches!(lease.log_state, Some(LogState::Open | LogState::Recovering));
                open.then(|| name.clone())
            })
            .collect()
    }

    /// Whether `node`, which has drained, may exit: no dead session needs its
    /// disk. It recovers those that do.
    pub(in crate::world) fn last_copies_kept(&mut self, node: usize) -> bool {
        let dead = self.dead_logs(|member| member == node);
        // It tells also those that do not need it, or they would choose it again.
        let live = self.live_leaders(node);
        for &(leader, _) in &live {
            let work = Work::Log(LogWork::Leaves { follower: node });
            self.peer_send(node, leader, None, work);
        }
        self.recover_dead(node, dead) && !live.iter().any(|&(_, needs)| needs)
    }

    /// The nodes that live and whose log `node` holds, and whether their record still
    /// needs it.
    fn live_leaders(&self, node: usize) -> Vec<(usize, bool)> {
        if self.config.mutation == Some(Mutation::LeaveLiveLeader) {
            return Vec::new();
        }
        (self.sessions.iter())
            .filter(|(session, _)| self.machines[node].disk.log.joined.contains_key(*session))
            .filter(|(session, entry)| {
                let m = &self.machines[entry.node];
                let lease = self.store.read_lease(&m.name);
                m.inc == entry.inc
                    && m.up()
                    && lease.is_some_and(|lease| {
                        lease.generation == **session && lease.log_state == Some(LogState::Open)
                    })
            })
            .map(|(_, entry)| {
                // The leader knows it before its record says so (`counts_on_you`).
                let log = self.machines[entry.node].proc().log.as_ref();
                let counts = log.is_some_and(|log| {
                    log.posture == Posture::Shipping || !matches!(log.activation, Activation::Idle)
                });
                let needs = (entry.proved || counts) && entry.ensemble.contains(&node);
                (entry.node, needs)
            })
            .collect()
    }

    pub(super) fn hear_leaving(&mut self, node: usize, follower: usize) {
        let t = self.t;
        if let Some(log) = self.machines[node].proc_mut().log.as_mut() {
            log.leaving.insert(follower, t);
        }
    }

    /// Whether `follower` told the leader `node` that it leaves.
    pub(super) fn leaves(&self, node: usize, follower: usize) -> bool {
        let log = self.machines[node].proc().log.as_ref();
        let at = log.and_then(|log| log.leaving.get(&follower));
        at.is_some_and(|at| self.t - at < LEAVES_MS)
    }

    pub(super) fn a_member_leaves(&self, node: usize) -> bool {
        let log = self.machines[node].proc().log.as_ref();
        log.is_some_and(|log| {
            let members = &self.session(&log.session).ensemble;
            members.iter().any(|&member| self.leaves(node, member))
        })
    }

    /// Whether the readiness of the new pod `node` may tell the rollout to
    /// stop another one.
    pub(in crate::world) fn followers_free(&mut self, node: usize) -> bool {
        let dead = self.dead_logs(|member| member != node && self.machines[member].up());
        self.recover_dead(node, dead)
    }

    fn recover_dead(&mut self, node: usize, dead: Vec<String>) -> bool {
        let now = self.wall(node);
        for owner in &dead {
            let over = (self.store.read_lease(owner)).is_some_and(|l| l.expires_ms <= now);
            if over {
                let runner = Runner::Process(self.machines[node].inc);
                let waiter = Waiter {
                    op: None,
                    answer_ms: None,
                };
                self.recover(node, runner, owner, waiter);
            }
        }
        dead.is_empty()
    }
}
