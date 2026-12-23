//! The last copy of a dead session's log (`last_copy.rs` in `crates/celld`).
//!
//! A follower that stops first recovers every open log that it follows and
//! whose leader is dead, and a new pod is not ready while such a log needs
//! another live node. Production learns that a leader is dead from its silence
//! and from a request; here the world knows it at once.

use celld_logic::log_tier::LogState;

use super::super::World;
use super::recovery::{Runner, Waiter};
use crate::Mutation;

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
        self.recover_dead(node, dead)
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
