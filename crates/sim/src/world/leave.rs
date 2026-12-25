//! A pod that a control plane asks to leave (`main/leave.rs` in `crates/celld`).
//!
//! It takes the steps of a drain and ends with a "yes" instead of its end: every row
//! is in the bucket, no follower is needed, and it follows nobody. Then the control
//! plane takes the machine away with its disk, or tells the process to stop, or
//! forgets it. In the last case the node opens again when the "yes" is over.

use super::shutdown::{Mode, Phase, Shutdown, ShutdownWork};
use super::{Work, World};

/// How long the "yes" is good (`CELLD_LEAVE_HOLD_S`).
const HOLD_MS: u64 = 10_000;
/// When the control plane stops a pod that did not go, at the latest.
const STOP_WITHIN_MS: u64 = 40_000;

impl World {
    pub(super) fn asks_first(&mut self) -> bool {
        let asked = self.config.operator.asked;
        asked > 0.0 && self.replace_rng.chance(asked)
    }

    pub(super) fn has_left(&self, node: usize) -> bool {
        let p = self.machines[node].proc.as_ref();
        let shutdown = p.and_then(|p| p.shutdown);
        shutdown.is_some_and(|shutdown| shutdown.phase == Phase::Left)
    }

    /// The node answers "yes".
    pub(super) fn left(&mut self, node: usize) {
        self.stats.left += 1;
        self.note(|| format!("n{node} can go"));
        let deadline = self.t + HOLD_MS;
        self.machines[node].proc_mut().shutdown = Some(Shutdown {
            phase: Phase::Left,
            deadline,
            asked: true,
        });
        self.disturbed_until(deadline + 3 * self.config.ttl_ms);
        let next = match self.replace_rng.below(4) {
            0 | 1 => ShutdownWork::TakenAway,
            2 => ShutdownWork::Begin(Mode::Drain),
            _ => return,
        };
        let after = self.replace_rng.range(1, HOLD_MS - 1);
        self.work(node, after, Work::Shutdown(next));
    }

    /// Nobody came, or the time ended before the "yes". The node opens again, and the
    /// rollout stops it.
    pub(super) fn leave_over(&mut self, node: usize) {
        if self.has_left(node) {
            self.stats.left_stays += 1;
        }
        self.stay(node);
        if self.machines[node].up() {
            let stop = Work::Shutdown(ShutdownWork::Begin(Mode::Drain));
            let after = self.replace_rng.range(1, STOP_WITHIN_MS);
            self.work(node, after, stop);
        }
    }
}
