//! A rolling update of pods that keep nothing: the old pod is stopped, and
//! the new one has another node name and an empty disk.
//!
//! This is how celld runs in Kubernetes with an `emptyDir`: the node id is
//! random, so no pod ever continues the log or the files of another. What the
//! old pod held as a follower is gone, its lease only expires, and the log it
//! led, unless it sealed that log itself, waits for a peer to recover it.
//!
//! One pod at a time: the next replacement waits until every pod of the fleet
//! is up, holds its node lease and has opened its readiness gate
//! (`Operator::gated`), and until the new one finds no log of a dead
//! pod that needs another one (`node_log/last_copy.rs`). With `Operator::surge` the new pod is ready before the old one stops.
//! A share of the old pods (`Operator::killed`) dies at once, as a pod whose
//! machine is lost, instead of draining.

use super::shutdown::{Mode, ShutdownWork};
use super::{Item, Machine, Work, World};

/// How often the rollout looks whether the new pod is ready.
const READY_POLL_MS: u64 = 250;

/// The replacement under way.
pub(super) struct Replacement {
    old: usize,
    /// The new pod, once it exists.
    new: Option<usize>,
}

impl World {
    /// Whether a replacement is under way.
    pub(super) fn replacing(&self) -> bool {
        self.replacement.is_some()
    }

    /// Begin the next replacement, if the last one is over and the whole
    /// fleet is ready.
    pub(super) fn replace(&mut self) {
        let serving: Vec<usize> = (0..self.machines.len())
            .filter(|&node| !self.machines[node].retired)
            .collect();
        if self.replacing() || !serving.iter().all(|&node| self.pod_ready(node)) {
            return;
        }
        let Some(&old) = self.replace_rng.pick(&serving) else {
            return;
        };
        self.stats.replaced += 1;
        self.replacement = Some(Replacement { old, new: None });
        if self.config.operator.surge {
            self.add_pod();
        } else {
            self.stop_pod(old);
        }
    }

    /// What a readiness probe sees of a pod.
    pub(super) fn pod_ready(&self, node: usize) -> bool {
        let m = &self.machines[node];
        (m.proc.as_ref()).is_some_and(|p| {
            p.shutdown.is_none()
                && p.paused_until.is_none()
                && p.state.node_authoritative()
                && self.gate_open(node)
        })
    }

    /// Schedule a pod with a new name and an empty disk.
    fn add_pod(&mut self) {
        let node = self.machines.len();
        let skew = self.config.faults.max_skew_ms;
        let offset = self.replace_rng.range(0, 2 * skew) as i64 - skew as i64;
        self.machines.push(Machine::new(node, offset));
        self.replacement.as_mut().expect("a replacement").new = Some(node);
        let (lo, hi) = self.config.operator.pod_start_ms;
        let start = self.replace_rng.range(lo, hi);
        self.note(|| format!("pod n{node} is new, with an empty disk"));
        self.disturbed_until(self.t + start + self.config.ttl_ms);
        self.after(start, Item::Restart { node });
        self.after(start + READY_POLL_MS, Item::Rollout);
    }

    fn stop_pod(&mut self, node: usize) {
        self.machines[node].leaving = true;
        let killed = self.config.operator.killed;
        if killed > 0.0 && self.replace_rng.chance(killed) {
            self.note(|| format!("pod n{node} is lost"));
            // Its peers take its cells over once its lease has expired.
            self.disturbed_until(self.t + 2 * self.config.ttl_ms);
            self.crash(node, true);
        } else if self.asks_first() {
            self.note(|| format!("pod n{node} is asked to leave"));
            let work = Work::Shutdown(ShutdownWork::Begin(Mode::Leave));
            self.work(node, 0, work);
        } else {
            self.note(|| format!("pod n{node} is told to stop"));
            let work = Work::Shutdown(ShutdownWork::Begin(Mode::Drain));
            self.work(node, 0, work);
        }
    }

    /// The process of a pod that was told to stop has ended, whatever ended
    /// it: nothing of the pod is left.
    pub(super) fn pod_gone(&mut self, node: usize) {
        let m = &mut self.machines[node];
        m.retired = true;
        m.disk = Default::default();
        self.note(|| format!("pod n{node} is gone with its disk"));
        match self.replacement.as_ref().map(|r| r.new) {
            Some(None) => self.add_pod(),
            // The new one was ready before this one stopped.
            Some(Some(_)) => self.replacement = None,
            None => {}
        }
    }

    /// Is the new pod ready?
    pub(super) fn rollout(&mut self) {
        let Some(&Replacement { old, new }) = self.replacement.as_ref() else {
            return;
        };
        let new = new.expect("the poll starts with the pod");
        if !self.pod_ready(new) || !self.followers_free(new) {
            self.after(READY_POLL_MS, Item::Rollout);
        } else if self.machines[old].retired {
            self.replacement = None;
        } else if self.pod_ready(old) {
            self.stop_pod(old);
        } else {
            // The old pod is down or paused by a fault: wait for it.
            self.after(READY_POLL_MS, Item::Rollout);
        }
    }
}
