//! The end of a run: does the fleet still work once the faults are gone?
//!
//! Safety checks run all along. They pass trivially for a fleet that
//! refuses everything, so a run ends with two liveness phases:
//!
//! 1. **Probe.** The workload stops, every fault has healed and every
//!    restart it caused has happened, and every cell must take a write
//!    within `PROBE_WINDOW_MS`. A process that slept through the end of its lease
//!    can halt after the probe began. Its restart is part of the pause, and what is not
//!    served yet has the whole window again from there. While parts of large uploads get
//!    further, it also goes on: a cell can wait for the place of another, and that one
//!    for its upload. `MOST_UPLOADS` in a row are the most it waits for.
//! 2. **Audit.** Every machine retires: its process dies and never comes
//!    back, so nothing on its disk can help. One fresh node joins and must
//!    serve every cell, restoring it from the bucket alone.
//!    It can only take a cell over once its old owner's lease has expired,
//!    so its window is a few lease lifetimes longer. Each of those restores
//!    is also checked for lost writes, like any other.
//!
//! A phase is a set of goals: one per cell, retried until it is served or
//! its deadline passes. A goal that is never served is a violation.

use super::bucket::STORE_TIMEOUT_MS;
use super::node_log::CLAIM_TTL_MS;
use super::replicator::PART_MS;
use super::{Item, Machine, Time, World};

/// How long every cell has to take a write once the probe starts.
pub(super) const PROBE_WINDOW_MS: u64 = 30_000;
/// How many of the longest uploads, one after the other, the probe waits for beyond
/// its window. A fleet that uploads for ever and serves nobody fails all the same.
const MOST_UPLOADS: u64 = 3;
/// How long after the last part the next upload, or the answer, must come: a part of
/// its own, and as long for the restore and the retry between them.
const STILL_MS: u64 = 2 * PART_MS;

/// One thing the fleet must manage before a deadline.
pub(super) struct Goal {
    phase: &'static str,
    cell: String,
    write: bool,
    /// The one node to send to, or `None` for any node that is up.
    ingress: Option<usize>,
    deadline: Time,
    served: bool,
    /// The last attempt failed at the deadline, and none follows.
    given_up: bool,
}

impl World {
    /// The probe comes once the workload ends; each phase schedules the
    /// next when it begins.
    pub(super) fn start_liveness(&mut self) {
        self.after(self.config.duration_ms, Item::Probe);
    }

    /// A fault, or the restart that follows it, still disturbs the fleet
    /// until `until`: the probe must not start before then.
    pub(super) fn disturbed_until(&mut self, until: Time) {
        self.quiet_from = self.quiet_from.max(until);
    }

    /// Whether nothing a fault started can still be under way: the faults,
    /// the restarts they caused, and a bucket call lost before the chaos
    /// ended, which its caller waits out for a whole timeout. The watched
    /// properties that need a quiet fleet judge only after this.
    pub(super) fn settled(&self) -> bool {
        self.t >= self.settled_from()
    }

    /// The instant `settled` turns true, as far as the faults so far tell.
    pub(super) fn settled_from(&self) -> Time {
        self.quiet_from.max(self.config.chaos_ms + STORE_TIMEOUT_MS)
    }

    /// A pod that died while it recovered the log of another leaves a claim
    /// that goes stale first, and its successor then counts the whole silence
    /// of the followers that are gone. The two bounds follow one another.
    fn probe_window(&self) -> u64 {
        let recovery = match self.config.fleet && self.config.operator.replacements > 0.0 {
            true => CLAIM_TTL_MS + 2 * self.member_grace_ms(),
            false => 0,
        };
        PROBE_WINDOW_MS + recovery + self.longest_packing_ms()
    }

    fn audit_window(&self) -> u64 {
        // The fresh node waits out the grace of every follower that is gone.
        4 * self.config.ttl_ms + CLAIM_TTL_MS + self.member_grace_ms() + PROBE_WINDOW_MS
    }

    /// The audit has begun: the old fleet is dead.
    pub(super) fn auditing(&self) -> bool {
        self.goals.iter().any(|goal| goal.phase == "audit")
    }

    pub(super) fn probe(&mut self) {
        if self.t < self.quiet_from {
            // A late pause, partition or restart is still under way. What
            // the fleet does before it ends is the fault's doing.
            self.after(self.quiet_from - self.t, Item::Probe);
            return;
        }
        self.note(|| "probe: every cell must take a write".into());
        let window = self.probe_window();
        self.probe_from = self.t;
        let deadline = self.t + window;
        for cell in 0..self.config.cells {
            self.add_goal("probe", cell, true, None, deadline);
        }
        self.after(window, Item::Audit);
    }

    /// When the probe ends, as far as the run tells now. Only a goal or an alarm that
    /// is still open gives it more time.
    fn probe_ends(&self) -> Time {
        let window = self.probe_window();
        let due = self.probe_from + window;
        let open = self.goals.iter().any(|goal| !goal.served) || !self.alarms_late().is_empty();
        if !open {
            return due;
        }
        let due = due.max(self.quiet_from + window);
        let most = due + MOST_UPLOADS * self.longest_upload_ms();
        due.max(self.upload_moved_at + STILL_MS).min(most)
    }

    /// The goals that are still open have until `deadline`.
    fn go_on(&mut self, deadline: Time) {
        self.note(|| format!("probe: goes on until {deadline}"));
        self.stats.longer_probes += 1;
        for goal in 0..self.goals.len() {
            self.goals[goal].deadline = deadline;
            if std::mem::take(&mut self.goals[goal].given_up) {
                self.after(0, Item::GoalSend { goal });
            }
        }
        self.after(deadline - self.t, Item::Audit);
    }

    pub(super) fn audit(&mut self) {
        let ends = self.probe_ends();
        if self.t < ends {
            return self.go_on(ends);
        }
        // The probe is over: every alarm due well before now has fired.
        self.judge_alarms(false);
        self.judge_unanswered();
        self.note(|| "audit: the fleet dies; a fresh node restores every cell".into());
        let node = self.machines.len();
        let deadline = self.t + self.audit_window();
        for cell in 0..self.config.cells {
            self.add_goal("audit", cell, false, Some(node), deadline);
        }
        self.replacement = None;
        for node in 0..self.machines.len() {
            self.machines[node].retired = true;
            self.crash(node, false);
        }
        self.machines.push(Machine::new(node, 0));
        self.restart(node);
        self.after(self.audit_window(), Item::End);
    }

    fn add_goal(
        &mut self,
        phase: &'static str,
        cell: usize,
        write: bool,
        ingress: Option<usize>,
        deadline: Time,
    ) {
        let goal = self.goals.len();
        self.goals.push(Goal {
            phase,
            cell: format!("c{cell}"),
            write,
            ingress,
            deadline,
            served: false,
            given_up: false,
        });
        let delay = self.work_rng.range(1, 100);
        self.after(delay, Item::GoalSend { goal });
    }

    /// One attempt at a goal.
    pub(super) fn goal_send(&mut self, goal: usize) {
        let g = &self.goals[goal];
        if g.served {
            return;
        }
        let (cell, write, ingress) = (g.cell.clone(), g.write, g.ingress);
        let ingress = match ingress {
            Some(node) => self.machines[node].up().then_some(node),
            None => self.pick_ingress(),
        };
        self.send(cell, write, ingress, Some(goal));
    }

    /// An attempt at a goal finished. A failed one is tried again, a little
    /// later, until the deadline.
    pub(super) fn goal_settled(&mut self, goal: usize, served: bool) {
        let g = &mut self.goals[goal];
        if served {
            g.served = true;
        } else if self.t < g.deadline {
            let delay = self.work_rng.range(200, 500);
            self.after(delay, Item::GoalSend { goal });
        } else {
            g.given_up = true;
        }
    }

    /// Every goal that was never served is a violation.
    pub(super) fn judge_goals(&mut self) {
        for g in &self.goals {
            if !g.served {
                self.checker.unserved(g.deadline, g.phase, &g.cell);
            }
        }
    }
}
