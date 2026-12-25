//! What goes wrong, and the supervisor that puts it right.
//!
//! Each kind of fault arrives at its own rate per simulated minute across
//! the fleet, drawn from the fault stream, and only until `chaos_ms`. After
//! that the fleet runs undisturbed, so whatever is still broken then is the
//! system's doing, not the fault's. Only a clock step outlasts the chaos, as
//! the skew does: a clock stays where a step put it. Bucket call failures
//! are drawn per call in `bucket.rs`; a fixed clock skew per node is drawn
//! in `World::new`.
//! Slow follower disks and memory surges have streams of their own.

use celld_logic::Effect;

use super::bucket::StoreReq;
use super::{mono_ms, Item, World};
use crate::{Faults, Rng};

/// A fault drawn per call (`Faults::start_failures` and the like): its rate,
/// and a stream of its own, so drawing it moves no other decision of a run.
pub(super) struct Chance {
    rate: f64,
    pub(super) rng: Rng,
}

impl Chance {
    fn new(rate: f64, master: &mut Rng) -> Self {
        let rng = master.fork();
        Self { rate, rng }
    }

    /// Whether the fault strikes this call. Only in the chaos window; a
    /// rate of zero draws nothing.
    pub(super) fn fires(&mut self, chaos: bool) -> bool {
        chaos && self.rng.chance(self.rate)
    }
}

/// Every per-call fault of a run.
pub(super) struct Chances {
    /// The second half of a swap fails to start.
    pub(super) start: Chance,
    /// Any other start fails.
    pub(super) cold_start: Chance,
    /// A start is slow.
    pub(super) slow_start: Chance,
    /// A publish fails.
    pub(super) publish: Chance,
    /// Reusing a database on this node's disk fails.
    pub(super) reuse: Chance,
    /// A cleanup cannot read its database.
    pub(super) unreadable: Chance,
}

impl Chances {
    /// Each fault forks its stream from `master` in this order, which a
    /// new one must keep: it goes last.
    pub(super) fn new(faults: &Faults, master: &mut Rng) -> Self {
        Self {
            start: Chance::new(faults.start_failures, master),
            cold_start: Chance::new(faults.cold_start_failures, master),
            slow_start: Chance::new(faults.slow_starts, master),
            publish: Chance::new(faults.publish_failures, master),
            reuse: Chance::new(faults.reuse_failures, master),
            unreadable: Chance::new(faults.unreadable_cleanups, master),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) enum Fault {
    Crash,
    Pause,
    Partition,
    ClockStep,
}

/// How a partitioned node's calls fail.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Partition {
    /// Packets vanish: every call hangs until it times out, and nobody
    /// knows whether it applied. (It did not.)
    Hang,
    /// Connections are refused at once: the call definitely did not apply.
    Refuse,
}

impl World {
    /// How much longer the next step of an activation takes (`Faults::slow_wakes`).
    /// Not after the workload: the probe measures a fleet without faults.
    pub(super) fn slow_wake_ms(&mut self) -> Option<u64> {
        let (rate, max) = {
            let f = &self.config.faults;
            (f.slow_wakes, f.max_slow_wake_ms)
        };
        let on = rate > 0.0 && self.t < self.config.duration_ms;
        (on && self.slow_rng.chance(rate)).then(|| self.slow_rng.range(1, max))
    }

    /// The slow step of an activation reaches the store or the disk.
    pub(super) fn slow_step(&mut self, node: usize, effect: Effect) {
        match effect {
            Effect::ReadOwner { op, cell } => {
                self.store_call(node, StoreReq::ReadOwner { op, cell })
            }
            Effect::Restore { op, cell, spec } => self.restore(node, op, cell, spec),
            other => unreachable!("no step of an activation: {other:?}"),
        }
    }

    /// Whether faults still strike: only until `chaos_ms`.
    pub(super) fn in_chaos(&self) -> bool {
        self.t < self.config.chaos_ms
    }

    pub(super) fn start_faults(&mut self) {
        for fault in [
            Fault::Crash,
            Fault::Pause,
            Fault::Partition,
            Fault::ClockStep,
        ] {
            if self.rate(fault) > 0.0 {
                let gap = self.fault_gap(fault);
                self.after(gap, Item::Fault(fault));
            }
        }
        if self.config.faults.gray_followers > 0.0 {
            let gap = self.gray_gap();
            self.after(gap, Item::Gray);
        }
        if self.config.faults.surges > 0.0 && self.config.memory.is_some() {
            let gap = self.surge_gap();
            self.after(gap, Item::Surge);
        }
    }

    fn surge_gap(&mut self) -> u64 {
        let mean = (60_000.0 / self.config.faults.surges) as u64;
        self.surge_rng.range(1, 2 * mean.max(1))
    }

    /// Memory no cell holds grows on one machine's process for a few
    /// seconds. Its load samples report it until it passes.
    pub(super) fn surge(&mut self) {
        if self.t >= self.config.chaos_ms {
            return;
        }
        let node = self.surge_rng.below(self.machines.len() as u64) as usize;
        let mb = self
            .surge_rng
            .range(20, self.config.faults.max_surge_mb.max(21));
        let duration = self.surge_rng.range(1_000, 5_000);
        let until = self.t + duration;
        if let Some(p) = self.machines[node].proc.as_mut() {
            p.surge = Some((mb << 20, until));
            self.stats.surges += 1;
            self.note(|| format!("n{node}'s memory surges by {mb} MB for {duration} ms"));
            self.disturbed_until(until);
        }
        let gap = self.surge_gap();
        self.after(gap, Item::Surge);
    }

    fn gray_gap(&mut self) -> u64 {
        let mean = (60_000.0 / self.config.faults.gray_followers) as u64;
        self.gray_rng.range(1, 2 * mean.max(1))
    }

    /// A machine's follower disk turns slow for a while. Its process keeps
    /// running and answering; only what it fsyncs for a leader waits.
    pub(super) fn gray(&mut self) {
        if self.t >= self.config.chaos_ms {
            return;
        }
        let node = self.gray_rng.below(self.machines.len() as u64) as usize;
        let max = self.config.faults.max_gray_ms.max(100);
        let duration = self.gray_rng.range(100, max);
        let latency = self.config.faults.gray_latency_ms;
        self.machines[node].gray = Some((self.t + duration, latency));
        self.note(|| {
            format!("n{node}'s follower disk slows by up to {latency} ms for {duration} ms")
        });
        self.disturbed_until(self.t + duration);
        let gap = self.gray_gap();
        self.after(gap, Item::Gray);
    }

    /// How long until this machine's follower disk has written what it is
    /// given now: behind every write it already took, and, while it is
    /// slow, up to its latency more.
    pub(super) fn gray_delay(&mut self, node: usize) -> u64 {
        let slow = match self.machines[node].gray {
            Some((until, latency)) if self.t < until => self.disk_rng.range(latency / 2, latency),
            _ => 0,
        };
        let m = &mut self.machines[node];
        m.disk_free = m.disk_free.max(self.t + slow);
        m.disk_free - self.t
    }

    fn rate(&self, fault: Fault) -> f64 {
        let faults = &self.config.faults;
        match fault {
            Fault::Crash => faults.crashes,
            Fault::Pause => faults.pauses,
            Fault::Partition => faults.partitions,
            Fault::ClockStep => faults.clock_steps,
        }
    }

    /// Time to the next fault of this kind: uniform around the mean its
    /// rate sets.
    fn fault_gap(&mut self, fault: Fault) -> u64 {
        let mean = (60_000.0 / self.rate(fault)) as u64;
        self.fault_rng.range(1, 2 * mean.max(1))
    }

    pub(super) fn fault(&mut self, fault: Fault) {
        if self.t >= self.config.chaos_ms {
            return;
        }
        // A crash also hits a boot waiting on its predecessor's log.
        let up: Vec<usize> = (0..self.machines.len())
            .filter(|&node| {
                let m = &self.machines[node];
                m.up() || (matches!(fault, Fault::Crash) && m.booting)
            })
            .collect();
        if let Some(&node) = self.fault_rng.pick(&up) {
            match fault {
                Fault::Crash => {
                    let wipe = self.fault_rng.chance(self.config.faults.wipe_probability);
                    self.stats.crashes += 1;
                    self.crash(node, wipe);
                }
                Fault::Pause => self.pause(node),
                Fault::Partition => self.partition(node),
                Fault::ClockStep => {
                    let max = self.config.faults.max_clock_step_ms;
                    let step = self.fault_rng.range(0, 2 * max) as i64 - max as i64;
                    // The machine's clock: a restart does not undo it.
                    self.machines[node].wall_offset_ms += step;
                    self.note(|| format!("n{node}'s wall clock steps by {step} ms"));
                }
            }
        }
        let gap = self.fault_gap(fault);
        self.after(gap, Item::Fault(fault));
    }

    /// Freeze the process. Its work waits until it resumes; on a suspend
    /// its monotonic clock waits too.
    fn pause(&mut self, node: usize) {
        if self.machines[node].proc_mut().paused_until.is_some() {
            return;
        }
        let duration = self
            .fault_rng
            .range(10, self.config.faults.max_pause_ms.max(10));
        let suspend = self
            .fault_rng
            .chance(self.config.faults.suspend_probability);
        let t = self.t;
        let m = &mut self.machines[node];
        let inc = m.inc;
        let p = m.proc_mut();
        p.paused_until = Some(t + duration);
        p.suspended_at = suspend.then_some(t);
        self.stats.pauses += 1;
        let kind = if suspend { "suspend" } else { "pause" };
        self.note(|| format!("{kind} n{node}#{inc} for {duration} ms"));
        self.disturbed_until(self.t + duration);
        self.after(duration, Item::Resume { node, inc });
    }

    pub(super) fn resume(&mut self, node: usize, inc: u64) {
        let (t, mutation) = (self.t, self.config.mutation);
        let m = &mut self.machines[node];
        let Some(p) = m.proc.as_mut().filter(|_| m.inc == inc) else {
            return;
        };
        p.paused_until = None;
        p.woke_at = Some(t);
        if let Some(at) = p.suspended_at.take() {
            // The monotonic clock did not count the time it was suspended.
            p.mono_base -= mono_ms(mutation, t) - mono_ms(mutation, at);
            let who = self.who(node);
            self.checker.clock_stood(&who, at, t);
        }
        self.note(|| format!("resume n{node}#{inc}"));
    }

    /// Cut the node off from the bucket and from its peers for a while.
    fn partition(&mut self, node: usize) {
        if self.machines[node].partition.is_some() {
            return;
        }
        let mode = if self.fault_rng.chance(0.5) {
            Partition::Hang
        } else {
            Partition::Refuse
        };
        let id = self.next_partition;
        self.next_partition += 1;
        self.machines[node].partition = Some((id, mode));
        let max = self.config.faults.max_partition_ms.max(100);
        let duration = self.fault_rng.range(100, max);
        self.stats.partitions += 1;
        self.note(|| format!("partition n{node} ({mode:?}) for {duration} ms"));
        self.disturbed_until(self.t + duration);
        self.after(
            duration,
            Item::Heal {
                node,
                partition: id,
            },
        );
    }

    pub(super) fn heal(&mut self, node: usize, partition: u64) {
        if self.machines[node]
            .partition
            .is_some_and(|(id, _)| id == partition)
        {
            self.machines[node].partition = None;
            self.note(|| format!("heal n{node}"));
        }
    }

    /// The supervisor restarts a dead process after one to three lease
    /// lifetimes. Waiting at least one means the dead process's lease has
    /// expired by the time the new one starts, as with a real restart that
    /// takes a while. A preserved process's replacement starts at once.
    ///
    /// `by_fault`: a fault of the run ended the process, also when it ends only after
    /// the chaos.
    pub(super) fn schedule_restart(&mut self, node: usize, by_fault: bool) {
        let ttl = self.config.ttl_ms;
        let delay = if self.machines[node].reload.is_some() {
            // A planned replacement is already waiting to start.
            self.op_rng.range(10, 300)
        } else {
            self.fault_rng.range(ttl, 3 * ttl)
        };
        if self.t < self.config.chaos_ms || by_fault {
            // A restart after the chaos is the system's own business, but
            // one a fault caused is part of the fault.
            self.disturbed_until(self.t + delay);
        }
        self.after(delay, Item::Restart { node });
    }
}
