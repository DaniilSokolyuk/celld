//! What happens to a node besides its requests and its faults: an operator
//! evicting a cell by hand, deploying a new version or shutting a node
//! down, and the parts of the node outside the core that talk to it
//! unprompted, such as the log tier nudging its lease and the balancer
//! giving cells away.
//!
//! Each act arrives at its own rate per simulated minute across the fleet,
//! on a random node that is up, while clients are sending.

use celld_logic::{Event, EvictError, EvictSuccess, EvictionAdmission, RequestId};

use super::clients::CLIENTS_STOP_BEFORE_END_MS;
use super::judges::DEPLOY_SLACK_MS;
use super::shutdown::{Mode, ShutdownWork};
use super::{Item, Pending, Work, World};

/// How long after the shutdown began the operator takes it back at the latest.
const STAY_WITHIN_MS: u64 = 6_000;
/// How long after an eviction the write that releases the record may take.
const RELEASE_MS: u64 = 100;

#[derive(Clone, Copy, Debug)]
pub(super) enum Act {
    /// `POST /evict/<cell>` on one node: `Message::Evict` in `actor.rs`.
    Evict,
    /// `Message::NudgeNodeLease`: renew the lease now.
    Nudge,
    /// A graceful shutdown (`SIGTERM`): drain, exit, and be restarted.
    Drain,
    /// A planned replacement on the same machine: preserve, exit, and
    /// reload in place.
    Preserve,
    /// `Message::Rebalance`: give a few idle cells to emptier peers.
    Rebalance,
    /// A new application version: the node adopts a new generation
    /// (`Message::GenerationChanged`).
    Deploy,
    /// A rolling update replaces a pod (`replace.rs`).
    Replace,
}

/// An act reaching the process it was aimed at.
pub(super) enum OperatorWork {
    /// An operator's eviction reaches the core.
    Evict { cell: String, release: bool },
    /// The log tier asks the core to renew its lease now.
    Nudge,
    /// The balancer asks the core to give some idle cells away.
    Rebalance { cells: usize },
    /// The node adopts a new application generation.
    Deploy { max_age_ms: u64 },
    /// The record write of a releasing eviction should have landed.
    ReleaseDue { cell: String, epoch: u64 },
    /// A deploy's forced moves should all be done.
    DeployDue { generation: u64, max_age_ms: u64 },
}

impl World {
    pub(super) fn operator_work(&mut self, node: usize, work: OperatorWork) {
        match work {
            // A preserving actor ignores the balancer, and refuses evictions.
            OperatorWork::Rebalance { .. } | OperatorWork::Evict { .. }
                if self.preserving(node) => {}
            // The balancer runs only once the node is ready, and not while
            // it drains (`main.rs`).
            OperatorWork::Rebalance { .. } if !self.may_rebalance(node) => {}
            OperatorWork::Evict { cell, release } => self.evict(node, cell, release),
            OperatorWork::Nudge => {
                let event = Event::NudgeNodeLease {
                    now_ms: 0,
                    now_mono_ms: 0,
                };
                self.drive(node, event)
            }
            OperatorWork::Rebalance { cells } => self.drive(node, Event::Rebalance { cells }),
            OperatorWork::Deploy { max_age_ms } => self.deploy(node, max_age_ms),
            OperatorWork::ReleaseDue { cell, epoch } => self.judge_released(node, &cell, epoch),
            OperatorWork::DeployDue {
                generation,
                max_age_ms,
            } => self.judge_deploy(node, generation, max_age_ms),
        }
    }

    pub(super) fn start_operator(&mut self) {
        for act in [
            Act::Evict,
            Act::Nudge,
            Act::Drain,
            Act::Preserve,
            Act::Rebalance,
            Act::Deploy,
            Act::Replace,
        ] {
            if self.act_rate(act) > 0.0 {
                let gap = self.act_gap(act);
                self.after(gap, Item::Operator(act));
            }
        }
    }

    fn act_rate(&self, act: Act) -> f64 {
        let operator = &self.config.operator;
        match act {
            Act::Evict => operator.evictions,
            Act::Nudge => operator.nudges,
            Act::Drain => operator.drains,
            Act::Preserve => operator.preserves,
            Act::Rebalance => operator.rebalances,
            Act::Deploy => operator.deploys,
            Act::Replace => operator.replacements,
        }
    }

    fn act_gap(&mut self, act: Act) -> u64 {
        let mean = (60_000.0 / self.act_rate(act)) as u64;
        self.op_rng.range(1, 2 * mean.max(1))
    }

    pub(super) fn operator(&mut self, act: Act) {
        if self.t + CLIENTS_STOP_BEFORE_END_MS >= self.config.duration_ms {
            return;
        }
        if matches!(act, Act::Replace) {
            self.replace();
            let gap = self.act_gap(act);
            self.after(gap, Item::Operator(act));
            return;
        }
        let up: Vec<usize> = (0..self.machines.len())
            .filter(|&node| self.machines[node].up())
            .collect();
        if matches!(act, Act::Evict) && self.config.operator.finds_the_cell {
            self.evict_where_it_is(&up);
        } else if let Some(&node) = self.op_rng.pick(&up) {
            let work = match act {
                Act::Evict => {
                    let cell = format!("c{}", self.op_rng.below(self.config.cells as u64));
                    let share = self.config.operator.release;
                    let release = share > 0.0 && self.release_rng.chance(share);
                    Work::Operator(OperatorWork::Evict { cell, release })
                }
                Act::Nudge => Work::Operator(OperatorWork::Nudge),
                Act::Drain => Work::Shutdown(ShutdownWork::Begin(Mode::Drain)),
                Act::Preserve => Work::Shutdown(ShutdownWork::Begin(Mode::Preserve)),
                Act::Rebalance => Work::Operator(OperatorWork::Rebalance {
                    cells: self.op_rng.range(1, 3) as usize,
                }),
                Act::Replace => unreachable!("handled above"),
                Act::Deploy => Work::Operator(OperatorWork::Deploy {
                    max_age_ms: *self.op_rng.pick(&[0, 1_000, 10_000]).unwrap(),
                }),
            };
            let share = self.config.operator.stays;
            if matches!(act, Act::Drain) && share > 0.0 && self.op_rng.chance(share) {
                let after = self.op_rng.range(1, STAY_WITHIN_MS);
                self.work(node, after, Work::Shutdown(ShutdownWork::Stay));
            }
            // Through the process's queue, so a pause holds it back.
            self.work(node, 0, work);
        }
        let gap = self.act_gap(act);
        self.after(gap, Item::Operator(act));
    }

    /// The operator evicts a cell on the node that has it in memory.
    fn evict_where_it_is(&mut self, up: &[usize]) {
        let here = |&node: &usize| {
            let cells = self.machines[node].proc().published.keys();
            cells.map(move |cell| (node, cell.clone()))
        };
        let here: Vec<(usize, String)> = up.iter().flat_map(here).collect();
        let Some((node, cell)) = self.op_rng.pick(&here).cloned() else {
            return;
        };
        let release = self.release_rng.chance(self.config.operator.release);
        let work = OperatorWork::Evict { cell, release };
        self.work(node, 0, Work::Operator(work));
    }

    /// The operator's eviction reaches the core.
    /// With `release`, the record must name no node afterwards.
    pub(super) fn evict(&mut self, node: usize, cell: String, release: bool) {
        self.stats.evictions += 1;
        if release {
            self.stats.releases += 1;
            self.watch_release(node, &cell);
        }
        let request = self.pend(node, Pending::Eviction(cell.clone()));
        let event = Event::EvictRequested {
            request,
            cell,
            release,
            now_mono_ms: 0,
        };
        self.drive(node, event);
    }

    /// An eviction with `release` reaches the core. If the core takes it, the
    /// ownership record must stop naming this node at the epoch it has now.
    fn watch_release(&mut self, node: usize, cell: &str) {
        let name = &self.machines[node].name;
        let Some((owner, epoch)) = self.store.owner(cell) else {
            return;
        };
        if owner == Some(name.as_str()) {
            let p = self.machines[node].proc_mut();
            p.releasing.insert(cell.to_string(), epoch);
        }
    }

    /// An eviction that released is over on this node: the record write is
    /// on its way.
    fn release_due(&mut self, node: usize, cell: &str) {
        let p = self.machines[node].proc_mut();
        if let Some(epoch) = p.releasing.remove(cell) {
            self.let_go.insert(cell.to_string());
            let cell = cell.to_string();
            let work = OperatorWork::ReleaseDue { cell, epoch };
            self.work(node, RELEASE_MS, Work::Operator(work));
        }
    }

    /// Watched: the record that an operator asked to release still names
    /// this node at the same epoch. Only a run without a fault counts: a
    /// failed write keeps the record, and the core may give up on it.
    fn judge_released(&mut self, node: usize, cell: &str, epoch: u64) {
        let name = self.machines[node].name.clone();
        let faultless = self.config.chaos_ms == 0;
        if faultless && self.store.owner(cell) == Some((Some(name.as_str()), epoch)) {
            let who = self.who(node);
            self.checker.release_not_written(self.t, &who, cell, epoch);
        }
    }

    /// The node adopts the next application generation. Resident cells
    /// move to it at their next safe point, or by force after `max_age_ms`.
    pub(super) fn deploy(&mut self, node: usize, max_age_ms: u64) {
        self.stats.deploys += 1;
        let p = self.machines[node].proc_mut();
        p.generation += 1;
        let generation = p.generation;
        let event = Event::GenerationChanged {
            generation,
            now_mono_ms: 0,
            max_age_ms,
            eager_classes: Vec::new(),
        };
        self.drive(node, event);
        // Watched only for a deploy in a quiet fleet: a fault can hold a
        // move back for as long as it lasts.
        if self.settled() {
            let work = OperatorWork::DeployDue {
                generation,
                max_age_ms,
            };
            let slack = DEPLOY_SLACK_MS + self.slow_ms();
            self.work(node, max_age_ms + slack, Work::Operator(work));
        }
    }

    /// The core admitted an eviction, or refused it at once.
    pub(super) fn eviction_admitted(
        &mut self,
        node: usize,
        request: RequestId,
        result: Result<EvictionAdmission, EvictError>,
    ) {
        if result != Ok(EvictionAdmission::Pending) {
            let cell = self.machines[node].proc_mut().take_eviction(request);
            let Some(cell) = cell else {
                return;
            };
            if result.is_ok() {
                self.release_due(node, &cell);
            } else {
                self.machines[node].proc_mut().releasing.remove(&cell);
            }
        }
    }

    /// An admitted eviction is over. One that evicted has stopped the
    /// cell's runtime here.
    pub(super) fn eviction_finished(
        &mut self,
        node: usize,
        request: RequestId,
        result: Result<EvictSuccess, EvictError>,
    ) {
        let p = self.machines[node].proc_mut();
        let Some(cell) = p.take_eviction(request) else {
            return;
        };
        let released = p.releasing.contains_key(&cell);
        let alarm = p.alarms.told.get(&cell).and_then(|(_, at_ms)| *at_ms);
        let kept_until = self.wall(node) + self.config.alarm_resident_ms;
        let near = alarm.is_some_and(|at_ms| at_ms <= kept_until as i64);
        if result.is_ok() {
            self.release_due(node, &cell);
        } else {
            self.machines[node].proc_mut().releasing.remove(&cell);
        }
        if result == Ok(EvictSuccess::Evicted) {
            self.stats.evicted += 1;
            self.stats.near_releases += u64::from(released && near);
            let serving = self.machines[node].proc().published.contains_key(&cell);
            let who = self.who(node);
            self.checker.evicted(self.t, &who, &cell, serving);
        }
    }
}
