//! The properties judged on the fleet's state at a moment: which cells a
//! process serves, what it holds open, what their alarms are. Handing all of
//! that to the checker as it changes would copy the world into it, so each
//! judge here picks out the facts its property needs, and the checker in
//! `checks.rs` decides and records the hit.
//!
//! A judge runs at the moment its property applies: when a process is
//! about to die, a runtime is evicted or stopped, a claim or a clean reload
//! applies, a load sample or a deploy comes due, or the run ends. What the
//! judges remember of a process between those moments is its [`Watch`].

use std::collections::BTreeMap;

use celld_logic::drain;
use celld_logic::{Epoch, Phase, WebSocketKind};

use super::alarms::ALARM_SLACK_MS;
use super::{Pending, Time, World, LOAD_SAMPLE_MS, OPERATION_DEADLINE_MS, WALL_EPOCH_MS};

/// How long a quiet node may stay over its memory ceiling.
const MEMORY_RELIEF_MS: u64 = 10_000;
/// How long a quiet degraded log may go without reopening once it could:
/// ten maintain ticks.
const REOPEN_MS: u64 = 10_000;
/// How long a process may stay unready once the fleet it could join has
/// settled.
const READY_MS: u64 = 10_000;
/// How long after a deploy's `max_age_ms` its forced moves may still take.
pub(super) const DEPLOY_SLACK_MS: u64 = 10_000;
/// How long past the operation deadline an operation may stay open.
const RESOLVE_SLACK_MS: u64 = 5_000;

/// What the judges remember of one process.
#[derive(Default)]
pub(super) struct Watch {
    /// The generation each cell's runtime last started on.
    pub(super) generations: BTreeMap<String, u64>,
    /// When anything last used each cell here.
    pub(super) touched: BTreeMap<String, Time>,
    /// Cells whose alarm has no wake entry that the core knows: its time, and since when.
    pub(super) without_entry: BTreeMap<String, (i64, Time)>,
    /// Since when the core has been shedding without a break.
    pub(super) shedding_since: Option<Time>,
    /// When a sample last found the core shedding.
    pub(super) shed_at: Option<Time>,
    /// When stops that fail or wait for a container last held every place for evictions.
    pub(super) places_slow_at: Time,
    /// A clean stop has failed here (`Mutation::IdleForgotten`).
    pub(super) a_stop_failed: bool,
    /// Since when the process's log could have reopened without a break.
    pub(super) reopen_due_since: Option<Time>,
    /// Since when the process could have become ready without a break.
    pub(super) ready_due_since: Option<Time>,
    /// Since when the process has held no node lease without a break.
    pub(super) unauthoritative_since: Option<Time>,
    /// Cells whose runtime this step stopped, for good: judged once the
    /// step is over, when every socket it closed has closed.
    pub(super) stopped: Vec<String>,
}

impl World {
    /// Record that something used `cell` on `node` just now.
    pub(super) fn touch(&mut self, node: usize, cell: &str) {
        let t = self.t;
        self.machines[node]
            .proc_mut()
            .watch
            .touched
            .insert(cell.to_string(), t);
    }

    /// The core is evicting `cell`: what it leaves behind must be safe to
    /// leave. No transport pins it, and its alarm has a wake entry.
    pub(super) fn judge_eviction(&mut self, node: usize, cell: &str, epoch: Epoch) {
        let who = self.who(node);
        let pinned = self.pinned(node, cell);
        self.checker.evicting(self.t, &who, cell, pinned);
        self.judge_wanted(node, cell, epoch);
    }

    /// The eviction of `cell` closes its database now. Until here the core
    /// could take the cell back for an alarm that it learned of late.
    pub(super) fn judge_evicted(&mut self, node: usize, cell: &str, epoch: Epoch) {
        if self.alarm_uncovered(node, cell, epoch) {
            let who = self.who(node);
            self.checker.evicted_uncovered(self.t, &who, cell);
        }
    }

    /// Watched: the core is releasing `cell`'s owner record. This process
    /// must hold no tail of the cell: a peer that adopts the record restores
    /// from the per-cell layout alone, and only this process folds a tail.
    pub(super) fn judge_release(&mut self, node: usize, cell: &str) {
        let tails: Vec<Epoch> = (self.machines[node].proc().tails.keys())
            .filter(|(c, _)| c == cell)
            .map(|(_, epoch)| *epoch)
            .collect();
        if !tails.is_empty() {
            let who = self.who(node);
            (self.checker).released_with_tail(self.t, &who, cell, &tails);
        }
        // Watched: nor a database of the cell open. A preserving process
        // is exempt, as for `judge_dormant`.
        let p = self.machines[node].proc();
        let open = (p.replicas.keys())
            .find(|(c, _)| c == cell)
            .map(|(_, e)| *e);
        if let Some(open) = open.filter(|_| !self.preserving(node)) {
            let who = self.who(node);
            self.checker.released_open(self.t, &who, cell, open);
        }
    }

    /// Watched: a cell the core holds dormant has no database open here.
    /// Every path to dormant either stops the runtime, which proves and
    /// closes the database, or never opened one; an open one is leaked. A
    /// preserving process is exempt: the restores that its preserve retired
    /// run to the end, and the process exits right after.
    pub(super) fn judge_dormant(&mut self, node: usize) {
        if self.preserving(node) {
            return;
        }
        let p = self.machines[node].proc();
        let open: Vec<(String, Epoch, Epoch)> = (p.replicas.keys())
            .filter_map(|(cell, epoch)| match p.state.phase(cell) {
                Some(Phase::Dormant { epoch: dormant }) => Some((cell.clone(), *epoch, *dormant)),
                _ => None,
            })
            .collect();
        let who = self.who(node);
        for (cell, epoch, dormant) in open {
            (self.checker).dormant_open(self.t, &who, &cell, epoch, dormant);
        }
    }

    /// The process on `node` is about to die: every alarm a client was told
    /// was set must be covered by a wake entry.
    pub(super) fn judge_death(&mut self, node: usize) {
        let who = self.who(node);
        let published: Vec<(String, Epoch)> = self.machines[node]
            .proc()
            .published
            .iter()
            .map(|(cell, epoch)| (cell.clone(), *epoch))
            .collect();
        for (cell, epoch) in published {
            if !self.alarm_uncovered(node, &cell, epoch) {
                continue;
            }
            let content = self.seen(node, &cell, epoch).expect("uncovered: open");
            let last = content
                .iter()
                .rev()
                .find(|w| self.alarm_writes.contains_key(w))
                .copied()
                .expect("uncovered: armed");
            if self.checker.answered(&cell, last) {
                self.checker.died_uncovered(self.t, &who, &cell, last);
            } else if self.checker.handler_proved(&cell, last) {
                let at_ms = self.alarm_writes.get(&last).flatten().expect("armed");
                (self.checker).rearm_undiscoverable(self.t, Some(&who), &cell, last, at_ms);
            }
        }
    }

    /// The step is over: no cell whose runtime it stopped, and that it did
    /// not start again, may keep an outbound socket open here.
    pub(super) fn judge_stopped(&mut self, node: usize) {
        let Some(p) = self.machines[node].proc.as_mut() else {
            return;
        };
        let mut hits = Vec::new();
        for cell in std::mem::take(&mut p.watch.stopped) {
            if p.published.contains_key(&cell) {
                continue;
            }
            for (websocket, socket) in &p.sockets {
                if socket.cell == cell && socket.kind == WebSocketKind::Outbound {
                    hits.push((cell.clone(), *websocket));
                }
            }
        }
        let who = self.who(node);
        for (cell, websocket) in hits {
            self.checker.socket_outlived(self.t, &who, &cell, websocket);
        }
    }

    /// Watched: the bucket changed under `cell`. If the alarm a restore
    /// would load was set by a write whose handler answered its client, or
    /// by an alarm handler's proven re-arm, a wake entry must still be due
    /// by its time.
    pub(super) fn judge_discoverable(&mut self, cell: &str) {
        let Some((epoch, content)) = self.checker.newest_held(cell) else {
            return;
        };
        let Some(at_ms) = self.alarm_of(content, epoch).at_ms() else {
            return;
        };
        let set_by = content
            .iter()
            .rev()
            .find(|w| self.alarm_writes.contains_key(w))
            .copied()
            .expect("armed");
        if self.store.wake_covers(cell, at_ms) {
            return;
        }
        if self.checker.answered(cell, set_by) {
            self.checker
                .alarm_undiscoverable(self.t, cell, set_by, at_ms);
        } else if self.checker.handler_proved(cell, set_by)
            && self.checker.wake_ever_landed(cell, at_ms)
        {
            (self.checker).rearm_undiscoverable(self.t, None, cell, set_by, at_ms);
        }
    }

    /// Watched: the core fires `cell`'s alarm at `epoch` here. The newest
    /// report of the alarm it has taken must hold one, due by this node's
    /// clock. Not the database: a report already on its way when a handler
    /// commits a new alarm is stale by the time the core fires on it, in
    /// production too, and the handler finds nothing due.
    pub(super) fn judge_fire(&mut self, node: usize, cell: &str, epoch: Epoch) {
        let now = self.wall(node) as i64;
        let detail = match self.machines[node].proc().alarms.told.get(cell) {
            None => "it was never told of one".to_string(),
            Some((_, None)) => "the newest report it took holds none".to_string(),
            Some((_, Some(at_ms))) if *at_ms > now => {
                format!(
                    "the newest report it took has it due {} ms later",
                    at_ms - now
                )
            }
            Some(_) => return,
        };
        let who = self.who(node);
        (self.checker).alarm_not_due(self.t, &who, cell, epoch, detail);
    }

    /// Watched: in a quiet fleet, a process that is up holds its node
    /// lease or halts, within two lease periods and a retry or two.
    pub(super) fn judge_zombie(&mut self, node: usize) {
        let (t, allowance) = (self.t, 2 * self.config.ttl_ms + 5_000);
        let settled = self.settled_from();
        let p = self.machines[node].proc_mut();
        if p.state.node_authoritative() || p.halting || p.shutdown.is_some() {
            p.watch.unauthoritative_since = None;
            return;
        }
        let since = *p.watch.unauthoritative_since.get_or_insert(t);
        if t >= settled + allowance && t - since > allowance {
            let who = self.who(node);
            self.checker.zombie(t, &who, t - since);
        }
    }

    /// Watched: in a quiet fleet, every request running here, call held at
    /// the output gate, and alarm handler the core fired is answered
    /// within the operation deadline and some slack. Its clock starts no
    /// sooner than the fleet settled: what a fault held up before is the
    /// fault's doing.
    pub(super) fn judge_resolved(&mut self, node: usize) {
        let t = self.t;
        let from = self.settled_from();
        let p = self.machines[node].proc();
        let mut open: Vec<(String, Time)> = (p.pending.iter())
            .filter_map(|(request, pending)| match pending {
                Pending::Client(req) if req.epoch.is_some() => {
                    Some((format!("request {request:?} to {}", req.cell), req.admitted))
                }
                Pending::Gate(gate) => {
                    let cell = &gate.reveal.cell;
                    Some((format!("call {request:?} from {cell}"), gate.opened))
                }
                _ => None,
            })
            .collect();
        // A long handler counts from the instant it ends by itself.
        let alarms = p.alarms.fired_at.iter();
        open.extend(alarms.map(|(op, at)| {
            let from = p.alarms.long_until.get(op).copied().unwrap_or(*at);
            (format!("alarm handler {op:?}"), from)
        }));
        let who = self.who(node);
        for (what, at) in open {
            let slack = RESOLVE_SLACK_MS + self.slow_ms();
            if t.saturating_sub(at.max(from)) > OPERATION_DEADLINE_MS + slack {
                self.checker.unresolved(t, &who, what, t - at);
            }
        }
    }

    /// Watched: a draining node claims nothing new. Reclaiming a cell the
    /// record named this node for is not new ownership.
    pub(super) fn judge_claim(
        &mut self,
        sender: &str,
        name: &str,
        cell: &str,
        epoch: Epoch,
        prior: Option<String>,
        phase: &str,
    ) {
        if prior.as_deref() != Some(name) {
            let detail = format!("{phase}: epoch {epoch} over {prior:?}");
            self.checker
                .claimed_during_shutdown(self.t, sender, cell, detail);
        }
    }

    /// Watched: a clean reload opens its predecessor's file only while the
    /// owner record still names this node at the file's epoch.
    pub(super) fn judge_resume(&mut self, node: usize, cell: &str, epoch: Epoch) {
        let name = self.machines[node].name.clone();
        let owner = self.store.owner(cell);
        if owner != Some((Some(name.as_str()), epoch)) {
            let who = self.who(node);
            let owner = format!("{owner:?}");
            self.checker.resumed(self.t, &who, cell, epoch, owner);
        }
    }

    /// Every runtime of a cell still served here must have moved to the
    /// deploy's generation, unless a later deploy has superseded it.
    pub(super) fn judge_deploy(&mut self, node: usize, generation: u64, max_age_ms: u64) {
        let p = self.machines[node].proc();
        if p.generation != generation || p.shutdown.is_some() {
            return;
        }
        let stuck: Vec<(String, u64)> = p
            .published
            .keys()
            .filter_map(|cell| {
                let on = p.watch.generations.get(cell).copied().unwrap_or(0);
                (on < generation).then(|| (cell.clone(), on))
            })
            .collect();
        let who = self.who(node);
        for (cell, on) in stuck {
            let detail = format!(
                "on generation {on}, {DEPLOY_SLACK_MS} ms after generation {generation}'s \
                 max age of {max_age_ms} ms"
            );
            self.checker.deploy_stuck(self.t, &who, &cell, detail);
        }
    }

    /// In a quiet fleet the core soon knows of a wake entry for the alarm of each cell
    /// that it runs, whatever became of the first write and of its answer.
    pub(super) fn judge_wake_entries(&mut self, node: usize) {
        let (now, who) = (self.t, self.who(node));
        // One attempt that was lost, the next sample, and one that ends.
        let bound = 2 * OPERATION_DEADLINE_MS + 2 * LOAD_SAMPLE_MS + 2_000 + self.busy_ms();
        // The entry follows the proof of the write that set the alarm.
        let bound = bound + self.longest_upload_ms();
        let quiet = now.saturating_sub(self.settled_from());
        let p = self.machines[node].proc_mut();
        let cells: Vec<String> = p.published.keys().cloned().collect();
        let mut without = std::collections::BTreeMap::new();
        for cell in cells {
            if let Some(at_ms) = p.state.uncovered_alarm(&cell) {
                let since = match p.watch.without_entry.get(&cell) {
                    Some(&(before, since)) if before == at_ms => since,
                    _ => now,
                };
                without.insert(cell, (at_ms, since));
            }
        }
        p.watch.without_entry = without.clone();
        if p.shutdown.is_some() {
            return;
        }
        for (cell, (at_ms, since)) in without {
            let waited = (now - since).min(quiet);
            if waited > bound {
                (self.checker).without_entry(now, &who, &cell, at_ms, waited);
            }
        }
    }

    /// In a quiet fleet, a cell nothing has used for well over
    /// `idle_evict_ms` has been given back. The allowance covers a refused
    /// eviction, which waits out another idle period, and the sampling
    /// period. A cell with work in flight here is not idle: a request
    /// routed to it, or an output of its handler held at the gate. A cell
    /// with a socket open or an alarm soon is excused: the core may keep
    /// either resident.
    ///
    /// Two things that a run can have make a cell wait for its eviction longer: stops of
    /// other cells that fail or wait for a slow container and hold every place, and a long
    /// turn in its own isolate. Its time counts from the end of those that did happen, so a
    /// run without them has no more time, and a place or a cell that is lost has none.
    pub(super) fn judge_idle(&mut self, node: usize) {
        let Some(idle_ms) = self.config.idle_evict_ms else {
            return;
        };
        // The whole allowance must have passed in a quiet fleet: a process
        // that just woke from a pause has had no chance to evict.
        let allowance = 2 * idle_ms + 2 * LOAD_SAMPLE_MS + 2_000 + self.stalled_ms();
        // No cell goes before its last write is in the bucket.
        let allowance = allowance + self.longest_upload_ms();
        // Over its memory ceiling a node walks down at its own pace, which
        // `memory_kept` judges.
        let now = self.t;
        let p = self.machines[node].proc_mut();
        if p.state.shedding() {
            p.watch.shed_at = Some(now);
        }
        if self.places_slow(node) {
            self.machines[node].proc_mut().watch.places_slow_at = now;
        }
        let p = self.machines[node].proc();
        let relieved = p.watch.shed_at.unwrap_or(0);
        let held = self.places_held(node);
        if self.t < self.settled_from().max(relieved) + allowance || p.shutdown.is_some() {
            return;
        }
        // The core weighs an alarm when it samples, up to an allowance ago.
        let far = self.wall(node) as i64 + (self.config.alarm_resident_ms + allowance) as i64;
        let kept: Vec<(String, u64, u64)> = p
            .published
            .iter()
            .filter(|(cell, _)| !p.sockets.values().any(|s| s.cell == **cell))
            .filter(|(cell, _)| !p.bodies.values().any(|(of, _)| of == *cell))
            .filter(|(cell, _)| !p.turns.tasks.values().any(|task| task.cell == **cell))
            .filter(|(cell, _)| {
                !p.pending.values().any(|pending| match pending {
                    Pending::Client(req) => req.cell == **cell && req.epoch.is_some(),
                    Pending::Gate(gate) => gate.reveal.cell == **cell,
                    _ => false,
                })
            })
            .filter(|(cell, epoch)| {
                self.seen(node, cell, **epoch).is_some_and(|content| {
                    match self.alarm_of(content, **epoch).at_ms() {
                        Some(at_ms) => at_ms > far,
                        None => true,
                    }
                })
            })
            .filter_map(|(cell, _)| {
                let touched = p.watch.touched.get(cell).copied().unwrap_or(0);
                // What the stops of one isolate do is no excuse for the cells of the others.
                let behind = match held {
                    true => 0,
                    false => p.watch.places_slow_at,
                };
                let since = touched.max(self.turn_until(node, cell)).max(behind);
                let (idle, unused) = (now.saturating_sub(since), now.saturating_sub(touched));
                (unused > allowance).then(|| (cell.clone(), idle, unused))
            })
            .collect();
        let who = self.who(node);
        for (cell, idle, unused) in kept {
            if idle <= allowance {
                self.checker.idle_waits(now, &who, &cell, unused);
                continue;
            }
            match held {
                true => self.checker.evictions_held(self.t, &who, &cell, idle),
                false => self.checker.idle_kept(self.t, &who, &cell, idle),
            }
        }
    }

    /// Watched: in a quiet fleet, a node that latched on memory pressure
    /// sheds down to its resume line, 80% of the ceiling, and releases the
    /// latch within a few samples. Shedding cuts a tenth of the residents
    /// per sample (`release_target`), and here every cell's memory comes
    /// back when it goes, so 10 s is plenty. A node holding a socket is
    /// excused: a socket can pin its cell resident.
    pub(super) fn judge_memory(&mut self, node: usize) {
        let t = self.t;
        let p = self.machines[node].proc_mut();
        if !p.state.shedding() || !p.sockets.is_empty() {
            p.watch.shedding_since = None;
            return;
        }
        let since = *p.watch.shedding_since.get_or_insert(t);
        let memory = p.memory;
        if t >= self.settled_from() + MEMORY_RELIEF_MS && t - since > MEMORY_RELIEF_MS {
            let who = self.who(node);
            self.checker.memory_kept(t, &who, memory, t - since);
        }
    }

    /// Watched: **one donor at a time.** A process that starts handing
    /// cells off under a claim on the drain token of its own finds no other
    /// process doing the same. One whose lease is over by the clock of the
    /// first has lost its claim, and learns that at its next write.
    pub(super) fn judge_donors(&mut self, node: usize) {
        if !self.donor_under_claim(node) {
            return;
        }
        let now_ms = self.wall(node);
        for other in 0..self.machines.len() {
            if other == node || !self.donor_under_claim(other) {
                continue;
            }
            let lease = self.store.read_lease(&self.machines[other].name);
            if lease.is_some_and(|lease| lease.expires_ms > now_ms) {
                let (me, other) = (self.who(node), self.who(other));
                self.checker.donors_overlap(self.t, &me, &other);
                return;
            }
            self.lose_claim(other);
        }
    }

    /// Watched: in a quiet fleet, a process whose readiness gate has not
    /// opened becomes ready within 10 s of when it could: the bucket's
    /// token and leases show the fleet settled, at the true time and by the
    /// process's own clock alike. A peer short of memory or an ownership
    /// skew holds the gate shut by design, and a clock that misjudges a
    /// lease misjudges it in production too; neither counts.
    pub(super) fn judge_ready(&mut self, node: usize) {
        let t = self.t;
        let settled = self.unready_since(node).is_some_and(|started| {
            let me = &self.machines[node].name;
            let token = self.store.drain_token().map(|(token, _)| token);
            let peers = self.store.capacity_peers();
            let max = self.config.max_activations as u64;
            let at = |now| drain::fleet_status(token, me, now, &peers, max).is_ok();
            t >= started && at(WALL_EPOCH_MS + t) && at(self.wall(node))
        });
        let watch = &mut self.machines[node].proc_mut().watch;
        if !settled {
            watch.ready_due_since = None;
            return;
        }
        let since = *watch.ready_due_since.get_or_insert(t);
        if t >= self.settled_from() + READY_MS && t - since > READY_MS {
            let who = self.who(node);
            self.checker.ready_stuck(t, &who, t - since);
        }
    }

    /// Watched: in a quiet fleet, a degraded log reopens within ten
    /// maintain ticks of when it could: the bucket holds everything it
    /// shipped, and a peer could follow it.
    pub(super) fn judge_reopen(&mut self, node: usize) {
        let (t, due) = (self.t, self.reopen_due(node));
        let watch = &mut self.machines[node].proc_mut().watch;
        if !due {
            watch.reopen_due_since = None;
            return;
        }
        let since = *watch.reopen_due_since.get_or_insert(t);
        if t >= self.settled_from() + REOPEN_MS && t - since > REOPEN_MS {
            let who = self.who(node);
            self.checker.reopen_stuck(t, &who, t - since);
        }
    }

    /// **Every durable alarm fires.** When the probe ends, no cell's newest
    /// durable database may still hold an alarm that came due long before.
    /// When the audit ends, the same is watched.
    pub(super) fn judge_alarms(&mut self, audit: bool) {
        for (cell, late_ms) in self.alarms_late() {
            if audit {
                self.checker.audit_alarm_unfired(self.t, &cell, late_ms);
            } else {
                self.checker.alarm_unfired(self.t, &cell, late_ms);
            }
        }
    }

    /// The cells whose newest durable alarm came due long ago, and how long.
    pub(super) fn alarms_late(&self) -> Vec<(String, i64)> {
        let now = (WALL_EPOCH_MS + self.t) as i64;
        // The next alarm rings when the write of the one before it is proven.
        let slack = (ALARM_SLACK_MS + self.longest_upload_ms()) as i64;
        let cells = (0..self.config.cells).map(|cell| format!("c{cell}"));
        let late = cells.filter_map(|cell| {
            let (epoch, content) = self.checker.newest_held(&cell)?;
            let at_ms = self.alarm_of(content, epoch).at_ms()?;
            (at_ms + slack < now).then_some((cell, now - at_ms))
        });
        late.collect()
    }
}
