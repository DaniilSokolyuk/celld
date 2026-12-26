//! Objects that sleep: what a run saw of them, and the judges of it.
//!
//! An idle cell leaves memory after `CELLD_IDLE_EVICT_S`, and the next request,
//! alarm or message brings it back. Both take time, and anything can arrive in
//! the middle: this module follows each cell of each process through the two, and
//! counts what came then ([`SleepStats`]). A judge that never saw a request reach
//! a cell on its way out says nothing about it.
//!
//! These judges fail a run, and each has a planted bug:
//!
//! - `evicted-while-waiting`: a cell was stopped for an eviction while a request
//!   waited for it here, or while work of it still ran.
//! - `work-cut-by-sleep`: the idle time took a cell while work after an answer held it.
//! - `request-lost`: a client that still waits got no answer within
//!   [`World::answer_bound`].
//! - `alarm-late`: a durable alarm was not consumed within
//!   [`World::alarm_bound`] of its time.
//! - `wake-loop`: a cell came to memory and left it [`LOOP_ROUNDS`] times in a row
//!   and did nothing in between.
//! - `slept-early`: a load sample evicted a cell that was used within the idle time.
//! - `socket-forgotten`: a cell sleeps, and its core no longer knows a socket that
//!   its client holds.

use std::collections::BTreeSet;

use celld_logic::{Epoch, Event, Phase, Timer, WebSocketKind};

use super::node_log::CLAIM_TTL_MS;
use super::{Pending, Time, World, OPERATION_DEADLINE_MS, WALL_EPOCH_MS};
use crate::Mutation;

/// Rounds of wake and sleep without any work that make a loop. A scan that looks
/// ahead can start a cell once for nothing on each node, and once more on each that
/// takes the waker role.
pub(super) const LOOP_ROUNDS: u32 = 8;
/// How often the judges of the whole fleet look.
const LOOK_MS: u64 = 1_000;

/// What reached a cell while it was on its way out of memory, or into it.
#[derive(Clone, Copy, Debug, Default)]
pub struct Middle {
    pub requests: u64,
    pub sockets: u64,
    pub alarms: u64,
    pub handoffs: u64,
    /// The node began to hand its cells off, or its process ended.
    pub drains: u64,
    pub deaths: u64,
}

/// How cells slept and woke in a run with an idle time. Each cell counts once for
/// each time on its way, whatever number of requests came then.
#[derive(Clone, Copy, Debug, Default)]
pub struct SleepStats {
    /// Evictions that ended, and those for the idle time alone.
    pub sleeps: u64,
    pub idle_sleeps: u64,
    /// Cells that came back after a sleep, and how many needed longer than the idle
    /// time or than a tick of the waker.
    pub wakes: u64,
    pub wakes_past_idle: u64,
    pub wakes_past_tick: u64,
    pub longest_wake_ms: u64,
    pub on_the_way_out: Middle,
    pub on_the_way_in: Middle,
    /// The longest row of rounds without work, the longest that an answer took, and
    /// the latest alarm, both once the fleet was quiet.
    pub longest_loop: u32,
    pub longest_answer_ms: u64,
    pub latest_alarm_ms: u64,
}

impl SleepStats {
    pub fn add(&mut self, o: &SleepStats) {
        self.sleeps += o.sleeps;
        self.idle_sleeps += o.idle_sleeps;
        self.wakes += o.wakes;
        self.wakes_past_idle += o.wakes_past_idle;
        self.wakes_past_tick += o.wakes_past_tick;
        self.longest_wake_ms = self.longest_wake_ms.max(o.longest_wake_ms);
        self.longest_loop = self.longest_loop.max(o.longest_loop);
        self.longest_answer_ms = self.longest_answer_ms.max(o.longest_answer_ms);
        self.latest_alarm_ms = self.latest_alarm_ms.max(o.latest_alarm_ms);
        for (mine, other) in [
            (&mut self.on_the_way_out, &o.on_the_way_out),
            (&mut self.on_the_way_in, &o.on_the_way_in),
        ] {
            mine.requests += other.requests;
            mine.sockets += other.sockets;
            mine.alarms += other.alarms;
            mine.handoffs += other.handoffs;
            mine.drains += other.drains;
            mine.deaths += other.deaths;
        }
    }
}

/// What a core is told that concerns a cell which is not simply in memory.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Arrival {
    Request,
    Socket,
    Alarm,
    Handoff,
    Drain,
    Death,
}

/// The event as this module sees it: what arrives for which cell (`None` is every
/// cell), and whether it is a load sample.
pub(super) struct Told {
    arrival: Option<(Option<String>, Arrival)>,
    sample: bool,
}

impl Told {
    pub(super) fn arrives(&self) -> bool {
        self.arrival.is_some()
    }

    pub(super) fn of(event: &Event) -> Self {
        let one = |cell: &String, arrival| Some((Some(cell.clone()), arrival));
        let arrival = match event {
            Event::RequestAt { cell, .. } | Event::CapacityRequestAt { cell, .. } => {
                one(cell, Arrival::Request)
            }
            Event::WebSocketRequestAt { cell, .. } => one(cell, Arrival::Socket),
            Event::HandoffRequestAt { cell, .. } => one(cell, Arrival::Handoff),
            Event::WakeHintAt { cell, .. }
            | Event::TimerFired {
                timer: Timer::CellAlarm { cell, .. },
                ..
            } => one(cell, Arrival::Alarm),
            Event::ReleaseAll => Some((None, Arrival::Drain)),
            _ => None,
        };
        let sample = matches!(event, Event::LoadSampled { .. });
        Self { arrival, sample }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Where {
    #[default]
    Away,
    /// Since when a core brings it to memory.
    Coming(Time),
    Here,
    Leaving {
        idle: bool,
        /// Only its idle time ends its stay.
        asleep: bool,
    },
}

/// A cell of one process.
#[derive(Default)]
pub(super) struct Spell {
    at: Where,
    /// What has come since it is on its way.
    came: BTreeSet<Arrival>,
    /// It did something since it is in memory.
    worked: bool,
    /// When something last used it, and what.
    used: Option<(Time, &'static str)>,
}

/// Where the phase `to` puts a cell that was at `at`.
fn place(at: Where, to: &str, t: Time, idle: bool, asleep: bool) -> Where {
    match to {
        "resident" | "swapping" => Where::Here,
        "ensuring_durability" => match at {
            Where::Leaving { .. } => at,
            _ => Where::Leaving { idle, asleep },
        },
        // A stop that is no eviction is no sleep.
        "cleaning" if matches!(at, Where::Leaving { .. }) => at,
        // The second half of a swap.
        "starting" | "publishing" if at == Where::Here => at,
        "cleaning" | "inactive" | "dormant" | "adopting" | "remote" | "fenced" => Where::Away,
        _ => match at {
            Where::Coming(_) => at,
            _ => Where::Coming(t),
        },
    }
}

impl World {
    /// A core took an event: follow each cell from the phase it had, `before`.
    pub(super) fn follow_sleep(&mut self, node: usize, told: Told, before: &[&'static str]) {
        let Some(idle_ms) = self.config.idle_evict_ms else {
            return;
        };
        let after = self.phases(node);
        let t = self.t;
        let mut early = Vec::new();
        for (i, (&from, &to)) in before.iter().zip(&after).enumerate() {
            let arrival = (told.arrival.as_ref())
                .filter(|(cell, _)| (cell.as_ref()).is_none_or(|c| *c == self.cell_names[i]))
                .map(|(_, arrival)| *arrival);
            if from == to && arrival.is_none() {
                continue;
            }
            let cell = self.cell_names[i].clone();
            if let Some(arrival) = arrival {
                self.arrived(node, &cell, arrival);
            }
            if from == to {
                continue;
            }
            let p = self.machines[node].proc();
            let used = p.watch.touched.get(&cell).copied().unwrap_or(0);
            let alone = told.sample
                && !p.state.shedding()
                && !before.contains(&"waiting_capacity")
                && !after.contains(&"waiting_capacity");
            let last = (p.sleep.get(&cell)).and_then(|spell| spell.used);
            let sampled = from == "resident" && to == "ensuring_durability" && alone;
            if let Some((at, what)) = last.filter(|(at, _)| sampled && t - at < idle_ms) {
                early.push((cell.clone(), t - at, what));
            }
            let idle = t - used >= idle_ms;
            let spell = (self.machines[node].proc_mut().sleep)
                .entry(cell.clone())
                .or_default();
            let was = spell.at;
            spell.at = place(was, to, t, idle, sampled);
            if spell.at == was {
                continue;
            }
            spell.came.clear();
            let worked = spell.worked;
            match (was, spell.at) {
                (Where::Leaving { idle, .. }, Where::Away | Where::Coming(_)) => {
                    self.slept(node, &cell, idle, worked)
                }
                // Taken back: a request or an alarm wants it.
                (Where::Leaving { .. }, Where::Here) => {}
                (_, Where::Here) => {
                    (spell.worked, spell.used) = (false, None);
                    if let Where::Coming(since) = was {
                        self.woke(&cell, t - since, idle_ms);
                    }
                }
                _ => {}
            }
        }
        for (cell, quiet_ms, what) in early {
            let who = self.who(node);
            self.checker
                .slept_early(t, &who, &cell, what, quiet_ms, idle_ms);
        }
    }

    fn slept(&mut self, node: usize, cell: &str, idle: bool, worked: bool) {
        self.stats.sleep.sleeps += 1;
        self.stats.sleep.idle_sleeps += u64::from(idle);
        let rounds = self.naps.entry(cell.to_string()).or_default();
        *rounds = if worked { 0 } else { *rounds + 1 };
        let rounds = *rounds;
        self.stats.sleep.longest_loop = self.stats.sleep.longest_loop.max(rounds);
        let who = self.who(node);
        if rounds == LOOP_ROUNDS {
            self.checker.wake_loop(self.t, &who, cell, rounds);
        }
        // A handoff closes the sockets of the cell.
        let p = self.machines[node].proc();
        let held = (p.sockets.values())
            .filter(|s| s.cell == cell && s.kind == WebSocketKind::Hibernatable)
            .count();
        let known = p.state.websocket_count(cell);
        let stays = matches!(p.state.phase(cell), Some(Phase::Dormant { .. }));
        if stays && p.shutdown.is_none() && known < held {
            (self.checker).socket_forgotten(self.t, &who, cell, held, known);
        }
    }

    fn woke(&mut self, cell: &str, took_ms: u64, idle_ms: u64) {
        // The first start of a cell is no wake.
        if !self.naps.contains_key(cell) {
            return;
        }
        let sleep = &mut self.stats.sleep;
        sleep.wakes += 1;
        sleep.wakes_past_idle += u64::from(took_ms > idle_ms);
        sleep.wakes_past_tick += u64::from(took_ms > super::waker::WAKE_TICK_MS);
        sleep.longest_wake_ms = sleep.longest_wake_ms.max(took_ms);
    }

    /// `arrival` reached `cell`. It counts if the cell is on its way.
    fn arrived(&mut self, node: usize, cell: &str, arrival: Arrival) {
        let Some(spell) = self.machines[node].proc_mut().sleep.get_mut(cell) else {
            return;
        };
        let sleep = &mut self.stats.sleep;
        let middle = match spell.at {
            Where::Coming(_) => &mut sleep.on_the_way_in,
            Where::Leaving { .. } => &mut sleep.on_the_way_out,
            Where::Away | Where::Here => return,
        };
        if spell.came.insert(arrival) {
            *match arrival {
                Arrival::Request => &mut middle.requests,
                Arrival::Socket => &mut middle.sockets,
                Arrival::Alarm => &mut middle.alarms,
                Arrival::Handoff => &mut middle.handoffs,
                Arrival::Drain => &mut middle.drains,
                Arrival::Death => &mut middle.deaths,
            } += 1;
        }
    }

    /// The process on `node` is about to end.
    pub(super) fn died_on_the_way(&mut self, node: usize) {
        if self.config.idle_evict_ms.is_some() && !self.auditing() {
            for cell in self.cell_names.clone() {
                self.arrived(node, &cell, Arrival::Death);
            }
        }
    }

    /// `what` used `cell` here just now.
    pub(super) fn used(&mut self, node: usize, cell: &str, what: &'static str) {
        let t = self.t;
        if let Some(spell) = self.machines[node].proc_mut().sleep.get_mut(cell) {
            // The end of a request can come after that of its runtime.
            if spell.at == Where::Here {
                spell.used = Some((t, what));
            }
        }
    }

    /// The runtime of `cell` got something to do.
    pub(super) fn worked(&mut self, node: usize, cell: &str) {
        if let Some(spell) = self.machines[node].proc_mut().sleep.get_mut(cell) {
            spell.worked = true;
        }
        // Work that began before the core was heard of the end of its event.
        self.naps.entry(cell.to_string()).and_modify(|n| *n = 0);
    }

    /// Whether the core of `node` has begun to evict `cell`.
    pub(super) fn leaving(&self, node: usize, cell: &str) -> bool {
        (self.machines[node].proc().sleep.get(cell))
            .is_some_and(|spell| matches!(spell.at, Where::Leaving { .. }))
    }

    /// Whether `cell` sleeps on `node`: it has a record or an alarm here and no
    /// runtime.
    pub(super) fn sleeps(&self, node: usize, cell: &str) -> bool {
        (self.machines[node].proc().sleep.get(cell)).is_some_and(|spell| spell.at == Where::Away)
    }

    /// Whether a planted bug keeps the alarm of `cell` from the core of `node`.
    pub(super) fn alarm_lost(&self, node: usize, cell: &str) -> bool {
        match self.config.mutation {
            Some(Mutation::SleepingAlarmLost) => self.sleeps(node, cell),
            Some(Mutation::ReleasedAlarmLost) => self.let_go.contains(cell),
            _ => false,
        }
    }

    /// The core stops the runtime of `cell` for an eviction. A drain keeps the
    /// requests for the successor, and cuts what still runs at its end.
    pub(super) fn judge_wanted(&mut self, node: usize, cell: &str, epoch: Epoch) {
        let p = self.machines[node].proc();
        // Requests for a cell on an old generation can wait for the end of its runtime.
        // An eviction that makes room for another cell ends it as well, and the core
        // then starts the cell for them on the new one. `request-lost` judges that.
        let old = (p.watch.generations.get(cell)).is_some_and(|on| *on < p.generation);
        if p.shutdown.is_some() || old {
            return;
        }
        let mut wants = (p.pending.iter()).filter_map(|(request, pending)| match pending {
            Pending::Client(req)
                if req.cell == cell && req.epoch.is_none() && !self.unread(node, *request) =>
            {
                Some(format!("request {request} waited for it"))
            }
            // One of an earlier runtime has failed with it, and will hear so at its end.
            Pending::Client(req)
                if req.cell == cell && req.epoch == Some(epoch) && req.needs_cell() =>
            {
                Some(format!("request {request} ran on it"))
            }
            _ => None,
        });
        let body = (p.bodies.iter())
            .find(|(_, (of, _))| of == cell)
            .map(|(request, _)| format!("request {request} streamed its answer from it"));
        let what = wants.next().or(body).or_else(|| p.alarms.runs_on(cell));
        let asleep = (p.sleep.get(cell))
            .is_some_and(|spell| matches!(spell.at, Where::Leaving { asleep: true, .. }));
        let cut = self.held_by_task(node, cell).filter(|_| asleep);
        let who = self.who(node);
        if let Some(what) = what {
            (self.checker).evicted_while_waiting(self.t, &who, cell, &what);
        }
        if let Some(what) = cut {
            (self.checker).work_cut_by_sleep(self.t, &who, cell, &what);
        }
    }

    /// The time that the slow steps of one activation can add
    /// (`Faults::slow_wakes`): the owner read, the restore and the start. The core
    /// ends the first and the last at the operation deadline.
    pub(super) fn slow_ms(&self) -> u64 {
        let (c, f) = (&self.config, &self.config.faults);
        let of = |chance: f64, ms: u64| if chance > 0.0 { ms } else { 0 };
        // A cell can meet a long turn as it leaves, as it comes back and in its handler.
        3 * (of(f.slow_wakes, f.max_slow_wake_ms) + of(c.long_turns, c.max_turn_ms))
            + 2 * of(c.long_handlers, c.max_handler_ms)
            + 2 * of(c.slow_containers, c.max_container_ms)
            + 2 * of(c.stalls, c.max_stall_ms)
            // A bounded stop ends one attempt after its deadline, at the latest.
            + 2 * of(c.failing_stops, OPERATION_DEADLINE_MS)
            // What a cell reveals can wait for a large write of it that is packed.
            + self.longest_packing_ms()
    }

    /// How long an idle cell can wait for the actor, and for the turn of a neighbour.
    pub(super) fn busy_ms(&self) -> u64 {
        self.stalled_ms() + self.long_turn_ms()
    }

    /// How long an idle cell can wait for the actor.
    pub(super) fn stalled_ms(&self) -> u64 {
        match self.config.stalls > 0.0 {
            true => 2 * self.config.max_stall_ms,
            false => 0,
        }
    }

    pub(super) fn long_turn_ms(&self) -> u64 {
        match self.config.long_turns > 0.0 {
            true => self.config.max_turn_ms,
            false => 0,
        }
    }

    /// The log of a dead node that a takeover has to recover first.
    fn recovery_ms(&self) -> u64 {
        match self.config.fleet {
            true => CLAIM_TTL_MS + 2 * self.member_grace_ms(),
            false => 0,
        }
    }

    /// How long a client can wait for an answer of any kind in a quiet fleet: the
    /// ingress looks for the owner for one operation deadline, the owner needs an
    /// activation that can wait for a place for as long, and the output gate has one
    /// more.
    pub(super) fn answer_bound(&self) -> u64 {
        3 * OPERATION_DEADLINE_MS + self.slow_ms() + self.recovery_ms()
    }

    /// How late an alarm can be consumed in a quiet fleet: the lease of a dead owner
    /// has to end, a scan has to find the entry, and the cell needs an activation that
    /// can fail once, which waits a minute (`FAILED_START_ALARM_MS`) only after faults.
    pub(super) fn alarm_bound(&self) -> u64 {
        2 * self.config.ttl_ms + 2 * OPERATION_DEADLINE_MS + self.slow_ms() + self.recovery_ms()
    }

    /// The probe is over, which had no other traffic: no client of the workload may
    /// still wait, also in a fleet that had too few places.
    pub(super) fn judge_unanswered(&mut self) {
        let left: Vec<(u64, String, u64)> = (self.waiting_clients())
            .filter(|(_, _, sent)| *sent < self.config.duration_ms)
            .map(|(op, cell, sent)| (op, cell.to_string(), self.t - sent))
            .collect();
        for (op, cell, waited) in left {
            let bound = self.t - self.config.duration_ms;
            self.checker.request_lost(self.t, op, &cell, waited, bound);
        }
    }

    /// Once a second: is a client or an alarm forgotten? Only a quiet fleet is
    /// judged, and time counts from the moment it is one.
    pub(super) fn judge_forgotten(&mut self) {
        let from = self.settled_from();
        if self.t < self.next_look || self.auditing() || self.t < from {
            return;
        }
        self.next_look = self.t + LOOK_MS;
        // A cell without a place on its node waits for as long as the others need theirs.
        let bounds = match self.config.max_resident >= self.config.cells {
            true => (self.answer_bound(), self.alarm_bound()),
            false => (u64::MAX, u64::MAX),
        };
        let bound = bounds.0;
        let late: Vec<(u64, String, u64)> = (self.waiting_clients())
            .map(|(op, cell, sent)| (op, cell.to_string(), self.t - sent.max(from)))
            .collect();
        for (op, cell, waited) in late {
            let longest = &mut self.stats.sleep.longest_answer_ms;
            *longest = (*longest).max(waited);
            if waited > bound {
                self.checker.request_lost(self.t, op, &cell, waited, bound);
            }
        }
        let bound = bounds.1;
        for cell in self.cell_names.clone() {
            let Some((epoch, content)) = self.checker.newest_held(&cell) else {
                continue;
            };
            let Some(at_ms) = self.alarm_of(content, epoch).at_ms() else {
                continue;
            };
            let due = (at_ms - WALL_EPOCH_MS as i64).max(from as i64) as u64;
            let late = self.t.saturating_sub(due);
            let latest = &mut self.stats.sleep.latest_alarm_ms;
            *latest = (*latest).max(late);
            if late > bound {
                self.checker.alarm_late(self.t, &cell, at_ms, late, bound);
            }
        }
    }
}
