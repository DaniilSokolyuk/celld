//! What the actor and the isolates of a node make wait.
//!
//! The core hears nothing at once. Everything reaches it through the mailbox of the
//! actor, in order, and the actor can be busy ([`Stalls`]). And an isolate runs one turn
//! at a time for all its cells: a long one ([`SimConfig::long_turns`]) holds up the
//! handlers, the alarms, the starts and the stops of its neighbours.
//!
//! The code of an instance can outlive its stop: a promise of another object resumes it.
//! The host knows such code by the serial of its instance and drops what it starts
//! (`instances.rs`). The epoch would not tell, because a cell can start again at the same
//! one. A call of it that the core lets go is a `dead-call`.

use std::collections::{BTreeMap, VecDeque};

use celld_logic::isolate::HeapId;
use celld_logic::{Epoch, Event, OpId, Phase, RequestId};

use super::gates::Gate;
use super::{Pending, Time, Work, World};
use crate::checks::Reveal;
use crate::{Mutation, WriteId};

/// How long a turn has run when an eviction no longer waits for it, and how often the
/// eviction looks (`turn_unless_busy`).
const LONG_TURN_MS: u64 = 1_000;
const TURN_LOOK_MS: u64 = 100;

/// Work that goes on after the answer of an event.
pub(super) struct Task {
    pub(super) cell: String,
    pub(super) epoch: Epoch,
    pub(super) began: Time,
    /// The database as its instance last saw it, once that has stopped.
    dead: Option<(Time, Vec<WriteId>)>,
}

/// What waits in one process.
#[derive(Default)]
pub(super) struct Turns {
    /// Until when the actor is busy, and what has come meanwhile.
    stalled_until: Time,
    mailbox: VecDeque<Event>,
    /// From when and until when a long turn holds each heap.
    busy: BTreeMap<HeapId, (Time, Time)>,
    /// The stops of evictions that the shell is about to refuse.
    refused: BTreeMap<OpId, (String, Epoch)>,
    pub(super) tasks: BTreeMap<u64, Task>,
}

impl World {
    /// Whether the actor of `node` is busy: `event` then waits in its mailbox.
    pub(super) fn waits_in_mailbox(&mut self, node: usize, event: Event) -> Option<Event> {
        let t = self.t;
        let p = self.machines[node].proc_mut();
        if t >= p.turns.stalled_until && p.turns.mailbox.is_empty() {
            return Some(event);
        }
        p.turns.mailbox.push_back(event);
        self.stats.mailbox_waits += 1;
        None
    }

    fn stall_gap(&mut self) -> u64 {
        let mean = (60_000.0 / self.config.stalls) as u64;
        self.turn_rng.range(1, 2 * mean.max(1))
    }

    pub(super) fn start_stalls(&mut self) {
        if self.config.stalls > 0.0 {
            let gap = self.stall_gap();
            self.after(gap, super::Item::Stall);
        }
    }

    /// The actor of a process is busy for a while.
    pub(super) fn stall(&mut self) {
        if self.t >= self.config.duration_ms {
            return;
        }
        let node = self.turn_rng.below(self.machines.len() as u64) as usize;
        let busy = self.turn_rng.range(10, self.config.max_stall_ms.max(10));
        let until = self.t + busy;
        if let Some(p) = self.machines[node].proc.as_mut() {
            if p.paused_until.is_none() && p.turns.mailbox.is_empty() {
                p.turns.stalled_until = until;
                self.work(node, busy, Work::Mailbox);
            }
        }
        let gap = self.stall_gap();
        self.after(gap, super::Item::Stall);
    }

    /// The actor reads what has come, in order.
    pub(super) fn read_mailbox(&mut self, node: usize) {
        if self.config.mutation == Some(Mutation::MailboxLost) {
            self.machines[node].proc_mut().turns.mailbox.clear();
        }
        while let Some(p) = self.machines[node].proc.as_mut() {
            let Some(event) = p.turns.mailbox.pop_front() else {
                return;
            };
            self.drive_now(node, event);
        }
    }

    /// Whether `request` still lies in the mailbox, so that the core cannot know of it.
    pub(super) fn unread(&self, node: usize, request: RequestId) -> bool {
        let mail = &self.machines[node].proc().turns.mailbox;
        mail.iter().any(|event| {
            matches!(event, Event::RequestAt { request: r, .. }
                | Event::CapacityRequestAt { request: r, .. }
                | Event::WebSocketRequestAt { request: r, .. } if *r == request)
        })
    }

    /// `cell` is reset while the opening of a socket of it lies in the mailbox. The host
    /// closes that socket too, and says so.
    pub(super) fn close_unread_sockets(&mut self, node: usize, cell: &str) {
        let mail = &mut self.machines[node].proc_mut().turns.mailbox;
        let opened = mail.iter().filter_map(|event| match event {
            Event::WebSocketOpened {
                cell: of,
                websocket,
                ..
            } if of == cell => Some(*websocket),
            _ => None,
        });
        let opened: Vec<_> = opened.collect();
        mail.extend(opened.into_iter().map(|websocket| Event::WebSocketClosed {
            cell: cell.to_string(),
            websocket,
        }));
    }

    /// How long the isolate of `cell` is still busy with a turn of a neighbour.
    pub(super) fn turn_wait(&self, node: usize, cell: &str) -> u64 {
        if self.config.long_turns == 0.0 {
            return 0;
        }
        let p = self.machines[node].proc();
        let until = (p.isolates.heap_of(cell)).and_then(|heap| p.turns.busy.get(&heap));
        until.map_or(0, |(_, until)| until.saturating_sub(self.t))
    }

    /// When the last long turn in the isolate of `cell` ended or will end.
    pub(super) fn turn_until(&self, node: usize, cell: &str) -> Time {
        let p = self.machines[node].proc();
        let turn = (p.isolates.heap_of(cell)).and_then(|heap| p.turns.busy.get(&heap));
        turn.map_or(0, |(_, until)| *until)
    }

    /// Whether an eviction of `cell` meets a turn that has run for long, before its proof.
    pub(super) fn in_long_turn(&self, node: usize, cell: &str) -> bool {
        if self.config.mutation == Some(Mutation::StopWaitsForTurn) {
            return false;
        }
        let p = self.machines[node].proc();
        let turn = (p.isolates.heap_of(cell)).and_then(|heap| p.turns.busy.get(&heap));
        turn.is_some_and(|(began, until)| (began + LONG_TURN_MS..*until).contains(&self.t))
    }

    /// `turn_unless_busy` in `crates/celld/pool.rs`: whether the stop of an eviction is
    /// refused, because a neighbour is in a long turn. Until the refusal the cell is left as
    /// it is.
    pub(super) fn refuse_stop(&mut self, node: usize, op: OpId, cell: &str, epoch: Epoch) -> bool {
        if self.config.mutation == Some(Mutation::StopWaitsForTurn) {
            return false;
        }
        let p = self.machines[node].proc_mut();
        let turn = (p.isolates.heap_of(cell)).and_then(|heap| p.turns.busy.get(&heap));
        let Some(&(began, until)) = turn else {
            return false;
        };
        let at = (began + LONG_TURN_MS).max(self.t) + TURN_LOOK_MS;
        if until <= at {
            return false;
        }
        p.published.remove(cell);
        p.turns.refused.insert(op, (cell.to_string(), epoch));
        self.stats.stops_refused += 1;
        self.deliver(node, at - self.t, Event::IsolateBusy { op });
        true
    }

    /// The core has heard of the refusal. The shell publishes the cell again, unless a
    /// fence has overtaken the stop.
    pub(super) fn stop_refused(&mut self, node: usize, op: OpId) {
        let p = self.machines[node].proc_mut();
        let Some((cell, epoch)) = p.turns.refused.remove(&op) else {
            return;
        };
        if matches!(p.state.phase(&cell), Some(Phase::Resident { .. })) {
            p.published.insert(cell, epoch);
        }
    }

    /// Whether a handler of `cell` runs one long turn from now on, and for how long.
    pub(super) fn long_turn(&mut self, node: usize, cell: &str) -> Option<u64> {
        let chance = self.config.long_turns;
        if self.t >= self.config.duration_ms || !self.turn_rng.chance(chance) {
            return None;
        }
        let run = self.turn_rng.range(500, self.config.max_turn_ms);
        let until = self.t + run;
        let p = self.machines[node].proc_mut();
        let heap = p.isolates.heap_of(cell)?;
        p.turns.busy.insert(heap, (self.t, until));
        self.stats.long_turns += 1;
        Some(run)
    }

    /// The stop of `cell` begins only after the turn that runs, and an eviction also
    /// waits for the container of the cell.
    pub(super) fn stop_wait(&mut self, node: usize, cell: &str, evict: bool) -> u64 {
        let turn = self.turn_wait(node, cell);
        self.stats.stops_behind_a_turn += u64::from(turn > 0);
        let chance = self.config.slow_containers;
        let slow = evict && self.t < self.config.duration_ms && self.turn_rng.chance(chance);
        let container = match slow {
            true => self.turn_rng.range(100, self.config.max_container_ms),
            false => 0,
        };
        turn + container
    }

    /// An event of `cell` has answered, and may leave work behind
    /// (`SimConfig::long_tasks`). The core hears how long that keeps the cell.
    pub(super) fn leave_task(&mut self, node: usize, cell: &str, epoch: Epoch) {
        let chance = self.config.long_tasks;
        if self.t >= self.config.duration_ms || !self.task_rng.chance(chance) {
            return;
        }
        self.stats.long_tasks += 1;
        let run = self.task_rng.range(100, self.config.max_task_ms);
        let id = self.next_task;
        self.next_task += 1;
        let task = Task {
            cell: cell.to_string(),
            epoch,
            began: self.t,
            dead: None,
        };
        self.machines[node].proc_mut().turns.tasks.insert(id, task);
        self.work(node, run, Work::TaskDone { task: id });
        if self.config.mutation != Some(Mutation::BackgroundUnreported) {
            let until = self.mono(node) + self.config.pending_hold_ms;
            self.report_task(node, cell, id, Some(until));
        }
    }

    fn report_task(&mut self, node: usize, cell: &str, event: u64, until: Option<u64>) {
        let cell = cell.to_string();
        let event = Event::BackgroundWork {
            cell,
            event,
            until_mono_ms: until,
        };
        self.deliver(node, 0, event);
    }

    /// Work that an event left behind ends, with a last write if its instance still
    /// runs. The host refuses whatever that of an instance that is gone wants.
    pub(super) fn task_done(&mut self, node: usize, id: u64) {
        let Some(task) = self.machines[node].proc_mut().turns.tasks.remove(&id) else {
            return;
        };
        let Task {
            cell, epoch, dead, ..
        } = task;
        match dead {
            None => {
                self.commit_write(node, &cell, epoch);
                self.touch(node, &cell);
            }
            Some((since, seen)) => {
                self.stats.dead_calls += 1;
                let calls = [Mutation::DeadCodeCalls, Mutation::DeadCallWithoutEpoch];
                if self.config.mutation.is_some_and(|m| calls.contains(&m)) {
                    self.dead_call(node, &cell, epoch, since, seen);
                }
            }
        }
        self.report_task(node, &cell, id, None);
    }

    /// The runtime of `cell` ends. The work that it left behind does not.
    pub(super) fn orphan_tasks(&mut self, node: usize, cell: &str) {
        let t = self.t;
        let epochs: Vec<Epoch> = (self.machines[node].proc().turns.tasks.values())
            .filter(|task| task.cell == cell && task.dead.is_none())
            .map(|task| task.epoch)
            .collect();
        for epoch in epochs {
            let seen = self.seen(node, cell, epoch).unwrap_or_default().to_vec();
            let tasks = &mut self.machines[node].proc_mut().turns.tasks;
            let of = |task: &&mut Task| task.cell == cell && task.epoch == epoch;
            for task in tasks.values_mut().filter(of) {
                task.dead.get_or_insert_with(|| (t, seen.clone()));
            }
        }
    }

    /// Code of an instance that stopped at `since` calls a third party with what it knew.
    fn dead_call(
        &mut self,
        node: usize,
        cell: &str,
        epoch: Epoch,
        since: Time,
        seen: Vec<WriteId>,
    ) {
        let position = seen.len() as u64;
        let reveal = Reveal {
            cell: cell.to_string(),
            epoch,
            committed: None,
            seen,
            sent_at: since,
        };
        let gate = Gate::of_dead_code(reveal, (position > 0).then_some(position), self.t);
        let request = self.pend(node, Pending::Gate(gate));
        let event = Event::GateRequestAt {
            request,
            cell: cell.to_string(),
            now_mono_ms: 0,
        };
        self.drive(node, event);
    }

    /// The work that keeps `cell` from falling asleep now, for a report: what its last
    /// instance left behind and what is younger than the limit.
    pub(super) fn held_by_task(&self, node: usize, cell: &str) -> Option<String> {
        let hold = self.config.pending_hold_ms;
        let tasks = &self.machines[node].proc().turns.tasks;
        let young = |task: &Task| task.dead.is_none() && self.t < task.began + hold;
        (tasks.iter())
            .find(|(_, task)| task.cell == cell && young(task))
            .map(|(id, task)| format!("work {id} from {} ran on it after the answer", task.began))
    }

    /// A request that streams its body, or runs for long, ends.
    pub(super) fn body_done(&mut self, node: usize, request: RequestId) {
        if let Some((cell, _)) = self.machines[node].proc_mut().bodies.remove(&request) {
            self.activity_done(node, request, &cell);
            if self.machines[node].up() {
                self.used(node, &cell, "a request");
            }
        }
    }
}
