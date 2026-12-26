//! The shell: carry out each effect a core returns, as `Actor::execute` in
//! `crates/celld/actor.rs` does. Requests to the bucket go through its
//! client (`bucket.rs`).

use std::collections::VecDeque;

use celld_logic::{Effect, Event, Failure, HaltReason, StopCause, Timer};

use super::alarms::observed;
use super::bucket::{Fate, StoreReq, STORE_TIMEOUT_MS};
use super::node_log::LogWork;
use super::shutdown;
use super::{Pending, Work, World};
use crate::store::Load;
use crate::Mutation;

/// Which armed timer a new arm replaces. This follows `TimerSlot` in
/// `crates/celld/actor.rs`: the lease timers coalesce, and the rest are
/// keyed so that arming one never disarms another.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Slot {
    Renew,
    Fence,
    Alarm(String),
    Deadline(u64),
    Queued(String, u64),
    Recovery(String, u64),
    Handlers(u64),
}

impl Slot {
    fn of(timer: &Timer) -> Self {
        match timer {
            Timer::NodeLeaseRenew { .. } => Slot::Renew,
            Timer::NodeLeaseFence { .. } => Slot::Fence,
            Timer::CellAlarm { cell, .. } => Slot::Alarm(cell.clone()),
            Timer::OperationDeadline { op } => Slot::Deadline(*op),
            Timer::QueuedActivation { cell, generation } => Slot::Queued(cell.clone(), *generation),
            Timer::OwnerLogRecoveryRetry { cell, generation } => {
                Slot::Recovery(cell.clone(), *generation)
            }
            Timer::DrainHandlers { until_mono_ms } => Slot::Handlers(*until_mono_ms),
        }
    }
}

impl World {
    /// Carry out one effect. It either finishes now (its event goes on
    /// `immediate`, as in `Actor::drive`) or starts work whose completion
    /// is scheduled on the agenda.
    pub(super) fn execute(&mut self, node: usize, effect: Effect, immediate: &mut VecDeque<Event>) {
        match effect {
            Effect::ScheduleTimer { timer, at_mono_ms } => {
                let mono = self.mono(node);
                let n = self.machines[node].proc_mut();
                if self.config.mutation == Some(Mutation::DropLeaseRetry)
                    && matches!(timer, Timer::NodeLeaseRenew { .. })
                    && !n.state.node_authoritative()
                {
                    return;
                }
                let slot = Slot::of(&timer);
                let ordinal = n.next_ordinal;
                n.next_ordinal += 1;
                n.timers.insert(slot.clone(), (ordinal, timer, at_mono_ms));
                let delay = self.agenda_ms(at_mono_ms.saturating_sub(mono));
                self.work(node, delay, Work::Timer { slot, ordinal });
            }
            Effect::ReadSelfNodeLease {
                op,
                authority_expires_ms,
            } => {
                let timeout = self.lease_attempt_bound(node, authority_expires_ms);
                let bounded = authority_expires_ms.is_some();
                self.store_call_within(node, StoreReq::ReadSelfLease { op, bounded }, timeout)
            }
            Effect::CasNodeLease {
                op,
                guard,
                mut record,
                authority_expires_ms,
            } => {
                // The shell stamps the body with its own log slot when it
                // writes it, whatever the core believed (`stamped_log_state`).
                record.log_state = self.log_stamp(node);
                let ends = self.t + record.expires_ms.saturating_sub(self.wall(node));
                let who = self.who(node);
                (self.checker).lease_written(self.t, &who, record.expires_ms, ends);
                // The lease body carries the node's load, sampled now.
                let p = self.machines[node].proc();
                let load = Load {
                    // Activating cells hold a slot too, as production reports.
                    resident: p.state.occupied(),
                    owned: p.state.owned_cells(),
                    sampled_ms: self.wall(node),
                    memory: p.memory,
                    pressured: p.state.shedding(),
                    memory_headroom: p.state.memory_headroom(),
                    restoring: p.state.activation_backlog() as u64,
                    // Said from the signal on (`Message::Leaving`).
                    draining: self.shutdown_phase(node) == Some("draining"),
                };
                // A renewal must come back while authority remains, so the
                // shell bounds it to half of what is left, as production
                // does (`actor/effects.rs`), and a timeout is ambiguous.
                let timeout = self.lease_attempt_bound(node, authority_expires_ms);
                let acks = self.activation_stamp(node);
                let req = StoreReq::CasLease {
                    op,
                    guard,
                    record,
                    load,
                    acks,
                };
                self.store_call_within(node, req, timeout)
            }
            Effect::ReadCapacityPeers { op, .. } => {
                self.store_call(node, StoreReq::ReadCapacityPeers { op })
            }
            Effect::ReadLocalCells => {
                // Production scans the disk on a blocking task, so the
                // answer arrives a little later.
                let cells = self.local_cells(node);
                let delay = self.net_rng.range(1, 5);
                self.deliver(node, delay, Event::LocalCellsRead { result: Ok(cells) });
            }
            Effect::RecoverNodeLog { op, owner, .. } => {
                // Recovery reads and writes the bucket, so it fails as a
                // bucket call does. It is idempotent, so one that fails can
                // still have applied.
                let (apply_ms, answer_ms) = match self.fate(node, STORE_TIMEOUT_MS) {
                    Fate::Answered {
                        request_ms,
                        response_ms,
                    } => (Some(request_ms), Some(response_ms)),
                    Fate::Failed {
                        failure,
                        at,
                        applies_after,
                        ..
                    } => {
                        let result = Err(failure);
                        self.deliver(node, at.max(1), Event::NodeLogRecovered { op, result });
                        (applies_after, None)
                    }
                };
                if let Some(apply_ms) = apply_ms {
                    let work = LogWork::Recover {
                        op,
                        owner,
                        answer_ms,
                    };
                    self.work(node, apply_ms, Work::Log(work));
                }
            }
            step @ (Effect::ReadOwner { .. } | Effect::Restore { .. }) => {
                match self.slow_wake_ms() {
                    Some(delay) => {
                        self.work(node, delay, Work::SlowStep(Box::new(step)));
                    }
                    None => self.slow_step(node, step),
                }
            }
            Effect::ReadNodeLease { op, cell, owner } => {
                let (who, wall_ms) = (self.who(node), self.wall(node));
                let of = self.machines.iter().position(|m| m.name == owner);
                let owner_ms = of.map_or(wall_ms, |of| self.wall(of));
                (self.checker).lease_asked(self.t, &who, &cell, op, wall_ms, owner_ms);
                self.store_call(node, StoreReq::ReadLease { op, node: owner })
            }
            Effect::CasOwner {
                op,
                cell,
                guard,
                epoch,
                takeover,
            } => {
                let shutting_down = self.shutdown_phase(node);
                let who = self.who(node);
                let judged = (takeover.then(|| self.checker.lease_judged(&who, &cell))).flatten();
                let req = StoreReq::CasOwner {
                    op,
                    cell,
                    guard,
                    epoch,
                    judged,
                    shutting_down,
                };
                self.store_call(node, req)
            }
            Effect::StopRuntime {
                op,
                cell,
                epoch,
                cause,
                bounded,
            } => {
                let evict = matches!(cause, StopCause::Evict { .. });
                if evict {
                    self.judge_eviction(node, &cell, epoch);
                }
                if evict && bounded && self.refuse_stop(node, op, &cell, epoch) {
                    return;
                }
                self.alarm_gates_closed(node, &cell, epoch);
                let behind_turn = self.turn_wait(node, &cell) > 0;
                let wait = self.stop_wait(node, &cell, evict);
                // Production drops the runtime from its registry in the
                // same step. The planted bug leaves an evicted one there.
                if !(evict && self.config.mutation == Some(Mutation::StaleRegistry)) {
                    self.machines[node].proc_mut().published.remove(&cell);
                }
                if cause != StopCause::Swap {
                    let p = self.machines[node].proc_mut();
                    p.watch.stopped.push(cell.clone());
                }
                if cause == StopCause::Reset {
                    // The core has forgotten them, and hears of no close.
                    let sockets = &mut self.machines[node].proc_mut().sockets;
                    sockets.retain(|_, socket| socket.cell != cell);
                }
                if evict && self.config.mutation == Some(Mutation::SleepClosesSockets) {
                    let p = self.machines[node].proc();
                    let open = p.sockets.iter().filter(|(_, socket)| socket.cell == cell);
                    immediate.extend(open.map(|(websocket, _)| Event::WebSocketClosed {
                        cell: cell.clone(),
                        websocket: *websocket,
                    }));
                }
                if cause != StopCause::Swap {
                    self.end_bodies(node, &cell);
                }
                self.orphan_tasks(node, &cell);
                // The realm leaves its heap as the runtime closes.
                self.machines[node].proc_mut().isolates.unplace(&cell);
                self.stop_runtime(node, op, cell.clone(), epoch, cause, bounded, wait);
                if behind_turn {
                    self.stop_is_behind_a_turn(node, &cell, epoch);
                }
            }
            Effect::StartRuntime { op, cell, epoch } => {
                let (name, who) = (self.machines[node].name.clone(), self.who(node));
                self.checker
                    .runtime_started(self.t, &name, &who, &cell, epoch);
                let p = self.machines[node].proc_mut();
                p.watch.generations.insert(cell.clone(), p.generation);
                let key = (cell.clone(), epoch);
                // The second half of a swap runs the new generation's code,
                // which may not load (`Faults::start_failures`). Any other
                // start may fail too (`Faults::cold_start_failures`), each
                // from its own stream so neither moves the other's draws.
                let swap = p.swapped.remove(&key);
                let chaos = self.in_chaos();
                let start_fails = match swap {
                    true => self.chances.start.fires(chaos),
                    false => self.chances.cold_start.fires(chaos),
                };
                let result = match self.machines[node].proc().replicas.contains_key(&key) {
                    true if !start_fails => Ok(()),
                    _ => Err(Failure::Definite),
                };
                // The generation and the heap the runtime was placed on.
                let generation = self.machines[node].proc().generation;
                let isolate = result.is_ok().then(|| self.place_cell(node, &cell));
                let mut delay = self.net_rng.range(1, 10);
                // A start may also be slow (`Faults::slow_starts`), from a
                // stream of its own again: the shell reports it, started or
                // failed, only once it ends, which may be after the core's
                // deadline for it.
                if self.chances.slow_start.fires(chaos) {
                    let max = self.config.faults.max_slow_start_ms;
                    delay += self.chances.slow_start.rng.range(1, max);
                    self.disturbed_until(self.t + delay);
                }
                delay += self.slow_wake_ms().unwrap_or(0) + self.turn_wait(node, &cell);
                // The registry reports the alarm of each runtime that it takes, also
                // that there is none (`alarm_observer` in `start_cell`): the core
                // retires what is left of an alarm that is gone.
                if result.is_ok() {
                    let content = self.seen(node, &cell, epoch).expect("an open database");
                    let alarm = self.reported(self.alarm_of(content, epoch));
                    self.deliver(node, delay, observed(&cell, alarm, alarm.at_ms().is_none()));
                }
                let event = Event::RuntimeStarted {
                    op,
                    isolate,
                    generation,
                    result,
                };
                self.deliver(node, delay, event);
            }
            Effect::Publish { op, cell, epoch } => {
                // A publish may fail (`Faults::publish_failures`), from a
                // stream of its own: the registry takes nothing, and the
                // started runtime stays up until the core stops it.
                let chaos = self.in_chaos();
                let result = match self.chances.publish.fires(chaos) {
                    true => Err(Failure::Definite),
                    false => Ok(()),
                };
                // Production inserts into its registry inside the same step.
                if result.is_ok() && self.config.mutation != Some(Mutation::SkipPublish) {
                    self.let_go.remove(&cell);
                    let p = self.machines[node].proc_mut();
                    p.watch.touched.insert(cell.clone(), self.t);
                    p.published.insert(cell, epoch);
                }
                immediate.push_back(Event::Published { op, result });
            }
            Effect::Complete { .. } if self.loses_answers => {}
            Effect::Complete { request, result } => {
                match self.machines[node].proc().pending.get(&request) {
                    Some(Pending::Offer(_)) => self.offer_routed(node, request, &result, immediate),
                    Some(Pending::Gate(_)) => self.gate_routed(node, request, &result),
                    _ => self.complete(node, request, result, immediate),
                }
            }
            Effect::CompleteWorker { request, route } => {
                self.worker_routed(node, request, route, immediate)
            }
            Effect::AwaitDurable {
                op,
                cell,
                epoch,
                position,
            } => {
                self.alarm_gate_opened(node, op, &cell, epoch, position);
                self.await_durable(node, op, &cell, epoch, position)
            }
            Effect::EnsureDurable {
                op,
                cell,
                epoch,
                revocable,
            } => match revocable && self.in_long_turn(node, &cell) {
                true => {
                    self.stats.stops_refused += 1;
                    immediate.push_back(Event::IsolateBusy { op });
                }
                false => self.ensure_durable(node, op, &cell, epoch),
            },
            Effect::AbandonEvictionStop { op, .. } => self.abandon_stop(node, op),
            Effect::ReleaseOwner { op, cell, epoch } => {
                self.judge_release(node, &cell);
                self.store_call(node, StoreReq::ReleaseOwner { op, cell, epoch })
            }
            Effect::AdoptReleased {
                op,
                cell,
                released_epoch,
                rebalance,
            } => self.adopt_released(node, op, cell, released_epoch, rebalance),
            Effect::CancelCellActivity {
                cell,
                requests,
                websockets,
                alarm,
                keep_hibernatable,
            } => {
                self.judge_cut(node, &cell, &requests);
                self.abort_requests(node, requests);
                if let Some(op) = alarm {
                    self.abort_alarm(node, op);
                }
                self.close_sockets(node, &cell, websockets, immediate);
                if !keep_hibernatable {
                    // A handoff: the cell is leaving, so its alarm must be
                    // covered by a wake entry first.
                    self.refresh_coverage(node, &cell, immediate);
                }
            }
            Effect::FireAlarm {
                op, cell, epoch, ..
            } => self.fire_alarm(node, op, cell, epoch),
            Effect::AbortAlarm { op, .. } => {
                self.stats.alarms_aborted += 1;
                if self.config.mutation != Some(Mutation::LostAlarmAbort) {
                    self.abort_alarm(node, op)
                }
            }
            Effect::ReconcileWakeEntry { cell, alarm } => self.reconcile_wake(node, &cell, alarm),
            Effect::CloseWebSocket { cell, websocket } => {
                self.close_sockets(node, &cell, vec![websocket], immediate)
            }
            Effect::EvictionAdmission { request, result } => {
                self.eviction_admitted(node, request, result)
            }
            Effect::EvictionFinished { request, result } => {
                self.eviction_finished(node, request, result)
            }
            Effect::VerifyOwnership { op, .. }
                if self.config.mutation == Some(Mutation::BlindVerify) =>
            {
                immediate.push_back(Event::OwnershipVerified { op, result: Ok(()) });
            }
            Effect::VerifyOwnership { op, cell, epoch } => {
                self.store_call(node, StoreReq::Verify { op, cell, epoch })
            }
            Effect::Release {
                request,
                channel,
                result,
            } => self.release(node, request, channel, result),
            Effect::Halt { reason, .. } => {
                self.note(|| format!("n{node} halts: {reason:?}"));
                let generation = shutdown::generation(node, self.machines[node].inc);
                if reason == HaltReason::NodeLeaseMismatch
                    && (self.store).wrote_its_lease(&self.machines[node].name, &generation)
                {
                    self.checker.fenced_by_itself(self.t, &self.who(node));
                }
                self.machines[node].proc_mut().halting = true;
            }
        }
    }

    /// How long the shell waits for a lease write, or for the readback of
    /// one: half of the authority that is left (`lease_attempt_bound` in
    /// `actor/effects.rs`), or the whole client timeout without any.
    fn lease_attempt_bound(&self, node: usize, authority_expires_ms: Option<u64>) -> u64 {
        authority_expires_ms.map_or(STORE_TIMEOUT_MS, |expires_ms| {
            let remaining = expires_ms.saturating_sub(self.wall(node));
            (remaining / 2).clamp(250, 2_500).min(remaining)
        })
    }

    pub(super) fn timer(&mut self, node: usize, slot: Slot, ordinal: u64) {
        let mono = self.mono(node);
        let n = self.machines[node].proc_mut();
        let Some(&(armed, _, at_mono)) = n.timers.get(&slot) else {
            return;
        };
        if armed != ordinal {
            // A later arm replaced this one.
            return;
        }
        if mono < at_mono {
            // A suspend held the monotonic clock back: not due yet.
            let delay = self.agenda_ms(at_mono - mono);
            self.work(node, delay, Work::Timer { slot, ordinal });
            return;
        }
        let (_, timer, _) = n.timers.remove(&slot).unwrap();
        if let Timer::CellAlarm { cell, .. } = &timer {
            if self.alarm_lost(node, cell) {
                return;
            }
        }
        self.drive(
            node,
            Event::TimerFired {
                timer,
                now_ms: 0,
                now_mono_ms: 0,
            },
        );
    }
}

/// Fill in the clocks an event carries, sampled on the receiving node at
/// the instant it is delivered. Production samples them at the same point.
pub(super) fn stamp(event: &mut Event, wall: u64, mono: u64) {
    match event {
        Event::StartNodeLease {
            now_ms,
            now_mono_ms,
            ..
        }
        | Event::SelfNodeLeaseRead {
            now_ms,
            now_mono_ms,
            ..
        }
        | Event::NodeLeaseCasCompleted {
            now_ms,
            now_mono_ms,
            ..
        }
        | Event::TimerFired {
            now_ms,
            now_mono_ms,
            ..
        }
        | Event::NudgeNodeLease {
            now_ms,
            now_mono_ms,
        }
        | Event::HandoffRequestAt {
            now_ms,
            now_mono_ms,
            ..
        }
        | Event::WebSocketRequestAt {
            now_ms,
            now_mono_ms,
            ..
        }
        | Event::AlarmObserved {
            now_ms,
            now_mono_ms,
            ..
        }
        | Event::AlarmFinished {
            now_ms,
            now_mono_ms,
            ..
        } => {
            *now_ms = wall;
            *now_mono_ms = mono;
        }
        Event::RequestAt { now_mono_ms, .. }
        | Event::CapacityRequestAt { now_mono_ms, .. }
        | Event::OutputAt { now_mono_ms, .. }
        | Event::LoadSampled { now_mono_ms, .. }
        | Event::EvictRequested { now_mono_ms, .. }
        | Event::GateRequestAt { now_mono_ms, .. }
        | Event::GenerationChanged { now_mono_ms, .. }
        | Event::RuntimeBroken {
            at_mono_ms: now_mono_ms,
            ..
        }
        | Event::WakeHintAt { now_mono_ms, .. } => *now_mono_ms = mono,
        Event::OwnerRead { now_ms, .. } | Event::NodeLeaseRead { now_ms, .. } => *now_ms = wall,
        // Stamped where it is built: the core judges a capacity sample at
        // the instant the bucket took it, not when the answer arrives.
        Event::CapacityPeersRead { .. } => {}
        // No clock. Listed by name, so a new event is classified here
        // before it compiles.
        Event::LocalCellsRead { .. }
        | Event::Request { .. }
        | Event::WorkerRequest { .. }
        | Event::BeginPreserve
        | Event::Cancel { .. }
        | Event::ActivityFinished { .. }
        | Event::Output { .. }
        | Event::DurableReached { .. }
        | Event::OwnershipVerified { .. }
        | Event::WebSocketOpened { .. }
        | Event::WebSocketClosed { .. }
        | Event::BackgroundWork { .. }
        | Event::WakeHint { .. }
        | Event::NodeLogRecovered { .. }
        | Event::OwnerCasCompleted { .. }
        | Event::OwnerReleased { .. }
        | Event::SuccessorAdopted { .. }
        | Event::RestoreCompleted { .. }
        | Event::RuntimeStarted { .. }
        | Event::Published { .. }
        | Event::DurabilityChecked { .. }
        | Event::RuntimeStopped { .. }
        | Event::RuntimeStopFailed { .. }
        | Event::RuntimeStopCancelled { .. }
        | Event::IsolateBusy { .. }
        | Event::Evict { .. }
        | Event::InvalidateRemote { .. }
        | Event::NodeFenced
        | Event::ReleaseAll
        | Event::HoldAlarms { .. }
        | Event::Stay
        | Event::HeapsCondemned { .. }
        | Event::Rebalance { .. } => {}
    }
}
