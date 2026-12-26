//! Graceful shutdowns, as the operator asks for them in `main.rs`.
//!
//! - A **drain** hands every cell to a peer (`ReleaseAll`), then the
//!   process exits once the core reports nothing left, and the supervisor
//!   starts a fresh one later.
//! - A **preserve** is a planned replacement on the same machine
//!   (`BeginPreserve`). Cells stay owned and resident while requests
//!   already admitted finish. Then each open database uploads its final
//!   position and closes in place, and the process leaves a clean-reload
//!   marker naming its generation. The replacement starts at once with that
//!   generation (`resume_generation`); if it takes the node lease over
//!   before the old one expires, its core resumes each database where it
//!   is, at the same epoch, without reading the bucket.
//!
//! A drain first claims the fleet drain token (`drain.rs`), so donors hand
//! off one at a time.
//!
//! Both kinds have a deadline. A process that reaches it exits as it
//! stands, and its cells recover as a crashed node's do.

use celld_logic::{Event, RequestId};

use super::{OperatorWork, Pending, Time, Work, World};
use crate::Mutation;

/// How long a shutdown may take before the process exits anyway
/// (`CELLD_SHUTDOWN_TOTAL_MS`).
const SHUTDOWN_DEADLINE_MS: u64 = 40_000;
/// How long the handlers that run may go on, from the signal.
const SHUTDOWN_HANDLERS_MS: u64 = SHUTDOWN_DEADLINE_MS * 5 / 8;
/// How often the shell asks whether the shutdown is done.
const SHUTDOWN_POLL_MS: u64 = 50;

/// A shutdown under way, and when it gives up.
#[derive(Clone, Copy)]
pub(super) struct Shutdown {
    pub(super) phase: Phase,
    pub(super) deadline: Time,
    /// The node was asked whether it can go, and the process does not end.
    pub(super) asked: bool,
}

/// The shutdown an operator asks for.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Mode {
    Drain,
    /// `POST /leave`: a drain that ends with an answer.
    Leave,
    Preserve,
}

/// Where a shutdown has got to.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Phase {
    /// The alarm handlers that ran at the signal finish; no other starts
    /// (`HoldAlarms`). The claim of the drain token comes after them.
    HoldingAlarms,
    Draining,
    /// Admitted requests and cold work finish.
    Preserving,
    /// The preserve drained: final uploads before the marker.
    Closing,
    /// It has answered that it can go.
    Left,
}

/// A shutdown's work for its process.
pub(super) enum ShutdownWork {
    /// The operator starts a graceful shutdown.
    Begin(Mode),
    /// The operator takes it back.
    Stay,
    /// The machine is taken away with its disk.
    TakenAway,
    /// Has the shutdown finished?
    Poll,
}

impl World {
    pub(super) fn shutdown_work(&mut self, node: usize, work: ShutdownWork) {
        match work {
            ShutdownWork::Begin(mode) => self.shut_down(node, mode),
            ShutdownWork::Stay => self.stay(node),
            ShutdownWork::TakenAway => self.crash(node, true),
            // The operator took it back.
            ShutdownWork::Poll if self.machines[node].proc().shutdown.is_none() => {}
            ShutdownWork::Poll => self.shutdown_poll(node),
        }
    }

    /// The process on `node` is up and preserving: it refuses every new
    /// request.
    pub(super) fn preserving(&self, node: usize) -> bool {
        self.machines[node].proc.as_ref().is_some_and(|p| {
            p.shutdown
                .is_some_and(|s| matches!(s.phase, Phase::Preserving | Phase::Closing))
        })
    }

    /// The shutdown the process on `node` is in, if any, by name.
    pub(super) fn shutdown_phase(&self, node: usize) -> Option<&'static str> {
        let shutdown = self.machines[node].proc().shutdown?;
        Some(match shutdown.phase {
            Phase::HoldingAlarms | Phase::Draining | Phase::Left => "draining",
            Phase::Preserving => "preserving",
            Phase::Closing => "closing",
        })
    }

    fn shut_down(&mut self, node: usize, mode: Mode) {
        if let Some(shutdown) = self.machines[node].proc().shutdown {
            if !shutdown.asked || mode != Mode::Drain {
                return;
            }
            // The stop takes over, and claims the token itself.
            self.release_token(node);
        }
        let p = self.machines[node].proc_mut();
        let deadline = self.t + SHUTDOWN_DEADLINE_MS;
        let phase = match mode {
            Mode::Drain | Mode::Leave => Phase::HoldingAlarms,
            Mode::Preserve => Phase::Preserving,
        };
        let polled = p.shutdown.is_some();
        p.shutdown = Some(Shutdown {
            phase,
            deadline,
            asked: mode == Mode::Leave,
        });
        // Until the restart that follows it is over, the fleet is disturbed.
        self.disturbed_until(deadline + 3 * self.config.ttl_ms);
        let who = self.who(node);
        match mode {
            Mode::Drain | Mode::Leave => {
                self.stats.drains += 1;
                self.note(|| format!("drain {who}"));
                let event = Event::HoldAlarms {
                    unwaited_classes: Vec::new(),
                    handlers_until_mono_ms: match self.config.mutation {
                        Some(Mutation::DrainWindowOver) => self.t,
                        _ => self.mono(node),
                    } + SHUTDOWN_HANDLERS_MS,
                };
                self.drive(node, event);
                if !self.machines[node].up() {
                    return;
                }
                self.work(node, 0, Work::Operator(OperatorWork::Nudge));
            }
            Mode::Preserve => {
                self.stats.preserves += 1;
                self.note(|| format!("preserve {who}"));
                self.drive(node, Event::BeginPreserve);
            }
        }
        if polled {
            return;
        }
        self.work(node, SHUTDOWN_POLL_MS, Work::Shutdown(ShutdownWork::Poll));
    }

    /// The core cuts `requests` on `cell`. One that ran when the drain began may go on
    /// until the time for the handlers is over (`pump_release`).
    pub(super) fn judge_cut(&mut self, node: usize, cell: &str, requests: &[RequestId]) {
        let p = self.machines[node].proc();
        let Some(shutdown) = p.shutdown else {
            return;
        };
        // One that has left waits for less, and is judged for nothing here.
        let began = shutdown.deadline.saturating_sub(SHUTDOWN_DEADLINE_MS);
        let drains = matches!(shutdown.phase, Phase::HoldingAlarms | Phase::Draining);
        // A move to a new generation that had begun goes on.
        let old = (p.watch.generations.get(cell)).is_some_and(|on| *on < p.generation);
        if !drains || old || self.t >= began + SHUTDOWN_HANDLERS_MS {
            return;
        }
        let ran = requests.iter().find(|request| {
            let answered = p.bodies.get(request).map(|(_, since)| *since);
            let runs = || p.client(**request).filter(|req| req.runs());
            (answered.or_else(|| runs().map(|req| req.admitted))).is_some_and(|at| at < began)
        });
        if let Some(request) = ran {
            let (who, left) = (self.who(node), began + SHUTDOWN_HANDLERS_MS - self.t);
            (self.checker).cut_in_window(self.t, &who, cell, *request, left);
        }
    }

    /// The node does not leave after all. It is too late once its log closes: from
    /// then on no follower acknowledges a write for it, and the seal is on its way.
    pub(super) fn stay(&mut self, node: usize) {
        let Some(shutdown) = self.machines[node].proc().shutdown else {
            return;
        };
        let drains = matches!(
            shutdown.phase,
            Phase::HoldingAlarms | Phase::Draining | Phase::Left
        );
        let closes = self.closes_log(node);
        if !drains || (closes && self.config.mutation != Some(Mutation::StayAfterClose)) {
            self.stats.late_stays += 1;
            return;
        }
        self.stats.stays += 1;
        self.note(|| format!("n{node} stays"));
        self.machines[node].proc_mut().shutdown = None;
        self.release_token(node);
        self.follow_again(node);
        if self.config.mutation != Some(Mutation::StayUntold) {
            self.loses_answers = self.config.mutation == Some(Mutation::StayForgetsParked);
            self.drive(node, Event::Stay);
            self.loses_answers = false;
        }
        if self.config.mutation == Some(Mutation::StayForgetsAlarms) {
            let held = Event::HoldAlarms {
                unwaited_classes: Vec::new(),
                handlers_until_mono_ms: 0,
            };
            self.drive(node, held);
        }
        if self.machines[node].up() {
            self.work(node, 0, Work::Operator(OperatorWork::Nudge));
        }
    }

    fn shutdown_poll(&mut self, node: usize) {
        let shutdown = self.machines[node].proc().shutdown;
        let Shutdown {
            phase,
            deadline,
            asked,
        } = shutdown.expect("shutting down");
        if self.t >= deadline && asked {
            return self.leave_over(node);
        }
        if self.t >= deadline {
            return self.exit(node, None);
        }
        if asked && self.config.mutation == Some(Mutation::LeaveUnmarksEarly) {
            self.needs_no_follower(node);
        }
        // From the signal on (`keep_last_copies`).
        let drains = match phase {
            // Its lease says that it drains, so no leader chooses it. Here it says so
            // to each leader instead.
            Phase::HoldingAlarms | Phase::Draining | Phase::Left => true,
            Phase::Preserving | Phase::Closing => false,
        };
        let kept = drains && self.last_copies_kept(node);
        let p = self.machines[node].proc();
        let s = &p.state;
        match phase {
            Phase::HoldingAlarms => {
                let began = deadline - SHUTDOWN_DEADLINE_MS;
                // The handlers have the no-progress interval, five eighths of
                // the budget.
                if s.running_alarms() == 0 || self.t >= began + SHUTDOWN_DEADLINE_MS / 8 * 5 {
                    self.machines[node].proc_mut().shutdown = Some(Shutdown {
                        phase: Phase::Draining,
                        deadline,
                        asked,
                    });
                    // Claim the drain token, for up to three quarters of the
                    // budget from the signal (`drain_token_wait_ms`).
                    let until = began + SHUTDOWN_DEADLINE_MS / 4 * 3;
                    self.claim_token(node, until.saturating_sub(self.t));
                }
            }
            // `core_drained` for a handoff in `main.rs`.
            Phase::Draining => {
                let drained = s.occupied() == 0
                    && s.activating() == 0
                    && s.quiescing() == 0
                    && s.evicting() == 0
                    && s.releasing() == 0
                    && s.adopting() == 0;
                if drained && self.token_decided(node) {
                    if asked {
                        // The look that counts comes when it follows nobody any more.
                        if self.needs_no_follower(node) && kept {
                            self.left(node);
                        }
                    } else if kept && self.close_log(node) {
                        return self.exit(node, None);
                    }
                }
            }
            Phase::Left => {}
            // A preserve waits for its requests and its cold work.
            Phase::Preserving => {
                if !p.pending.values().any(|p| matches!(p, Pending::Client(_)))
                    && s.activating() == 0
                    && s.evicting() == 0
                {
                    // `prepare_clean_reload`: upload each database's final
                    // position, and keep its file.
                    let open = self.open_epochs(node);
                    self.machines[node].proc_mut().shutdown = Some(Shutdown {
                        phase: Phase::Closing,
                        deadline,
                        asked,
                    });
                    for (cell, epoch) in open {
                        self.upload(node, &cell, epoch);
                    }
                }
            }
            Phase::Closing => {
                if self.all_uploaded(node) && self.close_log(node) {
                    // The marker is written only while the node still holds
                    // its lease.
                    let state = &self.machines[node].proc().state;
                    let marker = state
                        .node_authoritative()
                        .then(|| generation(node, self.machines[node].inc));
                    return self.exit(node, marker);
                }
            }
        }
        self.work(node, SHUTDOWN_POLL_MS, Work::Shutdown(ShutdownWork::Poll));
    }

    /// The process exits. With a clean-reload marker, the files of every
    /// database that is not a resident one are pruned, and the replacement
    /// starts at once. That includes the database of a restore that the
    /// shutdown cancelled: production closes and certifies what the core calls
    /// resident (`presence_snapshot`), and its replacement removes a file that
    /// came later. A prune that leaves anything else behind, an eviction
    /// snapshot included, abandons the marker (`clean_reload_abandoned`).
    fn exit(&mut self, node: usize, mut marker: Option<String>) {
        let who = self.who(node);
        let residents = self.machines[node].proc().state.presence_snapshot().cells;
        let keep: Vec<_> = (residents.into_iter())
            .map(|cell| (cell.id, cell.epoch))
            .collect();
        if marker.is_some() && !self.machines[node].disk.prune_except(&keep) {
            marker = None;
        }
        let clean = marker.is_some();
        self.note(|| format!("exit {who} (clean reload: {clean})"));
        // Release the drain token whether or not the drain completed.
        self.release_token(node);
        self.machines[node].reload = marker;
        self.crash(node, false);
        if clean {
            // What was open is on the disk now.
            self.machines[node].disk.prune_except(&keep);
        }
    }
}

/// The generation a process announces in its node lease.
pub(super) fn generation(node: usize, inc: u64) -> String {
    format!("g{node}.{inc}")
}

/// The process that announced `generation`, as `World::who` names it.
pub(super) fn process_of(generation: &str) -> String {
    let (node, inc) = (generation.strip_prefix('g'))
        .and_then(|rest| rest.split_once('.'))
        .expect("a generation");
    format!("n{node}#{inc}")
}

/// What every generation of `node` starts with.
pub(super) fn generations_of(node: usize) -> String {
    format!("g{node}.")
}
