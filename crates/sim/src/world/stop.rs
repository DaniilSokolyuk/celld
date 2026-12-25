//! A clean stop (an eviction or a cleanup), as
//! `report_stopped_when_released` in `crates/celld/actor.rs` runs it:
//! attempt after attempt until one lets the cell go.
//!
//! An eviction's attempt first captures its handoff snapshot
//! (`LtxRepl::evict`), and an abandonment (`EvictionAbandon`) takes effect
//! only before that capture ends; past it the attempt publishes, and
//! nothing takes it back. An attempt fails when its final upload does not
//! land in time, or as soon as an upload of it fails (`sync_wait` answers
//! `Failed`, and `evict` returns the error). Only then does a bounded stop
//! read its deadline; any other stop tries again after a pause.

use celld_logic::{Epoch, Event, OpId, StopCause};

use super::{AgendaKey, Work, World, OPERATION_DEADLINE_MS};
use crate::Mutation;

/// `CELL_RELEASE_RETRY_BASE_MS` and `_MAX_MS`: the pause before a failed stop tries
/// again, which doubles up to the second.
const RELEASE_RETRY_MS: u64 = 50;
const RELEASE_RETRY_MAX_MS: u64 = 5_000;
/// How long one attempt of a clean stop waits for its final upload: an
/// eviction's `CELLD_LTX_DURABILITY_TIMEOUT_SECS`, and a cleanup's
/// `final_durability_barrier`, 10 s each.
const STOP_ATTEMPT_MS: u64 = 10_000;
/// The longest an eviction's capture of its handoff snapshot takes.
const MAX_CAPTURE_MS: u64 = 300;

pub(super) struct Stop {
    pub(super) op: OpId,
    /// An eviction captures a snapshot before it publishes; a cleanup
    /// does not.
    pub(super) evict: bool,
    /// The device failed the database under a cleanup: no attempt can read
    /// it (`Faults::unreadable_cleanups`).
    unreadable: bool,
    /// Whether the closed database stays on the node as an eviction
    /// snapshot.
    pub(super) snapshot: bool,
    /// Only a bounded eviction carries the abandon signal
    /// (`(evicting && bounded).then(...)` in `actor.rs`).
    abandonable: bool,
    /// A bounded stop's deadline, on the process's monotonic clock.
    deadline_mono: Option<u64>,
    /// A request reached the cell (`AbandonEvictionStop`).
    abandon: bool,
    phase: Phase,
    /// A long turn ran in the isolate as the stop began.
    behind_turn: bool,
    /// An attempt has failed.
    failed: bool,
    /// The pause after the next failed attempt.
    pause_ms: u64,
    /// When the attempt under way runs out of time, on the agenda: its
    /// budget covers the capture and the publish (`evict` starts its
    /// deadline before `prepare_handoff_snapshot`).
    attempt_until: u64,
    /// The step the stop waits for next, cancelled when it moves on.
    pub(super) step: Option<AgendaKey>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    /// Capturing the handoff snapshot; an abandonment still takes effect.
    Capturing,
    /// Publishing: the final upload, past the point of abandoning.
    Publishing,
    /// Before the first attempt: the isolate runs another turn, or the container is slow.
    Waiting,
    /// The pause after a failed attempt.
    Retrying,
}

impl Stop {
    /// Whether the stop finishes once its final upload lands.
    pub(super) fn publishing(&self) -> bool {
        self.phase == Phase::Publishing
    }
}

/// The step a stop waits for.
#[derive(Debug)]
pub(super) enum StopWork {
    /// The eviction's snapshot is captured.
    Captured { cell: String, epoch: Epoch },
    /// The attempt's final upload did not land in time.
    TimedOut { cell: String, epoch: Epoch },
    /// The pause after a failed attempt is over.
    Retry { cell: String, epoch: Epoch },
}

impl World {
    /// Whether stops that wait for a turn hold every place that the core has for evictions.
    pub(super) fn places_held(&self, node: usize) -> bool {
        let stops = self.machines[node].proc().replicas.values();
        let waiting = stops.filter_map(|replica| replica.stop.as_ref());
        let waiting =
            waiting.filter(|stop| stop.evict && stop.behind_turn && stop.phase == Phase::Waiting);
        waiting.count() >= self.core.max_evictions
    }

    /// Whether every place for evictions is taken by a stop that has failed, or that waits
    /// for a slow container or a turn. One that is past its limit is no excuse, and stops
    /// that all wait for turns are none either (`places_held`).
    pub(super) fn places_slow(&self, node: usize) -> bool {
        let mono = self.mono(node);
        let stops = self.machines[node].proc().replicas.values();
        let stops = stops.filter_map(|replica| replica.stop.as_ref());
        let (mut taken, mut slow) = (0, 0);
        for stop in stops.filter(|stop| stop.evict) {
            // A bounded stop ends one attempt after its deadline, at the latest.
            let in_time = |deadline| mono <= deadline + STOP_ATTEMPT_MS;
            let waits = stop.phase == Phase::Waiting;
            let turn = waits && stop.behind_turn;
            let own = (stop.failed || waits) && !turn;
            let own = own && stop.deadline_mono.is_some_and(in_time);
            slow += usize::from(own);
            taken += usize::from(own || turn);
        }
        slow > 0 && taken >= self.core.max_evictions
    }

    /// The stop of `cell` waits for a long turn, if it has not been done at once.
    pub(super) fn stop_is_behind_a_turn(&mut self, node: usize, cell: &str, epoch: Epoch) {
        if let Some(stop) = self.stop_mut(node, cell, epoch) {
            stop.behind_turn = true;
        }
    }

    /// `StopRuntime` for an eviction or a cleanup of an open database.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn begin_stop(
        &mut self,
        node: usize,
        op: OpId,
        cell: &str,
        epoch: Epoch,
        cause: StopCause,
        bounded: bool,
        wait: u64,
    ) {
        let deadline_mono = bounded.then(|| self.mono(node) + OPERATION_DEADLINE_MS);
        let evict = matches!(cause, StopCause::Evict { .. });
        let chaos = self.t < self.config.chaos_ms;
        let unreadable = cause == StopCause::Cleanup && self.chances.unreadable.fires(chaos);
        self.stats.unreadable_cleanups += u64::from(unreadable);
        self.replica_mut(node, cell, epoch).stop = Some(Stop {
            op,
            evict,
            unreadable,
            snapshot: cause != (StopCause::Evict { rebalance: true }),
            abandonable: evict && bounded,
            deadline_mono,
            abandon: false,
            phase: Phase::Waiting,
            behind_turn: false,
            failed: false,
            pause_ms: RELEASE_RETRY_MS,
            attempt_until: 0,
            step: None,
        });
        if wait == 0 {
            return self.attempt_stop(node, cell, epoch);
        }
        // Until then nothing takes the stop back, and its deadline runs.
        let cell = cell.to_string();
        let work = StopWork::Retry {
            cell: cell.clone(),
            epoch,
        };
        self.stop_step(node, &cell, epoch, wait, work);
    }

    /// `AbandonEvictionStop`: it only sets the bit. The stop reads it where
    /// it can still act on it.
    pub(super) fn abandon_stop(&mut self, node: usize, op: OpId) {
        let stops = self.machines[node].proc_mut().replicas.iter_mut();
        let of = stops.filter_map(|(key, replica)| Some((key, replica.stop.as_mut()?)));
        let Some((key, stop)) = of.into_iter().find(|(_, stop)| stop.op == op) else {
            return;
        };
        if !stop.abandonable {
            return;
        }
        stop.abandon = true;
        // It ends the pause between two attempts (`pause_release`).
        if stop.phase == Phase::Retrying {
            stop.pause_ms = RELEASE_RETRY_MS;
            let (cell, epoch) = key.clone();
            let work = StopWork::Retry {
                cell: cell.clone(),
                epoch,
            };
            self.stop_step(node, &cell, epoch, 0, work);
        }
    }

    pub(super) fn stop_work(&mut self, node: usize, work: StopWork) {
        match work {
            StopWork::Captured { cell, epoch } => {
                match self.stop_mut(node, &cell, epoch).map(|stop| stop.abandon) {
                    Some(true) => self.abandoned(node, &cell, epoch),
                    Some(false) => self.publish_stop(node, &cell, epoch),
                    None => {}
                }
            }
            StopWork::TimedOut { cell, epoch } => {
                if self.stop_mut(node, &cell, epoch).is_some() {
                    self.stop_attempt_failed(node, &cell, epoch);
                }
            }
            StopWork::Retry { cell, epoch } => {
                if self.stop_mut(node, &cell, epoch).is_some() {
                    self.attempt_stop(node, &cell, epoch);
                }
            }
        }
    }

    fn stop_mut(&mut self, node: usize, cell: &str, epoch: Epoch) -> Option<&mut Stop> {
        let replicas = &mut self.machines[node].proc_mut().replicas;
        replicas.get_mut(&(cell.to_string(), epoch))?.stop.as_mut()
    }

    /// Wait for `work`, in place of whatever step the stop waited for.
    fn stop_step(&mut self, node: usize, cell: &str, epoch: Epoch, delay: u64, work: StopWork) {
        let key = self.work(node, delay, Work::Stop(work));
        let stop = self.stop_mut(node, cell, epoch).expect("a stop");
        if let Some(old) = stop.step.replace(key) {
            self.cancel(old);
        }
    }

    /// One attempt of `report_stopped_when_released`'s loop.
    fn attempt_stop(&mut self, node: usize, cell: &str, epoch: Epoch) {
        let attempt_until = self.t + self.agenda_ms(STOP_ATTEMPT_MS);
        let stop = self.stop_mut(node, cell, epoch).expect("a stop");
        if stop.abandon {
            return self.abandoned(node, cell, epoch);
        }
        stop.phase = Phase::Capturing;
        stop.attempt_until = attempt_until;
        if !stop.evict {
            return self.publish_stop(node, cell, epoch);
        }
        let capture_ms = self.stop_rng.range(1, MAX_CAPTURE_MS);
        let (cell, epoch) = (cell.to_string(), epoch);
        let work = StopWork::Captured {
            cell: cell.clone(),
            epoch,
        };
        self.stop_step(node, &cell, epoch, capture_ms, work);
    }

    /// Publish: upload what the bucket lacks, and give the attempt its
    /// time.
    fn publish_stop(&mut self, node: usize, cell: &str, epoch: Epoch) {
        let stop = self.stop_mut(node, cell, epoch).expect("a stop");
        stop.phase = Phase::Publishing;
        let delay = stop.attempt_until.saturating_sub(self.t);
        let work = StopWork::TimedOut {
            cell: cell.to_string(),
            epoch,
        };
        self.stop_step(node, cell, epoch, delay, work);
        let fails = self.config.failing_stops;
        if self.t < self.config.duration_ms && self.turn_rng.chance(fails) {
            return self.stop_attempt_failed(node, cell, epoch);
        }
        // The final capture reads the database, even with nothing new to
        // upload. A cleanup that cannot says so at once, and the core
        // discards the database (dc827af).
        if self.stop_mut(node, cell, epoch).expect("a stop").unreadable {
            if self.config.mutation == Some(Mutation::CleanupRetriesUnreadable) {
                return self.stop_attempt_failed(node, cell, epoch);
            }
            return self.stop_failed(node, cell, epoch);
        }
        self.settle_proofs(node, cell, epoch);
        self.upload(node, cell, epoch);
    }

    /// An upload failed while the stop publishes: the attempt fails at
    /// once. Returns whether a stop took the failure.
    pub(super) fn stop_upload_failed(&mut self, node: usize, cell: &str, epoch: Epoch) -> bool {
        let publishing = self
            .stop_mut(node, cell, epoch)
            .is_some_and(|stop| stop.publishing());
        if publishing {
            self.stop_attempt_failed(node, cell, epoch);
        }
        publishing
    }

    /// The attempt did not let the cell go. A bounded stop past its
    /// deadline gives up: the core restarts the cell on the database it
    /// kept open. Any other stop tries again after a pause.
    fn stop_attempt_failed(&mut self, node: usize, cell: &str, epoch: Epoch) {
        let mono = self.mono(node);
        let stop = self.stop_mut(node, cell, epoch).expect("a stop");
        if stop.deadline_mono.is_some_and(|deadline| mono >= deadline) {
            return self.stop_failed(node, cell, epoch);
        }
        stop.phase = Phase::Retrying;
        stop.failed = true;
        let left = (stop.deadline_mono).map_or(u64::MAX, |deadline| deadline - mono);
        let pause = stop.pause_ms.min(left);
        stop.pause_ms = (2 * stop.pause_ms).min(RELEASE_RETRY_MAX_MS);
        self.stats.stop_retries += 1;
        self.machines[node].proc_mut().watch.a_stop_failed = true;
        self.stats.longest_stop_pause_ms = self.stats.longest_stop_pause_ms.max(pause);
        if pause >= 1_000 && self.config.mutation == Some(Mutation::StopGivesUp) {
            // Not even a request brings it back.
            self.stop_mut(node, cell, epoch).expect("a stop").phase = Phase::Waiting;
            return;
        }
        let work = StopWork::Retry {
            cell: cell.to_string(),
            epoch,
        };
        self.stop_step(node, cell, epoch, pause, work);
    }

    /// The stop ends without letting the cell go: `RuntimeStopFailed`.
    fn stop_failed(&mut self, node: usize, cell: &str, epoch: Epoch) {
        let stop = (self.replica_mut(node, cell, epoch).stop.take()).expect("a stop");
        if let Some(step) = stop.step {
            self.cancel(step);
        }
        if stop.failed && self.config.mutation == Some(Mutation::PlaceNotReturned) {
            // The core never hears of it, so the place stays taken.
            return;
        }
        self.deliver(node, 1, Event::RuntimeStopFailed { op: stop.op });
    }

    /// `EvictionAbandoned`: the cell stays open at its epoch, and the core
    /// starts it again in place.
    fn abandoned(&mut self, node: usize, cell: &str, epoch: Epoch) {
        let stop = self
            .replica_mut(node, cell, epoch)
            .stop
            .take()
            .expect("a stop");
        if let Some(step) = stop.step {
            self.cancel(step);
        }
        self.stats.stops_abandoned += 1;
        self.deliver(node, 1, Event::RuntimeStopCancelled { op: stop.op });
    }
}
