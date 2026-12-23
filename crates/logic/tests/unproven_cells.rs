//! A node keeps the owner record of a cell whose last writes it has not proved
//! to be in the bucket. A peer that claims a released record restores from the
//! bucket alone, so a release before the proof loses acknowledged writes.

use celld_logic::pressure::PressureConfig;
use celld_logic::{
    on_event, CasOutcome, Config, Effect, Event, EvictError, EvictRefusal, EvictionAdmission,
    Failure, OwnerRecord, OwnershipOnEvict, Phase, RequestError, RestoreOutcome, State, StopCause,
};
use std::collections::VecDeque;

const NODE: &str = "node";
const CELL: &str = "Room:a";
const QUEUE: &str = "__Queue:jobs";

fn config() -> Config {
    Config {
        max_resident: 64,
        max_activations: 64,
        max_evictions: 2,
        max_releases: 2,
        max_outbound_websockets: 1,
        ownership_on_evict: OwnershipOnEvict::Sticky,
        require_node_lease: false,
        peer_protocol: 1,
        operation_deadline_ms: None,
        owner_log_recovery_backoff_ms: 1_000,
        owner_log_recovery_attempts: 1,
        alarm_resident_ms: 60_000,
        idle_evict_ms: None,
        pressure: PressureConfig::default(),
    }
}

/// A shell which answers every effect at once with success, except the ones a
/// test makes it fail or hold.
struct Shell {
    state: State,
    /// The epoch that the bucket's record names this node at.
    owned: Option<u64>,
    fail_restore: bool,
    fail_start: bool,
    /// The next claim lands, but its answer is lost and its caller leaves.
    lose_claim: bool,
    /// Stops wait here for the test instead of completing.
    hold_stops: bool,
    held_stop: Option<u64>,
    next_request: u64,
    /// Every effect since the last `clear`, in order.
    log: Vec<Effect>,
}

impl Shell {
    fn new() -> Self {
        Self {
            state: State::new(NODE, config()),
            owned: None,
            fail_restore: false,
            fail_start: false,
            lose_claim: false,
            hold_stops: false,
            held_stop: None,
            next_request: 1,
            log: Vec::new(),
        }
    }

    fn send(&mut self, event: Event) {
        let mut events = VecDeque::from([event]);
        while let Some(event) = events.pop_front() {
            for effect in on_event(&mut self.state, event) {
                self.log.push(effect.clone());
                events.extend(self.answer(effect));
            }
            self.state.validate().expect("the state is consistent");
        }
    }

    fn answer(&mut self, effect: Effect) -> Option<Event> {
        Some(match effect {
            Effect::ReadOwner { op, .. } => Event::OwnerRead {
                op,
                now_ms: 1,
                result: Ok(self.owned.map(|epoch| OwnerRecord {
                    node: Some(NODE.into()),
                    epoch,
                    etag: format!("e{epoch}"),
                })),
            },
            Effect::CasOwner { op, epoch, .. } => {
                self.owned = Some(epoch);
                if std::mem::take(&mut self.lose_claim) {
                    let request = self.next_request - 1;
                    for effect in on_event(&mut self.state, Event::Cancel { request }) {
                        self.log.push(effect);
                    }
                    return Some(Event::OwnerCasCompleted {
                        op,
                        result: Err(Failure::Ambiguous),
                    });
                }
                Event::OwnerCasCompleted {
                    op,
                    result: Ok(CasOutcome::Applied),
                }
            }
            Effect::Restore { op, .. } => Event::RestoreCompleted {
                op,
                result: if self.fail_restore {
                    Err(Failure::Definite)
                } else {
                    Ok(RestoreOutcome {
                        restored: false,
                        alarm: None,
                    })
                },
            },
            Effect::StartRuntime { op, .. } => Event::RuntimeStarted {
                op,
                isolate: None,
                generation: self.state.current_generation(),
                result: if self.fail_start {
                    Err(Failure::Definite)
                } else {
                    Ok(())
                },
            },
            Effect::Publish { op, .. } => Event::Published { op, result: Ok(()) },
            Effect::EnsureDurable { op, .. } => Event::DurabilityChecked { op, result: Ok(()) },
            Effect::StopRuntime { op, .. } if self.hold_stops => {
                self.held_stop = Some(op);
                return None;
            }
            Effect::StopRuntime { op, .. } => Event::RuntimeStopped { op },
            Effect::Complete {
                request,
                result: Ok(_),
            } => Event::ActivityFinished { request },
            _ => return None,
        })
    }

    /// Send one request and return what the node answered, if it did.
    fn request(&mut self, cell: &str) -> Option<Result<(), RequestError>> {
        let request = self.next_request;
        self.next_request += 1;
        self.send(Event::RequestAt {
            request,
            cell: cell.into(),
            now_mono_ms: request,
        });
        self.log.iter().find_map(|effect| match effect {
            Effect::Complete {
                request: answered,
                result,
            } if *answered == request => Some(result.clone().map(|_| ())),
            _ => None,
        })
    }

    /// Serve a new generation, so that the resident cell swaps to it.
    fn change_generation(&mut self) {
        self.send(Event::GenerationChanged {
            generation: self.state.current_generation() + 1,
            now_mono_ms: self.next_request,
            max_age_ms: 3_600_000,
            eager_classes: Vec::new(),
        });
    }

    fn finish_held_stop(&mut self) {
        self.hold_stops = false;
        let op = self.held_stop.take().expect("a stop is held");
        self.send(Event::RuntimeStopped { op });
    }

    fn position(&self, matches: impl Fn(&Effect) -> bool) -> usize {
        self.log
            .iter()
            .position(matches)
            .unwrap_or_else(|| panic!("no such effect in {:#?}", self.log))
    }

    fn releases(&self) -> usize {
        self.count(|effect| matches!(effect, Effect::ReleaseOwner { .. }))
    }

    fn count(&self, matches: impl Fn(&Effect) -> bool) -> usize {
        self.log.iter().filter(|effect| matches(effect)).count()
    }

    fn is_dormant(&self, cell: &str) -> bool {
        matches!(self.state.phase(cell), Some(Phase::Dormant { .. }))
    }
}

/// A node whose one cell is dormant after a restore that failed.
fn after_a_failed_restore(cell: &str) -> Shell {
    let mut shell = Shell::new();
    shell.fail_restore = true;
    assert_eq!(shell.request(cell), Some(Err(RequestError::RestoreFailed)));
    assert!(shell.is_dormant(cell));
    shell
}

#[test]
fn the_drain_keeps_a_cell_whose_restore_failed() {
    for cell in [CELL, QUEUE] {
        let mut shell = after_a_failed_restore(cell);
        shell.send(Event::ReleaseAll);
        assert_eq!(shell.releases(), 0, "{cell} was released");
        assert!(shell.is_dormant(cell));
    }
}

#[test]
fn the_balancer_keeps_a_cell_whose_restore_failed() {
    let mut shell = after_a_failed_restore(CELL);
    shell.send(Event::Rebalance { cells: 4 });
    assert_eq!(shell.releases(), 0);
}

#[test]
fn a_draining_node_refuses_a_request_for_a_cell_it_keeps() {
    let mut shell = after_a_failed_restore(CELL);
    shell.send(Event::ReleaseAll);
    assert_eq!(
        shell.request(CELL),
        Some(Err(RequestError::NodeUnavailable)),
        "no successor will answer the request"
    );
}

#[test]
fn a_restore_that_succeeds_makes_the_cell_movable_again() {
    let mut shell = after_a_failed_restore(CELL);
    shell.fail_restore = false;
    assert_eq!(shell.request(CELL), Some(Ok(())));
    shell.send(Event::Evict { cell: CELL.into() });
    assert!(shell.is_dormant(CELL));
    shell.send(Event::Rebalance { cells: 1 });
    assert_eq!(shell.releases(), 1);
}

/// A node which claimed its own cell again and never restored it: the claim's
/// answer was lost, and its caller left before the record confirmed it.
fn after_an_unrestored_claim() -> Shell {
    let mut shell = Shell::new();
    shell.owned = Some(1);
    shell.lose_claim = true;
    shell.request(CELL);
    assert_eq!(shell.state.phase(CELL), Some(&Phase::Dormant { epoch: 2 }));
    assert_eq!(
        shell.count(|effect| matches!(effect, Effect::Restore { .. })),
        0
    );
    shell
}

#[test]
fn a_claim_that_never_restored_keeps_the_record() {
    let mut shell = after_an_unrestored_claim();
    shell.send(Event::Rebalance { cells: 4 });
    assert_eq!(shell.releases(), 0, "the balancer released the cell");
    shell.send(Event::ReleaseAll);
    assert_eq!(shell.releases(), 0, "the drain released the cell");
}

#[test]
fn a_restore_after_an_unrestored_claim_makes_the_cell_movable_again() {
    let mut shell = after_an_unrestored_claim();
    assert_eq!(shell.request(CELL), Some(Ok(())));
    shell.send(Event::Evict { cell: CELL.into() });
    shell.send(Event::Rebalance { cells: 1 });
    assert_eq!(shell.releases(), 1);
}

#[test]
fn a_drain_proves_a_cell_it_caught_between_the_halves_of_a_swap() {
    let mut shell = Shell::new();
    assert_eq!(shell.request(CELL), Some(Ok(())));
    shell.hold_stops = true;
    shell.change_generation();
    shell.send(Event::ReleaseAll);
    shell.log.clear();

    shell.finish_held_stop();

    let restart = shell.position(|effect| matches!(effect, Effect::StartRuntime { .. }));
    let proof = shell.position(|effect| matches!(effect, Effect::EnsureDurable { .. }));
    let release = shell.position(|effect| matches!(effect, Effect::ReleaseOwner { .. }));
    assert!(restart < proof && proof < release);
}

fn is_cleanup(effect: &Effect) -> bool {
    matches!(
        effect,
        Effect::StopRuntime {
            cause: StopCause::Cleanup,
            ..
        }
    )
}

/// A node whose resident cell stopped for a swap and did not start again. The
/// stop which must prove and close the cell's database is held.
fn after_a_failed_swap_restart() -> Shell {
    let mut shell = Shell::new();
    assert_eq!(shell.request(CELL), Some(Ok(())));
    shell.hold_stops = true;
    shell.change_generation();
    shell.fail_start = true;
    let swap_stop = shell.held_stop.take().expect("the swap stop is held");
    shell.log.clear();
    shell.send(Event::RuntimeStopped { op: swap_stop });
    shell.fail_start = false;
    shell
}

#[test]
fn a_failed_swap_restart_proves_the_cell_before_its_release() {
    let mut shell = after_a_failed_swap_restart();
    shell.send(Event::ReleaseAll);
    assert_eq!(shell.releases(), 0, "the cell was released with no proof");

    shell.finish_held_stop();

    assert!(
        shell.position(is_cleanup) < shell.position(|e| matches!(e, Effect::ReleaseOwner { .. }))
    );
}

#[test]
fn a_failed_swap_restart_proves_the_cell_before_its_next_epoch() {
    let mut shell = after_a_failed_swap_restart();
    assert_eq!(shell.request(CELL), None, "the request waits for the proof");
    assert_eq!(
        shell.count(|effect| matches!(effect, Effect::CasOwner { .. })),
        0,
        "the next epoch restores without the unproven writes"
    );

    shell.finish_held_stop();

    assert_eq!(shell.request(CELL), Some(Ok(())));
}

#[test]
fn a_failed_first_start_closes_the_database_before_the_cell_parks() {
    let mut shell = Shell::new();
    shell.fail_start = true;
    shell.hold_stops = true;
    assert_eq!(shell.request(CELL), Some(Err(RequestError::RuntimeFailed)));
    assert_eq!(shell.count(is_cleanup), 1, "the database stays open");
    assert!(!shell.is_dormant(CELL));

    shell.finish_held_stop();

    assert!(shell.is_dormant(CELL));
    assert_eq!(shell.state.occupied(), 0);
}

/// The cleanup of a failed start reports that the device failed the database.
fn after_an_unreadable_cleanup() -> Shell {
    let mut shell = after_a_failed_swap_restart();
    let cleanup = shell.held_stop.take().expect("the cleanup is held");
    shell.log.clear();
    shell.send(Event::RuntimeStopFailed { op: cleanup });
    shell
}

fn is_reset(effect: &Effect) -> bool {
    matches!(
        effect,
        Effect::StopRuntime {
            cause: StopCause::Reset,
            bounded: false,
            ..
        }
    )
}

#[test]
fn an_unreadable_cleanup_discards_the_database_and_keeps_the_record() {
    let mut shell = after_an_unreadable_cleanup();
    assert_eq!(shell.count(is_reset), 1);
    shell.finish_held_stop();
    assert_eq!(shell.state.occupied(), 0);

    shell.send(Event::Rebalance { cells: 4 });
    shell.send(Event::ReleaseAll);
    assert_eq!(shell.releases(), 0, "the log can hold the last writes");
}

#[test]
fn a_cell_restores_at_a_new_epoch_after_an_unreadable_cleanup() {
    let mut shell = after_an_unreadable_cleanup();
    shell.finish_held_stop();
    assert_eq!(shell.request(CELL), Some(Ok(())));
    let claim = shell.position(|effect| matches!(effect, Effect::CasOwner { epoch: 2, .. }));
    let restore = shell.position(|effect| matches!(effect, Effect::Restore { .. }));
    assert!(claim < restore);
}

impl Shell {
    /// An operator's eviction, with the release of the record or without, and
    /// what the node answered.
    fn evict(&mut self, cell: &str, release: bool) -> Result<EvictionAdmission, EvictError> {
        let request = self.next_request;
        self.next_request += 1;
        self.send(Event::EvictRequested {
            request,
            cell: cell.into(),
            release,
            now_mono_ms: request,
        });
        let answer = self.log.iter().find_map(|effect| match effect {
            Effect::EvictionAdmission {
                request: answered,
                result,
            } if *answered == request => Some(*result),
            _ => None,
        });
        answer.expect("every eviction is answered")
    }
}

const TRANSITIONING: Result<EvictionAdmission, EvictError> =
    Err(EvictError::Refused(EvictRefusal::CellTransitioning));

#[test]
fn an_operator_cannot_release_a_cell_that_the_node_keeps() {
    for mut shell in [after_a_failed_restore(CELL), after_an_unrestored_claim()] {
        assert_eq!(shell.evict(CELL, true), TRANSITIONING);
        assert_eq!(shell.releases(), 0);
        assert!(shell.is_dormant(CELL));
    }
}

#[test]
fn an_operator_releases_a_resident_cell_after_its_proof_and_its_stop() {
    let mut shell = Shell::new();
    assert_eq!(shell.request(CELL), Some(Ok(())));
    assert_eq!(shell.evict(CELL, true), Ok(EvictionAdmission::Pending));
    let proof = shell.position(|effect| matches!(effect, Effect::EnsureDurable { .. }));
    let stop = shell.position(|effect| matches!(effect, Effect::StopRuntime { .. }));
    let release = shell.position(|effect| matches!(effect, Effect::ReleaseOwner { .. }));
    assert!(proof < stop && stop < release);
}

/// The stop of an eviction that keeps the record is on its way: its answer
/// does not promise a release. The next try finds the cell dormant.
#[test]
fn an_operator_cannot_release_through_an_eviction_that_keeps_the_record() {
    let mut shell = Shell::new();
    assert_eq!(shell.request(CELL), Some(Ok(())));
    shell.hold_stops = true;
    assert_eq!(shell.evict(CELL, false), Ok(EvictionAdmission::Pending));
    assert_eq!(shell.evict(CELL, true), TRANSITIONING);
    assert_eq!(shell.evict(CELL, false), Ok(EvictionAdmission::Pending));
    shell.finish_held_stop();
    assert_eq!(shell.releases(), 0);
    assert_eq!(shell.evict(CELL, true), Ok(EvictionAdmission::Absent));
    assert_eq!(shell.releases(), 1);
    // The write of the record is out: a second one would race it.
    assert_eq!(shell.evict(CELL, true), TRANSITIONING);
    assert_eq!(shell.releases(), 1);
}

/// A database that the device failed is discarded without a proof. Its last
/// writes can be in this node's log alone, so the record stays.
#[test]
fn an_operator_does_not_release_a_cell_that_was_reset() {
    let mut shell = Shell::new();
    shell.fail_start = true;
    shell.hold_stops = true;
    shell.request(CELL);
    let op = shell.held_stop.take().expect("the cleanup is held");
    shell.hold_stops = false;
    shell.send(Event::RuntimeStopFailed { op });
    assert!(
        shell.count(|effect| matches!(
            effect,
            Effect::StopRuntime {
                cause: StopCause::Reset,
                ..
            }
        )) == 1
    );
    let _ = shell.evict(CELL, true);
    assert_eq!(shell.releases(), 0);
}
