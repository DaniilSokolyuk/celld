//! A cell's alarm against the ways the cell leaves this node: an eviction, and
//! a move to another node.

use celld_logic::pressure::PressureConfig;
use celld_logic::wake::AlarmSnapshot;
use celld_logic::{
    on_event, CasOutcome, Config, Effect, Event, Failure, OwnershipOnEvict, Phase, RestoreOutcome,
    State, Timer,
};
use std::collections::VecDeque;

const WALL_MS: u64 = 1_800_000_000_000;
const HOUR_MS: u64 = 3_600_000;
const CELL: &str = "cell";

fn config() -> Config {
    Config {
        max_resident: 64,
        max_activations: 64,
        max_evictions: 4,
        max_releases: 4,
        max_outbound_websockets: 1,
        ownership_on_evict: OwnershipOnEvict::Sticky,
        require_node_lease: false,
        peer_protocol: 1,
        operation_deadline_ms: Some(15_000),
        owner_log_recovery_backoff_ms: 1_000,
        owner_log_recovery_attempts: 1,
        alarm_resident_ms: 0,
        idle_evict_ms: None,
        pressure: PressureConfig::default(),
    }
}

/// Apply `event` and answer what it leads to with success, but for the effects
/// that `hold` names. Returns every effect.
fn settle(state: &mut State, event: Event, hold: fn(&Effect) -> bool) -> Vec<Effect> {
    let mut seen = Vec::new();
    let mut events = VecDeque::from([event]);
    while let Some(event) = events.pop_front() {
        let effects = on_event(state, event);
        state.validate().unwrap();
        for effect in effects {
            seen.push(effect.clone());
            if hold(&effect) {
                continue;
            }
            events.extend(match effect {
                Effect::ReadOwner { op, .. } => Some(Event::OwnerRead {
                    op,
                    now_ms: WALL_MS,
                    result: Ok(None),
                }),
                Effect::CasOwner { op, .. } => Some(Event::OwnerCasCompleted {
                    op,
                    result: Ok(CasOutcome::Applied),
                }),
                Effect::Restore { op, .. } => Some(Event::RestoreCompleted {
                    op,
                    result: Ok(RestoreOutcome {
                        restored: false,
                        alarm: None,
                    }),
                }),
                Effect::StartRuntime { op, .. } => Some(Event::RuntimeStarted {
                    op,
                    isolate: None,
                    generation: 0,
                    result: Ok(()),
                }),
                Effect::Publish { op, .. } => Some(Event::Published { op, result: Ok(()) }),
                Effect::Complete { request, result } => {
                    result.expect("the request is served");
                    Some(Event::ActivityFinished { request })
                }
                Effect::EnsureDurable { op, .. } => {
                    Some(Event::DurabilityChecked { op, result: Ok(()) })
                }
                Effect::StopRuntime { op, .. } => Some(Event::RuntimeStopped { op }),
                _ => None,
            });
        }
    }
    seen
}

fn nothing(_: &Effect) -> bool {
    false
}

/// A node with one resident cell.
fn node() -> State {
    let mut state = State::new("node", config());
    settle(
        &mut state,
        Event::RequestAt {
            request: 1,
            cell: CELL.into(),
            now_mono_ms: 1,
        },
        nothing,
    );
    assert!(matches!(state.phase(CELL), Some(Phase::Resident { .. })));
    state
}

fn observed(in_ms: u64, covered: bool) -> Event {
    Event::AlarmObserved {
        cell: CELL.into(),
        alarm: AlarmSnapshot::without_wake(Some((WALL_MS + in_ms) as i64)),
        covered,
        now_ms: WALL_MS,
        now_mono_ms: 10,
    }
}

/// The alarm timer that the effects armed last.
fn alarm_timer(effects: &[Effect]) -> Timer {
    let timer = effects.iter().rev().find_map(|effect| match effect {
        Effect::ScheduleTimer {
            timer: timer @ Timer::CellAlarm { .. },
            ..
        } => Some(timer.clone()),
        _ => None,
    });
    timer.expect("the alarm has a timer")
}

fn due(timer: Timer, in_ms: u64) -> Event {
    Event::TimerFired {
        timer,
        now_ms: WALL_MS + in_ms,
        now_mono_ms: 10 + in_ms,
    }
}

/// Report an alarm while an eviction proves the cell. Returns whether the
/// eviction still ends.
fn evicts_past_a_report(in_ms: u64, covered: bool) -> bool {
    let mut state = node();
    settle(&mut state, observed(2 * HOUR_MS, true), nothing);
    let evict = Event::Evict { cell: CELL.into() };
    let effects = settle(&mut state, evict, |effect| {
        matches!(effect, Effect::EnsureDurable { .. })
    });
    let proof = effects.iter().find_map(|effect| match effect {
        Effect::EnsureDurable { op, .. } => Some(*op),
        _ => None,
    });
    settle(&mut state, observed(in_ms, covered), nothing);
    let proved = Event::DurabilityChecked {
        op: proof.expect("the eviction proves the cell"),
        result: Ok(()),
    };
    settle(&mut state, proved, nothing);
    matches!(state.phase(CELL), Some(Phase::Dormant { .. }))
}

#[test]
fn a_report_that_only_confirms_the_alarm_does_not_cancel_an_eviction() {
    assert!(evicts_past_a_report(2 * HOUR_MS, true));
}

#[test]
fn a_new_alarm_or_a_lost_entry_cancels_an_eviction() {
    assert!(!evicts_past_a_report(3 * HOUR_MS, true));
    assert!(!evicts_past_a_report(2 * HOUR_MS, false));
}

#[test]
fn a_failed_alarm_does_not_cover_the_one_that_its_handler_set() {
    let mut state = node();
    let armed = settle(&mut state, observed(1_000, true), nothing);
    let fired = settle(&mut state, due(alarm_timer(&armed), 1_000), nothing);
    let (op, epoch) = fired
        .iter()
        .find_map(|effect| match effect {
            Effect::FireAlarm { op, epoch, .. } => Some((*op, *epoch)),
            _ => None,
        })
        .expect("the alarm fires");
    // The handler sets another alarm, whose entry is not written yet.
    settle(&mut state, observed(HOUR_MS, false), nothing);
    settle(
        &mut state,
        Event::AlarmFinished {
            op,
            cell: CELL.into(),
            epoch,
            now_ms: WALL_MS + 2_000,
            now_mono_ms: 2_010,
            result: Err(Failure::Definite),
        },
        nothing,
    );
    // A node that stops, or sheds under pressure, does not keep a cell because
    // its alarm is near.
    settle(&mut state, Event::ReleaseAll, nothing);
    assert!(
        matches!(state.phase(CELL), Some(Phase::Resident { .. })),
        "{:?}",
        state.phase(CELL)
    );
    // It leaves once the entry of the new alarm is there.
    settle(&mut state, observed(HOUR_MS, true), nothing);
    assert!(!matches!(state.phase(CELL), Some(Phase::Resident { .. })));
}

/// The deadline of an operation says nothing about a handler that runs.
#[test]
fn an_alarm_that_runs_has_no_operation_deadline() {
    let mut state = node();
    let armed = settle(&mut state, observed(1_000, true), nothing);
    let fired = settle(&mut state, due(alarm_timer(&armed), 1_000), nothing);
    assert!(fired
        .iter()
        .any(|effect| matches!(effect, Effect::FireAlarm { .. })));
    for effect in fired {
        if let Effect::ScheduleTimer { timer, at_mono_ms } = effect {
            let effects = settle(&mut state, due(timer, at_mono_ms), nothing);
            assert!(effects.is_empty(), "{effects:?}");
        }
    }
}
