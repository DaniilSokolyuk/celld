//! A cell's alarm against the ways the cell leaves this node: an eviction, and
//! a move to another node.

use celld_logic::isolate::HeapId;
use celld_logic::pressure::PressureConfig;
use celld_logic::wake::{AlarmSnapshot, AlarmSource, PublicationId};
use celld_logic::{
    on_event, AdoptedCell, CasOutcome, Config, Effect, Event, Failure, OwnershipOnEvict, Phase,
    RestoreOutcome, RestoredAlarm, State, Timer, WakeHintScope,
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
                    generation: state.current_generation(),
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
    node_with(config())
}

fn node_with(config: Config) -> State {
    let mut state = State::new("node", config);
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

fn starts_activation(effects: &[Effect]) -> bool {
    effects
        .iter()
        .any(|effect| matches!(effect, Effect::ReadOwner { .. }))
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

/// A dormant cell with an alarm, whose record a move is giving to another node.
/// Returns the alarm's timer and the operation of the release.
fn moving() -> (State, Timer, u64) {
    let mut state = node();
    let armed = settle(&mut state, observed(HOUR_MS, true), nothing);
    settle(&mut state, Event::Evict { cell: CELL.into() }, nothing);
    let effects = settle(&mut state, Event::Rebalance { cells: 1 }, nothing);
    let release = effects.iter().find_map(|effect| match effect {
        Effect::ReleaseOwner { op, .. } => Some(*op),
        _ => None,
    });
    let release = release.expect("the move releases the record");
    (state, alarm_timer(&armed), release)
}

fn hint(scope: WakeHintScope) -> Event {
    Event::WakeHint {
        cell: CELL.into(),
        entry_ms: (WALL_MS + HOUR_MS) as i64,
        scope,
    }
}

/// An alarm that comes due inside a move waits for its end, as a request does.
/// The late reply of the release otherwise lands on the activation.
#[test]
fn an_alarm_waits_for_the_move_of_its_cell() {
    let wakes: [fn(Timer) -> Event; 3] = [
        |timer| due(timer, HOUR_MS),
        |_| hint(WakeHintScope::Owned),
        |_| hint(WakeHintScope::Fleet),
    ];
    for wake in wakes {
        // The record leaves, but no node takes it.
        let (mut state, timer, op) = moving();
        let effects = settle(&mut state, wake(timer), nothing);
        assert!(!starts_activation(&effects), "{effects:?}");
        let released = Event::OwnerReleased {
            op,
            result: Ok(CasOutcome::Applied),
        };
        let effects = settle(&mut state, released, nothing);
        let adopt = effects.iter().find_map(|effect| match effect {
            Effect::AdoptReleased { op, .. } => Some(*op),
            _ => None,
        });
        let failed = Event::SuccessorAdopted {
            op: adopt.expect("a peer is asked to take the cell"),
            result: Err(Failure::Definite),
        };
        let effects = settle(&mut state, failed, nothing);
        assert!(starts_activation(&effects), "{effects:?}");

        // The record does not leave.
        let (mut state, timer, op) = moving();
        settle(&mut state, wake(timer), nothing);
        let failed = Event::OwnerReleased {
            op,
            result: Err(Failure::Definite),
        };
        let effects = settle(&mut state, failed, nothing);
        assert!(starts_activation(&effects), "{effects:?}");
    }
}

/// The scan looks ahead. A cell that left memory here has a timer, and stays out
/// until it ends. The entry of another alarm can be news: another node set it.
#[test]
fn a_hint_ahead_of_time_does_not_start_a_cell_that_has_a_timer() {
    let hint = |entry_ms: u64| Event::WakeHint {
        cell: CELL.into(),
        entry_ms: entry_ms as i64,
        scope: WakeHintScope::Fleet,
    };
    let evicted = || {
        let mut state = node();
        let armed = settle(&mut state, observed(HOUR_MS + 30_000, true), nothing);
        settle(&mut state, Event::Evict { cell: CELL.into() }, nothing);
        assert!(matches!(state.phase(CELL), Some(Phase::Dormant { .. })));
        (state, alarm_timer(&armed))
    };

    let (mut state, timer) = evicted();
    let effects = settle(&mut state, hint(WALL_MS + HOUR_MS), nothing);
    assert!(!starts_activation(&effects), "{effects:?}");
    let effects = settle(&mut state, due(timer, HOUR_MS + 30_000), nothing);
    assert!(starts_activation(&effects), "{effects:?}");

    let (mut state, _) = evicted();
    let effects = settle(&mut state, hint(WALL_MS + HOUR_MS - 60_000), nothing);
    assert!(starts_activation(&effects), "{effects:?}");
}

/// The node that gave a cell away has no alarm to fire for it.
#[test]
fn a_moved_cell_leaves_no_alarm_behind() {
    let (mut state, timer, op) = moving();
    let released = Event::OwnerReleased {
        op,
        result: Ok(CasOutcome::Applied),
    };
    let effects = settle(&mut state, released, nothing);
    let adopt = effects.iter().find_map(|effect| match effect {
        Effect::AdoptReleased { op, .. } => Some(*op),
        _ => None,
    });
    let adopted = Event::SuccessorAdopted {
        op: adopt.expect("a peer is asked to take the cell"),
        result: Ok(AdoptedCell {
            node: "peer".into(),
            addr: "peer:1".into(),
            epoch: 2,
            peer_protocol: 1,
        }),
    };
    settle(&mut state, adopted, nothing);
    assert!(matches!(state.phase(CELL), Some(Phase::Remote { .. })));
    let effects = settle(&mut state, due(timer, HOUR_MS), nothing);
    assert!(effects.is_empty(), "{effects:?}");
}

/// A runtime can fail to start for good, as when a deployment has dropped the
/// class. The alarm that is due must not claim the cell again at once.
#[test]
fn a_due_alarm_of_a_cell_that_cannot_start_waits_a_minute() {
    let starts = |effect: &Effect| matches!(effect, Effect::StartRuntime { .. });
    let mut state = State::new("node", config());
    let request = Event::RequestAt {
        request: 1,
        cell: CELL.into(),
        now_mono_ms: 1,
    };
    let effects = settle(&mut state, request, |effect| {
        matches!(effect, Effect::Restore { .. })
    });
    let op = effects.iter().find_map(|effect| match effect {
        Effect::Restore { op, .. } => Some(*op),
        _ => None,
    });
    let restored = Event::RestoreCompleted {
        op: op.expect("the cell is restored"),
        result: Ok(RestoreOutcome {
            restored: true,
            alarm: Some(RestoredAlarm {
                at_ms: WALL_MS as i64,
                covered: true,
            }),
        }),
    };
    let effects = settle(&mut state, restored, starts);
    let early = alarm_timer(&effects);
    let op = effects.iter().find_map(|effect| match effect {
        Effect::StartRuntime { op, .. } => Some(*op),
        _ => None,
    });
    let failed = Event::RuntimeStarted {
        op: op.expect("the cell starts"),
        isolate: None,
        generation: 0,
        result: Err(Failure::Definite),
    };
    let mut effects = on_event(&mut state, failed);
    let stop = effects.iter().find_map(|effect| match effect {
        Effect::StopRuntime { op, .. } => Some(*op),
        _ => None,
    });
    let stopped = Event::RuntimeStopped {
        op: stop.expect("the failed start is cleaned up"),
    };
    effects.extend(on_event(&mut state, stopped));
    assert!(matches!(state.phase(CELL), Some(Phase::Dormant { .. })));

    assert!(!starts_activation(&settle(
        &mut state,
        due(early, 0),
        starts
    )));
    let (timer, at_mono_ms) = effects
        .iter()
        .find_map(|effect| match effect {
            Effect::ScheduleTimer {
                timer: timer @ Timer::CellAlarm { .. },
                at_mono_ms,
            } => Some((timer.clone(), *at_mono_ms)),
            _ => None,
        })
        .expect("the alarm is not forgotten");
    assert!(at_mono_ms >= 60_000, "{at_mono_ms}");
    assert!(starts_activation(&settle(
        &mut state,
        due(timer, at_mono_ms),
        starts
    )));
}

fn hold(unwaited: &[&str]) -> Event {
    Event::HoldAlarms {
        unwaited_classes: unwaited.iter().map(|class| class.to_string()).collect(),
        handlers_until_mono_ms: 0,
    }
}

fn fires(effects: &[Effect]) -> Option<(u64, u64)> {
    effects.iter().find_map(|effect| match effect {
        Effect::FireAlarm { op, epoch, .. } => Some((*op, *epoch)),
        _ => None,
    })
}

/// A node that leaves lets a handler finish, and starts none.
#[test]
fn a_node_that_leaves_waits_for_the_alarm_that_runs_and_starts_no_other() {
    let mut state = node();
    let armed = settle(&mut state, observed(1_000, true), nothing);
    let fired = settle(&mut state, due(alarm_timer(&armed), 1_000), nothing);
    let (op, epoch) = fires(&fired).expect("the alarm fires");
    settle(&mut state, hold(&[]), nothing);
    assert_eq!(state.running_alarms(), 1);

    // An operator that evicts the cell meanwhile is refused.
    let evict = Event::Evict { cell: CELL.into() };
    settle(&mut state, evict, nothing);
    assert!(matches!(state.phase(CELL), Some(Phase::Resident { .. })));

    let finished = Event::AlarmFinished {
        op,
        cell: CELL.into(),
        epoch,
        now_ms: WALL_MS + 2_000,
        now_mono_ms: 2_010,
        result: Ok((
            AlarmSnapshot::without_wake(Some((WALL_MS + 3_000) as i64)),
            true,
            None,
        )),
    };
    let armed = settle(&mut state, finished, nothing);
    assert_eq!(state.running_alarms(), 0);
    let effects = settle(&mut state, due(alarm_timer(&armed), 3_000), nothing);
    assert_eq!(fires(&effects), None);
    // Nor does the alarm that is due keep the cell from its successor.
    settle(&mut state, Event::ReleaseAll, |effect| {
        matches!(effect, Effect::EnsureDurable { .. })
    });
    let effects = settle(&mut state, due(alarm_timer(&effects), 3_100), nothing);
    assert_eq!(fires(&effects), None);
    assert!(matches!(
        state.phase(CELL),
        Some(Phase::EnsuringDurability { .. })
    ));
}

#[test]
fn a_node_that_leaves_wakes_no_cell_for_its_alarm() {
    let mut state = node();
    let armed = settle(&mut state, observed(HOUR_MS, true), nothing);
    settle(&mut state, Event::Evict { cell: CELL.into() }, nothing);
    settle(&mut state, hold(&[]), nothing);
    let wakes = [
        due(alarm_timer(&armed), HOUR_MS),
        hint(WakeHintScope::Owned),
        hint(WakeHintScope::Fleet),
    ];
    for wake in wakes {
        let effects = settle(&mut state, wake, nothing);
        assert!(!starts_activation(&effects), "{effects:?}");
    }
}

/// The alarm of a container class sleeps for as long as the container runs.
#[test]
fn a_node_that_leaves_does_not_wait_for_a_class_it_is_told_not_to() {
    let mut state = State::new("node", config());
    let cell = "Sandbox:one:two";
    let request = Event::RequestAt {
        request: 1,
        cell: cell.into(),
        now_mono_ms: 1,
    };
    settle(&mut state, request, nothing);
    let observed = Event::AlarmObserved {
        cell: cell.into(),
        alarm: AlarmSnapshot::without_wake(Some(WALL_MS as i64)),
        covered: true,
        now_ms: WALL_MS,
        now_mono_ms: 10,
    };
    let armed = settle(&mut state, observed, nothing);
    let fired = settle(&mut state, due(alarm_timer(&armed), 0), nothing);
    assert!(fires(&fired).is_some());
    settle(&mut state, hold(&["Other"]), nothing);
    assert_eq!(state.running_alarms(), 1);
    settle(&mut state, hold(&["Sandbox"]), nothing);
    assert_eq!(state.running_alarms(), 0);
}

/// Fire the alarm of a cell whose handler sets another one. The runtime tells
/// of that one at once, before its entry is written, and tells again how the
/// handler ended. Returns whether the cell can leave memory.
fn leaves_after_arming_itself(told: u64, returned: u64, returned_covered: bool) -> bool {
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
    settle(&mut state, observed(told, false), nothing);
    let finished = Event::AlarmFinished {
        op,
        cell: CELL.into(),
        epoch,
        now_ms: WALL_MS + 2_000,
        now_mono_ms: 2_010,
        result: Ok((
            AlarmSnapshot::without_wake(Some((WALL_MS + returned) as i64)),
            returned_covered,
            None,
        )),
    };
    settle(&mut state, finished, nothing);
    settle(&mut state, Event::Evict { cell: CELL.into() }, nothing);
    matches!(state.phase(CELL), Some(Phase::Dormant { .. }))
}

#[test]
fn a_cell_that_arms_itself_in_its_alarm_can_leave() {
    assert!(leaves_after_arming_itself(HOUR_MS, HOUR_MS, true));
}

#[test]
fn a_cell_whose_newest_alarm_has_no_entry_stays() {
    // The entry is not there, or it is that of an older alarm.
    assert!(!leaves_after_arming_itself(HOUR_MS, HOUR_MS, false));
    assert!(!leaves_after_arming_itself(2 * HOUR_MS, HOUR_MS, true));
}

/// A cell on an old deployment whose alarm handler runs.
struct Swap {
    state: State,
    cell: &'static str,
    /// The operation of the alarm that runs.
    alarm: u64,
}

const MAX_AGE_MS: u64 = 60_000;
/// When the new deployment comes. The alarm has run for a while then.
const DEPLOYED_MS: u64 = 5_000;

impl Swap {
    fn request(&mut self, request: u64, now_mono_ms: u64) -> bool {
        let event = Event::RequestAt {
            request,
            cell: self.cell.into(),
            now_mono_ms,
        };
        // The request stays active until `finish`.
        serves(&settle(&mut self.state, event, is_complete), request)
    }

    fn finish(&mut self, request: u64) -> Vec<Effect> {
        settle(
            &mut self.state,
            Event::ActivityFinished { request },
            nothing,
        )
    }

    fn deploy(&mut self) -> Vec<Effect> {
        let event = Event::GenerationChanged {
            generation: 1,
            now_mono_ms: DEPLOYED_MS,
            max_age_ms: MAX_AGE_MS,
            eager_classes: Vec::new(),
        };
        settle(&mut self.state, event, nothing)
    }

    fn arm(&mut self, in_ms: u64) -> Timer {
        let event = Event::AlarmObserved {
            cell: self.cell.into(),
            alarm: AlarmSnapshot::without_wake(Some((WALL_MS + in_ms) as i64)),
            covered: true,
            now_ms: WALL_MS,
            now_mono_ms: 10,
        };
        alarm_timer(&settle(&mut self.state, event, nothing))
    }

    /// The handler ends, and has set the next alarm.
    fn alarm_ends(&mut self, at_ms: u64, next_ms: u64) -> Vec<Effect> {
        let event = Event::AlarmFinished {
            op: self.alarm,
            cell: self.cell.into(),
            epoch: 1,
            now_ms: WALL_MS + at_ms,
            now_mono_ms: at_ms,
            result: Ok((
                AlarmSnapshot::without_wake(Some((WALL_MS + next_ms) as i64)),
                true,
                None,
            )),
        };
        settle(&mut self.state, event, nothing)
    }

    fn moved(&self) -> bool {
        self.state.cell_generation(self.cell) == Some(1)
    }
}

fn is_complete(effect: &Effect) -> bool {
    matches!(effect, Effect::Complete { .. })
}

fn serves(effects: &[Effect], wanted: u64) -> bool {
    effects.iter().any(|effect| {
        matches!(effect, Effect::Complete { request, result: Ok(_) } if *request == wanted)
    })
}

/// A resident cell with no alarm yet.
fn resident(cell: &'static str) -> Swap {
    let mut swap = Swap {
        state: State::new("node", config()),
        cell,
        alarm: 0,
    };
    assert!(swap.request(1, 1));
    swap.finish(1);
    swap
}

/// The same with its alarm handler running.
fn ringing(cell: &'static str) -> Swap {
    let mut swap = resident(cell);
    let timer = swap.arm(1_000);
    let fired = settle(&mut swap.state, due(timer, 1_000), nothing);
    swap.alarm = fires(&fired).expect("the alarm fires").0;
    swap
}

#[test]
fn a_cell_serves_on_the_old_version_until_its_alarm_ends() {
    let mut swap = ringing(CELL);
    swap.deploy();
    for request in 2..50 {
        assert!(swap.request(request, DEPLOYED_MS + request));
        swap.finish(request);
    }
    assert!(!swap.moved());
    let effects = swap.alarm_ends(20_000, HOUR_MS);
    assert!(swap.moved(), "{effects:?}");
}

/// Requests that come without a pause do not keep the cell after its alarm.
#[test]
fn a_cell_takes_no_request_after_its_alarm_has_ended() {
    let mut swap = ringing(CELL);
    swap.deploy();
    assert!(swap.request(2, 6_000));
    swap.alarm_ends(7_000, HOUR_MS);
    assert!(!swap.request(3, 8_000), "it waits for the new version");
    let effects = swap.finish(2);
    assert!(swap.moved() && serves(&effects, 3), "{effects:?}");
}

/// The schedule of a script takes the request that arms the new one, so it
/// stays reserved for the move.
#[test]
fn the_cell_of_a_schedule_answers_only_on_the_new_version() {
    let mut swap = ringing(".cron:app");
    swap.deploy();
    assert!(!swap.request(2, 6_000));
    let effects = swap.alarm_ends(20_000, HOUR_MS);
    assert!(swap.moved() && serves(&effects, 2), "{effects:?}");
}

/// An alarm that comes due on a cell that waits for its last request gives the
/// cell back until it ends.
#[test]
fn an_alarm_that_starts_before_the_move_does_not_hold_the_requests() {
    let mut swap = resident(CELL);
    let timer = swap.arm(6_000);
    assert!(swap.request(2, 4_000));
    swap.deploy();
    assert!(!swap.request(3, 5_500), "the cell waits for request 2");
    let fired = settle(&mut swap.state, due(timer, 6_000), is_complete);
    swap.alarm = fires(&fired).expect("the alarm fires").0;
    assert!(serves(&fired, 3), "{fired:?}");
    assert!(swap.request(4, 7_000));
    for request in 2..5 {
        swap.finish(request);
    }
    assert!(!swap.moved());
    swap.alarm_ends(20_000, HOUR_MS);
    assert!(swap.moved());
}

/// The maximum age cuts the handler, and an alarm that arms itself again at
/// once starts on the new version only.
#[test]
fn an_alarm_does_not_keep_a_cell_past_the_maximum_age() {
    let mut swap = ringing(CELL);
    swap.deploy();
    let end = DEPLOYED_MS + MAX_AGE_MS;
    assert!(swap.request(2, end - 1));
    // The node looks once in a second.
    let any = Timer::CellAlarm {
        cell: "other".into(),
        generation: 0,
    };
    settle(&mut swap.state, due(any, end - 10), nothing);
    let cut = swap.request(3, end);
    assert!(!cut, "it waits for the new version");
    let effects = swap.alarm_ends(end + 10, end + 11);
    let timer = alarm_timer(&effects);
    let effects = settle(&mut swap.state, due(timer, end + 11), nothing);
    assert_eq!(fires(&effects), None, "the old version still runs");
    let timer = alarm_timer(&effects);
    let effects = swap.finish(2);
    assert!(swap.moved() && serves(&effects, 3), "{effects:?}");
    let effects = settle(&mut swap.state, due(timer, end + 200), nothing);
    assert!(fires(&effects).is_some());
}

/// A donor stops to wait while the successor still claims the cell. The claim
/// ends alone, and the cell is the successor's: its alarm wakes it there.
#[test]
fn a_claim_that_its_donor_gave_up_still_wakes_for_the_alarm() {
    let mut state = State::new("node", config());
    let offer = Event::HandoffRequestAt {
        request: 1,
        cell: CELL.into(),
        now_ms: WALL_MS,
        now_mono_ms: 1,
    };
    let effects = settle(&mut state, offer, |effect| {
        matches!(effect, Effect::CasOwner { .. })
    });
    let claim = effects.iter().find_map(|effect| match effect {
        Effect::CasOwner { op, .. } => Some(*op),
        _ => None,
    });
    settle(&mut state, Event::Cancel { request: 1 }, nothing);
    let claimed = Event::OwnerCasCompleted {
        op: claim.expect("the successor claims the cell"),
        result: Ok(CasOutcome::Applied),
    };
    let effects = settle(&mut state, claimed, nothing);
    assert!(
        matches!(state.phase(CELL), Some(Phase::Dormant { .. })),
        "{effects:?}"
    );
    let effects = settle(&mut state, hint(WakeHintScope::Owned), nothing);
    assert!(starts_activation(&effects), "{effects:?}");
}

/// A heap over its limit fails what its cells run, the alarm too. Such a cell
/// does not stay for its alarm, deployment or not.
#[test]
fn an_alarm_does_not_keep_a_cell_in_a_condemned_heap() {
    let mut state = State::new("node", config());
    let request = Event::RequestAt {
        request: 1,
        cell: CELL.into(),
        now_mono_ms: 1,
    };
    let effects = settle(&mut state, request, |effect| {
        matches!(effect, Effect::StartRuntime { .. })
    });
    let start = effects.iter().find_map(|effect| match effect {
        Effect::StartRuntime { op, .. } => Some(*op),
        _ => None,
    });
    let started = Event::RuntimeStarted {
        op: start.expect("the cell starts"),
        isolate: Some(HeapId::new(1)),
        generation: 0,
        result: Ok(()),
    };
    settle(&mut state, started, nothing);
    let armed = settle(&mut state, observed(1_000, true), nothing);
    let fired = settle(&mut state, due(alarm_timer(&armed), 1_000), nothing);
    assert!(fires(&fired).is_some());
    let condemned = Event::HeapsCondemned {
        heaps: vec![HeapId::new(1)],
        now_mono_ms: 2_000,
    };
    let effects = settle(&mut state, condemned, nothing);
    let cut = |effect: &Effect| matches!(effect, Effect::CancelCellActivity { alarm: Some(_), .. });
    assert!(effects.iter().any(cut), "{effects:?}");
}

/// A cell sleeps with an alarm that comes due after a second, and what `fails`
/// names fails until `heals_ms`. Returns when the alarm claimed the cell, until
/// it ran or ten minutes were over.
fn claims(fails: fn(&Effect) -> bool, heals_ms: u64) -> (Vec<u64>, Option<u64>) {
    let mut state = node();
    let mut effects = settle(&mut state, observed(1_000, true), nothing);
    let evict = Event::Evict { cell: CELL.into() };
    effects.extend(settle(&mut state, evict, nothing));
    assert!(matches!(state.phase(CELL), Some(Phase::Dormant { .. })));

    let mut timers: Vec<(u64, Timer)> = Vec::new();
    let mut claimed = Vec::new();
    loop {
        timers.extend(effects.drain(..).filter_map(|effect| match effect {
            Effect::ScheduleTimer {
                timer: timer @ Timer::CellAlarm { .. },
                at_mono_ms,
            } => Some((at_mono_ms.saturating_sub(10), timer)),
            _ => None,
        }));
        let next = (0..timers.len()).min_by_key(|at| timers[*at].0);
        let (at, timer) = timers.swap_remove(next.expect("the alarm is not forgotten"));
        if at > 600_000 {
            return (claimed, None);
        }
        let mut events = VecDeque::from([due(timer, at)]);
        while let Some(event) = events.pop_front() {
            // A restore that succeeds reports the alarm that it finds.
            let restores: fn(&Effect) -> bool = |effect| matches!(effect, Effect::Restore { .. });
            let holds = if at < heals_ms { fails } else { restores };
            for effect in settle(&mut state, event, holds) {
                match &effect {
                    Effect::ReadOwner { .. } => claimed.push(at),
                    Effect::FireAlarm { .. } => return (claimed, Some(at)),
                    _ => {}
                }
                if at < heals_ms && fails(&effect) {
                    events.push_back(failure(&effect));
                } else if let (Effect::Restore { op, .. }, true) = (&effect, at >= heals_ms) {
                    let alarm = Some(RestoredAlarm {
                        at_ms: (WALL_MS + 1_000) as i64,
                        covered: true,
                    });
                    events.push_back(Event::RestoreCompleted {
                        op: *op,
                        result: Ok(RestoreOutcome {
                            restored: true,
                            alarm,
                        }),
                    });
                }
                effects.push(effect);
            }
        }
    }
}

fn failure(effect: &Effect) -> Event {
    let failed = Failure::Definite;
    match effect {
        Effect::ReadOwner { op, .. } => Event::OwnerRead {
            op: *op,
            now_ms: WALL_MS,
            result: Err(failed),
        },
        Effect::Restore { op, .. } => Event::RestoreCompleted {
            op: *op,
            result: Err(failed),
        },
        Effect::Publish { op, .. } => Event::Published {
            op: *op,
            result: Err(failed),
        },
        other => panic!("no failure for {other:?}"),
    }
}

/// A damaged database fails each restore. The alarm that is due must not write
/// the ownership record ten times a second for it.
#[test]
fn a_due_alarm_claims_a_cell_that_cannot_start_more_and_more_seldom() {
    let fails: [fn(&Effect) -> bool; 3] = [
        |effect| matches!(effect, Effect::ReadOwner { .. }),
        |effect| matches!(effect, Effect::Restore { .. }),
        |effect| matches!(effect, Effect::Publish { .. }),
    ];
    for fails in fails {
        let (claimed, ran) = claims(fails, u64::MAX);
        assert_eq!(ran, None);
        assert!(claimed.len() < 25, "{} claims", claimed.len());
        let pauses: Vec<_> = claimed.windows(2).map(|pair| pair[1] - pair[0]).collect();
        assert!(pauses.is_sorted(), "{pauses:?}");
        assert_eq!(pauses.last(), Some(&60_000), "it still tries: {pauses:?}");
    }
}

/// A store that failed for a moment costs the alarm no more than that again.
#[test]
fn an_alarm_runs_soon_after_the_store_answers_again() {
    let restore = |effect: &Effect| matches!(effect, Effect::Restore { .. });
    for heals_ms in [1_050, 1_500, 3_000, 6_000] {
        let (_, ran) = claims(restore, heals_ms);
        let late = ran.expect("the alarm runs") - heals_ms;
        assert!(late <= heals_ms - 1_000 + 100, "{late} ms after {heals_ms}");
    }
}

/// The alarm of a resident cell fires, and the database cannot record that it
/// ran: the row stays as it is. Each request reports it again. Returns when the
/// handler started, in ms after the first time.
fn unrecorded_runs(state: &mut State, source: Option<u64>, until_ms: u64) -> Vec<u64> {
    let alarm = match source {
        None => AlarmSnapshot::without_wake(Some(WALL_MS as i64)),
        Some(position) => AlarmSnapshot::committed(
            Some(WALL_MS as i64),
            AlarmSource {
                id: PublicationId {
                    epoch: 1,
                    sequence: 1,
                },
                position,
            },
        ),
    };
    let report = |at: u64| Event::AlarmObserved {
        cell: CELL.into(),
        alarm,
        covered: true,
        now_ms: WALL_MS + at,
        now_mono_ms: 10 + at,
    };
    let mut effects = settle(state, report(0), nothing);
    let mut timer = None;
    let mut runs = Vec::new();
    for at in (0..until_ms).step_by(50) {
        effects.extend(settle(state, report(at), nothing));
        loop {
            for effect in effects.drain(..) {
                if let Effect::ScheduleTimer {
                    timer: armed @ Timer::CellAlarm { .. },
                    at_mono_ms,
                } = effect
                {
                    timer = Some((armed, at_mono_ms));
                }
            }
            let Some((fired, _)) = timer.take_if(|(_, due)| *due <= 10 + at) else {
                break;
            };
            effects = settle(state, due(fired, at), nothing);
            let Some((op, _)) = fires(&effects) else {
                break;
            };
            runs.push(at);
            effects.extend(settle(
                state,
                Event::AlarmFinished {
                    op,
                    cell: CELL.into(),
                    epoch: 1,
                    now_ms: WALL_MS + at,
                    now_mono_ms: 10 + at,
                    result: Ok((alarm, true, None)),
                },
                nothing,
            ));
            assert!(runs.len() < 100, "without a pause: {runs:?}");
        }
    }
    runs
}

/// On a full disk neither the end of an alarm nor its retry can be written.
#[test]
fn an_alarm_whose_end_is_not_recorded_waits_like_a_retry() {
    for source in [None, Some(7)] {
        let mut state = node();
        let runs = unrecorded_runs(&mut state, source, 40_000);
        assert_eq!(runs, [0, 2_000, 6_000, 14_000, 30_000], "{source:?}");
    }
}

/// An operator needs the record of a cell whose next alarm is always near. The cell
/// leaves, and its alarm rings once: whether it comes due while the runtime stops, while
/// the record is written, or later.
#[test]
fn a_release_that_is_asked_for_does_not_wait_for_a_near_alarm() {
    let evict = |release| Event::EvictRequested {
        request: 9,
        cell: CELL.into(),
        release,
        now_mono_ms: 20,
    };
    let near = |covered| {
        let mut state = node_with(Config {
            alarm_resident_ms: HOUR_MS,
            ..config()
        });
        let armed = settle(&mut state, observed(5_000, covered), nothing);
        (state, alarm_timer(&armed))
    };
    // Nothing else changes: an ordinary eviction, and an alarm that only this node knows.
    for (covered, release) in [(true, false), (false, true), (false, false)] {
        let (mut state, _) = near(covered);
        settle(&mut state, evict(release), nothing);
        let phase = state.phase(CELL);
        assert!(matches!(phase, Some(Phase::Resident { .. })), "{phase:?}");
    }

    for due_during in ["stop", "release", "nothing"] {
        let (mut state, timer) = near(true);
        let effects = settle(&mut state, evict(true), |effect| {
            matches!(effect, Effect::StopRuntime { .. })
        });
        let stop = effects.iter().find_map(|effect| match effect {
            Effect::StopRuntime { op, .. } => Some(*op),
            _ => None,
        });
        let op = stop.expect("the cell leaves");
        let mut opened = 0;
        let mut later = Some(timer);
        let mut ring = |state: &mut State, in_ms| {
            let timer = later.take().expect("the alarm has a timer");
            let effects = settle(state, due(timer, in_ms), nothing);
            opened += usize::from(starts_activation(&effects));
            let again = effects.iter().rev().find_map(|effect| match effect {
                Effect::ScheduleTimer {
                    timer: timer @ Timer::CellAlarm { .. },
                    ..
                } => Some(timer.clone()),
                _ => None,
            });
            later = again;
            effects
        };
        if due_during == "stop" {
            assert!(!starts_activation(&ring(&mut state, 5_000)));
        }
        let effects = settle(&mut state, Event::RuntimeStopped { op }, nothing);
        let release = effects.iter().find_map(|effect| match effect {
            Effect::ReleaseOwner { op, .. } => Some(*op),
            _ => None,
        });
        let op = release.expect("the record names nobody");
        if due_during == "release" {
            ring(&mut state, 5_000);
        }
        let result = Ok(CasOutcome::Applied);
        settle(&mut state, Event::OwnerReleased { op, result }, nothing);
        if due_during != "release" {
            ring(&mut state, 5_100);
        }
        assert_eq!(opened, 1, "due during {due_during}");
        let phase = state.phase(CELL);
        assert!(
            matches!(phase, Some(Phase::Resident { .. })),
            "due during {due_during}: {phase:?}"
        );
    }
}
