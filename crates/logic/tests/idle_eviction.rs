//! Idle eviction walks past a cell whose eviction is refused.

use celld_logic::pressure::{Load, PressureConfig};
use celld_logic::wake::AlarmSnapshot;
use celld_logic::{
    on_event, CasOutcome, Config, Effect, Event, OwnershipOnEvict, Phase, RestoreOutcome, State,
};
use std::collections::VecDeque;

const MINUTE_MS: u64 = 60_000;
const IDLE_MS: u64 = 5 * MINUTE_MS;
const WALL_MS: u64 = 1_800_000_000_000;
const MAX_EVICTIONS: usize = 2;

fn config() -> Config {
    Config {
        max_resident: 64,
        max_activations: 64,
        max_evictions: MAX_EVICTIONS,
        max_releases: 1,
        max_outbound_websockets: 1,
        ownership_on_evict: OwnershipOnEvict::Sticky,
        require_node_lease: false,
        peer_protocol: 1,
        operation_deadline_ms: None,
        owner_log_recovery_backoff_ms: 1_000,
        owner_log_recovery_attempts: 1,
        alarm_resident_ms: 60 * MINUTE_MS,
        idle_evict_ms: Some(IDLE_MS),
        pressure: PressureConfig::default(),
    }
}

/// Apply `event` and answer every effect it leads to with success. Returns the
/// cells whose eviction started, in order.
fn settle(state: &mut State, event: Event) -> Vec<String> {
    let mut evicted = Vec::new();
    let mut events = VecDeque::from([event]);
    while let Some(event) = events.pop_front() {
        for effect in on_event(state, event) {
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
                Effect::EnsureDurable { op, cell, .. } => {
                    evicted.push(cell);
                    Some(Event::DurabilityChecked { op, result: Ok(()) })
                }
                Effect::StopRuntime { op, .. } => Some(Event::RuntimeStopped { op }),
                _ => None,
            });
        }
    }
    evicted
}

/// A node with one resident cell per name. The first is the coldest.
fn node(cells: &[&str]) -> State {
    let mut state = State::new("node", config());
    for (index, cell) in cells.iter().enumerate() {
        let request = index as u64 + 1;
        settle(
            &mut state,
            Event::RequestAt {
                request,
                cell: cell.to_string(),
                now_mono_ms: request,
            },
        );
        assert!(is_resident(&state, cell), "{cell} is resident");
    }
    state
}

fn is_resident(state: &State, cell: &str) -> bool {
    matches!(state.phase(cell), Some(Phase::Resident { .. }))
}

fn set_alarm(state: &mut State, cell: &str, in_ms: Option<u64>) {
    settle(
        state,
        Event::AlarmObserved {
            cell: cell.to_string(),
            alarm: AlarmSnapshot::without_wake(in_ms.map(|in_ms| (WALL_MS + in_ms) as i64)),
            covered: true,
            now_ms: WALL_MS,
            now_mono_ms: 10,
        },
    );
}

fn sample(state: &mut State, now_mono_ms: u64) -> Vec<String> {
    settle(
        state,
        Event::LoadSampled {
            load: Load {
                resident_cells: state.occupied(),
                rss_bytes: 0,
                in_use_bytes: 0,
                cgroup_working_set_bytes: None,
                cgroup_current_bytes: None,
                cgroup_unreclaimable_bytes: None,
                container_reserved_bytes: 0,
                grown_bytes: 0,
            },
            now_mono_ms,
        },
    )
}

#[test]
fn an_imminent_alarm_does_not_stop_idle_eviction() {
    let idle = ["idle-1", "idle-2", "idle-3", "idle-4", "idle-5"];
    let mut state = node(&["alarm", idle[0], idle[1], idle[2], idle[3], idle[4]]);
    set_alarm(&mut state, "alarm", Some(30 * MINUTE_MS));

    // More cells than permits, so this also proves that every permit returns.
    const { assert!(MAX_EVICTIONS < 5) };
    assert_eq!(sample(&mut state, 2 * IDLE_MS), idle);
    assert!(is_resident(&state, "alarm"), "the alarm cell is held");
    for cell in idle {
        assert!(!is_resident(&state, cell), "{cell} left memory");
    }
}

#[test]
fn a_refused_cell_waits_out_another_idle_period() {
    let cells = ["one", "two", "three"];
    let mut state = node(&cells);
    for cell in cells {
        set_alarm(&mut state, cell, Some(30 * MINUTE_MS));
    }
    let refused = 2 * IDLE_MS;
    assert!(sample(&mut state, refused).is_empty());

    for cell in cells {
        set_alarm(&mut state, cell, None);
    }
    assert!(sample(&mut state, refused + IDLE_MS - 1).is_empty());
    assert_eq!(sample(&mut state, refused + IDLE_MS).len(), cells.len());
}
