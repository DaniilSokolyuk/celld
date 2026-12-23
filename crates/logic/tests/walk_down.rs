// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! The walk down of a node over its memory ceiling, when a cell was on its way
//! in at the cut.

use std::collections::VecDeque;

use celld_logic::pressure::{Load, PressureConfig};
use celld_logic::{
    on_event, CasOutcome, Config, Effect, Event, OwnershipOnEvict, RestoreOutcome, State,
};

/// Send `event`, answer every effect at once with success, except the claim of
/// `held`, and return the operation of that claim and the evictions begun.
fn send(state: &mut State, event: Event, held: &str) -> (Option<u64>, usize) {
    let (mut claim, mut evictions) = (None, 0);
    let mut events = VecDeque::from([event]);
    while let Some(event) = events.pop_front() {
        for effect in on_event(state, event) {
            events.extend(match effect {
                Effect::ReadOwner { op, .. } => Some(Event::OwnerRead {
                    op,
                    now_ms: 1,
                    result: Ok(None),
                }),
                Effect::CasOwner { op, cell, .. } if cell == held => {
                    claim = Some(op);
                    None
                }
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
                Effect::Complete { request, .. } => Some(Event::ActivityFinished { request }),
                Effect::EnsureDurable { op, .. } => {
                    evictions += 1;
                    Some(Event::DurabilityChecked { op, result: Ok(()) })
                }
                Effect::StopRuntime { op, .. } => Some(Event::RuntimeStopped { op }),
                _ => None,
            });
        }
    }
    (claim, evictions)
}

fn request(id: u64, cell: &str) -> Event {
    Event::RequestAt {
        request: id,
        cell: cell.into(),
        now_mono_ms: id,
    }
}

/// 100 bytes over the resume line, and exactly at the ceiling.
fn sample(resident_cells: usize, now_mono_ms: u64) -> Event {
    let load = Load {
        resident_cells,
        rss_bytes: 1_000,
        in_use_bytes: 1_000,
        cgroup_working_set_bytes: None,
        cgroup_current_bytes: None,
        cgroup_unreclaimable_bytes: None,
        container_reserved_bytes: 0,
    };
    Event::LoadSampled { load, now_mono_ms }
}

#[test]
fn a_cell_that_lands_after_the_cut_does_not_end_the_walk_down() {
    let config = Config {
        max_resident: 8,
        max_activations: 8,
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
        pressure: PressureConfig {
            high_bytes: Some(1_000),
            rss_hard_bytes: None,
        },
    };
    let mut state = State::new("n0", config);
    send(&mut state, request(1, "a"), "c");
    send(&mut state, request(2, "b"), "c");
    let (claim, _) = send(&mut state, request(3, "c"), "c");
    let claim = claim.expect("the claim of c is out");

    // The cut counts c, which holds no memory yet, and takes one cell.
    let (_, evictions) = send(&mut state, sample(3, 10), "c");
    assert_eq!((evictions, state.occupied()), (1, 2));

    // The memory of c lands in place of what the cut gave back.
    let applied = Event::OwnerCasCompleted {
        op: claim,
        result: Ok(CasOutcome::Applied),
    };
    send(&mut state, applied, "");
    assert!(state.shedding());
    let (_, evictions) = send(&mut state, sample(2, 20), "");
    assert_eq!(evictions, 1, "the node stays over its ceiling for good");

    // A cut that weighed every cell and gave nothing back is the end.
    let (_, evictions) = send(&mut state, sample(1, 30), "");
    assert_eq!(evictions, 0);
}
