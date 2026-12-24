// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! The walk down of a node over its memory ceiling, when a cell was on its way
//! in at the cut.

use std::collections::VecDeque;

use celld_logic::pressure::{Load, PressureConfig};
use celld_logic::{
    on_event, CasOutcome, Config, Effect, Event, OwnershipOnEvict, RestoreOutcome, State,
};

/// Send `event`, answer every effect at once with success, except the claim and
/// the stop of `held`, and return the operation of that one and the evictions
/// begun.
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
                Effect::StopRuntime { op, cell, .. } if cell == held => {
                    claim = Some(op);
                    None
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
    sample_of(1_000, resident_cells, now_mono_ms)
}

fn sample_of(bytes: u64, resident_cells: usize, now_mono_ms: u64) -> Event {
    let load = Load {
        resident_cells,
        rss_bytes: bytes,
        in_use_bytes: bytes,
        cgroup_working_set_bytes: None,
        cgroup_current_bytes: None,
        cgroup_unreclaimable_bytes: None,
        container_reserved_bytes: 0,
        grown_bytes: 0,
    };
    Event::LoadSampled { load, now_mono_ms }
}

fn config(pressure: PressureConfig) -> Config {
    Config {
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
        pressure,
    }
}

#[test]
fn a_cell_that_lands_after_the_cut_does_not_end_the_walk_down() {
    let mut state = State::new(
        "n0",
        config(PressureConfig {
            high_bytes: Some(1_000),
            rss_hard_bytes: None,
            limit_bytes: None,
        }),
    );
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

/// A cell gives its memory back before its stop is over. A sample between the two
/// still counts the cell, and must not hide what the cut gave back.
#[test]
fn a_sample_within_a_stop_does_not_end_the_walk_down() {
    let mut state = State::new(
        "n0",
        config(PressureConfig {
            high_bytes: Some(1_000),
            rss_hard_bytes: None,
            limit_bytes: None,
        }),
    );
    for (id, cell) in [(1, "a"), (2, "b"), (3, "c")] {
        send(&mut state, request(id, cell), "");
    }
    let (stop, evictions) = send(&mut state, sample_of(1_200, 3, 10), "a");
    assert_eq!(evictions, 1);
    let op = stop.expect("a stops");

    let (_, evictions) = send(&mut state, sample_of(1_000, 3, 20), "");
    assert_eq!(evictions, 0, "one cut at a time");
    send(&mut state, Event::RuntimeStopped { op }, "");
    assert_eq!(state.occupied(), 2);

    // Another cell gives back 200 bytes, and the resume line is at 800.
    let (_, evictions) = send(&mut state, sample_of(1_000, 2, 30), "");
    assert_eq!(evictions, 1, "the node stays over its ceiling for good");
    send(&mut state, sample_of(800, 1, 40), "");
    assert!(!state.shedding());
}

/// No sample shows a cell that opened after it, so a burst of new cells would
/// pass a check of the memory alone, however many they are.
#[test]
fn cells_that_no_sample_shows_yet_count_against_the_memory() {
    const MIB: u64 = 1 << 20;
    let limits = PressureConfig::from_limits(Some(256 * MIB), None);
    let mut state = State::new("n0", config(limits));
    let sample = |used: u64, now_mono_ms| Event::LoadSampled {
        load: Load {
            resident_cells: 0,
            rss_bytes: used * MIB,
            in_use_bytes: used * MIB,
            cgroup_working_set_bytes: None,
            cgroup_current_bytes: None,
            cgroup_unreclaimable_bytes: None,
            container_reserved_bytes: 0,
            grown_bytes: 0,
        },
        now_mono_ms,
    };
    send(&mut state, sample(199, 1), "");
    for cell in 0..3 {
        // The claim of the third stays out over the next sample.
        send(&mut state, request(cell, &format!("c{cell}")), "c2");
    }
    assert_eq!(state.occupied(), 3);
    assert!(!state.has_memory_for_a_cell());
    assert!(!state.shedding());

    // They cost nothing, and one of them is still not in the sample.
    send(&mut state, sample(199, 1_000), "c2");
    assert!(state.has_memory_for_a_cell());
    send(&mut state, sample(204, 2_000), "c2");
    assert!(!state.has_memory_for_a_cell());
}
