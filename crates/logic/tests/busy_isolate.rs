//! The shell refuses an eviction while the isolate of the cell runs a long turn
//! of a neighbour. The places for evictions go to the cells of the other isolates.

// Each test binary uses its own part of the shell.
#[allow(dead_code)]
mod scripted;

use celld_logic::pressure::{Load, PressureConfig};
use celld_logic::*;
use scripted::{config, Shell};

const IDLE_MS: u64 = 10_000;

fn two_isolates() -> Shell {
    two_isolates_of(Config {
        idle_evict_ms: Some(IDLE_MS),
        ownership_on_evict: OwnershipOnEvict::Sticky,
        ..config()
    })
}

/// Idle cells: two in the first isolate and two in the second, with one place for evictions.
fn two_isolates_of(config: Config) -> Shell {
    let mut shell = Shell::new(config);
    for (cell, heap) in [("a", 1), ("b", 1), ("c", 2), ("d", 2)] {
        shell.heap = Some(isolate::HeapId::new(heap));
        let request = shell.request(cell);
        shell.finish(request);
    }
    shell.tick(IDLE_MS + 1);
    shell
}

fn sample(shell: &mut Shell) -> Vec<Effect> {
    sample_of(shell, 0)
}

fn sample_of(shell: &mut Shell, bytes: u64) -> Vec<Effect> {
    let load = Load {
        resident_cells: 4,
        rss_bytes: bytes,
        in_use_bytes: bytes,
        cgroup_working_set_bytes: None,
        cgroup_current_bytes: None,
        cgroup_unreclaimable_bytes: None,
        container_reserved_bytes: 0,
        grown_bytes: 0,
    };
    let now_mono_ms = shell.now;
    shell.send(Event::LoadSampled { load, now_mono_ms })
}

/// The cells whose proof `effects` ask for.
fn proofs(effects: &[Effect]) -> Vec<String> {
    let proofs = effects.iter().filter_map(|effect| match effect {
        Effect::EnsureDurable { cell, .. } => Some(cell.clone()),
        _ => None,
    });
    proofs.collect()
}

/// Proves the cell that is on its way out, and returns the operation of its stop.
fn proven(shell: &mut Shell) -> OpId {
    let op = shell.expect("a proof", |effect| match effect {
        Effect::EnsureDurable { op, .. } => Some(*op),
        _ => None,
    });
    shell.send(Event::DurabilityChecked { op, result: Ok(()) });
    shell.expect("a stop", |effect| match effect {
        Effect::StopRuntime { op, .. } => Some(*op),
        _ => None,
    })
}

#[test]
fn the_place_of_a_refused_stop_goes_to_another_isolate() {
    let mut shell = two_isolates();
    assert_eq!(proofs(&sample(&mut shell)), ["a"], "one place, one proof");
    let op = proven(&mut shell);
    let effects = shell.send(Event::IsolateBusy { op });
    assert_eq!(proofs(&effects), ["c"], "not its neighbour, and at once");
    assert!(matches!(
        shell.state.phase("a"),
        Some(Phase::Resident { .. })
    ));
    assert!(
        !effects
            .iter()
            .any(|effect| matches!(effect, Effect::StartRuntime { .. })),
        "its runtime has not stopped"
    );
}

/// A turn that is long already costs no proof: the shell answers before it asks the bucket.
#[test]
fn an_eviction_is_refused_before_its_proof_as_well() {
    let mut shell = two_isolates();
    sample(&mut shell);
    let op = shell.expect("a proof", |effect| match effect {
        Effect::EnsureDurable { op, .. } => Some(*op),
        _ => None,
    });
    let effects = shell.send(Event::IsolateBusy { op });
    assert_eq!(proofs(&effects), ["c"]);
    assert!(matches!(
        shell.state.phase("a"),
        Some(Phase::Resident { .. })
    ));
}

/// The same for a node that sheds because of its memory.
#[test]
fn a_node_that_sheds_passes_a_busy_isolate_over() {
    let mut shell = two_isolates_of(Config {
        ownership_on_evict: OwnershipOnEvict::Sticky,
        pressure: PressureConfig {
            high_bytes: Some(1_000),
            rss_hard_bytes: None,
            limit_bytes: None,
        },
        ..config()
    });
    assert_eq!(proofs(&sample_of(&mut shell, 2_000)), ["a"]);
    let op = proven(&mut shell);
    let effects = shell.send(Event::IsolateBusy { op });
    assert_eq!(proofs(&effects), ["c"]);
}

#[test]
fn the_cells_of_a_busy_isolate_are_tried_again() {
    let mut shell = two_isolates();
    sample(&mut shell);
    let op = proven(&mut shell);
    shell.send(Event::IsolateBusy { op });
    shell.finish_eviction("c");
    shell.finish_eviction("d");
    assert_eq!(proofs(&sample(&mut shell)), [""; 0], "too early");
    shell.tick(1_001);
    assert_eq!(proofs(&sample(&mut shell)), ["a"]);
}

#[test]
fn a_request_that_waited_for_a_refused_stop_is_served_in_place() {
    let mut shell = two_isolates();
    sample(&mut shell);
    let op = proven(&mut shell);
    let now_mono_ms = shell.tick(10);
    shell.send(Event::RequestAt {
        request: 900,
        cell: "a".into(),
        now_mono_ms,
    });
    let effects = shell.send(Event::IsolateBusy { op });
    assert!(
        effects.iter().any(|effect| matches!(
            effect,
            Effect::Complete {
                request: 900,
                result: Ok(Route::Local)
            }
        )),
        "{effects:?}"
    );
}

/// The core no longer waits for this stop.
#[test]
fn a_refusal_that_comes_late_changes_nothing() {
    let mut shell = two_isolates();
    sample(&mut shell);
    let op = proven(&mut shell);
    shell.send(Event::RuntimeStopped { op });
    let before = format!("{:?}", shell.state.phase("a"));
    shell.send(Event::IsolateBusy { op });
    assert_eq!(format!("{:?}", shell.state.phase("a")), before);
}
