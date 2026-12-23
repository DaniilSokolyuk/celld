//! A V8 heap that is over its limit fails everything that runs in it, so the
//! cells in it move to another one at once.

// Each test binary uses its own part of the shell.
#[allow(dead_code)]
mod scripted;

use celld_logic::isolate::HeapId;
use celld_logic::*;
use scripted::{config, Shell};

const FULL: HeapId = HeapId::new(1);
const OTHER: HeapId = HeapId::new(2);
const FRESH: HeapId = HeapId::new(3);

fn condemn(shell: &mut Shell) {
    let now_mono_ms = shell.tick(1);
    shell.send(Event::HeapsCondemned {
        heaps: vec![FULL],
        now_mono_ms,
    });
}

fn stopped(shell: &mut Shell, cell: &str) -> Option<OpId> {
    shell.take(|effect| match effect {
        Effect::StopRuntime {
            op,
            cell: c,
            cause: StopCause::Swap,
            ..
        } if c == cell => Some(*op),
        _ => None,
    })
}

/// `idle` and `busy` live in the full heap and `other` beside it. A request
/// runs on `busy`.
fn shell(max_releases: usize) -> (Shell, RequestId) {
    let mut shell = Shell::new(Config {
        max_releases,
        ..config()
    });
    shell.heap = Some(FULL);
    let idle = shell.request("idle");
    shell.finish(idle);
    let busy = shell.request("busy");
    shell.heap = Some(OTHER);
    let other = shell.request("other");
    shell.finish(other);
    shell.heap = Some(FRESH);
    (shell, busy)
}

#[test]
fn the_cells_of_a_condemned_heap_restart_in_another_one() {
    let (mut shell, busy) = shell(8);
    condemn(&mut shell);

    let stop = stopped(&mut shell, "idle").expect("the idle cell moves at once");
    shell.send(Event::RuntimeStopped { op: stop });
    shell.settle();
    assert_eq!(
        shell.state.phase("idle"),
        Some(&Phase::Resident { epoch: 1 }),
        "the cell keeps its epoch"
    );

    // What runs in the full heap fails anyway, so nothing waits for it.
    shell.expect("the request cancelled", |effect| match effect {
        Effect::CancelCellActivity { cell, requests, .. } if cell == "busy" => {
            (requests == &[busy]).then_some(())
        }
        _ => None,
    });
    assert_eq!(stopped(&mut shell, "busy"), None);
    shell.finish(busy);
    let stop = stopped(&mut shell, "busy").expect("the busy cell moves too");
    shell.send(Event::RuntimeStopped { op: stop });
    shell.settle();

    // The next report finds nobody there, and the other heap was left alone.
    condemn(&mut shell);
    for cell in ["idle", "busy", "other"] {
        assert_eq!(stopped(&mut shell, cell), None, "{cell}");
        assert_eq!(
            shell.state.phase(cell),
            Some(&Phase::Resident { epoch: 1 }),
            "{cell}"
        );
    }
}

/// A start was on its way into the heap when the shell condemned it.
#[test]
fn a_cell_that_lands_in_a_condemned_heap_leaves_it_again() {
    let (mut shell, busy) = shell(8);
    shell.finish(busy);
    condemn(&mut shell);
    shell.heap = Some(FULL);
    shell.request("late");
    condemn(&mut shell);
    shell.expect("the late cell moves", |effect| match effect {
        Effect::CancelCellActivity { cell, .. } if cell == "late" => Some(()),
        _ => None,
    });
}

/// A new version waits for the running work of a cell, and holds the only
/// place for a move with it. Its heap fails meanwhile: the wait is over.
#[test]
fn a_condemned_heap_ends_the_wait_of_a_deployment() {
    let (mut shell, busy) = shell(1);
    let now_mono_ms = shell.tick(1);
    shell.send(Event::GenerationChanged {
        generation: 1,
        now_mono_ms,
        max_age_ms: 3_600_000,
        eager_classes: Vec::new(),
    });
    let cancelled = |shell: &mut Shell| {
        shell.take(|effect| match effect {
            Effect::CancelCellActivity { requests, .. } => Some(requests.clone()),
            _ => None,
        })
    };
    assert_eq!(cancelled(&mut shell), None);
    condemn(&mut shell);
    assert_eq!(cancelled(&mut shell), Some(vec![busy]));
}
