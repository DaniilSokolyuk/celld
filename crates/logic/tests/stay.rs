//! A node that was told to leave and stays after all: what still runs serves again,
//! and what has gone comes back like any other cell.

// Each test binary uses its own part of the shell.
#[allow(dead_code)]
mod scripted;

use celld_logic::*;
use scripted::{config, Shell};

const WINDOW_MS: u64 = 25_000;

fn shell(max_releases: usize) -> Shell {
    Shell::new(Config {
        max_releases,
        max_evictions: 1,
        ..config()
    })
}

fn leave(shell: &mut Shell) {
    let handlers_until_mono_ms = shell.tick(1) + WINDOW_MS;
    shell.send(Event::HoldAlarms {
        unwaited_classes: Vec::new(),
        handlers_until_mono_ms,
    });
    shell.send(Event::ReleaseAll);
}

fn resident(shell: &mut Shell, cells: &[&str]) {
    for cell in cells {
        let request = shell.request(cell);
        assert!(is_routed(shell, request));
        shell.finish(request);
    }
}

fn is_routed(shell: &mut Shell, request: RequestId) -> bool {
    let routed = shell.take(|effect| match effect {
        Effect::Complete {
            request: r,
            result: Ok(Route::Local),
        } => (*r == request).then_some(()),
        _ => None,
    });
    routed.is_some()
}

fn proof(shell: &mut Shell, cell: &str) -> OpId {
    shell.expect("a proof", |effect| match effect {
        Effect::EnsureDurable { op, cell: c, .. } => (c == cell).then_some(*op),
        _ => None,
    })
}

fn stop_of(shell: &mut Shell, cell: &str) -> Option<OpId> {
    shell.take(|effect| match effect {
        Effect::StopRuntime { op, cell: c, .. } => (c == cell).then_some(*op),
        _ => None,
    })
}

fn release_of(shell: &mut Shell, cell: &str) -> Option<OpId> {
    shell.take(|effect| match effect {
        Effect::ReleaseOwner { op, cell: c, .. } => (c == cell).then_some(*op),
        _ => None,
    })
}

fn epoch(shell: &Shell, cell: &str) -> Option<Epoch> {
    match shell.state.phase(cell) {
        Some(Phase::Resident { epoch }) => Some(*epoch),
        _ => None,
    }
}

/// The proof of a cell is out when the node stays. It serves at the same epoch, with
/// the request that waited, and the late proof stops nothing.
#[test]
fn a_cell_whose_proof_is_out_serves_again() {
    let mut shell = shell(2);
    resident(&mut shell, &["a"]);
    let before = epoch(&shell, "a");
    leave(&mut shell);
    let op = proof(&mut shell, "a");
    let waits = shell.request("a");
    assert!(!is_routed(&mut shell, waits));

    shell.send(Event::Stay);
    assert!(is_routed(&mut shell, waits));
    assert_eq!(epoch(&shell, "a"), before);
    shell.send(Event::DurabilityChecked { op, result: Ok(()) });
    assert_eq!(stop_of(&mut shell, "a"), None);
    assert_eq!(epoch(&shell, "a"), before);
}

/// A cell that waits for its last handlers takes new requests again, and nobody cuts
/// it when the time of the stop is over.
#[test]
fn a_cell_that_waits_for_its_handlers_is_not_cut() {
    let mut shell = shell(2);
    let first = shell.request("a");
    leave(&mut shell);
    let second = shell.request("a");
    shell.finish(first);
    let third = shell.request("a");
    assert!(is_routed(&mut shell, second) && !is_routed(&mut shell, third));

    shell.send(Event::Stay);
    assert!(is_routed(&mut shell, third));
    let now_mono_ms = shell.tick(2 * WINDOW_MS);
    shell.send(Event::TimerFired {
        timer: Timer::DrainHandlers {
            until_mono_ms: now_mono_ms,
        },
        now_ms: now_mono_ms,
        now_mono_ms,
    });
    let cut =
        shell.take(|effect| matches!(effect, Effect::CancelCellActivity { .. }).then_some(()));
    assert_eq!(cut, None);
}

/// The runtime has stopped and the record is on its way out. A request that waits
/// brings the cell back at a later epoch, and never at the one that was given away.
#[test]
fn a_cell_that_was_released_comes_back_at_a_later_epoch() {
    for released_first in [true, false] {
        let mut shell = shell(2);
        resident(&mut shell, &["a"]);
        let before = epoch(&shell, "a").unwrap();
        leave(&mut shell);
        shell.finish_eviction("a");
        let release = release_of(&mut shell, "a").expect("a release");
        let released = Event::OwnerReleased {
            op: release,
            result: Ok(CasOutcome::Applied),
        };
        if released_first {
            shell.send(released.clone());
        }
        let waits = shell.request("a");
        assert!(!is_routed(&mut shell, waits));
        shell.send(Event::Stay);
        if !released_first {
            shell.send(released);
        }
        let adopt = shell.expect("an adoption", |effect| match effect {
            Effect::AdoptReleased { op, .. } => Some(*op),
            _ => None,
        });
        shell.send(Event::SuccessorAdopted {
            op: adopt,
            result: Err(Failure::Definite),
        });
        shell.settle();
        assert!(is_routed(&mut shell, waits), "{released_first}");
        assert!(epoch(&shell, "a").unwrap() > before);
    }
}

/// A drain may hold more evictions than an ordinary node. They end one by one, and
/// the bound of the node holds for the next.
#[test]
fn the_evictions_of_a_drain_end_after_it() {
    let mut shell = shell(3);
    resident(&mut shell, &["a", "b", "c", "d"]);
    leave(&mut shell);
    let mut stops = Vec::new();
    for cell in ["b", "c", "d"] {
        let op = proof(&mut shell, cell);
        shell.send(Event::DurabilityChecked { op, result: Ok(()) });
        stops.push(stop_of(&mut shell, cell).expect("a stop"));
    }
    shell.send(Event::Stay);
    assert!(!shell.state.draining());
    assert!(epoch(&shell, "a").is_some());
    for op in stops {
        shell.send(Event::RuntimeStopped { op });
    }
    shell.settle();
    let request = shell.request("a");
    assert!(is_routed(&mut shell, request));
}

/// The node can leave again, and then every cell goes.
#[test]
fn a_node_that_stayed_can_leave() {
    let mut shell = shell(2);
    resident(&mut shell, &["a", "b"]);
    leave(&mut shell);
    // The late answers to what this one began do nothing.
    for cell in ["b", "a"] {
        let op = proof(&mut shell, cell);
        shell.send(Event::Stay);
        assert_eq!(shell.state.handoffs_in_flight(), 0);
        shell.send(Event::DurabilityChecked { op, result: Ok(()) });
    }
    leave(&mut shell);
    for cell in ["b", "a"] {
        shell.finish_eviction(cell);
        assert!(release_of(&mut shell, cell).is_some());
    }
}

/// A fenced node has lost its cells, and nothing brings them back.
#[test]
fn a_fenced_node_does_not_stay() {
    let mut shell = shell(2);
    resident(&mut shell, &["a"]);
    leave(&mut shell);
    shell.send(Event::NodeFenced);
    shell.send(Event::Stay);
    assert!(epoch(&shell, "a").is_none());
}
