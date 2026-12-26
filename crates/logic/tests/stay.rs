//! A node that was told to leave and stays after all: what still runs serves again,
//! and what has gone comes back like any other cell.

// Each test binary uses its own part of the shell.
#[allow(dead_code)]
mod scripted;

use celld_logic::wake::AlarmSnapshot;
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

/// A node that leaves has a place for one cell, and gives it to the busiest one, "a". An
/// alarm that no entry covers yet ends the last proof of "a", and "b", which was asked more
/// meanwhile, gets the place. So "a" is in service again and nominated for nothing. The
/// request that waits for its move is still parked in it.
fn a_parked_request_in_a_cell_that_lost_its_place(shell: &mut Shell) -> RequestId {
    resident(shell, &["b", "a", "a"]);
    leave(shell);
    proof(shell, "a");
    resident(shell, &["b", "b"]);
    let waits = shell.request("a");
    let now = shell.tick(1);
    shell.send(Event::AlarmObserved {
        cell: "a".into(),
        alarm: AlarmSnapshot::without_wake(Some((now + 60_000) as i64)),
        covered: false,
        now_ms: now,
        now_mono_ms: now,
    });
    assert!(epoch(shell, "a").is_some() && epoch(shell, "b").is_none());
    assert!(!is_routed(shell, waits));
    waits
}

#[test]
fn a_request_parked_in_a_cell_that_lost_its_place_is_answered() {
    let mut shell = shell(1);
    let waits = a_parked_request_in_a_cell_that_lost_its_place(&mut shell);
    shell.send(Event::Stay);
    assert!(is_routed(&mut shell, waits));
}

/// Without that the drain goes on. The place is free again when "b" has gone, "a" gets it,
/// and the request follows the cell to its new owner.
#[test]
fn a_request_parked_in_a_cell_that_lost_its_place_follows_it_when_the_drain_goes_on() {
    let mut shell = shell(1);
    let waits = a_parked_request_in_a_cell_that_lost_its_place(&mut shell);
    // The entry of its alarm is there now.
    let now = shell.tick(1);
    shell.send(Event::AlarmObserved {
        cell: "a".into(),
        alarm: AlarmSnapshot::without_wake(Some((now + 60_000) as i64)),
        covered: true,
        now_ms: now,
        now_mono_ms: now,
    });
    for cell in ["b", "a"] {
        let op = proof(&mut shell, cell);
        shell.send(Event::DurabilityChecked { op, result: Ok(()) });
        let op = stop_of(&mut shell, cell).expect("a stop");
        shell.send(Event::RuntimeStopped { op });
        let op = release_of(&mut shell, cell).expect("a release");
        let result = Ok(CasOutcome::Applied);
        shell.send(Event::OwnerReleased { op, result });
        let (op, released_epoch) = shell.expect("an offer to a peer", |effect| match effect {
            Effect::AdoptReleased {
                op,
                cell: c,
                released_epoch,
                ..
            } => (c == cell).then_some((*op, *released_epoch)),
            _ => None,
        });
        shell.send(Event::SuccessorAdopted {
            op,
            result: Ok(AdoptedCell {
                node: "peer".into(),
                addr: "peer:1".into(),
                epoch: released_epoch + 1,
                peer_protocol: 1,
            }),
        });
    }
    let follows = shell.take(|effect| match effect {
        Effect::Complete {
            request,
            result: Ok(Route::Remote { node, .. }),
        } => (*request == waits).then(|| node.clone()),
        _ => None,
    });
    assert_eq!(follows.as_deref(), Some("peer"));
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

fn arm(shell: &mut Shell, cell: &str, in_ms: u64) {
    let now = shell.tick(1);
    shell.send(Event::AlarmObserved {
        cell: cell.into(),
        alarm: AlarmSnapshot::without_wake(Some((now + in_ms) as i64)),
        covered: true,
        now_ms: now,
        now_mono_ms: now,
    });
}

/// Every alarm timer that is armed now fires, `after_ms` later. Whether one of them
/// started the handler.
fn alarms_fire(shell: &mut Shell, after_ms: u64) -> bool {
    let mut timers = Vec::new();
    while let Some(timer) = shell.take(|effect| match effect {
        Effect::ScheduleTimer {
            timer: timer @ Timer::CellAlarm { .. },
            ..
        } => Some(timer.clone()),
        _ => None,
    }) {
        timers.push(timer);
    }
    let now = shell.tick(after_ms);
    for timer in timers {
        shell.send(Event::TimerFired {
            timer,
            now_ms: now,
            now_mono_ms: now,
        });
    }
    let fired = |effect: &Effect| matches!(effect, Effect::FireAlarm { .. }).then_some(());
    shell.take(fired).is_some()
}

/// The alarm comes due while the node leaves: before it hands cells off, while the
/// cell waits for a handler, or while its proof is out. The cell gets no other event
/// after the node stays.
#[test]
fn an_alarm_that_came_due_meanwhile_starts_by_itself() {
    for how in ["held", "busy", "proof"] {
        let mut shell = shell(2);
        let request = shell.request("a");
        arm(&mut shell, "a", 1_000);
        if how != "busy" {
            shell.finish(request);
        }
        match how {
            "held" => {
                shell.send(Event::HoldAlarms {
                    unwaited_classes: Vec::new(),
                    handlers_until_mono_ms: 0,
                });
            }
            _ => leave(&mut shell),
        }
        assert!(!alarms_fire(&mut shell, 2_000), "{how}");
        assert!(!alarms_fire(&mut shell, 100), "{how}");
        shell.send(Event::Stay);
        assert!(alarms_fire(&mut shell, 100), "{how}");
    }
}

/// The release of a cell fails, and its alarm comes due while it has no runtime. The
/// node forgets the alarm then, and the next wake scan names it.
#[test]
fn a_wake_scan_finds_the_alarm_of_a_cell_without_a_runtime() {
    let mut shell = shell(2);
    resident(&mut shell, &["a"]);
    arm(&mut shell, "a", 1_000);
    leave(&mut shell);
    shell.finish_eviction("a");
    let op = release_of(&mut shell, "a").expect("a release");
    assert!(!alarms_fire(&mut shell, 2_000));
    shell.send(Event::Stay);
    shell.send(Event::OwnerReleased {
        op,
        result: Err(Failure::Ambiguous),
    });
    assert!(epoch(&shell, "a").is_none());
    let entry_ms = shell.now as i64 - 1_000;
    shell.send(Event::WakeHint {
        cell: "a".into(),
        entry_ms,
        scope: WakeHintScope::Owned,
    });
    shell.settle();
    assert!(epoch(&shell, "a").is_some());
}

/// A deployment has nominated the cells when the node is told to leave. After it
/// stays, they move without another event.
#[test]
fn a_swap_that_the_drain_ended_begins_anew() {
    for releases in [false, true] {
        let mut shell = shell(2);
        let busy = shell.request("a");
        let now_mono_ms = shell.tick(1);
        shell.send(Event::GenerationChanged {
            generation: 1,
            now_mono_ms,
            max_age_ms: 60_000,
            eager_classes: Vec::new(),
        });
        assert_eq!(shell.state.swapping(), 1);
        match releases {
            true => leave(&mut shell),
            false => {
                shell.send(Event::HoldAlarms {
                    unwaited_classes: Vec::new(),
                    handlers_until_mono_ms: 0,
                });
            }
        }
        assert_eq!(shell.state.swapping(), 0);
        shell.send(Event::Stay);
        assert_eq!(shell.state.swapping(), 1, "{releases}");
        shell.finish(busy);
        assert!(swap_of(&mut shell).is_some(), "{releases}");
    }
}

/// The same for an object whose instance is broken: it gets another one.
#[test]
fn a_broken_cell_still_gets_another_runtime() {
    let mut shell = shell(2);
    let busy = shell.request("a");
    let at_mono_ms = shell.tick(1);
    shell.send(Event::RuntimeBroken {
        cell: "a".into(),
        at_mono_ms,
    });
    // The runtime of its first try is not stopped yet.
    leave(&mut shell);
    while swap_of(&mut shell).is_some() {}
    shell.send(Event::Stay);
    shell.finish(busy);
    let restarts = shell.state.swapping() == 1 || swap_of(&mut shell).is_some();
    assert!(restarts, "{:?}", shell.state.phase("a"));
}

fn swap_of(shell: &mut Shell) -> Option<OpId> {
    shell.take(|effect| match effect {
        Effect::StopRuntime {
            op,
            cause: StopCause::Swap,
            ..
        } => Some(*op),
        _ => None,
    })
}
