//! A cell can need another runtime for three reasons: its heap is condemned, its
//! database failed, or it runs an old deployment. They can meet in one cell, and
//! one kind must not hold up another.

// Each test binary uses its own part of the shell.
#[allow(dead_code)]
mod scripted;

use celld_logic::isolate::HeapId;
use celld_logic::pressure::Load;
use celld_logic::wake::AlarmSnapshot;
use celld_logic::*;
use scripted::{config, Shell};

const FULL: HeapId = HeapId::new(1);
const FRESH: HeapId = HeapId::new(2);

fn condemn(shell: &mut Shell) {
    let now_mono_ms = shell.tick(1);
    shell.send(Event::HeapsCondemned {
        heaps: vec![FULL],
        now_mono_ms,
    });
}

fn breaks(shell: &mut Shell, cell: &str) {
    let at_mono_ms = shell.tick(1);
    shell.send(Event::RuntimeBroken {
        cell: cell.into(),
        at_mono_ms,
    });
}

fn deploy(shell: &mut Shell, generation: u64, max_age_ms: u64) {
    let now_mono_ms = shell.tick(1);
    shell.send(Event::GenerationChanged {
        generation,
        now_mono_ms,
        max_age_ms,
        eager_classes: Vec::new(),
    });
}

/// Time passes, as the samples of the load tell the core.
fn wait(shell: &mut Shell, ms: u64) {
    let now_mono_ms = shell.tick(ms);
    let load = Load {
        resident_cells: shell.state.occupied(),
        rss_bytes: 0,
        in_use_bytes: 0,
        cgroup_working_set_bytes: None,
        cgroup_current_bytes: None,
        cgroup_unreclaimable_bytes: None,
        container_reserved_bytes: 0,
        grown_bytes: 0,
    };
    shell.send(Event::LoadSampled { load, now_mono_ms });
}

/// The cell whose runtime is to stop for a move.
fn stop(shell: &mut Shell) -> Option<(OpId, CellId)> {
    shell.take(|effect| match effect {
        Effect::StopRuntime {
            op,
            cell,
            cause: StopCause::Swap,
            ..
        } => Some((*op, cell.clone())),
        _ => None,
    })
}

fn stopped(shell: &mut Shell, op: OpId) {
    shell.send(Event::RuntimeStopped { op });
    shell.settle();
}

fn moves(shell: &mut Shell, cell: &str) {
    let (op, stopping) = stop(shell).expect("a runtime stops");
    assert_eq!(stopping, cell);
    stopped(shell, op);
    let phase = shell.state.phase(cell);
    assert_eq!(phase, Some(&Phase::Resident { epoch: 1 }));
}

/// The requests and the alarm that are cut.
fn cut(shell: &mut Shell) -> Option<(Vec<RequestId>, Option<OpId>)> {
    shell.take(|effect| match effect {
        Effect::CancelCellActivity {
            requests, alarm, ..
        } => Some((requests.clone(), *alarm)),
        _ => None,
    })
}

fn resident(shell: &mut Shell, cell: &str, heap: HeapId) {
    shell.heap = Some(heap);
    let request = shell.request(cell);
    shell.finish(request);
    shell.heap = Some(FRESH);
}

fn alarm_timer(shell: &mut Shell, cell: &str) -> Timer {
    let now = shell.tick(1);
    shell.send(Event::AlarmObserved {
        cell: cell.into(),
        alarm: AlarmSnapshot::without_wake(Some(now as i64 + 1)),
        covered: true,
        now_ms: now,
        now_mono_ms: now,
    });
    shell.expect("a timer for the alarm", |effect| match effect {
        Effect::ScheduleTimer {
            timer: timer @ Timer::CellAlarm { .. },
            ..
        } => Some(timer.clone()),
        _ => None,
    })
}

fn fire(shell: &mut Shell, timer: Timer) -> Option<OpId> {
    let now = shell.tick(10);
    shell.send(Event::TimerFired {
        timer,
        now_ms: now,
        now_mono_ms: now,
    });
    shell.take(|effect| match effect {
        Effect::FireAlarm { op, .. } => Some(*op),
        _ => None,
    })
}

/// The cell broke, got a new runtime, and breaks again in a heap that is full.
/// It waits neither for the back-off nor for the second of its request, moves
/// once, and is well then.
#[test]
fn a_broken_cell_in_a_condemned_heap_moves_once_and_at_once() {
    let mut shell = Shell::new(config());
    resident(&mut shell, "a", FULL);
    breaks(&mut shell, "a");
    shell.heap = Some(FULL);
    moves(&mut shell, "a");
    let busy = shell.request("a");
    breaks(&mut shell, "a");
    assert_eq!((cut(&mut shell), stop(&mut shell)), (None, None));

    shell.heap = Some(FRESH);
    condemn(&mut shell);
    assert_eq!(cut(&mut shell), Some((vec![busy], None)));
    shell.finish(busy);
    moves(&mut shell, "a");
    condemn(&mut shell);
    wait(&mut shell, 60_000);
    assert_eq!((cut(&mut shell), stop(&mut shell)), (None, None));
}

/// The same with the reasons in the other order: the condemned cell waits for
/// its request, and breaks meanwhile.
#[test]
fn a_cell_that_breaks_on_its_way_out_of_a_heap_moves_once() {
    let mut shell = Shell::new(config());
    shell.heap = Some(FULL);
    let busy = shell.request("a");
    shell.heap = Some(FRESH);
    condemn(&mut shell);
    assert_eq!(cut(&mut shell), Some((vec![busy], None)));
    breaks(&mut shell, "a");
    wait(&mut shell, 2_000);
    assert_eq!(cut(&mut shell), None, "it is cut once");
    shell.finish(busy);
    moves(&mut shell, "a");
    wait(&mut shell, 60_000);
    assert_eq!(stop(&mut shell), None);
}

/// There is one place for each kind. A deployment that waits for a request holds
/// its own only, and of the two others the condemned heap goes first.
#[test]
fn a_move_that_waits_does_not_hold_up_an_urgent_one() {
    let mut shell = Shell::new(Config {
        max_releases: 1,
        ..config()
    });
    shell.heap = Some(FRESH);
    let _busy = shell.request("busy");
    deploy(&mut shell, 1, 3_600_000);
    assert_eq!(shell.state.swapping(), 1);
    resident(&mut shell, "broken", FRESH);
    resident(&mut shell, "full", FULL);
    // The alarm of `full` keeps it on its way, so that `broken` has to wait.
    let timer = alarm_timer(&mut shell, "full");
    let alarm = fire(&mut shell, timer).expect("the alarm runs");
    condemn(&mut shell);
    assert_eq!(cut(&mut shell), Some((vec![], Some(alarm))));
    breaks(&mut shell, "broken");
    assert_eq!(stop(&mut shell), None);
    let now = shell.tick(1);
    shell.send(Event::AlarmFinished {
        op: alarm,
        cell: "full".into(),
        epoch: 1,
        now_ms: now,
        now_mono_ms: now,
        result: Ok((AlarmSnapshot::without_wake(None), true, None)),
    });
    let (op, first) = stop(&mut shell).expect("the alarm is over");
    assert_eq!(first, "full");
    // The place is taken until the new runtime serves.
    shell.send(Event::RuntimeStopped { op });
    assert_eq!(stop(&mut shell), None);
    shell.settle();
    moves(&mut shell, "broken");
    assert_eq!(shell.state.swapping(), 1, "the deployment still waits");
}

/// The age of the deployment is long over on a node that has run for a while,
/// and says nothing of a cell that is on it.
#[test]
fn a_broken_cell_of_an_old_deployment_has_its_second() {
    let mut shell = Shell::new(config());
    deploy(&mut shell, 1, 60_000);
    wait(&mut shell, 3_600_000);
    let busy = shell.request("a");
    breaks(&mut shell, "a");
    wait(&mut shell, 500);
    assert_eq!(cut(&mut shell), None);
    wait(&mut shell, 500);
    assert_eq!(cut(&mut shell), Some((vec![busy], None)));
}

/// An object and the schedule of a script, before the first deployment is
/// announced and after it. An alarm that runs is cut as a request is. One that
/// comes due on the way waits for the next runtime.
#[test]
fn an_alarm_follows_the_reason_of_the_move() {
    for cell in ["a", ".cron:app"] {
        for announced in [false, true] {
            for (reason, patience) in [(condemn as fn(&mut Shell), 0), (|_| {}, 1_000)] {
                let what = format!("{cell}, announced {announced}, {patience} ms");
                let mut shell = Shell::new(config());
                if announced {
                    deploy(&mut shell, 1, 3_600_000);
                }
                resident(&mut shell, cell, FULL);
                let timer = alarm_timer(&mut shell, cell);
                let alarm = fire(&mut shell, timer).expect("the alarm runs");
                if patience > 0 {
                    breaks(&mut shell, cell);
                    assert_eq!(cut(&mut shell), None, "{what}");
                    wait(&mut shell, patience);
                }
                reason(&mut shell);
                assert_eq!(cut(&mut shell), Some((vec![], Some(alarm))), "{what}");

                // Another cell of the same kind, whose alarm is not due yet.
                let mut shell = Shell::new(config());
                shell.heap = Some(FULL);
                let busy = shell.request(cell);
                shell.heap = Some(FRESH);
                let timer = alarm_timer(&mut shell, cell);
                if patience > 0 {
                    breaks(&mut shell, cell);
                }
                reason(&mut shell);
                assert_eq!(fire(&mut shell, timer), None, "{what}");
                shell.finish(busy);
                moves(&mut shell, cell);
                let timer = shell.expect("the alarm is kept", |effect| match effect {
                    Effect::ScheduleTimer {
                        timer: timer @ Timer::CellAlarm { .. },
                        ..
                    } => Some(timer.clone()),
                    _ => None,
                });
                assert!(fire(&mut shell, timer).is_some(), "{what}");
            }
        }
    }
}

/// A deployment comes while an alarm runs. The object answers on the old version,
/// and the schedule of a script keeps its request for the new one. Neither alarm
/// is cut, until the cell gets an urgent reason too.
#[test]
fn an_urgent_reason_ends_the_wait_for_an_alarm() {
    for (cell, answers) in [("a", true), (".cron:app", false)] {
        for (reason, patience) in [(condemn as fn(&mut Shell), 0), (|_| {}, 1_000)] {
            let what = format!("{cell}, {patience} ms");
            let mut shell = Shell::new(config());
            resident(&mut shell, cell, FULL);
            let timer = alarm_timer(&mut shell, cell);
            let alarm = fire(&mut shell, timer).expect("the alarm runs");
            deploy(&mut shell, 1, 3_600_000);
            wait(&mut shell, 60_000);
            assert_eq!(cut(&mut shell), None, "{what}");

            let now_mono_ms = shell.tick(1);
            shell.send(Event::RequestAt {
                request: 900,
                cell: cell.into(),
                now_mono_ms,
            });
            let answered = shell.take(|effect| match effect {
                Effect::Complete { request: 900, .. } => Some(()),
                _ => None,
            });
            assert_eq!(answered.is_some(), answers, "{what}");

            if patience > 0 {
                breaks(&mut shell, cell);
                assert_eq!(cut(&mut shell), None, "{what}");
                wait(&mut shell, patience);
            }
            reason(&mut shell);
            let requests = if answers { vec![900] } else { vec![] };
            assert_eq!(cut(&mut shell), Some((requests, Some(alarm))), "{what}");
        }
    }
}

/// The node is about to leave while a broken cell waits for its new runtime. A
/// deployment gives its cells back then, but this instance fails every call. The
/// cell still gets the runtime, and the drain hands it off, before that or after.
#[test]
fn a_node_that_leaves_still_replaces_a_broken_runtime() {
    for (announced, replaced) in [(false, true), (true, true), (true, false)] {
        let what = format!("announced {announced}, replaced {replaced}");
        let mut shell = Shell::new(config());
        shell.heap = Some(FULL);
        let busy = shell.request("a");
        shell.heap = Some(FRESH);
        if announced {
            deploy(&mut shell, 1, 3_600_000);
        }
        breaks(&mut shell, "a");
        let waiting = shell.request("a");
        shell.send(Event::HoldAlarms {
            unwaited_classes: Vec::new(),
            handlers_until_mono_ms: 0,
        });
        assert_eq!(completed(&mut shell, waiting), None, "{what}");
        if replaced {
            wait(&mut shell, 1_000);
            assert_eq!(cut(&mut shell), Some((vec![busy], None)), "{what}");
            shell.finish(busy);
            moves(&mut shell, "a");
            let answer = completed(&mut shell, waiting);
            assert_eq!(answer, Some(Ok(Route::Local)), "{what}");
            shell.finish(waiting);
            shell.send(Event::ReleaseAll);
        } else {
            shell.send(Event::ReleaseAll);
            shell.finish(busy);
        }
        let op = shell.expect("the drain takes the cell", |effect| match effect {
            Effect::EnsureDurable { op, .. } => Some(*op),
            _ => None,
        });
        shell.send(Event::DurabilityChecked { op, result: Ok(()) });
        let op = shell.expect("its runtime stops", |effect| match effect {
            Effect::StopRuntime { op, cause, .. } if *cause != StopCause::Swap => Some(*op),
            _ => None,
        });
        shell.send(Event::RuntimeStopped { op });
        shell.expect("its record goes", |effect| {
            matches!(effect, Effect::ReleaseOwner { .. }).then_some(())
        });
        let answer = completed(&mut shell, waiting);
        assert!(!matches!(answer, Some(Ok(Route::Local))), "{what}");
    }
}

fn completed(shell: &mut Shell, request: RequestId) -> Option<Result<Route, RequestError>> {
    shell.take(|effect| match effect {
        Effect::Complete { request: r, result } if *r == request => Some(result.clone()),
        _ => None,
    })
}
