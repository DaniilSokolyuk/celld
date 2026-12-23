//! A cell whose storage engine failed gets another runtime, at the same epoch.

// Not every test uses all of the shell.
#[allow(dead_code)]
mod scripted;

use celld_logic::pressure::Load;
use celld_logic::wake::AlarmSnapshot;
use celld_logic::*;
use scripted::{config, Shell};

fn breaks(shell: &mut Shell, cell: &str) {
    let at_mono_ms = shell.tick(1);
    shell.send(Event::RuntimeBroken {
        cell: cell.into(),
        at_mono_ms,
    });
}

/// Time passes, as the samples of the load tell the core.
fn wait(shell: &mut Shell, ms: u64) {
    let now_mono_ms = shell.tick(ms);
    shell.send(Event::LoadSampled {
        load: Load {
            resident_cells: shell.state.occupied(),
            rss_bytes: 0,
            in_use_bytes: 0,
            cgroup_working_set_bytes: None,
            cgroup_current_bytes: None,
            cgroup_unreclaimable_bytes: None,
            container_reserved_bytes: 0,
            grown_bytes: 0,
        },
        now_mono_ms,
    });
}

/// The stop that a replacement asks for.
fn stop(shell: &mut Shell) -> Option<OpId> {
    shell.take(|effect| match effect {
        Effect::StopRuntime {
            op,
            cause: StopCause::Swap,
            ..
        } => Some(*op),
        _ => None,
    })
}

fn replace(shell: &mut Shell) {
    let op = stop(shell).expect("the runtime is replaced");
    // Neither a claim nor a restore: the epoch and the database stay.
    let epoch = shell.state.accepted_epoch("a");
    let effects = shell.send(Event::RuntimeStopped { op });
    let restarted = |effect: &Effect| matches!(effect, Effect::StartRuntime { epoch: e, .. } if Some(*e) == epoch);
    assert!(effects.iter().any(restarted), "{effects:?}");
    shell.settle();
    assert_eq!(shell.state.accepted_epoch("a"), epoch);
    let phase = shell.state.phase("a");
    assert!(matches!(phase, Some(Phase::Resident { .. })), "{phase:?}");
}

fn resident(config: Config) -> Shell {
    let mut shell = Shell::new(config);
    let request = shell.request("a");
    shell.finish(request);
    shell
}

#[test]
fn a_broken_runtime_is_replaced_when_its_work_is_done() {
    let mut shell = Shell::new(config());
    let request = shell.request("a");
    breaks(&mut shell, "a");
    assert_eq!(stop(&mut shell), None, "the request still has to answer");
    // A new one waits for the next runtime.
    let waiting = shell.request("a");
    let served = |effect: &Effect| match effect {
        Effect::Complete { request, result } if *request == waiting => Some(result.clone()),
        _ => None,
    };
    assert!(shell.take(served).is_none());
    shell.finish(request);
    replace(&mut shell);
    assert_eq!(shell.take(served), Some(Ok(Route::Local)));
}

#[test]
fn activity_that_does_not_end_gets_a_second() {
    let mut shell = Shell::new(config());
    let request = shell.request("a");
    breaks(&mut shell, "a");
    let cancelled = |effect: &Effect| match effect {
        Effect::CancelCellActivity { requests, .. } => Some(requests.clone()),
        _ => None,
    };
    wait(&mut shell, 500);
    assert_eq!(shell.take(cancelled), None);
    wait(&mut shell, 500);
    assert_eq!(shell.take(cancelled), Some(vec![request]));
}

/// The disk is still full, and the next runtime breaks at once.
#[test]
fn a_runtime_that_breaks_again_waits() {
    let mut shell = resident(config());
    breaks(&mut shell, "a");
    replace(&mut shell);
    breaks(&mut shell, "a");
    assert_eq!(stop(&mut shell), None);
    // Meanwhile it answers, also what only reads.
    let request = shell.request("a");
    shell.expect("an answer", |effect| match effect {
        Effect::Complete { request: r, result } if *r == request => {
            assert_eq!(*result, Ok(Route::Local));
            Some(())
        }
        _ => None,
    });
    shell.finish(request);
    wait(&mut shell, 5_000);
    replace(&mut shell);
}

#[test]
fn a_late_report_does_not_break_the_next_runtime() {
    let mut shell = resident(config());
    let at_mono_ms = shell.tick(1);
    breaks(&mut shell, "a");
    wait(&mut shell, 1);
    let op = stop(&mut shell).unwrap();
    let late = Event::RuntimeBroken {
        cell: "a".into(),
        at_mono_ms,
    };
    shell.send(late.clone());
    shell.send(Event::RuntimeStopped { op });
    shell.settle();
    shell.send(late);
    wait(&mut shell, 10_000);
    assert_eq!(stop(&mut shell), None);
}

/// The eviction gives up for a request, and the cell keeps its instance.
#[test]
fn a_report_outlives_an_eviction_that_gives_up() {
    let mut shell = resident(config());
    shell.send(Event::Evict { cell: "a".into() });
    let phase = shell.state.phase("a");
    assert!(matches!(phase, Some(Phase::EnsuringDurability { .. })));
    breaks(&mut shell, "a");
    assert_eq!(stop(&mut shell), None);
    let request = shell.request("a");
    shell.finish(request);
    replace(&mut shell);
}

/// A cell that waits for the age of a new generation does not hold the place.
#[test]
fn a_swap_that_waits_does_not_hold_up_a_broken_cell() {
    let mut shell = Shell::new(config());
    let _busy = shell.request("b");
    let now_mono_ms = shell.tick(1);
    shell.send(Event::GenerationChanged {
        generation: 1,
        now_mono_ms,
        max_age_ms: 3_600_000,
        eager_classes: Vec::new(),
    });
    assert_eq!(shell.state.swapping(), 1);
    let request = shell.request("a");
    shell.finish(request);
    breaks(&mut shell, "a");
    replace(&mut shell);
}

#[test]
fn an_alarm_waits_for_the_next_runtime() {
    let mut shell = Shell::new(config());
    let request = shell.request("a");
    breaks(&mut shell, "a");
    let now = shell.tick(1);
    shell.send(Event::AlarmObserved {
        cell: "a".into(),
        alarm: AlarmSnapshot::without_wake(Some(now as i64)),
        covered: true,
        now_ms: now,
        now_mono_ms: now,
    });
    let fire = |shell: &mut Shell| {
        let mut fired = false;
        while let Some(timer) = shell.take(|effect| match effect {
            Effect::ScheduleTimer {
                timer: timer @ Timer::CellAlarm { .. },
                ..
            } => Some(timer.clone()),
            _ => None,
        }) {
            let now = shell.tick(100);
            let effects = shell.send(Event::TimerFired {
                timer,
                now_ms: now,
                now_mono_ms: now,
            });
            fired |= effects
                .iter()
                .any(|effect| matches!(effect, Effect::FireAlarm { .. }));
            if fired
                || effects
                    .iter()
                    .any(|e| matches!(e, Effect::ScheduleTimer { .. }))
            {
                break;
            }
        }
        fired
    };
    assert!(!fire(&mut shell), "the alarm fired on the broken runtime");
    shell.finish(request);
    replace(&mut shell);
    assert!(fire(&mut shell), "the alarm is lost");
}
