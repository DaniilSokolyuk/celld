//! When an idle cell leaves memory, measured against Cloudflare: 10 seconds after the
//! last request or event of any kind, an alarm among them, and a near alarm does not keep
//! it ("Lifecycle of a Durable Object" in the Cloudflare documentation).
//!
//! The ignored test is where celld differs.

// Each test binary uses its own part of the shell.
#[allow(dead_code)]
mod scripted;

use celld_logic::pressure::Load;
use celld_logic::wake::AlarmSnapshot;
use celld_logic::*;
use scripted::{config, Shell};

const IDLE_MS: u64 = 10_000;

/// A cell that slept until its alarm, which has just ended.
fn cell_after_its_alarm() -> Shell {
    let mut shell = Shell::new(Config {
        idle_evict_ms: Some(IDLE_MS),
        alarm_resident_ms: 1_000,
        ownership_on_evict: OwnershipOnEvict::Sticky,
        ..config()
    });
    let request = shell.request("a");
    let due = shell.now + 3 * IDLE_MS;
    observe(&mut shell, Some(due));
    shell.finish(request);

    shell.tick(IDLE_MS + 1);
    assert!(sampled(&mut shell), "an idle cell sleeps");
    shell.finish_eviction("a");
    assert!(matches!(
        shell.state.phase("a"),
        Some(Phase::Dormant { .. })
    ));

    shell.now = due;
    // The first timer wakes the cell, and the next one fires on it.
    for _ in 0..2 {
        let timer = shell.expect("the timer of the alarm", |effect| match effect {
            Effect::ScheduleTimer {
                timer: timer @ Timer::CellAlarm { .. },
                ..
            } => Some(timer.clone()),
            _ => None,
        });
        // Only the newest timer counts.
        let newest = std::iter::from_fn(|| {
            shell.take(|effect| match effect {
                Effect::ScheduleTimer {
                    timer: timer @ Timer::CellAlarm { .. },
                    ..
                } => Some(timer.clone()),
                _ => None,
            })
        })
        .last();
        let now = shell.tick(100);
        shell.send(Event::TimerFired {
            timer: newest.unwrap_or(timer),
            now_ms: now,
            now_mono_ms: now,
        });
        shell.settle();
    }
    let (op, epoch) = shell.expect("a run of the alarm", |effect| match effect {
        Effect::FireAlarm { op, epoch, .. } => Some((*op, *epoch)),
        _ => None,
    });
    let now = shell.tick(50);
    shell.send(Event::AlarmFinished {
        op,
        cell: "a".into(),
        epoch,
        now_ms: now,
        now_mono_ms: now,
        result: Ok((AlarmSnapshot::without_wake(None), true, None)),
    });
    shell
}

fn observe(shell: &mut Shell, at_ms: Option<u64>) {
    let now = shell.tick(1);
    shell.send(Event::AlarmObserved {
        cell: "a".into(),
        alarm: AlarmSnapshot::without_wake(at_ms.map(|at_ms| at_ms as i64)),
        covered: true,
        now_ms: now,
        now_mono_ms: now,
    });
}

/// Whether a load sample now evicts the cell.
fn sampled(shell: &mut Shell) -> bool {
    (sample(shell).iter()).any(|effect| matches!(effect, Effect::EnsureDurable { .. }))
}

fn sample(shell: &mut Shell) -> Vec<Effect> {
    let load = Load {
        resident_cells: 1,
        rss_bytes: 0,
        in_use_bytes: 0,
        cgroup_working_set_bytes: None,
        cgroup_current_bytes: None,
        cgroup_unreclaimable_bytes: None,
        container_reserved_bytes: 0,
        grown_bytes: 0,
    };
    let now_mono_ms = shell.now;
    shell.send(Event::LoadSampled { load, now_mono_ms })
}

#[test]
fn a_cell_sleeps_again_after_its_alarm() {
    let mut shell = cell_after_its_alarm();
    shell.tick(IDLE_MS);
    assert!(sampled(&mut shell));
}

/// A cell that an alarm wakes every few seconds leaves memory after each one, and each
/// time that is a claim of its record, a restore and perhaps an upload.
#[test]
fn a_cell_stays_for_the_idle_time_after_its_alarm() {
    let mut shell = cell_after_its_alarm();
    shell.tick(1_000);
    assert!(!sampled(&mut shell), "evicted a second after its alarm");
}

/// An idle cell whose alarm is half an hour away.
fn sleeps_before_an_alarm(alarm_resident_ms: u64) -> bool {
    let mut shell = Shell::new(Config {
        idle_evict_ms: Some(IDLE_MS),
        alarm_resident_ms,
        ..config()
    });
    let request = shell.request("a");
    let due = shell.now + 30 * 60_000;
    observe(&mut shell, Some(due));
    shell.finish(request);
    shell.tick(IDLE_MS + 1);
    sampled(&mut shell)
}

#[test]
fn a_far_alarm_does_not_keep_a_cell() {
    assert!(sleeps_before_an_alarm(1_000));
}

#[test]
#[ignore = "differs from Cloudflare: CELLD_ALARM_RESIDENT_MS keeps a cell for an hour before its alarm"]
fn a_near_alarm_does_not_keep_a_cell_by_default() {
    assert!(sleeps_before_an_alarm(3_600_000));
}

/// A resident cell with work that goes on until ten times the idle time.
fn cell_with_work_after_its_answer() -> Shell {
    let mut shell = Shell::new(Config {
        idle_evict_ms: Some(IDLE_MS),
        ownership_on_evict: OwnershipOnEvict::Sticky,
        ..config()
    });
    let request = shell.request("a");
    for event in [1, 2] {
        work(&mut shell, event, Some(10 * event * IDLE_MS));
    }
    shell.finish(request);
    shell
}

fn work(shell: &mut Shell, event: u64, for_ms: Option<u64>) {
    let until_mono_ms = for_ms.map(|ms| shell.now + ms);
    shell.send(Event::BackgroundWork {
        cell: "a".into(),
        event,
        until_mono_ms,
    });
}

/// "Pending I/O ... prevents a Durable Object from being evicted", each operation until
/// it ends, and for a limited time.
#[test]
fn work_after_the_answer_keeps_a_cell() {
    let mut shell = cell_with_work_after_its_answer();
    shell.tick(15 * IDLE_MS);
    assert!(!sampled(&mut shell), "the second event has work");
    shell.tick(5 * IDLE_MS);
    assert!(sampled(&mut shell), "the limit of both is over");

    let mut shell = cell_with_work_after_its_answer();
    shell.tick(2 * IDLE_MS);
    work(&mut shell, 1, None);
    assert!(!sampled(&mut shell), "the second event has work");
    work(&mut shell, 2, None);
    assert!(sampled(&mut shell), "all work has ended");
}

/// The next runtime of a cell has nothing of the work of the one before.
#[test]
fn work_after_the_answer_ends_with_its_runtime() {
    let mut shell = cell_with_work_after_its_answer();
    // An operator, a deployment, a stop and memory pressure do not wait for it.
    shell.send(Event::Evict { cell: "a".into() });
    shell.finish_eviction("a");
    work(&mut shell, 2, Some(100 * IDLE_MS));
    let request = shell.request("a");
    shell.finish(request);
    shell.tick(IDLE_MS + 1);
    assert!(sampled(&mut shell), "the work of a runtime that is gone");
}

/// A cell with a standard WebSocket that its client closes after a minute.
fn cell_after_its_socket() -> Shell {
    let mut shell = Shell::new(Config {
        idle_evict_ms: Some(IDLE_MS),
        ..config()
    });
    let request = shell.request("a");
    shell.send(Event::WebSocketOpened {
        cell: "a".into(),
        websocket: 1,
        kind: WebSocketKind::Regular,
    });
    shell.finish(request);
    shell.tick(60_000);
    assert!(!sampled(&mut shell), "the socket keeps the cell");
    shell.send(Event::WebSocketClosed {
        cell: "a".into(),
        websocket: 1,
    });
    shell
}

#[test]
fn a_cell_sleeps_after_its_standard_socket_has_closed() {
    let mut shell = cell_after_its_socket();
    shell.tick(IDLE_MS + 1);
    assert!(sampled(&mut shell));
}

#[test]
fn a_cell_stays_for_the_idle_time_after_its_socket_has_closed() {
    let mut shell = cell_after_its_socket();
    shell.tick(1_000);
    assert!(!sampled(&mut shell), "evicted a second after the close");
}

/// What the runtime of `cell_with_an_alarm_tomorrow` tells of its alarm. The writer
/// and the write that set it stay the same as long as the epoch does.
fn tell(shell: &mut Shell, covered: bool) -> Vec<Effect> {
    let now = shell.tick(1);
    shell.send(Event::AlarmObserved {
        cell: "a".into(),
        alarm: AlarmSnapshot::committed(
            Some(100_000_000),
            wake::AlarmSource {
                id: wake::PublicationId {
                    epoch: 1,
                    sequence: 1,
                },
                position: 1,
            },
        ),
        covered,
        now_ms: now,
        now_mono_ms: now,
    })
}

fn asks_for_the_entry(effects: &[Effect]) -> bool {
    (effects.iter()).any(|effect| matches!(effect, Effect::ReconcileWakeEntry { .. }))
}

/// An idle cell whose alarm is a day away, with an entry in the bucket if `covered`.
fn cell_with_an_alarm_tomorrow(covered: bool) -> Shell {
    let mut shell = Shell::new(Config {
        idle_evict_ms: Some(IDLE_MS),
        ownership_on_evict: OwnershipOnEvict::Sticky,
        ..config()
    });
    let request = shell.request("a");
    assert!(asks_for_the_entry(&tell(&mut shell, false)));
    shell.finish(request);
    if covered {
        tell(&mut shell, true);
    }
    shell
}

/// The operation that stops the idle cell.
fn begin_to_stop(shell: &mut Shell) -> OpId {
    shell.tick(IDLE_MS + 1);
    assert!(sampled(shell));
    let proof = shell.expect("an eviction proof", |effect| match effect {
        Effect::EnsureDurable { op, .. } => Some(*op),
        _ => None,
    });
    shell.send(Event::DurabilityChecked {
        op: proof,
        result: Ok(()),
    });
    shell.expect("the eviction stop", |effect| match effect {
        Effect::StopRuntime { op, .. } => Some(*op),
        _ => None,
    })
}

/// A start in place opens the same database at the same epoch. Its runtime does not
/// know which entries the node has written.
fn start_in_place(shell: &mut Shell) {
    assert!(matches!(
        shell.state.phase("a"),
        Some(Phase::Starting { .. })
    ));
    tell(shell, false);
    shell.settle();
    assert!(matches!(
        shell.state.phase("a"),
        Some(Phase::Resident { .. })
    ));
}

/// Nothing asked again for the entry of an alarm that had not changed, and without an
/// entry the core lets no cell go: it stayed until its next request.
#[test]
fn a_cell_sleeps_after_an_eviction_that_a_request_took_back() {
    let mut shell = cell_with_an_alarm_tomorrow(true);
    let stop = begin_to_stop(&mut shell);
    let request = shell.request("a");
    shell.send(Event::RuntimeStopCancelled { op: stop });
    start_in_place(&mut shell);
    shell.finish(request);
    shell.tick(IDLE_MS + 1);
    assert!(sampled(&mut shell));
}

fn deploy(shell: &mut Shell) {
    let now_mono_ms = shell.tick(1);
    shell.send(Event::GenerationChanged {
        generation: 1,
        now_mono_ms,
        max_age_ms: 1_000,
        eager_classes: Vec::new(),
    });
    let stop = shell.expect("the stop of the old version", |effect| match effect {
        Effect::StopRuntime {
            op,
            cause: StopCause::Swap,
            ..
        } => Some(*op),
        _ => None,
    });
    shell.send(Event::RuntimeStopped { op: stop });
}

#[test]
fn a_cell_sleeps_after_a_deployment() {
    let mut shell = cell_with_an_alarm_tomorrow(true);
    deploy(&mut shell);
    start_in_place(&mut shell);
    shell.tick(IDLE_MS + 1);
    assert!(sampled(&mut shell));
}

/// The entry could not be written, or the answer got lost with the runtime that a
/// deployment replaced. Somebody has to ask for it again, though not before the first
/// attempt has ended.
#[test]
fn a_cell_without_an_entry_is_asked_about_until_it_has_one() {
    let attempt_ms = config().operation_deadline_ms.unwrap();
    for deployed in [false, true] {
        let mut shell = cell_with_an_alarm_tomorrow(false);
        if deployed {
            deploy(&mut shell);
            start_in_place(&mut shell);
        }
        for _ in 0..3 {
            let effects = sample(&mut shell);
            assert!(!asks_for_the_entry(&effects), "an attempt still runs");
            shell.tick(attempt_ms + 1);
            assert!(asks_for_the_entry(&sample(&mut shell)), "{deployed}");
        }
        tell(&mut shell, true);
        shell.tick(attempt_ms + 1);
        let effects = sample(&mut shell);
        assert!(!asks_for_the_entry(&effects), "the entry is there");
        assert!((effects.iter()).any(|effect| matches!(effect, Effect::EnsureDurable { .. })));
    }
}
