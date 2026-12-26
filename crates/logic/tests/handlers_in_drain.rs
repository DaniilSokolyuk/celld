//! A node that stops lets the handlers end that run on its cells, while there is time.
//! The other cells do not wait for them.

// Each test binary uses its own part of the shell.
#[allow(dead_code)]
mod scripted;

use celld_logic::*;
use scripted::{config, Shell};

/// The handlers may run for so long after the signal.
const WINDOW_MS: u64 = 25_000;

fn shell() -> Shell {
    Shell::new(Config {
        max_releases: 2,
        max_evictions: 2,
        ..config()
    })
}

fn stop(shell: &mut Shell) {
    let handlers_until_mono_ms = shell.tick(1) + WINDOW_MS;
    shell.send(Event::HoldAlarms {
        unwaited_classes: Vec::new(),
        handlers_until_mono_ms,
    });
    shell.send(Event::ReleaseAll);
}

/// The cells that the drain cuts now, with the requests that still ran on them.
fn cut(shell: &mut Shell) -> Vec<(CellId, Vec<RequestId>)> {
    let mut cells = Vec::new();
    while let Some(cut) = shell.take(|effect| match effect {
        Effect::CancelCellActivity { cell, requests, .. } => Some((cell.clone(), requests.clone())),
        _ => None,
    }) {
        cells.push(cut);
    }
    cells
}

/// Hand `cell` off, which can start only now.
fn hand_off(shell: &mut Shell, cell: &str) {
    shell.finish_eviction(cell);
    let op = shell.expect("a release", |effect| match effect {
        Effect::ReleaseOwner { op, cell: c, .. } => (c == cell).then_some(*op),
        _ => None,
    });
    shell.send(Event::OwnerReleased {
        op,
        result: Ok(CasOutcome::Applied),
    });
}

/// `after_ms` later, the timer of the drain that is due by then fires.
fn later(shell: &mut Shell, after_ms: u64) {
    let now_mono_ms = shell.tick(after_ms);
    shell.send(Event::TimerFired {
        timer: Timer::DrainHandlers {
            until_mono_ms: now_mono_ms,
        },
        now_ms: now_mono_ms,
        now_mono_ms,
    });
}

fn is_routed(shell: &mut Shell, request: RequestId) -> bool {
    let routed = shell.take(|effect| match effect {
        Effect::Complete {
            request: r,
            result: Ok(Route::Local),
            ..
        } => (*r == request).then_some(()),
        _ => None,
    });
    routed.is_some()
}

#[test]
fn a_cell_with_a_handler_serves_until_its_end_and_the_others_go() {
    let mut shell = shell();
    let handler = shell.request("busy");
    let idle = shell.request("idle");
    shell.finish(idle);
    stop(&mut shell);
    assert_eq!(cut(&mut shell), [("idle".to_string(), vec![])]);
    hand_off(&mut shell, "idle");

    let other = shell.request("busy");
    assert!(is_routed(&mut shell, other), "the cell still serves");
    shell.finish(other);
    assert!(cut(&mut shell).is_empty());
    shell.finish(handler);
    assert_eq!(cut(&mut shell), [("busy".to_string(), vec![])]);
    hand_off(&mut shell, "busy");
}

/// Requests that follow each other without a break do not keep the cell.
#[test]
fn a_cell_waits_for_the_handlers_that_began_after_the_stop() {
    let mut shell = shell();
    let first = shell.request("a");
    stop(&mut shell);
    let second = shell.request("a");
    assert!(is_routed(&mut shell, second));
    shell.finish(first);
    // The first ones are gone, so nothing new begins.
    let third = shell.request("a");
    assert!(!is_routed(&mut shell, third));
    assert!(cut(&mut shell).is_empty());
    shell.finish(second);
    assert_eq!(cut(&mut shell), [("a".to_string(), vec![])]);
    hand_off(&mut shell, "a");
}

#[test]
fn a_handler_without_an_end_is_cut_when_the_time_is_over() {
    let mut shell = shell();
    let endless = shell.request("a");
    stop(&mut shell);
    later(&mut shell, WINDOW_MS - 1_000);
    assert!(cut(&mut shell).is_empty());
    later(&mut shell, 1_000);
    assert_eq!(cut(&mut shell), [("a".to_string(), vec![endless])]);
    shell.finish(endless);
    hand_off(&mut shell, "a");
}

/// The requests that wait for the successor do not wait for the whole time.
#[test]
fn a_handler_that_began_after_the_stop_has_less_time() {
    let mut shell = shell();
    let first = shell.request("a");
    stop(&mut shell);
    let endless = shell.request("a");
    shell.finish(first);
    later(&mut shell, 9_000);
    assert!(cut(&mut shell).is_empty());
    later(&mut shell, 1_000);
    assert_eq!(cut(&mut shell), [("a".to_string(), vec![endless])]);
    shell.finish(endless);
    hand_off(&mut shell, "a");
}

/// The first part of a streamed answer needs a proof, and the rest follows it.
#[test]
fn a_streamed_answer_has_the_time_of_a_handler() {
    for ran_before in [true, false] {
        let mut shell = shell();
        let first = shell.request("a");
        let early = ran_before.then(|| shell.request("a"));
        stop(&mut shell);
        let stream = early.unwrap_or_else(|| shell.request("a"));
        let now_mono_ms = shell.tick(1);
        shell.send(Event::OutputAt {
            request: stream,
            channel: Channel::Response,
            position: Some(7),
            observed: None,
            epoch: None,
            now_mono_ms,
        });
        let op = shell.expect("a proof", |effect| match effect {
            Effect::AwaitDurable { op, .. } => Some(*op),
            _ => None,
        });
        shell.finish(first);
        assert!(cut(&mut shell).is_empty());
        shell.send(Event::DurableReached {
            op,
            result: Ok(7),
            source: ProofSource::Fleet,
        });
        assert!(cut(&mut shell).is_empty(), "the body goes on");
        shell.finish(stream);
        assert_eq!(cut(&mut shell), [("a".to_string(), vec![])]);
        hand_off(&mut shell, "a");
    }
}

/// Ask for the gate of an effect of the handler that runs on `a`.
fn gate(shell: &mut Shell, request: RequestId) -> bool {
    let now_mono_ms = shell.tick(1);
    shell.send(Event::GateRequestAt {
        request,
        cell: "a".into(),
        now_mono_ms,
    });
    is_routed(shell, request)
}

/// The cell of a stopping node, whose drain waits for a handler that began after the
/// stop.
fn last_handler() -> (Shell, RequestId) {
    let mut shell = shell();
    let first = shell.request("a");
    stop(&mut shell);
    let last = shell.request("a");
    assert!(is_routed(&mut shell, last));
    shell.finish(first);
    assert!(
        cut(&mut shell).is_empty(),
        "the drain waits for the handler"
    );
    (shell, last)
}

/// A handler that wrote and then calls `fetch()` cannot end before the gate of that
/// call answers. The drain waits for the handler, so the gate must not wait for the
/// drain. The effect still goes out only after the proof of the write.
#[test]
fn the_last_handler_gets_its_own_effect_out() {
    let (mut shell, last) = last_handler();
    let effect = 1_000;
    assert!(gate(&mut shell, effect), "the gate waits for the drain");
    shell.send(Event::Output {
        request: effect,
        channel: Channel::Fetch,
        position: Some(1),
        observed: None,
        epoch: None,
    });
    let released = |shell: &mut Shell| {
        let release = shell.take(|out| match out {
            Effect::Release {
                request, result, ..
            } => (*request == effect).then_some(*result),
            _ => None,
        });
        release.is_some_and(|result| result.is_ok())
    };
    assert!(!released(&mut shell), "the write is not proven yet");
    let op = shell.expect("the proof of the write", |out| match out {
        Effect::AwaitDurable { op, .. } => Some(*op),
        _ => None,
    });
    shell.send(Event::DurableReached {
        op,
        result: Ok(1),
        source: ProofSource::Bucket,
    });
    let op = shell.expect("a look at the owner", |out| match out {
        Effect::VerifyOwnership { op, .. } => Some(*op),
        _ => None,
    });
    assert!(!released(&mut shell));
    shell.send(Event::OwnershipVerified { op, result: Ok(()) });
    assert!(released(&mut shell));
    shell.finish(effect);
    shell.finish(last);
    assert_eq!(cut(&mut shell), [("a".to_string(), vec![])]);
    hand_off(&mut shell, "a");
}

/// Its effects give the handler no more time, and an effect alone keeps no cell.
#[test]
fn the_effects_of_the_last_handler_do_not_hold_the_stop() {
    let (mut shell, last) = last_handler();
    assert!(gate(&mut shell, 1_000));
    later(&mut shell, 10_000);
    assert_eq!(cut(&mut shell), [("a".to_string(), vec![last, 1_000])]);
    assert!(!gate(&mut shell, 1_001), "the handler is cut");
    shell.finish(1_000);
    shell.finish(last);
    hand_off(&mut shell, "a");

    let (mut shell, last) = last_handler();
    assert!(gate(&mut shell, 1_000));
    shell.finish(last);
    assert!(!gate(&mut shell, 1_001), "no handler runs");
    shell.finish(1_000);
    assert_eq!(cut(&mut shell), [("a".to_string(), vec![])]);
    hand_off(&mut shell, "a");
}
