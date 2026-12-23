//! A node that stops answers the writes that it has run. It proves and hands on
//! those writes anyway, so an error makes the client write them again.

// Each test binary uses its own part of the shell.
#[allow(dead_code)]
mod scripted;

use celld_logic::*;
use scripted::{config, Shell};

fn shell() -> Shell {
    Shell::new(Config {
        max_releases: 2,
        max_evictions: 2,
        ..config()
    })
}

/// The handler of `request` raises an output. Returns the proof it waits for,
/// if it opened one of its own.
fn output(
    shell: &mut Shell,
    request: RequestId,
    channel: Channel,
    position: Option<u64>,
) -> Option<OpId> {
    let now_mono_ms = shell.tick(1);
    shell.send(Event::OutputAt {
        request,
        channel,
        position,
        observed: None,
        epoch: None,
        now_mono_ms,
    });
    shell.take(|effect| match effect {
        Effect::AwaitDurable { op, .. } => Some(*op),
        _ => None,
    })
}

fn prove(shell: &mut Shell, op: OpId, result: Result<u64, Failure>) {
    shell.send(Event::DurableReached {
        op,
        result,
        source: ProofSource::Fleet,
    });
}

fn released(shell: &mut Shell, request: RequestId) -> Option<Result<(), RequestError>> {
    shell.take(|effect| match effect {
        Effect::Release {
            request: r, result, ..
        } if *r == request => Some(*result),
        _ => None,
    })
}

/// The requests that the next cancellation cuts.
fn cut(shell: &mut Shell) -> Option<Vec<RequestId>> {
    shell.take(|effect| match effect {
        Effect::CancelCellActivity { requests, .. } => Some(requests.clone()),
        _ => None,
    })
}

/// Hand `cell` off, which can start only now.
fn hand_off(shell: &mut Shell, cell: &str) {
    shell.finish_eviction(cell);
    shell.expect("a release", |effect| match effect {
        Effect::ReleaseOwner { cell: c, .. } => (c == cell).then_some(()),
        _ => None,
    });
}

#[test]
fn a_write_that_ran_is_answered_when_it_is_proven() {
    let mut shell = shell();
    let write = shell.request("a");
    let read = shell.request("a");
    let proof = output(&mut shell, write, Channel::Response, Some(7)).unwrap();
    assert_eq!(output(&mut shell, read, Channel::Response, None), None);
    shell.send(Event::ReleaseAll);
    assert_eq!(cut(&mut shell), Some(vec![]));
    assert_eq!(released(&mut shell, write), None);
    assert_eq!(released(&mut shell, read), None);
    // The cell takes nothing new.
    let late = shell.request("a");
    let complete = |effect: &Effect| match effect {
        Effect::Complete { request, .. } => (*request == late).then_some(()),
        _ => None,
    };
    assert_eq!(shell.take(complete), None);

    prove(&mut shell, proof, Ok(7));
    assert_eq!(released(&mut shell, write), Some(Ok(())));
    assert_eq!(released(&mut shell, read), Some(Ok(())));
    shell.finish(write);
    shell.finish(read);
    hand_off(&mut shell, "a");
}

#[test]
fn a_proof_that_fails_or_falls_short_answers_with_the_error() {
    for result in [Err(Failure::Ambiguous), Ok(6)] {
        let mut shell = shell();
        let write = shell.request("a");
        let proof = output(&mut shell, write, Channel::Response, Some(7)).unwrap();
        shell.send(Event::ReleaseAll);
        prove(&mut shell, proof, result);
        assert_eq!(
            released(&mut shell, write),
            Some(Err(RequestError::DurabilityUnproven))
        );
    }
}

/// The proof has a deadline of its own, so a write that nobody proves does not
/// hold the cell for the whole stop.
#[test]
fn a_proof_that_never_comes_ends_at_its_deadline() {
    let mut shell = shell();
    let write = shell.request("a");
    let proof = output(&mut shell, write, Channel::Response, Some(7)).unwrap();
    shell.send(Event::ReleaseAll);
    let now = shell.tick(15_000);
    shell.send(Event::TimerFired {
        timer: Timer::OperationDeadline { op: proof },
        now_ms: now,
        now_mono_ms: now,
    });
    assert_eq!(
        released(&mut shell, write),
        Some(Err(RequestError::DurabilityUnproven))
    );
}

#[test]
fn a_waiting_write_does_not_hold_up_another_cell() {
    let mut shell = shell();
    let write = shell.request("a");
    let other = shell.request("b");
    shell.finish(other);
    output(&mut shell, write, Channel::Response, Some(7)).unwrap();
    shell.send(Event::ReleaseAll);
    hand_off(&mut shell, "b");
    assert_eq!(released(&mut shell, write), None);
}

/// A handler that waits for an output of its own is cut, as before, also when
/// an answer waits for the same proof.
#[test]
fn a_running_handler_is_cut_beside_an_answer() {
    let mut shell = shell();
    let running = shell.request("a");
    let answered = shell.request("a");
    let proof = output(&mut shell, running, Channel::Fetch, Some(7)).unwrap();
    assert_eq!(output(&mut shell, answered, Channel::Response, None), None);
    shell.send(Event::ReleaseAll);
    assert_eq!(cut(&mut shell), Some(vec![running]));
    assert_eq!(
        released(&mut shell, running),
        Some(Err(RequestError::DurabilityUnproven))
    );
    assert_eq!(released(&mut shell, answered), None);
    shell.finish(running);

    prove(&mut shell, proof, Ok(7));
    assert_eq!(released(&mut shell, answered), Some(Ok(())));
    shell.finish(answered);
    hand_off(&mut shell, "a");
}

/// The head of a streamed answer has gone, and the body would hold the cell.
#[test]
fn a_body_that_goes_on_after_its_answer_is_cut() {
    let mut shell = shell();
    let write = shell.request("a");
    let proof = output(&mut shell, write, Channel::Response, Some(7)).unwrap();
    shell.send(Event::ReleaseAll);
    assert_eq!(cut(&mut shell), Some(vec![]));
    prove(&mut shell, proof, Ok(7));
    assert_eq!(released(&mut shell, write), Some(Ok(())));
    assert_eq!(cut(&mut shell), Some(vec![write]));
}
