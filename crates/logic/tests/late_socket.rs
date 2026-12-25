//! The actor reads that a socket opened after the cell of the socket has gone.

// Each test binary uses its own part of the shell.
#[allow(dead_code)]
mod scripted;

use celld_logic::*;
use scripted::{config, Shell};

/// An object accepts a socket, and before the actor reads that, the proof of a write fails
/// and the cell is reset. The host closes the socket, so the core has nothing to hold.
#[test]
fn a_socket_that_opens_after_a_reset_is_not_held() {
    let mut shell = Shell::new(config());
    let request = shell.request("a");
    shell.send(Event::Output {
        request,
        channel: Channel::Response,
        position: Some(1),
        observed: None,
        epoch: None,
    });
    let op = shell.expect("a proof", |effect| match effect {
        Effect::AwaitDurable { op, .. } => Some(*op),
        _ => None,
    });
    shell.send(Event::DurableReached {
        op,
        result: Err(Failure::Ambiguous),
        source: ProofSource::Bucket,
    });
    assert!(matches!(
        shell.state.phase("a"),
        Some(Phase::Cleaning {
            cause: StopCause::Reset,
            ..
        })
    ));
    // `send` checks the invariants of the core.
    for (websocket, kind) in [
        (1, WebSocketKind::Regular),
        (2, WebSocketKind::Hibernatable),
        (3, WebSocketKind::Outbound),
    ] {
        let effects = shell.send(Event::WebSocketOpened {
            cell: "a".into(),
            websocket,
            kind,
        });
        let closed = effects.iter().any(
            |effect| matches!(effect, Effect::CloseWebSocket { websocket: w, .. } if *w == websocket),
        );
        assert!(closed, "{kind:?} is not closed");
        assert_eq!(shell.state.websocket_count("a"), 0, "{kind:?}");
    }
}
