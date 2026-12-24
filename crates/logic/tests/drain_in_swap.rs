//! A node that stops while a deployment moves its cells. A cell that is
//! reserved for its move waits for what still runs on it, and the stop must
//! not wait with it.

// Each test binary uses its own part of the shell.
#[allow(dead_code)]
mod scripted;

use celld_logic::isolate::HeapId;
use celld_logic::*;
use scripted::{config, Shell};

const RELEASES: usize = 2;
const MAX_AGE_MS: u64 = 60_000;

/// A cell with a regular WebSocket, which no runtime hands to another one.
fn connect(shell: &mut Shell, cell: &str, websocket: WebSocketId) {
    let request = shell.request(cell);
    shell.send(Event::WebSocketOpened {
        cell: cell.into(),
        websocket,
        kind: WebSocketKind::Regular,
    });
    shell.finish(request);
}

fn deploy(shell: &mut Shell, eager_classes: &[&str]) {
    let now_mono_ms = shell.tick(1);
    shell.send(Event::GenerationChanged {
        generation: 1,
        now_mono_ms,
        max_age_ms: MAX_AGE_MS,
        eager_classes: eager_classes
            .iter()
            .map(|class| class.to_string())
            .collect(),
    });
}

fn hold(shell: &mut Shell) {
    shell.send(Event::HoldAlarms {
        unwaited_classes: Vec::new(),
        handlers_until_mono_ms: 0,
    });
}

/// `cells` on the old version, each with a socket, and the deployment there.
fn deployed(cells: &[&str]) -> Shell {
    let mut shell = Shell::new(Config {
        max_releases: RELEASES,
        max_evictions: RELEASES,
        ..config()
    });
    for (websocket, cell) in cells.iter().enumerate() {
        connect(&mut shell, cell, websocket as WebSocketId + 1);
    }
    deploy(&mut shell, &[]);
    assert_eq!(shell.state.swapping(), cells.len().min(RELEASES));
    shell
}

/// Play the node that stops until nothing more happens. Returns the cells whose
/// record it released.
fn drain(shell: &mut Shell) -> Vec<CellId> {
    let mut released = Vec::new();
    loop {
        let event = shell.take(|effect| match effect.clone() {
            Effect::EnsureDurable { op, .. } => {
                Some(vec![Event::DurabilityChecked { op, result: Ok(()) }])
            }
            Effect::StopRuntime { op, .. } => Some(vec![Event::RuntimeStopped { op }]),
            Effect::ReleaseOwner { op, .. } => Some(vec![Event::OwnerReleased {
                op,
                result: Ok(CasOutcome::Applied),
            }]),
            Effect::AdoptReleased {
                op, released_epoch, ..
            } => Some(vec![Event::SuccessorAdopted {
                op,
                result: Ok(AdoptedCell {
                    node: "peer".into(),
                    addr: "peer:1".into(),
                    epoch: released_epoch + 1,
                    peer_protocol: 1,
                }),
            }]),
            Effect::CancelCellActivity {
                cell,
                requests,
                websockets,
                ..
            } => Some(
                (websockets.into_iter())
                    .map(|websocket| Event::WebSocketClosed {
                        cell: cell.clone(),
                        websocket,
                    })
                    .chain(
                        (requests.into_iter()).map(|request| Event::ActivityFinished { request }),
                    )
                    .collect(),
            ),
            _ => None,
        });
        let Some(events) = event else {
            released.sort();
            return released;
        };
        for event in events {
            for effect in shell.send(event) {
                if let Effect::ReleaseOwner { cell, .. } = effect {
                    released.push(cell);
                }
            }
        }
        shell.settle();
    }
}

fn answer(shell: &mut Shell, request: RequestId) -> Option<Result<Route, RequestError>> {
    shell.take(|effect| match effect {
        Effect::Complete { request: r, result } if *r == request => Some(result.clone()),
        _ => None,
    })
}

const CELLS: [&str; 5] = ["a", "b", "c", "d", "e"];

#[test]
fn a_stop_hands_off_the_cells_that_wait_for_their_move() {
    let mut shell = deployed(&CELLS);
    shell.send(Event::ReleaseAll);
    assert_eq!(drain(&mut shell), CELLS);
}

/// The same after the time that the stop gives to requests and alarms.
#[test]
fn a_stop_with_its_window_hands_them_off_too() {
    let mut shell = deployed(&CELLS);
    hold(&mut shell);
    assert_eq!(shell.state.swapping(), 0);
    shell.send(Event::ReleaseAll);
    assert_eq!(drain(&mut shell), CELLS);
}

/// The stop waits for the requests that it has accepted. One that waits for the
/// new version is answered on the old one, or it would use up that time.
#[test]
fn a_stop_answers_the_requests_that_wait_for_a_move() {
    let mut shell = deployed(&["a"]);
    let request = shell.request("a");
    assert_eq!(answer(&mut shell, request), None);
    hold(&mut shell);
    assert_eq!(answer(&mut shell, request), Some(Ok(Route::Local)));
    // The deployment moves no cell of a node that leaves any more.
    shell.finish(request);
    shell.send(Event::WebSocketClosed {
        cell: "a".into(),
        websocket: 1,
    });
    let stops = |effect: &Effect| matches!(effect, Effect::StopRuntime { .. }).then_some(());
    assert_eq!(shell.take(stops), None);
}

/// The maximum age has cut a cell before the stop. Its requests wait for the
/// new version still, and it does not hold a place of the handoff.
#[test]
fn a_stop_takes_over_a_cell_that_the_deployment_has_cut() {
    let mut shell = deployed(&CELLS);
    let now_mono_ms = shell.tick(MAX_AGE_MS);
    shell.send(Event::RequestAt {
        request: 100,
        cell: "a".into(),
        now_mono_ms,
    });
    // The sockets have not closed yet when the node stops.
    hold(&mut shell);
    assert_eq!(answer(&mut shell, 100), None);
    shell.send(Event::ReleaseAll);
    assert_eq!(drain(&mut shell), CELLS);
}

/// The request that arms a new schedule must not reach the old one.
#[test]
fn a_stop_does_not_let_the_old_schedule_answer() {
    let mut shell = deployed(&[".cron:app"]);
    let request = shell.request(".cron:app");
    hold(&mut shell);
    assert_eq!(answer(&mut shell, request), None);
    shell.send(Event::ReleaseAll);
    assert_eq!(drain(&mut shell), [".cron:app"]);
    assert!(!matches!(
        answer(&mut shell, request),
        Some(Ok(Route::Local))
    ));
}

/// A heap over its limit fails what its cells run. They leave it although the
/// node stops, because the requests of the stop need a runtime that works.
#[test]
fn a_cell_still_leaves_a_condemned_heap_while_the_node_waits() {
    let mut shell = Shell::new(config());
    shell.heap = Some(HeapId::new(1));
    connect(&mut shell, "a", 1);
    shell.heap = Some(HeapId::new(2));
    hold(&mut shell);
    let now_mono_ms = shell.tick(1);
    shell.send(Event::HeapsCondemned {
        heaps: vec![HeapId::new(1)],
        now_mono_ms,
    });
    let cut = |effect: &Effect| matches!(effect, Effect::CancelCellActivity { .. }).then_some(());
    assert!(shell.take(cut).is_some());
    shell.send(Event::ReleaseAll);
    assert_eq!(drain(&mut shell), ["a"]);
}
