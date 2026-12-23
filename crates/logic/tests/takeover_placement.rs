//! Where a request for a cell of a dead node goes when the node that received
//! it has no room: to a peer that has some, and never round between full ones.

// Each test binary uses its own part of the shell.
#[allow(dead_code)]
mod scripted;

use celld_logic::log_tier::LogState;
use celld_logic::pressure::{Load, PressureConfig};
use celld_logic::*;
use scripted::{config, Shell};

const CELL: &str = "Room:a";
const CLIENT: RequestId = 100;

fn node(name: &str, config: Config) -> Shell {
    let mut shell = Shell::leased_as(name, config);
    shell.local_cells(&[]);
    shell
}

/// A node that takes no cell, because its ceiling is reached.
fn full(name: &str) -> Shell {
    node(
        name,
        Config {
            max_resident: 0,
            ..config()
        },
    )
}

/// A node without a ceiling that is over its memory limit.
fn pressured(name: &str) -> Shell {
    let mut shell = node(
        name,
        Config {
            max_resident: usize::MAX,
            pressure: PressureConfig {
                high_bytes: Some(100),
                rss_hard_bytes: None,
                limit_bytes: None,
            },
            ..config()
        },
    );
    let now_mono_ms = shell.now;
    shell.send(Event::LoadSampled {
        load: Load {
            resident_cells: 0,
            rss_bytes: 200,
            in_use_bytes: 200,
            cgroup_working_set_bytes: None,
            cgroup_current_bytes: None,
            cgroup_unreclaimable_bytes: None,
            container_reserved_bytes: 0,
            grown_bytes: 0,
        },
        now_mono_ms,
    });
    assert!(shell.state.shedding());
    shell
}

fn peer(name: &str, sampled_ms: u64) -> CapacityPeer {
    CapacityPeer {
        node: name.into(),
        addr: format!("{name}:8081"),
        expires_ms: 1_030_000,
        peer_protocol: 1,
        sampled_ms,
        owned_cells: Some(0),
        placement_weight: None,
        bucket_format: None,
        resident_cells: 0,
        host_websockets: 0,
        rss_bytes: 0,
        in_use_bytes: None,
        pressured: false,
        memory_headroom: Some(true),
        restoring: 0,
        paced_handoff: true,
        rebalance_paused: false,
        draining: false,
    }
}

/// Send a request for a cell whose owner is dead, and answer the reads and the
/// recovery that the takeover asks for.
fn ask(shell: &mut Shell, event: Event, log_state: LogState) {
    shell.send(event);
    let now_ms = shell.now;
    let op = shell.expect("an owner read", |effect| match effect {
        Effect::ReadOwner { op, .. } => Some(*op),
        _ => None,
    });
    shell.send(Event::OwnerRead {
        op,
        now_ms,
        result: Ok(Some(OwnerRecord {
            node: Some("dead".into()),
            epoch: 3,
            etag: "owner".into(),
        })),
    });
    let lease = shell.take(|effect| match effect {
        Effect::ReadNodeLease { op, .. } => Some(*op),
        _ => None,
    });
    if let Some(op) = lease {
        shell.send(Event::NodeLeaseRead {
            op,
            now_ms,
            result: Ok(Some(NodeLeaseRecord {
                node: "dead".into(),
                addr: "dead:8081".into(),
                expires_ms: now_ms - 1,
                peer_protocol: 1,
                generation: "g".into(),
                log_state: Some(log_state),
                etag: "lease".into(),
            })),
        });
    }
    if let Some(op) = shell.take(|effect| match effect {
        Effect::RecoverNodeLog { op, .. } => Some(*op),
        _ => None,
    }) {
        shell.send(Event::NodeLogRecovered { op, result: Ok(()) });
    }
}

fn from_client(shell: &Shell) -> Event {
    Event::RequestAt {
        request: CLIENT,
        cell: CELL.into(),
        now_mono_ms: shell.now,
    }
}

fn from_peer(shell: &Shell) -> Event {
    Event::CapacityRequestAt {
        request: CLIENT,
        cell: CELL.into(),
        now_mono_ms: shell.now,
    }
}

/// Answer the lookup of peers, and return the node that the request goes to.
fn placed_on(shell: &mut Shell, peers: Vec<CapacityPeer>) -> Option<NodeId> {
    let now_ms = shell.now;
    let op = shell.expect("a lookup of peers with room", |effect| match effect {
        Effect::ReadCapacityPeers { op, .. } => Some(*op),
        _ => None,
    });
    shell.send(Event::CapacityPeersRead {
        op,
        now_ms,
        result: Ok(peers),
    });
    answer(shell).map(|result| match result {
        Ok(Route::Remote { node, epoch: 0, .. }) => node,
        other => panic!("expected a candidate, got {other:?}"),
    })
}

fn answer(shell: &mut Shell) -> Option<Result<Route, RequestError>> {
    shell.take(|effect| match effect {
        Effect::Complete {
            request: CLIENT,
            result,
        } => Some(result.clone()),
        _ => None,
    })
}

#[test]
fn a_node_without_room_sends_a_takeover_to_a_peer() {
    for log_state in [LogState::Sealed, LogState::Open] {
        for mut shell in [full("a"), pressured("a")] {
            let event = from_client(&shell);
            ask(&mut shell, event, log_state);
            let peers = vec![peer("b", shell.now)];
            assert_eq!(placed_on(&mut shell, peers).as_deref(), Some("b"));
        }
    }
}

#[test]
fn a_node_with_room_takes_the_cell_itself() {
    let mut shell = node("a", config());
    let event = from_client(&shell);
    ask(&mut shell, event, LogState::Sealed);
    shell.expect("a claim", |effect| match effect {
        Effect::CasOwner {
            takeover: true,
            epoch: 4,
            ..
        } => Some(()),
        _ => None,
    });
}

/// Each of two full nodes has a sample that says that the other has room. The
/// one that gets the request from its peer refuses it at once, and the first
/// does not ask it again on the same sample: the request waits where it came
/// in, and the cell has gone nowhere.
#[test]
fn a_takeover_does_not_go_round_between_two_full_nodes() {
    for (mut a, mut b) in [
        (full("a"), full("b")),
        (pressured("a"), pressured("b")),
        (full("a"), pressured("b")),
    ] {
        let sample = a.now;
        let event = from_client(&a);
        ask(&mut a, event, LogState::Sealed);
        assert_eq!(
            placed_on(&mut a, vec![peer("b", sample)]).as_deref(),
            Some("b")
        );

        let event = from_peer(&b);
        ask(&mut b, event, LogState::Sealed);
        assert_eq!(answer(&mut b), Some(Err(RequestError::CapacityExhausted)));
        assert!(
            !b.inbox
                .iter()
                .any(|effect| matches!(effect, Effect::ReadCapacityPeers { .. })),
            "the peer passed the request on"
        );

        a.send(Event::InvalidateRemote {
            cell: CELL.into(),
            node: "b".into(),
            epoch: 0,
        });
        let event = from_client(&a);
        ask(&mut a, event, LogState::Sealed);
        assert_eq!(placed_on(&mut a, vec![peer("b", sample)]), None);
        assert_eq!(a.state.phase(CELL), Some(&Phase::WaitingCapacity));
        for shell in [&a, &b] {
            assert!(
                !shell
                    .inbox
                    .iter()
                    .any(|effect| matches!(effect, Effect::CasOwner { .. })),
                "a full node claimed the cell"
            );
        }
    }
}

/// A peer that drains refuses every new cell, so it is no place for one,
/// however empty it looks.
#[test]
fn a_draining_peer_is_not_a_place_for_a_cell() {
    let mut shell = full("a");
    let event = from_client(&shell);
    ask(&mut shell, event, LogState::Sealed);
    let draining = CapacityPeer {
        draining: true,
        ..peer("b", shell.now)
    };
    let busy = CapacityPeer {
        resident_cells: 10,
        ..peer("c", shell.now)
    };
    assert_eq!(
        placed_on(&mut shell, vec![draining, busy]).as_deref(),
        Some("c")
    );
}
