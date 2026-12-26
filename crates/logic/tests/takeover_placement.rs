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
            starts: false,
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

/// A node in a walk down that already has room for a cell again. It lets its own cells go,
/// so it draws none from a peer. A cell of its own clients goes to a peer with room, and
/// comes in here when there is none.
#[test]
fn a_walk_down_with_room_draws_no_cell_from_a_peer() {
    let walking = |name: &str| {
        let mut shell = node(
            name,
            Config {
                max_resident: usize::MAX,
                pressure: PressureConfig::from_limits(Some(256 << 20), None),
                ..config()
            },
        );
        for mib in [206_u64, 190] {
            let used = mib << 20;
            let now_mono_ms = shell.now;
            shell.send(Event::LoadSampled {
                load: Load {
                    resident_cells: 100,
                    rss_bytes: used,
                    in_use_bytes: used,
                    cgroup_working_set_bytes: None,
                    cgroup_current_bytes: Some(used),
                    cgroup_unreclaimable_bytes: Some(used),
                    container_reserved_bytes: 0,
                    grown_bytes: 0,
                },
                now_mono_ms,
            });
            assert!(shell.state.shedding());
        }
        shell
    };
    let claims = |shell: &Shell| {
        let claim = |effect: &&Effect| matches!(effect, Effect::CasOwner { .. });
        shell.inbox.iter().filter(claim).count()
    };

    let mut shell = walking("b");
    let event = from_peer(&shell);
    ask(&mut shell, event, LogState::Sealed);
    let refused = Some(Err(RequestError::CapacityExhausted));
    assert_eq!(answer(&mut shell), refused);
    assert_eq!(claims(&shell), 0);

    let mut shell = walking("a");
    let event = from_client(&shell);
    ask(&mut shell, event, LogState::Sealed);
    let peers = vec![peer("b", shell.now)];
    assert_eq!(placed_on(&mut shell, peers).as_deref(), Some("b"));

    let mut shell = walking("a");
    let event = from_client(&shell);
    ask(&mut shell, event, LogState::Sealed);
    assert_eq!(placed_on(&mut shell, vec![]), None);
    assert_eq!(claims(&shell), 1);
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

/// A node with room that got the signal to stop.
fn leaving(name: &str) -> Shell {
    let mut shell = node(name, config());
    shell.send(Event::ReleaseAll);
    shell
}

/// Send a request for a cell that has no owner record, or one that names nobody.
fn ask_for_unowned(shell: &mut Shell, event: Event, record: Option<OwnerRecord>) {
    shell.send(event);
    let op = shell.expect("an owner read", |effect| match effect {
        Effect::ReadOwner { op, .. } => Some(*op),
        _ => None,
    });
    let now_ms = shell.now;
    shell.send(Event::OwnerRead {
        op,
        now_ms,
        result: Ok(record),
    });
}

fn released() -> OwnerRecord {
    OwnerRecord {
        node: None,
        epoch: 3,
        etag: "owner".into(),
    }
}

fn claims_nothing(shell: &Shell) -> bool {
    !shell.inbox.iter().any(|effect| {
        matches!(
            effect,
            Effect::CasOwner { .. } | Effect::RecoverNodeLog { .. }
        )
    })
}

/// It must not take the cell itself, and the client must not hear of the stop.
#[test]
fn a_node_that_leaves_sends_a_cell_without_an_owner_to_a_peer() {
    for record in [None, Some(released())] {
        let mut shell = leaving("a");
        let event = from_client(&shell);
        ask_for_unowned(&mut shell, event, record);
        let leaves_too = CapacityPeer {
            draining: true,
            ..peer("b", shell.now)
        };
        let peers = vec![leaves_too, peer("c", shell.now)];
        assert_eq!(placed_on(&mut shell, peers).as_deref(), Some("c"));
        assert!(claims_nothing(&shell));
    }
    // The peer recovers the log of a dead owner as well.
    for log_state in [LogState::Sealed, LogState::Open] {
        let mut shell = leaving("a");
        let event = from_client(&shell);
        ask(&mut shell, event, log_state);
        let peers = vec![peer("c", shell.now)];
        assert_eq!(placed_on(&mut shell, peers).as_deref(), Some("c"));
        assert!(claims_nothing(&shell));
    }
}

/// Without a peer the caller hears at once that nothing ran. It can ask again, and
/// a peer that has come by then gets the request.
#[test]
fn a_node_that_leaves_finds_the_peer_that_comes_later() {
    let mut shell = leaving("a");
    let event = from_client(&shell);
    ask_for_unowned(&mut shell, event, None);
    let op = shell.expect("a lookup", |effect| match effect {
        Effect::ReadCapacityPeers { op, .. } => Some(*op),
        _ => None,
    });
    let now_ms = shell.now;
    shell.send(Event::CapacityPeersRead {
        op,
        now_ms,
        result: Ok(Vec::new()),
    });
    assert_eq!(answer(&mut shell), Some(Err(RequestError::NoPeer)));
    assert_eq!(
        shell.state.activating(),
        0,
        "the drain does not wait for it"
    );

    let event = from_client(&shell);
    ask_for_unowned(&mut shell, event, None);
    let peers = vec![peer("c", shell.now)];
    assert_eq!(placed_on(&mut shell, peers).as_deref(), Some("c"));
    assert!(claims_nothing(&shell));
}

/// Two nodes leave, and the sample of the first is from before the second got its
/// signal. The second refuses at once, and the first does not ask it again.
#[test]
fn two_nodes_that_leave_do_not_pass_a_request_to_and_fro() {
    let (mut a, mut b) = (leaving("a"), leaving("b"));
    let sample = a.now;
    let event = from_client(&a);
    ask_for_unowned(&mut a, event, None);
    let placed = placed_on(&mut a, vec![peer("b", sample)]);
    assert_eq!(placed.as_deref(), Some("b"));

    let event = from_peer(&b);
    ask_for_unowned(&mut b, event, None);
    assert_eq!(answer(&mut b), Some(Err(RequestError::CapacityExhausted)));
    let looks = |effect: &Effect| matches!(effect, Effect::ReadCapacityPeers { .. });
    assert!(!b.inbox.iter().any(looks), "it passed the request on");

    a.send(Event::InvalidateRemote {
        cell: CELL.into(),
        node: "b".into(),
        epoch: 0,
        starts: false,
    });
    let event = from_client(&a);
    ask_for_unowned(&mut a, event, None);
    let op = a.expect("a lookup", |effect| match effect {
        Effect::ReadCapacityPeers { op, .. } => Some(*op),
        _ => None,
    });
    let now_ms = a.now;
    a.send(Event::CapacityPeersRead {
        op,
        now_ms,
        result: Ok(vec![peer("b", sample)]),
    });
    assert_eq!(answer(&mut a), Some(Err(RequestError::NoPeer)));
    assert!(claims_nothing(&a) && claims_nothing(&b));
}

/// The node stops, and nobody has taken the cell when the offers end. A request
/// that waited for them did not run, so it goes the way of one that comes now.
#[test]
fn a_request_that_waited_for_a_failed_handoff_goes_to_a_later_peer() {
    for lookup in [Vec::new(), vec![peer("c", 0)]] {
        let mut shell = node("a", config());
        let first = shell.request(CELL);
        shell.finish(first);
        shell.send(Event::ReleaseAll);
        shell.finish_eviction(CELL);
        let op = shell.expect("a release", |effect| match effect {
            Effect::ReleaseOwner { op, .. } => Some(*op),
            _ => None,
        });
        shell.send(Event::OwnerReleased {
            op,
            result: Ok(CasOutcome::Applied),
        });
        let adopt = shell.expect("an offer", |effect| match effect {
            Effect::AdoptReleased { op, .. } => Some(*op),
            _ => None,
        });
        let event = from_client(&shell);
        shell.send(event);
        assert_eq!(answer(&mut shell), None, "it waits for the handoff");
        shell.send(Event::SuccessorAdopted {
            op: adopt,
            result: Err(Failure::Definite),
        });

        let op = shell.expect("an owner read", |effect| match effect {
            Effect::ReadOwner { op, .. } => Some(*op),
            _ => None,
        });
        let now_ms = shell.now;
        shell.send(Event::OwnerRead {
            op,
            now_ms,
            result: Ok(Some(released())),
        });
        let peers: Vec<_> = (lookup.into_iter())
            .map(|found| peer(&found.node, now_ms))
            .collect();
        if peers.is_empty() {
            let op = shell.expect("a lookup", |effect| match effect {
                Effect::ReadCapacityPeers { op, .. } => Some(*op),
                _ => None,
            });
            shell.send(Event::CapacityPeersRead {
                op,
                now_ms,
                result: Ok(peers),
            });
            // The caller waits for a peer after this answer, and only this one.
            assert_eq!(answer(&mut shell), Some(Err(RequestError::NoPeer)));
        } else {
            assert_eq!(placed_on(&mut shell, peers).as_deref(), Some("c"));
        }
        assert!(claims_nothing(&shell));
        assert_eq!(shell.state.activating(), 0, "the drain does not wait");
    }
}

/// A node that leaves looks for a peer for the cell of a dead owner, and stays before
/// the answer. It serves the cell itself, so it begins with the record again: the log
/// of the owner comes first, and then a later epoch.
#[test]
fn a_node_that_stays_recovers_the_owner_that_it_left_to_a_peer() {
    for answered in [Ok(Vec::new()), Err(Failure::Definite)] {
        let mut shell = leaving("a");
        let event = from_client(&shell);
        ask(&mut shell, event, LogState::Open);
        let looked = shell.expect("a lookup", |effect| match effect {
            Effect::ReadCapacityPeers { op, .. } => Some(*op),
            _ => None,
        });
        shell.send(Event::Stay);
        let now_ms = shell.now;
        shell.send(Event::CapacityPeersRead {
            op: looked,
            now_ms,
            result: answered,
        });
        assert!(claims_nothing(&shell), "{:?}", shell.inbox);
        let reads = |effect: &Effect| matches!(effect, Effect::ReadOwner { .. });
        assert!(shell.inbox.iter().any(reads), "{:?}", shell.inbox);
    }
}

/// The last node leaves while its successor still starts. The successor says so to the
/// first call. Its load sample is the same for seconds, and the calls that wait must not
/// wait for a new one.
#[test]
fn a_peer_that_still_starts_is_asked_again_on_the_same_sample() {
    let mut a = leaving("a");
    let sample = a.now;
    let event = from_client(&a);
    ask_for_unowned(&mut a, event, None);
    let place = |a: &mut Shell| {
        let op = a.expect("a lookup", |effect| match effect {
            Effect::ReadCapacityPeers { op, .. } => Some(*op),
            _ => None,
        });
        let now_ms = a.now;
        a.send(Event::CapacityPeersRead {
            op,
            now_ms,
            result: Ok(vec![peer("b", sample)]),
        });
    };
    place(&mut a);
    assert!(matches!(answer(&mut a), Some(Ok(Route::Remote { .. }))));
    a.send(Event::InvalidateRemote {
        cell: CELL.into(),
        node: "b".into(),
        epoch: 0,
        starts: true,
    });

    // A call for another cell goes there.
    let other = "Room:other";
    let now_mono_ms = a.now;
    a.send(Event::RequestAt {
        request: CLIENT + 1,
        cell: other.into(),
        now_mono_ms,
    });
    let op = a.expect("an owner read", |effect| match effect {
        Effect::ReadOwner { op, .. } => Some(*op),
        _ => None,
    });
    let now_ms = a.now;
    a.send(Event::OwnerRead {
        op,
        now_ms,
        result: Ok(None),
    });
    place(&mut a);
    let placed = a.take(|effect| match effect {
        Effect::Complete { request, result } if *request == CLIENT + 1 => Some(result.clone()),
        _ => None,
    });
    assert!(
        matches!(placed, Some(Ok(Route::Remote { .. }))),
        "{placed:?}"
    );

    // The first one looks for another peer once, and then goes there as well.
    let mut answers = Vec::new();
    for _ in 0..2 {
        let event = from_client(&a);
        ask_for_unowned(&mut a, event, None);
        place(&mut a);
        answers.push(answer(&mut a).unwrap());
    }
    assert_eq!(answers[0], Err(RequestError::NoPeer));
    assert!(
        matches!(answers[1], Ok(Route::Remote { .. })),
        "{answers:?}"
    );
    assert!(claims_nothing(&a));
}
