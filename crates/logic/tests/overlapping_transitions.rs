//! What the core must keep consistent when two transitions of one cell overlap:
//! a reset under open sockets, a second release beside the first, a fence or a
//! preserve during a startup read or a move, and an eviction during a drain.

mod scripted;

use celld_logic::*;
use scripted::{config, Shell};

/// A resident cell "a" whose alarm is due, with its handler running and one
/// request active on the cell. Returns the handler's op and the request.
fn firing(shell: &mut Shell) -> (OpId, RequestId) {
    let request = shell.request("a");
    let due = shell.now + 5_000;
    let (now_ms, now_mono_ms) = (shell.now, shell.now);
    shell.send(Event::AlarmObserved {
        cell: "a".into(),
        alarm: wake::AlarmSnapshot::without_wake(Some(due as i64)),
        covered: true,
        now_ms,
        now_mono_ms,
    });
    let generation = shell.expect("an alarm timer", |effect| match effect {
        Effect::ScheduleTimer {
            timer: Timer::CellAlarm { cell, generation },
            ..
        } if cell == "a" => Some(*generation),
        _ => None,
    });
    let now = shell.tick(5_000);
    shell.send(Event::TimerFired {
        timer: Timer::CellAlarm {
            cell: "a".into(),
            generation,
        },
        now_ms: now,
        now_mono_ms: now,
    });
    let op = shell.expect("the alarm firing", |effect| match effect {
        Effect::FireAlarm { op, cell, .. } if cell == "a" => Some(*op),
        _ => None,
    });
    (op, request)
}

/// Fail the proof of a write that the request made, which resets the cell.
fn fail_a_write(shell: &mut Shell, request: RequestId) {
    shell.send(Event::Output {
        request,
        channel: Channel::Response,
        position: Some(7),
        observed: None,
        epoch: None,
    });
    let gate = shell.expect("a durability wait", |effect| match effect {
        Effect::AwaitDurable { op, .. } => Some(*op),
        _ => None,
    });
    shell.send(Event::DurableReached {
        op: gate,
        result: Err(Failure::Definite),
        source: ProofSource::Fleet,
    });
}

#[test]
fn a_reset_settles_a_running_alarm_handler_as_failed() {
    let mut shell = Shell::new(config());
    let (alarm, request) = firing(&mut shell);

    fail_a_write(&mut shell, request);

    // The handler lost its runtime, so the alarm is armed again to fire from
    // the restarted cell, and the handler's late report finds nothing.
    let stop = shell.expect("the reset stop", |effect| match effect {
        Effect::StopRuntime {
            op,
            cause: StopCause::Reset,
            ..
        } => Some(*op),
        _ => None,
    });
    let retry = shell.take(|effect| match effect {
        Effect::ScheduleTimer {
            timer: Timer::CellAlarm { cell, .. },
            ..
        } if cell == "a" => Some(()),
        _ => None,
    });
    assert!(retry.is_some(), "the alarm was not re-armed");
    let (now_ms, now_mono_ms) = (shell.now, shell.now);
    shell.send(Event::AlarmFinished {
        op: alarm,
        cell: "a".into(),
        epoch: 1,
        now_ms,
        now_mono_ms,
        result: Err(Failure::Definite),
    });
    shell.send(Event::RuntimeStopped { op: stop });
    assert!(matches!(shell.state.phase("a"), Some(Phase::Inactive)));
}

#[test]
fn a_reset_drops_the_sockets_of_the_runtime_it_discards() {
    let mut shell = Shell::new(config());
    let request = shell.request("a");
    shell.send(Event::WebSocketOpened {
        cell: "a".into(),
        websocket: 7,
        kind: WebSocketKind::Regular,
    });
    assert_eq!(shell.state.websocket_count("a"), 1);

    fail_a_write(&mut shell, request);

    assert_eq!(shell.state.websocket_count("a"), 0);
}

#[test]
fn a_hibernatable_socket_event_waits_for_the_restarted_runtime() {
    let mut shell = Shell::new(config());
    let busy = shell.request("a");
    shell.send(Event::WebSocketOpened {
        cell: "a".into(),
        websocket: 7,
        kind: WebSocketKind::Hibernatable,
    });
    // A new generation quiesces the cell: it waits for `busy` to finish and
    // queues new traffic for the restarted runtime.
    let now_mono_ms = shell.tick(1);
    shell.send(Event::GenerationChanged {
        generation: 1,
        now_mono_ms,
        max_age_ms: 3_600_000,
        eager_classes: Vec::new(),
    });
    assert!(shell.state.swapping() > 0);

    let effects = shell.send(Event::WebSocketRequestAt {
        request: 100,
        cell: "a".into(),
        websocket: 7,
        now_ms: now_mono_ms,
        now_mono_ms,
    });

    assert!(
        !effects
            .iter()
            .any(|effect| matches!(effect, Effect::Complete { request: 100, .. })),
        "the event ran on the runtime that is being replaced: {effects:?}"
    );
    // Once the old runtime is gone the event is served by the new one.
    shell.finish(busy);
    let stop = shell.expect("the swap stop", |effect| match effect {
        Effect::StopRuntime { op, .. } => Some(*op),
        _ => None,
    });
    shell.send(Event::RuntimeStopped { op: stop });
    shell.settle();
    assert!(shell.state.is_active("a"));
}

#[test]
fn a_regular_socket_event_still_runs_on_a_quiescing_cell() {
    let mut shell = Shell::new(config());
    let _busy = shell.request("a");
    shell.send(Event::WebSocketOpened {
        cell: "a".into(),
        websocket: 7,
        kind: WebSocketKind::Regular,
    });
    let now_mono_ms = shell.tick(1);
    shell.send(Event::GenerationChanged {
        generation: 1,
        now_mono_ms,
        max_age_ms: 3_600_000,
        eager_classes: Vec::new(),
    });

    let effects = shell.send(Event::WebSocketRequestAt {
        request: 100,
        cell: "a".into(),
        websocket: 7,
        now_ms: now_mono_ms,
        now_mono_ms,
    });

    assert!(effects.iter().any(|effect| matches!(
        effect,
        Effect::Complete {
            request: 100,
            result: Ok(Route::Local)
        }
    )));
}

#[test]
fn a_second_release_retires_the_one_still_in_flight() {
    let mut shell = Shell::new(Config {
        max_resident: 1,
        ..config()
    });
    let a = shell.request("a");
    shell.finish(a);

    // A request for "b" finds the node full and takes the slot from "a",
    // which is released for the fleet.
    let b = shell.request("b");
    shell.finish_eviction("a");
    let first = shell.expect("the first release of a", |effect| match effect {
        Effect::ReleaseOwner { op, cell, .. } if cell == "a" => Some(*op),
        _ => None,
    });
    shell.settle();
    shell.finish(b);

    // "a" is wanted again before its release answers, and takes the slot
    // back from "b".
    let a = shell.request("a");
    shell.finish_eviction("b");
    shell.settle();
    assert!(matches!(
        shell.state.phase("a"),
        Some(Phase::Resident { epoch: 2 })
    ));
    shell.finish(a);

    // "b" is wanted once more, so "a" is released again.
    shell.request("b");
    shell.finish_eviction("a");

    let second = shell.expect("the second release of a", |effect| match effect {
        Effect::ReleaseOwner { op, cell, .. } if cell == "a" => Some(*op),
        _ => None,
    });
    assert_ne!(first, second);

    // The first release answers late. It is no longer the cell's release.
    shell.send(Event::OwnerReleased {
        op: first,
        result: Ok(CasOutcome::Applied),
    });
    assert!(matches!(
        shell.state.phase("a"),
        Some(Phase::Dormant { epoch: 2 })
    ));
    shell.send(Event::OwnerReleased {
        op: second,
        result: Ok(CasOutcome::Applied),
    });
    assert!(matches!(shell.state.phase("a"), Some(Phase::Inactive)));
}

#[test]
fn fencing_settles_a_cell_that_is_still_confirming() {
    let mut shell = Shell::leased(config());
    shell.local_cells(&[("a", 3)]);
    assert!(matches!(
        shell.state.phase("a"),
        Some(Phase::ReadingOwner { .. })
    ));
    assert!(!shell.state.ownership_confirmed());

    let effects = shell.send(Event::NodeFenced);

    assert!(effects
        .iter()
        .any(|effect| matches!(effect, Effect::Halt { .. })));
    assert!(matches!(shell.state.phase("a"), Some(Phase::Fenced)));
    assert!(shell.state.ownership_confirmed());
}

#[test]
fn fencing_settles_a_confirmation_that_waits_for_an_activation_permit() {
    let config = Config {
        max_activations: 1,
        ..config()
    };
    let mut shell = Shell::leased(config);
    shell.local_cells(&[("a", 3), ("b", 4)]);
    assert!(matches!(
        shell.state.phase("b"),
        Some(Phase::WaitingActivation)
    ));

    shell.send(Event::NodeFenced);

    assert!(shell.state.ownership_confirmed());
}

/// Leave "a" dormant with its release in flight, as a balancing move does.
fn balancing_move(shell: &mut Shell) -> OpId {
    let request = shell.request("a");
    shell.finish(request);
    shell.send(Event::Evict { cell: "a".into() });
    shell.finish_eviction("a");
    assert!(matches!(
        shell.state.phase("a"),
        Some(Phase::Dormant { .. })
    ));
    shell.send(Event::Rebalance { cells: 1 });
    shell.expect("the balancing release", |effect| match effect {
        Effect::ReleaseOwner { op, cell, .. } if cell == "a" => Some(*op),
        _ => None,
    })
}

#[test]
fn fencing_ends_a_balancing_move() {
    let mut shell = Shell::new(config());
    balancing_move(&mut shell);

    shell.send(Event::NodeFenced);

    assert!(matches!(shell.state.phase("a"), Some(Phase::Fenced)));
}

#[test]
fn a_wake_hint_waits_out_a_balancing_move() {
    let mut shell = Shell::new(config());
    let release = balancing_move(&mut shell);

    shell.send(Event::WakeHint {
        cell: "a".into(),
        entry_ms: 0,
        scope: WakeHintScope::Owned,
    });

    assert!(
        !shell
            .inbox
            .iter()
            .any(|effect| matches!(effect, Effect::ReadOwner { .. })),
        "the hint woke a cell that is being handed away"
    );
    shell.send(Event::OwnerReleased {
        op: release,
        result: Ok(CasOutcome::Applied),
    });
}

#[test]
fn preserving_settles_a_confirming_read() {
    let mut shell = Shell::leased(config());
    shell.local_cells(&[("a", 3)]);

    shell.send(Event::BeginPreserve);

    assert!(shell.state.ownership_confirmed());
    assert!(matches!(shell.state.phase("a"), Some(Phase::Inactive)));
}

#[test]
fn a_drain_that_starts_with_evictions_in_flight_stays_within_the_release_bound() {
    let config = Config {
        max_evictions: 3,
        max_releases: 1,
        ..config()
    };
    let mut shell = Shell::new(config);
    for cell in ["a", "b", "c"] {
        let request = shell.request(cell);
        shell.finish(request);
    }
    for cell in ["a", "b", "c"] {
        shell.send(Event::Evict { cell: cell.into() });
    }

    shell.send(Event::ReleaseAll);

    assert!(shell.state.handoffs_in_flight() <= 3);
}

#[test]
fn an_eviction_during_a_drain_counts_against_the_release_bound() {
    let config = Config {
        max_evictions: 2,
        max_releases: 1,
        ..config()
    };
    let mut shell = Shell::new(config);
    for cell in ["a", "b", "c"] {
        let request = shell.request(cell);
        shell.finish(request);
    }
    shell.send(Event::ReleaseAll);
    assert_eq!(shell.state.handoffs_in_flight(), 1);

    // The drain holds one handoff already; an eviction another path asks for
    // would be a second.
    let others: Vec<_> = ["a", "b", "c"]
        .into_iter()
        .filter(|cell| {
            !shell
                .inbox
                .iter()
                .any(|effect| matches!(effect, Effect::EnsureDurable { cell: c, .. } if c == cell))
        })
        .collect();
    shell.send(Event::Evict {
        cell: others[0].into(),
    });

    assert_eq!(shell.state.handoffs_in_flight(), 1);
}

/// The cell comes back at a new epoch while its release is in flight, and its
/// next eviction keeps the record. The answer of the release is about the
/// earlier epoch, so it says nothing about the record that the node holds now.
#[test]
fn a_late_release_does_not_forget_the_epoch_that_followed_it() {
    let mut shell = Shell::new(Config {
        max_resident: 1,
        ..config()
    });
    let a = shell.request("a");
    shell.finish(a);
    let b = shell.request("b");
    shell.finish_eviction("a");
    let release = shell.expect("the release of a", |effect| match effect {
        Effect::ReleaseOwner { op, cell, .. } if cell == "a" => Some(*op),
        _ => None,
    });
    shell.settle();
    shell.finish(b);
    let a = shell.request("a");
    shell.finish_eviction("b");
    shell.settle();
    shell.finish(a);

    shell.send(Event::Evict { cell: "a".into() });
    shell.finish_eviction("a");
    shell.send(Event::OwnerReleased {
        op: release,
        result: Ok(CasOutcome::Applied),
    });

    assert_eq!(shell.state.phase("a"), Some(&Phase::Dormant { epoch: 2 }));
    assert_eq!(shell.state.releasing(), 1, "only the release of b is left");
}

/// Every cell of a full node has an alarm that is due soon. A cell that waits
/// for a place takes one of them, and does not wait until its deadline.
#[test]
fn a_full_node_gives_up_a_cell_whose_alarm_is_near() {
    let mut shell = Shell::new(Config {
        max_resident: 1,
        alarm_resident_ms: 3_600_000,
        ..config()
    });
    let a = shell.request("a");
    let (now_ms, now_mono_ms) = (shell.now, shell.now);
    shell.send(Event::AlarmObserved {
        cell: "a".into(),
        alarm: wake::AlarmSnapshot::without_wake(Some(now_ms as i64 + 600_000)),
        covered: true,
        now_ms,
        now_mono_ms,
    });
    shell.finish(a);
    shell.send(Event::Evict { cell: "a".into() });
    assert!(
        matches!(shell.state.phase("a"), Some(Phase::Resident { .. })),
        "a node with room keeps the cell"
    );

    shell.request("b");
    shell.finish_eviction("a");
    shell.settle();

    assert!(matches!(
        shell.state.phase("b"),
        Some(Phase::Resident { .. })
    ));
}

#[test]
fn a_cancelled_request_does_not_end_the_confirmation_of_its_cell() {
    let config = Config {
        max_activations: 1,
        ..config()
    };
    let mut shell = Shell::leased(config);
    shell.local_cells(&[("a", 3), ("b", 4)]);
    // The read of "b" waits for the permit of "a", and a caller joins it.
    let request = 100;
    let now_mono_ms = shell.tick(1);
    shell.send(Event::RequestAt {
        request,
        cell: "b".into(),
        now_mono_ms,
    });

    shell.send(Event::Cancel { request });

    assert!(!shell.state.ownership_confirmed());
    shell.settle();
    assert!(shell.state.ownership_confirmed());
}

#[test]
fn a_release_during_a_drain_counts_against_the_release_bound() {
    let config = Config {
        max_releases: 1,
        max_evictions: 1,
        ownership_on_evict: OwnershipOnEvict::Sticky,
        ..config()
    };
    let mut shell = Shell::new(config);
    for cell in ["a", "b"] {
        let request = shell.request(cell);
        shell.finish(request);
        shell.send(Event::Evict { cell: cell.into() });
        shell.finish_eviction(cell);
        assert!(matches!(
            shell.state.phase(cell),
            Some(Phase::Dormant { .. })
        ));
    }
    shell.send(Event::ReleaseAll);
    assert_eq!(shell.state.handoffs_in_flight(), 1);

    let now_mono_ms = shell.tick(1);
    shell.send(Event::EvictRequested {
        request: 100,
        cell: "b".into(),
        release: true,
        now_mono_ms,
    });

    assert_eq!(shell.state.handoffs_in_flight(), 1);
}

/// Work that outlived its request sets an alarm, and its report comes after
/// the proof of the eviction. No wake entry names the alarm yet.
#[test]
fn an_alarm_that_no_entry_covers_takes_the_cell_back_from_its_eviction() {
    let mut shell = Shell::new(config());
    let request = shell.request("a");
    shell.finish(request);
    shell.send(Event::Evict { cell: "a".into() });
    let proof = shell.expect("an eviction proof", |effect| match effect {
        Effect::EnsureDurable { op, .. } => Some(*op),
        _ => None,
    });
    shell.send(Event::DurabilityChecked {
        op: proof,
        result: Ok(()),
    });
    let stop = shell.expect("the eviction stop", |effect| match effect {
        Effect::StopRuntime { op, .. } => Some(*op),
        _ => None,
    });

    let now = shell.tick(1);
    let observed = |covered| Event::AlarmObserved {
        cell: "a".into(),
        alarm: wake::AlarmSnapshot::without_wake(Some(now as i64 + 5_000)),
        covered,
        now_ms: now,
        now_mono_ms: now,
    };
    shell.send(observed(false));

    let abandoned = shell.expect("the eviction to be abandoned", |effect| match effect {
        Effect::AbandonEvictionStop { op, .. } => Some(*op),
        _ => None,
    });
    assert_eq!(abandoned, stop);
    shell.send(Event::RuntimeStopCancelled { op: stop });
    shell.settle();
    assert!(matches!(
        shell.state.phase("a"),
        Some(Phase::Resident { .. })
    ));
}

/// The drain reserves "b" and fails the output that it still waits for. That
/// ends the last work of "b", and makes room for the cell that waits for a
/// place: "a" is evicted. The drain had "a" on its list too, and reserved it a
/// second time. A reservation of a cell that has left never ends, and the
/// process waits for the last one before it exits.
#[test]
fn a_drain_reserves_no_cell_that_left_while_it_reserved_another() {
    let mut shell = Shell::new(Config {
        max_resident: 2,
        max_evictions: 2,
        max_releases: 2,
        ..config()
    });
    let a = shell.request("a");
    let b = shell.request("b");
    let alarm = |covered, now| Event::AlarmObserved {
        cell: "a".into(),
        alarm: wake::AlarmSnapshot::without_wake(Some(now as i64 + 60_000)),
        covered,
        now_ms: now,
        now_mono_ms: now,
    };
    let now = shell.now;
    shell.send(alarm(false, now));
    shell.finish(a);
    // "c" finds no room, and nothing can go: "b" works, and no wake entry
    // names the alarm of "a" yet.
    shell.request("c");
    shell.send(Event::OutputAt {
        request: b,
        channel: Channel::Fetch,
        position: Some(1),
        observed: None,
        epoch: None,
        now_mono_ms: now,
    });
    shell.finish(b);
    shell.send(alarm(true, now));
    assert_eq!(shell.state.handoffs_in_flight(), 0);

    shell.send(Event::ReleaseAll);

    for cell in ["a", "b"] {
        shell.finish_eviction(cell);
    }
    assert_eq!(shell.state.quiescing(), 0);
}

/// A reload in place that finds two live epochs of a cell on the disk goes on
/// with the newest one. Both took a place, and the place of the one that lost
/// its entry never came back.
#[test]
fn a_reload_resumes_one_epoch_of_a_cell() {
    let mut shell = Shell::new(config());
    let now = shell.now;
    shell.send(Event::StartNodeLease {
        now_ms: now,
        now_mono_ms: now,
        spec: NodeLeaseSpec {
            addr: "node:8081".into(),
            peer_protocol: 1,
            generation: "new".into(),
            resume_generation: Some("old".into()),
            ttl_ms: 30_000,
        },
    });
    let op = shell.expect("a self lease read", |effect| match effect {
        Effect::ReadSelfNodeLease { op, .. } => Some(*op),
        _ => None,
    });
    shell.send(Event::SelfNodeLeaseRead {
        op,
        now_ms: now,
        now_mono_ms: now,
        result: Ok(Some(NodeLeaseRecord {
            node: "node".into(),
            addr: "node:8081".into(),
            expires_ms: now + 30_000,
            peer_protocol: 1,
            generation: "old".into(),
            log_state: None,
            etag: "e1".into(),
        })),
    });
    let op = shell.expect("a lease write", |effect| match effect {
        Effect::CasNodeLease { op, .. } => Some(*op),
        _ => None,
    });
    shell.send(Event::NodeLeaseCasCompleted {
        op,
        now_ms: now,
        now_mono_ms: now,
        result: Ok(LeaseCasOutcome::Applied { etag: "e2".into() }),
        stamped_log_state: None,
    });

    shell.local_cells(&[("a", 6), ("a", 7), ("b", 3)]);

    let restored: Vec<_> = (shell.inbox.iter())
        .filter_map(|effect| match effect {
            Effect::Restore { cell, spec, .. } => Some((cell.as_str(), spec.epoch)),
            _ => None,
        })
        .collect();
    assert_eq!(restored, [("a", 7), ("b", 3)]);
    shell.settle();
    assert_eq!(shell.state.occupied(), 2);
}

/// The entry of the alarm is in the bucket, and the core knows it, so the cell can go.
/// The task that wrote the entry ends while the runtime stops. It finds no runtime to ask
/// and reports the same alarm as not covered. The cell must not stay in memory for that.
#[test]
fn a_late_report_of_a_covered_alarm_does_not_keep_the_cell() {
    let mut shell = Shell::new(config());
    let request = shell.request("a");
    let at_ms = shell.now as i64 + 86_400_000;
    // One write set the alarm, and both reports name it.
    let written = wake::AlarmSource {
        id: wake::PublicationId {
            epoch: 1,
            sequence: 1,
        },
        position: 1,
    };
    let report = |shell: &mut Shell, covered| {
        let now = shell.tick(1);
        shell.send(Event::AlarmObserved {
            cell: "a".into(),
            alarm: wake::AlarmSnapshot::committed(Some(at_ms), written),
            covered,
            now_ms: now,
            now_mono_ms: now,
        });
    };
    report(&mut shell, true);
    shell.finish(request);
    shell.send(Event::Evict { cell: "a".into() });
    let op = shell.expect("an eviction proof", |effect| match effect {
        Effect::EnsureDurable { op, .. } => Some(*op),
        _ => None,
    });
    shell.send(Event::DurabilityChecked { op, result: Ok(()) });
    let stop = shell.expect("the eviction stop", |effect| match effect {
        Effect::StopRuntime { op, .. } => Some(*op),
        _ => None,
    });
    shell
        .inbox
        .retain(|effect| !matches!(effect, Effect::ReconcileWakeEntry { .. }));

    report(&mut shell, false);
    let abandoned = shell
        .inbox
        .iter()
        .any(|effect| matches!(effect, Effect::AbandonEvictionStop { .. }));
    if !abandoned {
        return;
    }
    shell.send(Event::RuntimeStopCancelled { op: stop });
    shell.settle();
    // Somebody has to look for the entry again, or the cell never goes.
    let looks = shell
        .inbox
        .iter()
        .any(|effect| matches!(effect, Effect::ReconcileWakeEntry { .. }));
    shell.tick(3_600_000);
    shell.send(Event::Evict { cell: "a".into() });
    let goes = shell
        .inbox
        .iter()
        .any(|effect| matches!(effect, Effect::EnsureDurable { .. }));
    assert!(looks || goes, "the cell stays in memory for good");
}
