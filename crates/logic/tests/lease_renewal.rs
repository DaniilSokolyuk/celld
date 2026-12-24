//! A renewal whose readback fails keeps the lease until its real expiry.

use celld_logic::log_tier::LogState;
use celld_logic::pressure::PressureConfig;
use celld_logic::{
    on_event, CasGuard, Config, Effect, Event, Failure, HaltReason, LeaseCasOutcome,
    NodeLeaseRecord, NodeLeaseSpec, OpId, OwnershipOnEvict, State, Timer,
};

const TTL_MS: u64 = 10_000;
const WALL_MS: u64 = 1_800_000_000_000;
const EXPIRES_MS: u64 = WALL_MS + TTL_MS;

fn step(state: &mut State, event: Event) -> Vec<Effect> {
    on_event(state, event)
}

fn read(effects: &[Effect]) -> (OpId, Option<u64>) {
    effects
        .iter()
        .find_map(|effect| match effect {
            Effect::ReadSelfNodeLease {
                op,
                authority_expires_ms,
            } => Some((*op, *authority_expires_ms)),
            _ => None,
        })
        .unwrap_or_else(|| panic!("expected a lease read, got {effects:?}"))
}

fn write(effects: &[Effect]) -> (OpId, CasGuard, NodeLeaseRecord) {
    effects
        .iter()
        .find_map(|effect| match effect {
            Effect::CasNodeLease {
                op, guard, record, ..
            } => Some((*op, guard.clone(), record.clone())),
            _ => None,
        })
        .unwrap_or_else(|| panic!("expected a lease write, got {effects:?}"))
}

/// The last armed renewal timer and its deadline.
fn renewal(effects: &[Effect]) -> (Timer, u64) {
    effects
        .iter()
        .rev()
        .find_map(|effect| match effect {
            Effect::ScheduleTimer {
                timer: timer @ Timer::NodeLeaseRenew { .. },
                at_mono_ms,
            } => Some((timer.clone(), *at_mono_ms)),
            _ => None,
        })
        .unwrap_or_else(|| panic!("expected a renewal timer, got {effects:?}"))
}

/// `at` is the time since the start, on both clocks.
fn fire(state: &mut State, timer: Timer, at: u64) -> Vec<Effect> {
    step(
        state,
        Event::TimerFired {
            timer,
            now_ms: WALL_MS + at,
            now_mono_ms: at,
        },
    )
}

fn read_done(
    state: &mut State,
    op: OpId,
    at: u64,
    result: Result<Option<NodeLeaseRecord>, Failure>,
) -> Vec<Effect> {
    step(
        state,
        Event::SelfNodeLeaseRead {
            op,
            now_ms: WALL_MS + at,
            now_mono_ms: at,
            result,
        },
    )
}

fn write_done(
    state: &mut State,
    op: OpId,
    at: u64,
    result: Result<LeaseCasOutcome, Failure>,
) -> Vec<Effect> {
    step(
        state,
        Event::NodeLeaseCasCompleted {
            op,
            now_ms: WALL_MS + at,
            now_mono_ms: at,
            result,
            stamped_log_state: None,
        },
    )
}

fn applied(etag: &str) -> Result<LeaseCasOutcome, Failure> {
    Ok(LeaseCasOutcome::Applied { etag: etag.into() })
}

/// A node that holds a lease from time zero, and its renewal timer.
fn leased() -> (State, Timer, u64) {
    let mut state = State::new(
        "node",
        Config {
            max_resident: 4,
            max_activations: 4,
            max_evictions: 1,
            max_releases: 1,
            max_outbound_websockets: 1,
            ownership_on_evict: OwnershipOnEvict::Sticky,
            require_node_lease: true,
            peer_protocol: 1,
            operation_deadline_ms: None,
            owner_log_recovery_backoff_ms: 1_000,
            owner_log_recovery_attempts: 1,
            alarm_resident_ms: 60_000,
            idle_evict_ms: None,
            pressure: PressureConfig::default(),
        },
    );
    let effects = step(
        &mut state,
        Event::StartNodeLease {
            now_ms: WALL_MS,
            now_mono_ms: 0,
            spec: NodeLeaseSpec {
                addr: "node:8081".into(),
                peer_protocol: 1,
                generation: "g".into(),
                resume_generation: None,
                ttl_ms: TTL_MS,
            },
        },
    );
    let (op, authority) = read(&effects);
    assert_eq!(authority, None, "an acquisition holds no authority");
    let effects = read_done(&mut state, op, 0, Ok(None));
    let (op, _, _) = write(&effects);
    let effects = write_done(&mut state, op, 0, applied("e1"));
    assert!(state.node_authoritative());
    let (timer, at) = renewal(&effects);
    (state, timer, at)
}

#[test]
fn the_readback_of_a_renewal_names_the_authority_that_is_left() {
    for result in [Ok(LeaseCasOutcome::Rejected), Err(Failure::Ambiguous)] {
        let (mut state, timer, at) = leased();
        let effects = fire(&mut state, timer, at);
        let (op, _, _) = write(&effects);
        let effects = write_done(&mut state, op, at + 2_500, result);
        assert_eq!(read(&effects).1, Some(EXPIRES_MS));
    }
}

#[test]
fn a_late_landed_renewal_survives_a_readback_that_timed_out() {
    let (mut state, timer, at) = leased();
    let effects = fire(&mut state, timer, at);
    let (op, _, landed) = write(&effects);
    let effects = write_done(&mut state, op, at + 2_500, Err(Failure::Ambiguous));
    let (op, _) = read(&effects);
    let failed_at = at + 4_500;
    let effects = read_done(&mut state, op, failed_at, Err(Failure::Definite));
    assert!(state.node_authoritative());

    let (timer, retry_at) = renewal(&effects);
    assert!(retry_at < TTL_MS, "the retry comes before the expiry");
    let effects = fire(&mut state, timer, retry_at);
    // The first write did land, so the old guard loses to the node itself.
    let (op, guard, _) = write(&effects);
    assert_eq!(guard, CasGuard::Match("e1".into()));
    let effects = write_done(&mut state, op, retry_at, Ok(LeaseCasOutcome::Rejected));
    let (op, _) = read(&effects);
    let record = NodeLeaseRecord {
        etag: "e2".into(),
        ..landed
    };
    let effects = read_done(&mut state, op, retry_at, Ok(Some(record)));
    assert!(state.node_authoritative());

    let (timer, at) = renewal(&effects);
    let effects = fire(&mut state, timer, at);
    let (op, guard, _) = write(&effects);
    assert_eq!(guard, CasGuard::Match("e2".into()));
    write_done(&mut state, op, at, applied("e3"));
    assert!(state.node_authoritative());
}

#[test]
fn failed_readbacks_never_extend_the_lease() {
    let (mut state, mut timer, mut at) = leased();
    let mut attempts = 0;
    loop {
        let effects = fire(&mut state, timer.clone(), at);
        if at >= TTL_MS {
            assert!(!state.node_authoritative());
            assert!(!effects
                .iter()
                .any(|effect| matches!(effect, Effect::CasNodeLease { .. })));
            assert!(effects.iter().any(|effect| matches!(
                effect,
                Effect::Halt {
                    reason: HaltReason::NodeLeaseExpired,
                    ..
                }
            )));
            break;
        }
        attempts += 1;
        let (op, _, _) = write(&effects);
        let effects = write_done(&mut state, op, at, Err(Failure::Ambiguous));
        let (op, authority) = read(&effects);
        assert_eq!(authority, Some(EXPIRES_MS));
        let effects = read_done(&mut state, op, at, Err(Failure::Definite));
        (timer, at) = renewal(&effects);
    }
    assert!(attempts > 2, "the node retries while it has authority");
}

/// The machine is suspended while a renewal is on its way. The monotonic clock
/// stood still, so only the wall clock shows that the old lease has ended and
/// that a peer can have taken the cells. The record that landed is unexpired,
/// but it must not bring the authority back, whether the answer of the write
/// or a readback reports it.
#[test]
fn a_renewal_that_lands_after_a_suspension_does_not_revive_the_lease() {
    for answered in [true, false] {
        let (mut state, timer, at) = leased();
        let effects = fire(&mut state, timer, at);
        let (op, _, landed) = write(&effects);
        let now_mono_ms = at + 10;
        let now_ms = EXPIRES_MS + 1;
        assert!(landed.expires_ms > now_ms, "the new record is unexpired");
        let mut effects = step(
            &mut state,
            Event::NodeLeaseCasCompleted {
                op,
                now_ms,
                now_mono_ms,
                result: if answered {
                    applied("e2")
                } else {
                    Err(Failure::Ambiguous)
                },
                stamped_log_state: None,
            },
        );
        if !answered {
            let (op, _) = read(&effects);
            effects = step(
                &mut state,
                Event::SelfNodeLeaseRead {
                    op,
                    now_ms,
                    now_mono_ms,
                    result: Ok(Some(NodeLeaseRecord {
                        etag: "e2".into(),
                        ..landed
                    })),
                },
            );
        }
        assert!(!state.node_authoritative(), "answered: {answered}");
        assert!(effects.iter().any(|effect| matches!(
            effect,
            Effect::Halt {
                reason: HaltReason::NodeLeaseExpired,
                ..
            }
        )));
    }
}

fn write_done_with(
    state: &mut State,
    op: OpId,
    at: u64,
    result: Result<LeaseCasOutcome, Failure>,
    stamp: Option<LogState>,
) -> Vec<Effect> {
    step(
        state,
        Event::NodeLeaseCasCompleted {
            op,
            now_ms: WALL_MS + at,
            now_mono_ms: at,
            result,
            stamped_log_state: stamp,
        },
    )
}

fn halted(effects: &[Effect]) -> Option<HaltReason> {
    effects.iter().find_map(|effect| match effect {
        Effect::Halt { reason, .. } => Some(*reason),
        _ => None,
    })
}

/// A write that got no answer in time, and the record it carried.
struct Unanswered {
    op: OpId,
    record: NodeLeaseRecord,
}

/// The first renewal carries an open log and gets no answer. The readback comes
/// before the store applies it. Then the node closes its log, and the next
/// renewal carries that. `at` is when this one is on its way.
fn overtaken() -> (State, Unanswered, OpId, u64) {
    let (mut state, timer, at) = leased();
    let effects = fire(&mut state, timer, at);
    let (op, _, record) = write(&effects);
    let first = Unanswered {
        op,
        record: NodeLeaseRecord {
            etag: "e2".into(),
            log_state: Some(LogState::Open),
            ..record
        },
    };
    let failed = Err(Failure::Ambiguous);
    let effects = write_done_with(&mut state, op, at + 2_500, failed, Some(LogState::Open));
    let (op, _) = read(&effects);
    let before = NodeLeaseRecord {
        etag: "e1".into(),
        log_state: None,
        expires_ms: EXPIRES_MS,
        ..first.record.clone()
    };
    let effects = read_done(&mut state, op, at + 2_600, Ok(Some(before)));
    assert!(state.node_authoritative());
    let (timer, at) = renewal(&effects);
    let effects = fire(&mut state, timer, at);
    let (op, guard, _) = write(&effects);
    assert_eq!(guard, CasGuard::Match("e1".into()));
    (state, first, op, at)
}

/// The store applied the first renewal after the readback. The record is older
/// than the last write and carries the log of its own time, but nobody else can
/// have written it.
#[test]
fn a_record_that_the_node_wrote_before_its_last_one_is_its_own() {
    let (mut state, first, op, at) = overtaken();
    let rejected = Ok(LeaseCasOutcome::Rejected);
    let effects = write_done_with(&mut state, op, at, rejected, Some(LogState::Sealed));
    let (op, _) = read(&effects);
    let effects = read_done(&mut state, op, at, Ok(Some(first.record)));
    assert_eq!(halted(&effects), None);
    assert!(state.node_authoritative());

    // The bucket still lacks the closed log, so the node writes at once.
    let (timer, next) = renewal(&effects);
    assert!(next <= at + 1, "{next} after {at}");
    let effects = fire(&mut state, timer, at + 1);
    assert_eq!(write(&effects).1, CasGuard::Match("e2".into()));
}

/// The answer of the first renewal comes after all, while the second is on its
/// way. It proves the lease without a read. The second lost to it.
#[test]
fn an_answer_that_comes_late_still_counts() {
    let (mut state, first, second, at) = overtaken();
    let effects = write_done_with(
        &mut state,
        first.op,
        at + 10,
        applied("e2"),
        Some(LogState::Open),
    );
    assert_eq!(halted(&effects), None);
    let (timer, next) = renewal(&effects);
    assert!(next <= at + 10, "the closed log is not in the bucket yet");
    let rejected = Ok(LeaseCasOutcome::Rejected);
    let late = write_done_with(&mut state, second, at + 20, rejected, None);
    assert!(late.is_empty(), "{late:?}");
    let effects = fire(&mut state, timer, at + 30);
    assert_eq!(write(&effects).1, CasGuard::Match("e2".into()));
    // The authority is that of the first renewal, and no more.
    let held_until = first.record.expires_ms - WALL_MS;
    assert!(held_until > TTL_MS);
    assert!(state.node_authoritative());
}

/// The readbacks are as slow as the writes. After a rejection the old guard can
/// only lose again, so the node does not spend its last seconds on it.
#[test]
fn a_node_that_lost_to_itself_reads_until_it_knows() {
    let (mut state, first, op, at) = overtaken();
    let rejected = Ok(LeaseCasOutcome::Rejected);
    let effects = write_done_with(&mut state, op, at, rejected, Some(LogState::Open));
    let (op, _) = read(&effects);
    let failed_at = at + 1_000;
    let effects = read_done(&mut state, op, failed_at, Err(Failure::Definite));
    let (timer, again) = renewal(&effects);
    assert!(again <= failed_at + 100, "{again} after {failed_at}");
    let effects = fire(&mut state, timer, again);
    let (op, authority) = read(&effects);
    assert_eq!(authority, Some(EXPIRES_MS));
    let effects = read_done(&mut state, op, again, Ok(Some(first.record)));
    assert_eq!(halted(&effects), None);
    assert!(state.node_authoritative());
}

/// What a peer makes of the record of a node ends that node, also when the
/// record it changed was a late one.
#[test]
fn a_record_that_a_peer_changed_is_not_the_nodes_own() {
    let changes: [fn(&mut NodeLeaseRecord); 4] = [
        |record| record.log_state = Some(LogState::Recovering),
        |record| record.log_state = Some(LogState::Sealed),
        |record| record.generation = "later".into(),
        |record| record.expires_ms += 1,
    ];
    for change in changes {
        let (mut state, first, op, at) = overtaken();
        let rejected = Ok(LeaseCasOutcome::Rejected);
        let effects = write_done_with(&mut state, op, at, rejected, Some(LogState::Open));
        let (op, _) = read(&effects);
        let mut record = first.record;
        record.etag = "e3".into();
        change(&mut record);
        let effects = read_done(&mut state, op, at, Ok(Some(record)));
        assert_eq!(halted(&effects), Some(HaltReason::NodeLeaseMismatch));
        assert!(!state.node_authoritative());
    }
}

/// A late record says nothing about the time between the end of the old lease
/// and its own arrival. A peer can have taken the cells then.
#[test]
fn a_late_renewal_does_not_bridge_the_end_of_the_lease() {
    for answered in [false, true] {
        let (mut state, first, op, at) = overtaken();
        // The machine slept, so the monotonic clock says nothing.
        let (now_ms, now_mono_ms) = (EXPIRES_MS, at + 10);
        assert!(first.record.expires_ms > now_ms);
        let effects = if answered {
            step(
                &mut state,
                Event::NodeLeaseCasCompleted {
                    op: first.op,
                    now_ms,
                    now_mono_ms,
                    result: applied("e2"),
                    stamped_log_state: Some(LogState::Open),
                },
            )
        } else {
            let rejected = Ok(LeaseCasOutcome::Rejected);
            let effects = write_done_with(&mut state, op, at, rejected, Some(LogState::Open));
            let (op, _) = read(&effects);
            step(
                &mut state,
                Event::SelfNodeLeaseRead {
                    op,
                    now_ms,
                    now_mono_ms,
                    result: Ok(Some(first.record)),
                },
            )
        };
        assert_eq!(
            halted(&effects),
            Some(HaltReason::NodeLeaseExpired),
            "answered: {answered}"
        );
        assert!(!state.node_authoritative());
    }
}

/// Runs a node through a store that fails from `from` until `until`, and says
/// whether the node still has its lease two lifetimes later. A store that
/// `hangs` holds each request until its bound (`lease_attempt_bound` in the
/// shell); another one refuses it at once.
fn survives(from: u64, until: u64, hangs: bool) -> bool {
    const ANSWER_MS: u64 = 20;
    let (mut state, mut timer, mut at) = leased();
    let mut held = NodeLeaseRecord {
        node: "node".into(),
        addr: "node:8081".into(),
        expires_ms: EXPIRES_MS,
        peer_protocol: 1,
        generation: "g".into(),
        log_state: None,
        etag: "e1".into(),
    };
    // When a request ends, and whether the store served it.
    let ends = |at: u64, held: &NodeLeaseRecord| {
        let left = held.expires_ms.saturating_sub(WALL_MS + at);
        let bound = (left / 2).clamp(250, 2_500).min(left);
        let served = !(from..until).contains(&at);
        let takes = if hangs && !served { bound } else { ANSWER_MS };
        (at + takes, served)
    };
    while at < until + 2 * TTL_MS {
        let effects = fire(&mut state, timer, at);
        if !state.node_authoritative() {
            return false;
        }
        let (op, _, record) = write(&effects);
        let (done, served) = ends(at, &held);
        let mut effects;
        if served {
            let etag = format!("e{at}");
            effects = write_done(&mut state, op, done, applied(&etag));
            held = NodeLeaseRecord { etag, ..record };
        } else {
            effects = write_done(&mut state, op, done, Err(Failure::Ambiguous));
            let (op, _) = read(&effects);
            let (done, served) = ends(done, &held);
            let result = if served {
                Ok(Some(held.clone()))
            } else {
                Err(Failure::Definite)
            };
            effects = read_done(&mut state, op, done, result);
        }
        (timer, at) = renewal(&effects);
    }
    true
}

/// All nodes of a fleet share one store, so an outage that ends one lease ends
/// them all (denoland/celld#264). The outage can begin just before a renewal,
/// when a third of the lifetime is over.
#[test]
fn a_lease_outlives_a_store_that_fails_for_six_seconds() {
    for hangs in [false, true] {
        for from in (0..=TTL_MS / 3 + 100).step_by(20) {
            assert!(
                survives(from, from + 6_000, hangs),
                "the store failed at {from} ms, hangs: {hangs}"
            );
        }
        assert!(!survives(3_000, 3_000 + TTL_MS, hangs));
    }
}
