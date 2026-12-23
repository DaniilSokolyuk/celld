//! A renewal whose readback fails keeps the lease until its real expiry.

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
