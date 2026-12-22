// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! A takeover from an owner whose lease record is gone goes through node-log
//! recovery first. Only the shell can see whether an operator deleted the
//! record of a session that left objects behind.

use celld_logic::log_tier::LogState;
use celld_logic::pressure::PressureConfig;
use celld_logic::{
    on_event, Config, Effect, Event, NodeLeaseRecord, OwnerRecord, OwnershipOnEvict, State,
};

const WALL_MS: u64 = 1_800_000_000_000;

/// The effects after a cold request finds its cell owned by "dead", whose
/// lease reads as `lease`. The state answers the recovery that follows.
fn takeover(lease: Option<NodeLeaseRecord>) -> (State, Vec<Effect>) {
    let mut state = State::new(
        "node",
        Config {
            max_resident: 8,
            max_activations: 8,
            max_evictions: 1,
            max_releases: 1,
            max_outbound_websockets: 1,
            ownership_on_evict: OwnershipOnEvict::Sticky,
            require_node_lease: false,
            peer_protocol: 1,
            operation_deadline_ms: None,
            owner_log_recovery_backoff_ms: 1_000,
            owner_log_recovery_attempts: 1,
            alarm_resident_ms: 60_000,
            idle_evict_ms: None,
            pressure: PressureConfig::default(),
        },
    );
    let mut effects = on_event(
        &mut state,
        Event::RequestAt {
            request: 1,
            cell: "cell".into(),
            now_mono_ms: 1,
        },
    );
    let op = effects
        .iter()
        .find_map(|effect| match effect {
            Effect::ReadOwner { op, .. } => Some(*op),
            _ => None,
        })
        .expect("the owner is read");
    effects = on_event(
        &mut state,
        Event::OwnerRead {
            op,
            now_ms: WALL_MS,
            result: Ok(Some(OwnerRecord {
                node: Some("dead".into()),
                epoch: 7,
                etag: "owner".into(),
            })),
        },
    );
    let op = effects
        .iter()
        .find_map(|effect| match effect {
            Effect::ReadNodeLease { op, .. } => Some(*op),
            _ => None,
        })
        .expect("the owner's lease is read");
    effects = on_event(
        &mut state,
        Event::NodeLeaseRead {
            op,
            now_ms: WALL_MS,
            result: Ok(lease),
        },
    );
    (state, effects)
}

fn claims(effects: &[Effect]) -> bool {
    effects
        .iter()
        .any(|effect| matches!(effect, Effect::CasOwner { .. }))
}

#[test]
fn an_absent_lease_is_settled_before_the_claim() {
    let (mut state, effects) = takeover(None);
    assert!(!claims(&effects), "{effects:?}");
    let op = effects
        .iter()
        .find_map(|effect| match effect {
            Effect::RecoverNodeLog { op, owner, .. } if owner == "dead" => Some(*op),
            _ => None,
        })
        .expect("the owner's log is settled first");

    let effects = on_event(&mut state, Event::NodeLogRecovered { op, result: Ok(()) });
    assert!(claims(&effects), "{effects:?}");
}

#[test]
fn an_expired_lease_with_nothing_to_recover_is_claimed_at_once() {
    for log_state in [None, Some(LogState::Sealed)] {
        let (_, effects) = takeover(Some(NodeLeaseRecord {
            node: "dead".into(),
            addr: "dead:8081".into(),
            expires_ms: WALL_MS - 1,
            peer_protocol: 1,
            generation: "g".into(),
            log_state,
            etag: "lease".into(),
        }));
        assert!(claims(&effects), "{effects:?}");
    }
}
