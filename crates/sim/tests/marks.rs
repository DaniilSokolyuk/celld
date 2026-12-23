//! What a core remembers of the requests that its shell sent it.

use celld_logic::pressure::PressureConfig;
use celld_logic::{on_event, Config, Effect, Event, OwnershipOnEvict, State};

#[test]
fn a_capacity_request_answered_at_once_leaves_no_mark() {
    // A node without a lease refuses each request at once, and its shell
    // cancels no request that has an answer. A mark that stayed would grow by
    // one with every such request until the process ends.
    let config = Config {
        max_resident: 1,
        max_activations: 1,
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
    };
    let mut state = State::new("n0".to_string(), config);
    for request in 1..=3 {
        let event = Event::CapacityRequestAt {
            request,
            cell: "c0".into(),
            now_mono_ms: 0,
        };
        let effects = on_event(&mut state, event);
        assert!(matches!(effects[..], [Effect::Complete { .. }]));
    }
    assert!(state.ledger().capacity_requests.is_empty());
}
