//! Who looks for the alarms of a node that has died, and how often.

use celld_logic::wake::{scans_for_the_dead, PeerLeases};
use celld_logic::CapacityPeer;

fn peer(node: &str, expires_ms: u64) -> CapacityPeer {
    CapacityPeer {
        node: node.into(),
        addr: format!("{node}:8081"),
        expires_ms,
        peer_protocol: 1,
        sampled_ms: 1,
        owned_cells: None,
        placement_weight: None,
        bucket_format: None,
        resident_cells: 0,
        host_websockets: 0,
        rss_bytes: 0,
        in_use_bytes: None,
        pressured: false,
        memory_headroom: None,
        restoring: 0,
        paced_handoff: true,
        rebalance_paused: false,
        draining: false,
    }
}

#[test]
fn a_death_is_news_once() {
    let mut leases = PeerLeases::default();
    let old = peer("long-gone", 50);
    assert!(leases
        .ended("me", 100, &[peer("me", 110), peer("b", 110), old.clone()])
        .is_empty());
    // It renews, and an older sample comes after a newer one.
    assert!(leases.ended("me", 105, &[peer("b", 115)]).is_empty());
    assert!(leases.ended("me", 100, &[peer("b", 110)]).is_empty());
    assert!(leases.ended("me", 114, &[peer("b", 115)]).is_empty());

    assert_eq!(leases.ended("me", 115, &[peer("b", 115), old]), ["b"]);
    for view_ms in [115, 120, 200] {
        assert!(leases.ended("me", view_ms, &[peer("b", 115)]).is_empty());
    }
    // It comes back under its name and dies again, and its record is deleted.
    assert!(leases.ended("me", 200, &[peer("b", 210)]).is_empty());
    assert_eq!(leases.ended("me", 210, &[]), ["b"]);
}

/// The holder of the role and the first live node, whoever died.
#[test]
fn at_most_two_nodes_of_a_fleet_scan_for_a_dead_one() {
    let names: Vec<String> = (10..30).map(|node| format!("node-{node}")).collect();
    for (dead, holder) in [(0, 0), (0, 7), (5, 5), (5, 0), (5, 9)] {
        let mut peers: Vec<_> = names.iter().map(|name| peer(name, 100)).collect();
        peers[dead].expires_ms = 50;
        let scanning: Vec<_> = (0..names.len())
            .filter(|node| *node != dead)
            .filter(|node| scans_for_the_dead(&names[*node], *node == holder, 60, &peers))
            .collect();
        let first = usize::from(dead == 0);
        assert!(scanning.contains(&first), "{scanning:?}");
        assert!(holder == dead || scanning.contains(&holder));
        assert!(scanning.len() <= 2, "{scanning:?}");
    }
}
