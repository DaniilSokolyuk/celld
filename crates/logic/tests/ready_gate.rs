// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! A new node is ready once the fleet can lose another one. The file cache of
//! its neighbours must not hold it back, nor a neighbour that only its own
//! replacement relieves.

use celld_logic::drain::{fleet_status, DrainToken, FleetUnsettled};
use celld_logic::pressure::{Load, PressureConfig};
use celld_logic::CapacityPeer;

const MIB: u64 = 1 << 20;

fn peer(node: &str, resident_cells: usize) -> CapacityPeer {
    CapacityPeer {
        node: node.into(),
        addr: format!("{node}:8081"),
        expires_ms: 10,
        peer_protocol: 1,
        sampled_ms: 1,
        owned_cells: Some(resident_cells),
        placement_weight: None,
        resident_cells,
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

/// Its memory is full of what the kernel cannot take back.
fn full(node: &str) -> CapacityPeer {
    CapacityPeer {
        pressured: true,
        memory_headroom: Some(false),
        ..peer(node, 10)
    }
}

/// It sheds, but only the cache of a large database fills its memory. A node
/// that counts all of it against the absolute cap says so.
fn cached(node: &str) -> CapacityPeer {
    CapacityPeer {
        pressured: true,
        ..peer(node, 10)
    }
}

fn gate(peers: &[CapacityPeer]) -> Result<(), FleetUnsettled> {
    fleet_status(None, "new", 1, peers, 1)
}

fn waits_for(node: &str) -> Result<(), FleetUnsettled> {
    Err(FleetUnsettled::MemoryHeadroom { node: node.into() })
}

/// 2 GiB with 150 MiB in use and a database that fills the rest.
fn large_database() -> Load {
    Load {
        resident_cells: 1,
        rss_bytes: 154 * MIB,
        in_use_bytes: 150 * MIB,
        cgroup_working_set_bytes: Some(1500 * MIB),
        cgroup_current_bytes: Some(1954 * MIB),
        cgroup_unreclaimable_bytes: Some(200 * MIB),
        container_reserved_bytes: 0,
        grown_bytes: 0,
    }
}

#[test]
fn the_cache_of_a_large_database_takes_no_headroom() {
    let config = PressureConfig::from_limits(Some(2048 * MIB), None);
    let load = large_database();
    assert!(config.has_headroom(load));
    let grown = Load {
        cgroup_unreclaimable_bytes: Some(1400 * MIB),
        ..load
    };
    assert!(!config.has_headroom(grown));
    let containers = Load {
        container_reserved_bytes: 1200 * MIB,
        ..load
    };
    assert!(!config.has_headroom(containers));
    let process = Load {
        rss_bytes: 1400 * MIB,
        in_use_bytes: 1400 * MIB,
        ..load
    };
    assert!(!config.has_headroom(process));
    // Without `memory.stat` nothing says that it is cache.
    let unknown = Load {
        cgroup_unreclaimable_bytes: None,
        ..load
    };
    assert!(!config.has_headroom(unknown));
}

#[test]
fn a_new_node_of_a_pair_does_not_wait_for_the_memory_of_the_old_one() {
    let new = peer("new", 0);
    for old in [full("old"), cached("old")] {
        assert_eq!(gate(&[new.clone(), old.clone()]), Ok(()));
        // A node whose lease is over is not there.
        let gone = CapacityPeer {
            expires_ms: 1,
            ..full("gone")
        };
        assert_eq!(gate(&[new.clone(), old, gone]), Ok(()));
    }
    // An older peer reports its cache as a need for memory.
    let ds4 = CapacityPeer {
        pressured: false,
        ..full("old")
    };
    assert_eq!(gate(&[new, ds4]), Ok(()));
}

#[test]
fn a_new_node_without_room_of_its_own_waits() {
    for new in [full("new"), cached("new")] {
        assert_eq!(gate(&[new.clone(), peer("old", 10)]), waits_for("new"));
        assert_eq!(gate(&[new.clone(), cached("old")]), waits_for("new"));
        assert_eq!(
            gate(&[new, peer("old", 10), cached("third")]),
            waits_for("new")
        );
    }
}

#[test]
fn in_a_larger_fleet_only_file_cache_does_not_hold_a_new_node_back() {
    let new = peer("new", 0);
    let fleet = |old: CapacityPeer| [new.clone(), old, peer("third", 10)];
    assert_eq!(gate(&fleet(cached("old"))), Ok(()));
    assert_eq!(gate(&fleet(full("old"))), waits_for("old"));
    // A peer that says nothing about its headroom.
    let silent = CapacityPeer {
        memory_headroom: None,
        ..cached("old")
    };
    assert_eq!(gate(&fleet(silent)), waits_for("old"));
    // The new node has as many cells as the others, so it is no better place.
    let busy = [peer("new", 10), cached("old"), peer("third", 10)];
    assert_eq!(gate(&busy), waits_for("old"));
}

/// The token of a donor that was killed outlives its lease by far. It holds nobody
/// back once that lease is over, or once another process has the name of the donor.
#[test]
fn the_token_of_a_dead_donor_does_not_hold_a_new_node_back() {
    let token = DrainToken {
        node: "donor".into(),
        expires_ms: 120_000,
        restoration_baseline: Vec::new(),
    };
    let new = CapacityPeer {
        expires_ms: 20_000,
        ..peer("new", 0)
    };
    let donor = |expires_ms, draining| CapacityPeer {
        expires_ms,
        draining,
        ..peer("donor", 10)
    };
    let at = |peers: &[CapacityPeer]| fleet_status(Some(&token), "new", 11_000, peers, 1);
    let drains = [new.clone(), donor(12_000, true)];
    assert_eq!(at(&drains), Err(FleetUnsettled::Drain));
    assert_eq!(at(&[new.clone(), donor(11_000, true)]), Ok(()));
    assert_eq!(at(&[new.clone(), donor(12_000, false)]), Ok(()));
    assert_eq!(at(&[new]), Ok(()));
}
