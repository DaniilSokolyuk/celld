// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! A new node is ready once the fleet can lose another one. The file cache of
//! its neighbours must not hold it back, nor a neighbour that only its own
//! replacement relieves.

use celld_logic::drain::{
    baseline_of_claim, fleet_status, gate_look_ms, may_claim, DrainToken, FleetUnsettled,
    RestorationBaseline, TOKEN_TTL_MS,
};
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

/// The next donor takes the token of a dead one while the fleet still recovers its
/// cells. What it measures then is no healthy level, and it would stay in the token.
#[test]
fn the_next_donor_keeps_the_baseline_from_before_the_death() {
    let level = |restoring| {
        vec![RestorationBaseline {
            node: "busy".into(),
            restoring,
        }]
    };
    let claim = |expires_ms, restoring| DrainToken {
        node: "donor".into(),
        expires_ms,
        restoration_baseline: level(restoring),
    };
    let next = |existing: Option<&DrainToken>| baseline_of_claim(existing, 11_000, level(500));
    let dead = claim(120_000, 3);
    assert_eq!(next(Some(&dead)), level(3));
    // A donor that released it had handed its cells over, and a claim that ran out
    // is two minutes old.
    assert_eq!(next(Some(&claim(0, 3))), level(500));
    assert_eq!(next(Some(&claim(11_000, 3))), level(500));
    assert_eq!(next(None), level(500));
    // The dead one could not measure.
    let blind = DrainToken {
        restoration_baseline: Vec::new(),
        ..dead.clone()
    };
    assert_eq!(next(Some(&blind)), level(500));

    // So the replacement of the next donor waits for the end of the recovery.
    let released = DrainToken {
        node: "next".into(),
        expires_ms: 0,
        restoration_baseline: next(Some(&dead)),
    };
    let gate = |restoring| {
        let busy = CapacityPeer {
            restoring,
            ..peer("busy", 10)
        };
        fleet_status(Some(&released), "new", 1, &[peer("new", 0), busy], 128)
    };
    let waits = FleetUnsettled::Restoration {
        current: 500,
        maximum: 131,
    };
    assert_eq!(gate(500), Err(waits));
    assert_eq!(gate(131), Ok(()));
}

/// A donor asks the same of the token as the gate of a new node.
#[test]
fn a_donor_takes_the_token_of_a_dead_one_and_waits_for_a_live_one() {
    let token = DrainToken {
        node: "donor".into(),
        expires_ms: 120_000,
        restoration_baseline: Vec::new(),
    };
    let donor = |expires_ms, draining| CapacityPeer {
        expires_ms,
        draining,
        ..peer("donor", 10)
    };
    let may = |node: &str, lease: &[CapacityPeer]| may_claim(Some(&token), node, 11_000, lease);
    assert!(!may("next", &[donor(12_000, true)]));
    assert!(may("next", &[donor(11_000, true)]));
    assert!(may("next", &[donor(12_000, false)]));
    assert!(may("next", &[]));
    assert!(may("donor", &[donor(12_000, true)]));
}

/// A donor claims the token without waiting for the lease that says that it drains.
/// Until that one is in the bucket, the lease from before the claim proves nothing.
#[test]
fn a_fresh_token_holds_before_the_lease_of_its_donor_says_that_it_drains() {
    let token = DrainToken {
        node: "donor".into(),
        expires_ms: 10_000 + TOKEN_TTL_MS,
        restoration_baseline: Vec::new(),
    };
    let new = CapacityPeer {
        expires_ms: 20_000,
        ..peer("new", 0)
    };
    let written_at = |sampled_ms, draining| CapacityPeer {
        expires_ms: 20_000,
        sampled_ms,
        draining,
        ..peer("donor", 10)
    };
    let may = |donor: &CapacityPeer, now_ms| {
        let donor = std::slice::from_ref(donor);
        may_claim(Some(&token), "next", now_ms, donor)
    };
    let gate = |donor: &CapacityPeer| {
        let peers = [new.clone(), donor.clone()];
        fleet_status(Some(&token), "new", 11_000, &peers, 1)
    };
    for before in [written_at(9_000, false), written_at(10_000, false)] {
        assert!(!may(&before, 11_000));
        assert_eq!(gate(&before), Err(FleetUnsettled::Drain));
        // The donor died before it could write another one.
        assert!(may(&before, 20_000));
    }
    assert!(!may(&written_at(10_001, true), 11_000));
    // A new process has the name of the donor.
    let after = written_at(10_001, false);
    assert!(may(&after, 11_000));
    assert_eq!(gate(&after), Ok(()));
    // Without a time it cannot be told from the one before the claim.
    let timeless = written_at(0, false);
    assert!(!may(&timeless, 11_000));
    assert!(may(&timeless, 20_000));

    // A renewal counts as the claim: it proves the donor alive at that time. The
    // next lease of a new process is later again.
    let renewed = DrainToken {
        expires_ms: 15_000 + TOKEN_TTL_MS,
        ..token.clone()
    };
    let may = |sampled_ms, draining| {
        let donor = [written_at(sampled_ms, draining)];
        may_claim(Some(&renewed), "next", 16_000, &donor)
    };
    assert!(!may(12_000, true));
    assert!(!may(12_000, false));
    assert!(may(15_001, false));
}

/// `new` was restarted in place with as many cells as the fullest of the others, so it
/// can take none of theirs.
fn restarted_beside(others: &[usize], max_restoring: u64) -> Result<(), FleetUnsettled> {
    let most = others.iter().copied().max().unwrap_or(0);
    let names = ["a", "b", "c"];
    let mut fleet = vec![peer("new", most)];
    fleet.extend((names.iter().zip(others)).map(|(name, cells)| peer(name, *cells)));
    fleet_status(None, "new", 1, &fleet, max_restoring)
}

#[test]
fn a_few_cells_on_one_node_do_not_hold_a_restarted_node_back() {
    assert_eq!(restarted_beside(&[0, 2, 0], 1), Ok(()));
    assert_eq!(restarted_beside(&[0, 10, 0], 16), Ok(()));
    assert_eq!(restarted_beside(&[7, 0], 16), Ok(()));
}

#[test]
fn a_node_with_far_more_than_its_share_holds_a_restarted_node_back() {
    // The share is 134 of 300, and one activation budget is 16.
    let skew = |current| {
        Err(FleetUnsettled::OwnershipSkew {
            current,
            maximum: 150,
        })
    };
    assert_eq!(restarted_beside(&[75, 150, 75], 16), Ok(()));
    assert_eq!(restarted_beside(&[75, 151, 74], 16), skew(151));
    assert_eq!(restarted_beside(&[0, 300, 0], 16), skew(300));
}

#[test]
fn a_look_that_hangs_ends_soon_and_a_slow_bucket_gets_more_time() {
    let looks: Vec<_> = (0..5).map(gate_look_ms).collect();
    assert_eq!(looks, [5_000, 10_000, 20_000, 30_000, 30_000]);
    assert_eq!(gate_look_ms(u32::MAX), 30_000);
}
