// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Sans-I/O policy for the fleet drain token.
//!
//! One well-known bucket object serializes concurrent donors: a draining
//! node claims the token before it releases cells, so simultaneous stop
//! signals (a node drain, a cluster upgrade, a spot reclaim) hand off one
//! node at a time instead of flooding the survivors. A fresh node combines the
//! token with the load in live node leases for its first readiness. The gate
//! requires successor publication, memory headroom, bounded restoration, and
//! bounded ownership skew before the fleet loses another node.
//!
//! The token is advisory for donor serialization. A donor that cannot claim it
//! within a bounded wait proceeds unserialized, and a dead holder's claim
//! lapses with its node lease. Readiness stays fail-closed when the token or fleet capacity
//! is unsettled, so the orchestrator's rollout deadline bounds that wait.

/// How long one claim lives without a renewal.
pub const TOKEN_TTL_MS: u64 = 120_000;

/// The fleet drain token as stored at its well-known bucket key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DrainToken {
    pub node: String,
    pub expires_ms: u64,
    /// The live nodes' cold-work levels immediately before this donor began.
    /// A released token keeps this snapshot for the replacement readiness gate.
    pub restoration_baseline: Vec<RestorationBaseline>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RestorationBaseline {
    pub node: String,
    pub restoring: u64,
}

/// Whether another node holds a live claim: it has not expired, and by its lease
/// in `peers` the holder lives and still drains. One that was killed releases
/// nothing, and a new process of the same name knows nothing of the claim.
///
/// A donor does not wait for the lease that says that it drains, and on a slow
/// bucket its claim is there first. So a lease that says otherwise counts only when
/// it was written after the claim. Both times are from the clock of the holder.
pub fn held_by_another(
    existing: Option<&DrainToken>,
    node: &str,
    now_ms: u64,
    peers: &[crate::CapacityPeer],
) -> bool {
    existing.is_some_and(|token| {
        let claimed_ms = token.expires_ms.saturating_sub(TOKEN_TTL_MS);
        let drains = |peer: &crate::CapacityPeer| {
            peer.node == token.node
                && peer.expires_ms > now_ms
                && (peer.draining || peer.sampled_ms <= claimed_ms)
        };
        token.node != node && token.expires_ms > now_ms && peers.iter().any(drains)
    })
}

/// Whether a draining node may claim the token: it is absent, expired, or
/// already its own, so a restarted logical node resumes its earlier claim. Or
/// the lease of its holder in `peers` is over, or a later one than the claim says
/// that it does not drain.
pub fn may_claim(
    existing: Option<&DrainToken>,
    node: &str,
    now_ms: u64,
    peers: &[crate::CapacityPeer],
) -> bool {
    !held_by_another(existing, node, now_ms, peers)
}

/// The restoration baseline of a new claim, from what the donor `measured`. A
/// claim that is still there at `now_ms` ended without a release. The fleet then
/// recovers the cells of its holder, and a level measured meanwhile would stay
/// in the token as the healthy one long after. The older one is from before.
pub fn baseline_of_claim(
    existing: Option<&DrainToken>,
    now_ms: u64,
    measured: Vec<RestorationBaseline>,
) -> Vec<RestorationBaseline> {
    existing
        .filter(|token| token.expires_ms > now_ms && !token.restoration_baseline.is_empty())
        .map_or(measured, |token| token.restoration_baseline.clone())
}

/// How long the first look of the readiness gate into the bucket may take.
const GATE_LOOK_MS: u64 = 5_000;
/// And the longest one, as long as one call of the bucket client.
const GATE_LOOK_MOST_MS: u64 = 30_000;

/// How long the readiness gate waits for its next look into the bucket, after
/// `missed` of them in a row that had no answer in time.
///
/// A request that hangs, for example because the network was cut, must not keep a
/// node unready for as long as the client waits: the next one can be answered at
/// once. On a bucket that is slow for long each look gets twice the time of the last,
/// so that one is answered in the end.
pub fn gate_look_ms(missed: u32) -> u64 {
    GATE_LOOK_MS
        .saturating_mul(2_u64.saturating_pow(missed))
        .min(GATE_LOOK_MOST_MS)
}

/// Why the first-readiness gate cannot open yet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FleetUnsettled {
    Drain,
    Unreadable,
    SelfUnpublished,
    MemoryHeadroom {
        node: String,
    },
    Restoration {
        current: u64,
        maximum: u64,
    },
    OwnershipSkew {
        current: usize,
        maximum: usize,
    },
    /// The log of a dead session is open, and a live node still follows it.
    LastCopy {
        session: String,
    },
    /// The same, and the joining node recovers it now.
    RecoversTheLogOf {
        session: String,
    },
}

/// Whether the joining node can receive ownership during the next paced
/// drain. The node contributes only when its lease is live, it advertises the
/// handoff protocol, and it owns less than the busiest incumbent.
pub fn joining_contributes_successor_capacity(
    peers: &[crate::CapacityPeer],
    node: &str,
    now_ms: u64,
) -> bool {
    let live = peers
        .iter()
        .filter(|peer| peer.expires_ms > now_ms)
        .collect::<Vec<_>>();
    live.iter()
        .find(|peer| peer.node == node)
        .is_some_and(|joining| {
            joining.paced_handoff
                && live
                    .iter()
                    .filter(|peer| peer.node != node)
                    .map(|peer| peer.resident_cells)
                    .max()
                    .is_some_and(|maximum| joining.resident_cells < maximum)
        })
}

/// Whether the memory of `peer` holds back the readiness of the joining `node`.
///
/// The next donor needs somewhere to put its cells, so a joining node without
/// room always waits. For the memory of another node it waits only where that
/// can help:
///
/// - In a pair the other node is the next donor, and the joining one its only
///   successor. The donor's own room serves nobody, and it can stay full until
///   it is replaced, which waits for this readiness.
/// - In a larger fleet the other nodes are successors too, so it waits for
///   them. A peer with headroom that sheds all the same has only file cache in
///   its way: it counts all of that against its absolute cap. The cache stays for as long as a database is open, so waiting
///   does not help, and the joining node can take the cells instead.
fn waits_for_memory(
    peer: &crate::CapacityPeer,
    node: &str,
    live: &[&crate::CapacityPeer],
    joining_can_absorb: bool,
) -> bool {
    if peer.reports_adoption_capacity() {
        return false;
    }
    let joining_has_room =
        (live.iter()).any(|peer| peer.node == node && peer.reports_adoption_capacity());
    let pair = live.len() == 2;
    let only_file_cache = peer.memory_headroom == Some(true);
    !(joining_has_room && (pair || only_file_cache && joining_can_absorb))
}

/// Evaluate the drain token and the successor capacity published in live node
/// leases. The joining node must publish itself and have memory headroom, no
/// live peer may hold it back for its own memory (`waits_for_memory`), each live
/// node must return to its pre-donor restore baseline, and incumbent ownership
/// must fit the successor-share envelope and one activation budget
/// (`max_restoring`).
pub fn fleet_status(
    existing: Option<&DrainToken>,
    node: &str,
    now_ms: u64,
    peers: &[crate::CapacityPeer],
    max_restoring: u64,
) -> Result<(), FleetUnsettled> {
    if held_by_another(existing, node, now_ms, peers) {
        return Err(FleetUnsettled::Drain);
    }

    let live = peers
        .iter()
        .filter(|peer| peer.expires_ms > now_ms)
        .collect::<Vec<_>>();
    if !live.iter().any(|peer| peer.node == node) {
        return Err(FleetUnsettled::SelfUnpublished);
    }
    // A paced joining node publishes its peer endpoint before readiness and
    // accepts ownership-only handoffs without restoring a runtime. When that
    // node holds less ownership than the busiest incumbent, it is usable
    // successor capacity for the next donor.
    let joining_can_absorb = joining_contributes_successor_capacity(peers, node, now_ms);
    if let Some(node) = live
        .iter()
        .filter(|peer| waits_for_memory(peer, node, &live, joining_can_absorb))
        .map(|peer| &peer.node)
        .min()
    {
        return Err(FleetUnsettled::MemoryHeadroom { node: node.clone() });
    }

    // `restoring` includes ordinary cold activations, and their healthy level
    // can be nonzero under continuous load. With no token there was no donor,
    // so there is no rollout recovery backlog to gate. A donor snapshots the
    // healthy level before it releases ownership. Its replacement gets one
    // local activation budget of slack above each node's baseline; anything
    // more must settle before the fleet spends another donor. An older token
    // has an empty snapshot and therefore retains the conservative zero
    // baseline during a mixed-version rollout.
    let blocked_restoration = existing.and_then(|token| {
        live.iter()
            .filter_map(|peer| {
                let baseline = token
                    .restoration_baseline
                    .iter()
                    .find(|baseline| baseline.node == peer.node)
                    .map_or(0, |baseline| baseline.restoring);
                let maximum = baseline.saturating_add(max_restoring);
                (peer.restoring > maximum).then_some((&peer.node, peer.restoring, maximum))
            })
            .min_by(|left, right| left.0.cmp(right.0))
    });
    if let Some((_, current, maximum)) = blocked_restoration {
        return Err(FleetUnsettled::Restoration { current, maximum });
    }

    // Requiring the incumbents to rebalance first creates a closed loop when
    // the joining node can absorb the skew: idle fleets move ownership only
    // during a handoff, while the orchestrator waits for readiness before it
    // starts that handoff.
    //
    // An unpaced or already-full joining node cannot repair ownership during
    // the next drain. Its incumbents must therefore remain within one equal
    // successor share above their mean, and one activation budget: what the fleet
    // restores in one go is no reason to wait, as for the restores above. With a few
    // cells the share is one or two, and an idle fleet moves none, so a node restarted
    // in place beside one that holds a cell too many would never become ready.
    let incumbents = live
        .iter()
        .filter(|peer| peer.node != node)
        .collect::<Vec<_>>();
    let count = incumbents.len();
    if count > 1 {
        let total = incumbents
            .iter()
            .fold(0_usize, |sum, peer| sum.saturating_add(peer.resident_cells));
        let count = count as u128;
        let numerator = (total as u128).saturating_mul(count.saturating_add(1));
        let denominator = count.saturating_mul(count);
        let maximum = numerator
            .saturating_add(denominator - 1)
            .checked_div(denominator)
            .unwrap_or_default()
            .min(usize::MAX as u128) as usize;
        let current = incumbents
            .iter()
            .map(|peer| peer.resident_cells)
            .max()
            .unwrap_or_default();
        let slack = usize::try_from(max_restoring).unwrap_or(usize::MAX);
        let maximum = maximum.saturating_add(slack);
        if current > maximum && !joining_can_absorb {
            return Err(FleetUnsettled::OwnershipSkew { current, maximum });
        }
    }
    Ok(())
}
