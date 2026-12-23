// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! Which slow followers a leader gives up.

use celld_logic::log_evict::{EvictionPolicy, FollowerHealth, Verdict};

/// The verdicts on `member` over ten seconds of appends, ten in a second, that
/// take each follower this long.
fn verdicts(member: &str, latencies: &[(&str, u64)]) -> Vec<Verdict> {
    let policy = EvictionPolicy::default();
    let mut health = FollowerHealth::default();
    let ensemble: Vec<String> = latencies.iter().map(|(name, _)| name.to_string()).collect();
    (0..100)
        .map(|append| {
            let sent = append * 100;
            for (name, latency) in latencies {
                health.append_started(name, sent);
                health.append_completed(name, sent + latency, *latency);
            }
            health.verdict(&policy, member, &ensemble, sent + 99)
        })
        .collect()
}

/// A pair has one follower, and nobody can take its place.
#[test]
fn a_slow_follower_without_a_sibling_stays() {
    for latency in [40, 90] {
        let verdicts = verdicts("only", &[("only", latency)]);
        assert!(verdicts.iter().all(|verdict| *verdict == Verdict::Healthy));
    }
}

/// One that does not answer goes, or it holds back every write.
#[test]
fn a_follower_without_a_sibling_that_hangs_is_evicted() {
    let policy = EvictionPolicy::default();
    let mut health = FollowerHealth::default();
    let ensemble = ["only".to_string()];
    health.append_started("only", 0);
    let mut at = |now| health.verdict(&policy, "only", &ensemble, now);
    assert_eq!(at(policy.backstop_ms - 1), Verdict::Healthy);
    assert_eq!(at(policy.backstop_ms), Verdict::Evict);
}

/// With a sibling to compare, the rule is as it was.
#[test]
fn a_follower_that_is_slower_than_its_sibling_is_evicted() {
    let pair = [("slow", 40), ("fast", 5)];
    assert!(verdicts("slow", &pair).contains(&Verdict::Evict));
    assert!(!verdicts("fast", &pair).contains(&Verdict::Evict));
    let both = [("slow", 40), ("fast", 38)];
    assert!(!verdicts("slow", &both).contains(&Verdict::Evict));
}
