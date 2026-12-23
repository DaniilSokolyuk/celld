//! The failures that a documented bug explains (`crates/sim/README.md`).
//!
//! Each rule names what a run needs for its bug, so a kind that a bug explains
//! in one configuration is still a new failure in any other. There is no list
//! of seeds: each change of the core moves most of them.

use crate::{Outcome, SimConfig};

/// Why every failure of this run is known, or the first one that is not.
pub fn excused(config: &SimConfig, outcome: &Outcome) -> Result<(), String> {
    let faults = &config.faults;
    let clocks = faults.max_skew_ms > 0
        || faults.clock_steps > 0.0
        || (faults.pauses > 0.0 && faults.suspend_probability > 0.0);
    // The replacement opened the databases of its predecessor in place.
    let resumed = outcome.stats.resumed > 0;
    for violation in &outcome.violations {
        let known = match violation.kind {
            // A read needs no look at the owner record, so it is as fresh as
            // the node's belief in its lease.
            "stale-read" => clocks || resumed,
            // A resume claims nothing, so a peer can have taken the cell.
            "lost-write" | "late-ack" => config.fleet && resumed,
            // A reset ends the runtime, but not the sockets that it held.
            "evicted-pinned" => outcome.stats.sockets > 0,
            // An alarm that is set outside a request, after the eviction asked
            // for its proof.
            "uncovered-alarm" => outcome.stats.background_alarms > 0,
            _ => false,
        };
        if !known {
            return Err(format!(
                "t={} {}: {}",
                violation.at_ms, violation.kind, violation.detail
            ));
        }
    }
    match &outcome.panic {
        // `/evict?release` of a dormant cell takes no place in the drain.
        Some(panic)
            if !(panic.contains("exceeds release ceiling") && outcome.stats.releases > 0) =>
        {
            Err(panic.clone())
        }
        _ => Ok(()),
    }
}
