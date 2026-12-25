//! The failures that a documented bug explains (`crates/sim/README.md`).
//!
//! Each rule names what a run needs for its bug, so a kind that a bug explains
//! in one configuration is still a new failure in any other. There is no list
//! of seeds: each change of the core moves most of them.

use crate::{Outcome, SimConfig};

/// The invariant that fails when a socket opens on a cell that is not in memory.
const LATE_SOCKET: &str = "has a live transport while not resident";

/// Why every failure of this run is known, or the first one that is not.
pub fn excused(config: &SimConfig, outcome: &Outcome) -> Result<(), String> {
    let faults = &config.faults;
    let clocks = faults.max_skew_ms > 0
        || faults.clock_steps > 0.0
        || (faults.pauses > 0.0 && faults.suspend_probability > 0.0);
    for violation in &outcome.violations {
        // A replacement opened a database of this cell in place.
        let resumed = (outcome.resumed.iter())
            .any(|cell| violation.detail.split_whitespace().any(|word| word == cell));
        let known = match violation.kind {
            // A read needs no look at the owner record, so it is as fresh as
            // the node's belief in its lease.
            "stale-read" => clocks || resumed,
            // A resume claims nothing, so a peer can have taken the cell.
            "lost-write" | "late-ack" => config.fleet && resumed,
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
        // A busy actor reads that a socket opened after the reset of its cell.
        Some(panic) if config.stalls > 0.0 && panic.contains(LATE_SOCKET) => Ok(()),
        Some(panic) => Err(panic.clone()),
        None => Ok(()),
    }
}
