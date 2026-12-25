//! The failures that a documented bug explains (`crates/sim/README.md`).
//!
//! A run that allows a fault does not excuse a failure: the judge has to find the
//! marks of that fault on the cell itself (`checks/takeover.rs`). There is no list
//! of seeds: each change of the core moves most of them.

use crate::checks::Cause;
use crate::{Outcome, SimConfig};

/// Why every failure of this run is known, or the first one that is not.
pub fn excused(config: &SimConfig, outcome: &Outcome) -> Result<(), String> {
    for violation in &outcome.violations {
        let known = match (violation.kind, violation.cause) {
            // A read needs no look at the owner record, so it is as fresh as
            // the node's belief in its lease.
            ("stale-read", Some(Cause::Clocks | Cause::InPlace)) => true,
            // The followers of the replacement confirm its writes, and nobody asks
            // the owner record, which names the peer. A proof through the bucket does.
            ("lost-write" | "late-ack", Some(Cause::InPlace)) => config.fleet,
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
        Some(panic) => Err(panic.clone()),
        None => Ok(()),
    }
}
