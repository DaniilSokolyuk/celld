// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! When a write's durability proof gives up, sans-IO.
//!
//! A write's response waits until the node proves the write durable. The
//! wait has a budget, but the budget measures a stall, not a queue: a node
//! that commits more writes than it can upload at once keeps the excess in a
//! queue behind its upload slots, and a write at the back of that queue is
//! not failing -- it is waiting its turn while the node proves other writes.
//! Measured on one c3-standard-4 (2026-09-01), 4,000 cells that committed in
//! the same second needed about nine seconds to drain through 64 upload
//! slots; a fixed ten-second budget counted from each write's commit failed
//! the last third of them, reset those cells, and re-fired their alarms 30 to
//! 110 seconds late, with the store healthy throughout.
//!
//! The rule here therefore has two regimes. While the upload that covers the
//! write has not started, the wait extends as long as the node lands proofs,
//! up to [`QUEUED_BUDGETS`] budgets in total. Once its capture has begun, the
//! budget runs from the last new byte of it: a transaction of 200 MB takes a
//! small node ten seconds to pack and as long to upload, and is not stuck
//! while it moves. Only what never moved before counts. An upload that fails
//! begins again with bytes that the bucket had already, and one that did so
//! for ever would otherwise never give up. So a stuck upload still fails in
//! one budget. The rules together mean a stalled store fails every waiter one
//! budget after its last proof, a stuck cell fails one budget after its last
//! progress, and a healthy but busy node fails nobody. Raising the budget
//! instead would move the same false failure to a bigger burst.

/// One write's wait for its proof.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProofWait {
    /// Monotonic ms when the wait began, right after the write took its
    /// ticket.
    pub started_ms: u64,
    /// The durability ticket the write took. A capture whose `capture_seq`
    /// reaches it covers this write.
    pub ticket: u64,
    /// The budget for one proof, in ms (`CELLD_LTX_DURABILITY_TIMEOUT_SECS`).
    pub budget_ms: u64,
    /// The budget runs from the capture whatever moves since. A stop and an eviction
    /// have a plan for the time after it, and a response has none.
    pub fixed: bool,
}

/// What the node has done since, as the executor observes it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProofProgress {
    /// Monotonic ms of the last proof any cell on the node landed; 0 when
    /// none has yet.
    pub node_proof_ms: u64,
    /// The highest ticket a capture of this cell has begun for.
    pub capture_seq: u64,
    /// Monotonic ms when the capture that reached `capture_seq` began.
    pub capture_started_ms: u64,
    /// Monotonic ms when this ticket last came closer to its proof: more of its
    /// transaction packed, or more of its cell in the bucket, than ever before.
    pub moved_ms: u64,
}

/// The furthest that something came, and when. Each capture and each upload of a cell
/// has one.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Furthest {
    /// The transaction, and how much of it.
    reached: (u64, u64),
    at_ms: u64,
}

impl Furthest {
    /// `amount` of transaction `txid` is done. A repeated part moves nothing.
    pub fn note(&mut self, txid: u64, amount: u64, now_ms: u64) {
        if (txid, amount) > self.reached {
            self.reached = (txid, amount);
            self.at_ms = now_ms;
        }
    }

    pub fn at_ms(&self) -> u64 {
        self.at_ms
    }
}

/// How many budgets a queued write may wait in total while the node keeps
/// proving other writes. The cap bounds a client's wait under sustained
/// overload, where the queue never empties; six budgets is a minute at the
/// default, and the operation deadline usually ends the wait first.
pub const QUEUED_BUDGETS: u64 = 6;

/// The monotonic ms at which this wait gives up, given what the node has done
/// so far. Recomputed on every wake, so a proof landing elsewhere on the node
/// or the cell's own capture beginning moves the deadline forward.
pub fn proof_deadline(wait: &ProofWait, progress: &ProofProgress) -> u64 {
    if progress.capture_seq >= wait.ticket {
        // In flight: one budget from the capture that covers this write, or from
        // its last progress. A capture cannot cover a ticket taken after it, so
        // the `max` with the start only guards a clock read that raced the ticket.
        let moved_ms = if wait.fixed { 0 } else { progress.moved_ms };
        return progress
            .capture_started_ms
            .max(wait.started_ms)
            .max(moved_ms)
            .saturating_add(wait.budget_ms);
    }
    // Queued: one budget after the node's last proof, bounded in total.
    let anchor = progress.node_proof_ms.max(wait.started_ms);
    let cap = wait
        .started_ms
        .saturating_add(wait.budget_ms.saturating_mul(QUEUED_BUDGETS));
    anchor.saturating_add(wait.budget_ms).min(cap)
}

#[cfg(test)]
mod tests {
    use super::*;

    const WAIT: ProofWait = ProofWait {
        started_ms: 1_000,
        ticket: 7,
        budget_ms: 10_000,
        fixed: false,
    };

    fn progress(moved_ms: u64) -> ProofProgress {
        ProofProgress {
            node_proof_ms: 500,
            capture_seq: 7,
            capture_started_ms: 2_000,
            moved_ms,
        }
    }

    #[test]
    fn a_proof_gives_up_one_budget_after_its_last_progress() {
        assert_eq!(proof_deadline(&WAIT, &progress(0)), 12_000);
        assert_eq!(proof_deadline(&WAIT, &progress(9_000)), 19_000);
        assert_eq!(proof_deadline(&WAIT, &progress(90_000)), 100_000);
        // Before its capture nothing that moves is about it.
        let queued = ProofProgress {
            capture_seq: 6,
            ..progress(9_000)
        };
        assert_eq!(proof_deadline(&WAIT, &queued), 11_000);
        // A stop does not wait longer because something moves.
        let fixed = ProofWait {
            fixed: true,
            ..WAIT
        };
        assert_eq!(proof_deadline(&fixed, &progress(9_000)), 12_000);
    }

    #[test]
    fn a_repeated_part_is_no_progress() {
        let mut upload = Furthest::default();
        upload.note(3, 0, 100);
        upload.note(3, 5, 200);
        assert_eq!(upload.at_ms(), 200);
        // The upload fails, and begins again.
        for (amount, now_ms) in [(0, 300), (3, 400), (5, 500)] {
            upload.note(3, amount, now_ms);
            assert_eq!(upload.at_ms(), 200);
        }
        upload.note(3, 6, 600);
        assert_eq!(upload.at_ms(), 600);
        upload.note(4, 0, 700);
        assert_eq!(upload.at_ms(), 700);
        upload.note(3, u64::MAX, 800);
        assert_eq!(upload.at_ms(), 700);
    }
}
