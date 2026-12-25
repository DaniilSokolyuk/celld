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
//! budget runs from there. Neither lasts longer than `limit_ms` in all: who asks
//! for a proof counts on an answer by then, as the leases of a queue do.
//!
//! Only a large transaction may take longer: one budget from its last new byte.
//! One of 200 MB takes a small node ten seconds to pack and as long to upload,
//! and is not stuck while it moves. Only what never moved before counts. An
//! upload that fails begins again with bytes that the bucket had already, and
//! one that did so for ever would otherwise never give up. So a stuck upload
//! still fails in one budget. The rules together mean a stalled store fails every waiter one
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
    /// How long the wait may take in all while nothing moves
    /// (`CELLD_OPERATION_DEADLINE_MS`).
    pub limit_ms: u64,
    /// The time runs whatever moves. A stop and an eviction have a plan for the time
    /// after it, and a response has none.
    pub fixed: bool,
    /// When the capture that covers the write began. A later write has a capture of its
    /// own, and its time is not the one of this write: a cell that goes on writing to a
    /// bucket that takes nothing would never give up.
    began_ms: Option<u64>,
    /// When the capture last moved, once the write is packed. After that the capture of a
    /// later one is no progress of this one.
    packed_ms: Option<u64>,
}

/// What the node has done since, as the executor observes it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ProofProgress {
    /// Monotonic ms of the last proof any cell on the node landed; 0 when
    /// none has yet.
    pub node_proof_ms: u64,
    /// The highest ticket a capture of this cell has begun for.
    pub capture_seq: u64,
    /// Monotonic ms when the capture that reached `capture_seq` began.
    pub capture_started_ms: u64,
    /// The highest ticket whose transaction is packed.
    pub packed_seq: u64,
    /// Monotonic ms when more of a large transaction was packed, or was in the bucket,
    /// than ever before ([`Furthest`]).
    pub captures_ms: u64,
    pub uploads_ms: u64,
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
/// default, and `limit_ms` usually ends the wait first.
pub const QUEUED_BUDGETS: u64 = 6;

impl ProofWait {
    pub fn new(started_ms: u64, ticket: u64, budget_ms: u64, limit_ms: u64, fixed: bool) -> Self {
        Self {
            started_ms,
            ticket,
            budget_ms,
            limit_ms,
            fixed,
            began_ms: None,
            packed_ms: None,
        }
    }

    /// The monotonic ms at which this wait gives up, given what the node has done
    /// so far. Asked again on every wake, so a proof landing elsewhere on the node,
    /// the cell's own capture beginning, or its transaction moving on moves it.
    pub fn deadline(&mut self, progress: &ProofProgress) -> u64 {
        if progress.capture_seq >= self.ticket {
            // A capture cannot cover a ticket taken after it, so the `max` only
            // guards a clock read that raced the ticket.
            let began_ms = progress.capture_started_ms.max(self.started_ms);
            self.began_ms.get_or_insert(began_ms);
        }
        if progress.packed_seq >= self.ticket {
            self.packed_ms.get_or_insert(progress.captures_ms);
        }
        let resting_ms = match self.began_ms {
            Some(began_ms) => began_ms,
            // Queued: one budget after the node's last proof, bounded in total.
            None => {
                let queued_ms = self.budget_ms.saturating_mul(QUEUED_BUDGETS - 1);
                (progress.node_proof_ms.max(self.started_ms))
                    .min(self.started_ms.saturating_add(queued_ms))
            }
        }
        .saturating_add(self.budget_ms)
        .min(self.started_ms.saturating_add(self.limit_ms));
        let captures_ms = self.packed_ms.unwrap_or(progress.captures_ms);
        let moved_ms = captures_ms.max(progress.uploads_ms);
        if self.fixed || moved_ms <= self.started_ms {
            return resting_ms;
        }
        resting_ms.max(moved_ms.saturating_add(self.budget_ms))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wait() -> ProofWait {
        ProofWait::new(1_000, 7, 10_000, 15_000, false)
    }

    /// The capture of ticket 7 began at 2,000.
    const BEGAN: ProofProgress = ProofProgress {
        node_proof_ms: 500,
        capture_seq: 7,
        capture_started_ms: 2_000,
        packed_seq: 6,
        captures_ms: 0,
        uploads_ms: 0,
    };

    #[test]
    fn a_large_transaction_gives_up_one_budget_after_its_last_progress() {
        let mut large = wait();
        assert_eq!(large.deadline(&BEGAN), 12_000);
        let mut now = BEGAN;
        now.captures_ms = 9_000;
        assert_eq!(large.deadline(&now), 19_000);
        now.packed_seq = 7;
        assert_eq!(large.deadline(&now), 19_000);
        // A later one is packed.
        now.captures_ms = 30_000;
        assert_eq!(large.deadline(&now), 19_000);
        now.uploads_ms = 90_000;
        assert_eq!(large.deadline(&now), 100_000);
        // A stop does not wait longer because something moves.
        let mut stop = ProofWait {
            fixed: true,
            ..wait()
        };
        assert_eq!(stop.deadline(&now), 12_000);
        // What moved before the write is no progress of it.
        let before = ProofProgress {
            captures_ms: 900,
            uploads_ms: 900,
            ..BEGAN
        };
        assert_eq!(wait().deadline(&before), 12_000);
    }

    #[test]
    fn a_later_write_gives_an_earlier_one_no_time() {
        let mut first = wait();
        assert_eq!(first.deadline(&BEGAN), 12_000);
        for ticket in 8..20 {
            let later = ProofProgress {
                capture_seq: ticket,
                capture_started_ms: ticket * 1_000,
                packed_seq: ticket,
                ..BEGAN
            };
            assert_eq!(first.deadline(&later), 12_000);
        }
    }

    #[test]
    fn a_write_that_does_not_move_waits_no_longer_than_the_limit() {
        // Its turn does not come, though the node proves others.
        let queued = |node_proof_ms| ProofProgress {
            node_proof_ms,
            capture_seq: 6,
            ..BEGAN
        };
        let mut write = wait();
        assert_eq!(write.deadline(&queued(500)), 11_000);
        assert_eq!(write.deadline(&queued(3_000)), 13_000);
        assert_eq!(write.deadline(&queued(14_000)), 16_000);
        // Nor does it when the turn comes late.
        let late = ProofProgress {
            capture_started_ms: 14_000,
            ..BEGAN
        };
        assert_eq!(write.deadline(&late), 16_000);
        // Six budgets are the end where the limit is longer.
        let mut patient = ProofWait {
            limit_ms: 1_000_000,
            ..wait()
        };
        assert_eq!(patient.deadline(&queued(900_000)), 61_000);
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
