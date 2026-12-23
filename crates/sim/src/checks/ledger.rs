//! The bookkeeping a core keeps beside its phases.
//!
//! `State::validate` asserts the invariants the core enforces, and stops a
//! run that breaks one. The properties here are the ones the code only
//! relies on: that a permit, a pin or a mark is given back on every path
//! that ends what it was taken for, and that a waiting request has
//! something to wait for. They read `State::ledger` after every event, in
//! both modes, and every one is watched.
//!
//! No `Mutation` plants a bug in a core, so the tests below hand each
//! property the broken books it is for.

use std::collections::BTreeSet;

use celld_logic::{Ledger, LedgerCell, Phase, RequestId, StopCause};

use super::Hits;

/// Judge the bookkeeping `who`'s core keeps beside its phases. `offers`
/// are the handoff offers its shell has yet to cancel. A fenced core is
/// exempt: its process exits with the step that fenced it.
pub(super) fn judge(
    who: &str,
    ledger: &Ledger<'_>,
    offers: &BTreeSet<RequestId>,
    hits: &mut Hits<'_>,
) {
    if ledger.fenced {
        return;
    }
    permits(who, ledger, hits);
    gates(who, ledger, hits);
    marks(who, ledger, offers, hits);
    for cell in &ledger.cells {
        waiting(who, ledger, cell, hits);
    }
}

/// The phase the core holds `cell` in, if it knows the cell.
pub(super) fn phase<'a>(ledger: &Ledger<'a>, cell: &str) -> Option<&'a Phase> {
    ledger.cell(cell).map(|c| c.phase)
}

/// **A permit follows its eviction.** Every path that ends an eviction
/// returns its permit with the phase (`cancel_eviction`); one left behind
/// counts against `max_evictions` for good. And every eviction in flight
/// holds one: the ceiling counts permits.
fn permits(who: &str, ledger: &Ledger<'_>, hits: &mut Hits<'_>) {
    let evicting = |phase: Option<&Phase>| {
        matches!(
            phase,
            Some(
                Phase::EnsuringDurability { .. }
                    | Phase::Cleaning {
                        cause: StopCause::Evict { .. },
                        ..
                    }
            )
        )
    };
    for cell in ledger.eviction_permits {
        let phase = phase(ledger, cell);
        if !evicting(phase) {
            hits.hit("permit-leaked", format!("{who} {cell}"), || {
                format!("{who} holds an eviction permit for {cell} in {phase:?}")
            });
        }
    }
    for cell in &ledger.cells {
        if evicting(Some(cell.phase)) && !ledger.eviction_permits.contains(cell.id) {
            hits.hit("eviction-unpermitted", format!("{who} {}", cell.id), || {
                format!("{who} evicts {} with no permit", cell.id)
            });
        }
    }
}

fn gates(who: &str, ledger: &Ledger<'_>, hits: &mut Hits<'_>) {
    // **A gate pin has a gate.** A request stays pinned past its activity
    // only while an output of its waits behind a barrier
    // (`activity_finished`); otherwise nothing ever unpins its cell.
    for request in ledger.gate_pinned {
        let active = ledger.active_requests.contains_key(request);
        let gated = ledger.gated(*request);
        if !active || !gated {
            hits.hit("gate-pin-orphaned", format!("{who} {request}"), || {
                format!(
                    "{who} keeps request {request} pinned for a gate (active: {active}, \
                     behind a barrier: {gated})"
                )
            });
        }
    }
    // **A barrier belongs to the running epoch.** A held output waits for
    // a proof of the runtime that produced it: its cell is resident at the
    // barrier's epoch until the barrier settles (`reset_cell`).
    for barrier in &ledger.barriers {
        let phase = phase(ledger, barrier.cell);
        if !matches!(phase, Some(Phase::Resident { epoch }) if *epoch == barrier.epoch) {
            let subject = format!("{who} {} {}", barrier.cell, barrier.epoch);
            hits.hit("barrier-off-epoch", subject, || {
                format!(
                    "{who} holds outputs behind gate {} of {} epoch {} in {phase:?}",
                    barrier.op, barrier.cell, barrier.epoch
                )
            });
        }
    }
}

/// **A request's handoff mark ends with it.** The marks that make a
/// request a capacity or an ownership-only handoff are dropped when the
/// request is routed or cancelled (`complete_request`). An offer's
/// cancellation is still to come, and drops its marks.
fn marks(who: &str, ledger: &Ledger<'_>, offers: &BTreeSet<RequestId>, hits: &mut Hits<'_>) {
    for (kind, mark, marked) in [
        (
            "capacity-mark-leaked",
            "a capacity",
            ledger.capacity_requests,
        ),
        (
            "ownership-mark-leaked",
            "an ownership-only",
            ledger.handoff_requests,
        ),
    ] {
        let ended = (marked.iter())
            .find(|r| !ledger.pending_requests.contains_key(r) && !offers.contains(r));
        if let Some(request) = ended {
            hits.hit(kind, who.to_string(), || {
                format!("{who} still marks request {request} as {mark} handoff after it ended")
            });
        }
    }
}

fn waiting(who: &str, ledger: &Ledger<'_>, cell: &LedgerCell<'_>, hits: &mut Hits<'_>) {
    // **A waiting request has something to wait for.** A request the core
    // has not routed sits on a cell in a phase that ends: an operation, a
    // queue, or a handoff.
    if let Some(kind) = stranded(ledger, cell) {
        hits.hit(kind, format!("{who} {}", cell.id), || {
            format!(
                "{who} holds {} request(s) on {} at rest in {:?}{}",
                cell.requests,
                cell.id,
                cell.phase,
                if ledger.draining { ", draining" } else { "" }
            )
        });
    }
    // **Only a drain or a swap quiesces a cell.**
    if cell.quiescing && !ledger.draining && !cell.swapping {
        hits.hit("quiescing-unowned", format!("{who} {}", cell.id), || {
            format!("{who} quiesces {} with no drain and no swap", cell.id)
        });
    }
    // **A parked activation is waiting for capacity.**
    if cell.waiting_for && *cell.phase != Phase::WaitingCapacity {
        let subject = format!("{who} {}", cell.id);
        hits.hit("activation-parked-stale", subject, || {
            format!(
                "{who} keeps an activation parked on {} in {:?}",
                cell.id, cell.phase
            )
        });
    }
}

/// How the requests waiting on `cell` are stranded, if any waits and
/// nothing there ends its wait. Each kind is one way to be at rest:
///
/// - **stranded-on-resident**: the cell serves, so a request for it is
///   routed at once. A quiescing cell parks its requests for the eviction
///   or the swap to answer, and a draining node hands every resident cell
///   to a successor (`pump_release`).
/// - **stranded-on-kept-record**: a draining node releases a dormant
///   record to a successor unless it keeps the record
///   (`Cell::keeps_record`), and it activates nothing.
/// - **stranded-request**: the cell has no operation, queue or handoff at
///   all. An ownership-only handoff waits on a dormant cell for its
///   cancellation alone.
fn stranded(ledger: &Ledger<'_>, cell: &LedgerCell<'_>) -> Option<&'static str> {
    if cell.requests == 0 {
        return None;
    }
    match cell.phase {
        Phase::Resident { .. } => {
            (!cell.quiescing && !ledger.draining).then_some("stranded-on-resident")
        }
        Phase::Dormant { .. } if cell.releasing || cell.requests == cell.handoff_requests => None,
        Phase::Dormant { .. } if ledger.draining => {
            cell.keeps_record.then_some("stranded-on-kept-record")
        }
        Phase::Dormant { .. } | Phase::Inactive | Phase::Remote { .. } | Phase::Fenced => {
            Some("stranded-request")
        }
        Phase::Starting { .. } => cell.timed_out_start.then_some("stranded-request"),
        // An operation, a queue or a handoff is under way.
        Phase::WaitingActivation
        | Phase::ReadingOwner { .. }
        | Phase::ReadingNodeLease { .. }
        | Phase::RecoveringOwnerLog { .. }
        | Phase::WaitingOwnerLogRecovery { .. }
        | Phase::ReadingCapacity { .. }
        | Phase::WaitingCapacity
        | Phase::Acquiring { .. }
        | Phase::ReconcilingAcquire { .. }
        | Phase::Restoring { .. }
        | Phase::Publishing { .. }
        | Phase::EnsuringDurability { .. }
        | Phase::Cleaning { .. }
        | Phase::Adopting { .. } => None,
    }
}

#[cfg(test)]
pub(super) mod tests {
    use std::collections::BTreeMap;

    use celld_logic::{Epoch, LedgerBarrier};

    use super::*;
    use crate::checks::Checker;

    /// The books of a core with one cell, c0: resident at epoch 1 and in
    /// order, but for what a test sets.
    #[derive(Default)]
    pub struct Books {
        pub draining: bool,
        pub unauthoritative: bool,
        pub permits: BTreeSet<String>,
        pub pinned: BTreeSet<RequestId>,
        pub active: BTreeMap<RequestId, String>,
        pub pending: BTreeMap<RequestId, String>,
        pub capacity: BTreeSet<RequestId>,
        pub handoff: BTreeSet<RequestId>,
        /// The epoch of an open barrier on c0 that holds request 1's output.
        pub barrier: Option<Epoch>,
        pub phase: Option<Phase>,
        pub requests: usize,
        pub quiescing: bool,
        pub waiting_for: bool,
        pub keeps_record: bool,
    }

    impl Books {
        pub fn ledger(&self) -> Ledger<'_> {
            static RESIDENT: Phase = Phase::Resident { epoch: 1 };
            let barrier = |epoch: &Epoch| LedgerBarrier {
                op: 1,
                cell: "c0",
                epoch: *epoch,
            };
            Ledger {
                fenced: false,
                draining: self.draining,
                authoritative: !self.unauthoritative,
                eviction_permits: &self.permits,
                gate_pinned: &self.pinned,
                active_requests: &self.active,
                pending_requests: &self.pending,
                capacity_requests: &self.capacity,
                handoff_requests: &self.handoff,
                barriers: self.barrier.iter().map(barrier).collect(),
                gated: self.barrier.iter().map(|_| 1).collect(),
                cells: vec![LedgerCell {
                    id: "c0",
                    phase: self.phase.as_ref().unwrap_or(&RESIDENT),
                    requests: self.requests,
                    handoff_requests: 0,
                    quiescing: self.quiescing,
                    swapping: false,
                    releasing: false,
                    waiting_for: self.waiting_for,
                    timed_out_start: false,
                    keeps_record: self.keeps_record,
                }],
            }
        }

        /// The kinds watched in these books while the shell has yet to
        /// cancel `offers`.
        fn judged(&self, offers: &[RequestId]) -> Vec<&'static str> {
            let mut checker = Checker::default();
            let offers = offers.iter().copied().collect();
            judge("n0#1", &self.ledger(), &offers, &mut checker.hits(0));
            checker.watched_kinds()
        }
    }

    #[test]
    fn each_broken_ledger_is_watched() {
        let cell = || "c0".to_string();
        let ensuring = Some(Phase::EnsuringDurability { op: 1, epoch: 1 });
        let dormant = Some(Phase::Dormant { epoch: 1 });
        let cases: Vec<(&[&str], Books)> = vec![
            (&[], Books::default()),
            (
                &["permit-leaked"],
                Books {
                    permits: BTreeSet::from([cell()]),
                    ..Books::default()
                },
            ),
            (
                &["eviction-unpermitted"],
                Books {
                    phase: ensuring.clone(),
                    ..Books::default()
                },
            ),
            (
                &[],
                Books {
                    phase: ensuring,
                    permits: BTreeSet::from([cell()]),
                    ..Books::default()
                },
            ),
            (
                &["gate-pin-orphaned"],
                Books {
                    pinned: BTreeSet::from([1]),
                    active: BTreeMap::from([(1, cell())]),
                    ..Books::default()
                },
            ),
            (
                &[],
                Books {
                    pinned: BTreeSet::from([1]),
                    active: BTreeMap::from([(1, cell())]),
                    barrier: Some(1),
                    ..Books::default()
                },
            ),
            (
                &["barrier-off-epoch"],
                Books {
                    barrier: Some(2),
                    ..Books::default()
                },
            ),
            // Each mark is judged for itself.
            (
                &["capacity-mark-leaked"],
                Books {
                    capacity: BTreeSet::from([3]),
                    ..Books::default()
                },
            ),
            (
                &["capacity-mark-leaked", "ownership-mark-leaked"],
                Books {
                    capacity: BTreeSet::from([3]),
                    handoff: BTreeSet::from([4]),
                    ..Books::default()
                },
            ),
            // A marked request that still waits has not ended.
            (
                &[],
                Books {
                    capacity: BTreeSet::from([3]),
                    pending: BTreeMap::from([(3, cell())]),
                    phase: Some(Phase::ReadingOwner { op: 1 }),
                    requests: 1,
                    ..Books::default()
                },
            ),
            (
                &["stranded-on-resident"],
                Books {
                    requests: 1,
                    ..Books::default()
                },
            ),
            (
                &["stranded-request"],
                Books {
                    requests: 1,
                    phase: dormant.clone(),
                    ..Books::default()
                },
            ),
            (
                &["stranded-request"],
                Books {
                    requests: 1,
                    phase: Some(Phase::Inactive),
                    ..Books::default()
                },
            ),
            // A draining node parks requests for the cell's successor,
            // whether or not it has nominated the cell yet, and releases
            // a dormant record unless it keeps it.
            (
                &[],
                Books {
                    requests: 1,
                    draining: true,
                    quiescing: true,
                    ..Books::default()
                },
            ),
            (
                &[],
                Books {
                    requests: 1,
                    draining: true,
                    ..Books::default()
                },
            ),
            (
                &[],
                Books {
                    requests: 1,
                    draining: true,
                    phase: dormant.clone(),
                    ..Books::default()
                },
            ),
            (
                &["stranded-on-kept-record"],
                Books {
                    requests: 1,
                    draining: true,
                    phase: dormant,
                    keeps_record: true,
                    ..Books::default()
                },
            ),
            (
                &["quiescing-unowned"],
                Books {
                    quiescing: true,
                    ..Books::default()
                },
            ),
            (
                &["activation-parked-stale"],
                Books {
                    waiting_for: true,
                    ..Books::default()
                },
            ),
        ];
        for (expected, books) in cases {
            assert_eq!(books.judged(&[]), expected);
        }
    }

    #[test]
    fn an_offer_keeps_its_marks_until_its_cancellation() {
        let offered = Books {
            capacity: BTreeSet::from([7]),
            handoff: BTreeSet::from([7]),
            ..Books::default()
        };
        assert_eq!(offered.judged(&[7]), [] as [&str; 0]);
        assert_eq!(
            offered.judged(&[]),
            ["capacity-mark-leaked", "ownership-mark-leaked"]
        );
    }
}
