// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! The core's bookkeeping beside its phases, for an observer.
//!
//! `State::validate` asserts the invariants the core enforces. The core
//! also relies on some it never asserts: that a permit, a pin or an index
//! entry is given back on every path that ends what it was taken for.
//! [`State::ledger`] projects that bookkeeping so the simulator can judge it
//! against the phases after every event (`crates/sim/src/checks/ledger.rs`).
//!
//! The projection decides nothing and nothing in the core reads it. It is
//! compiled only with the `ledger` feature, which only the simulator
//! enables.

use std::collections::{BTreeMap, BTreeSet};

use crate::{CellId, Epoch, GateOwner, OpId, Phase, RequestId, State};

/// The core's bookkeeping at one event boundary.
pub struct Ledger<'a> {
    pub fenced: bool,
    pub draining: bool,
    /// `State::node_authoritative`, by the clocks the core remembers.
    pub authoritative: bool,
    /// The cells holding an eviction permit.
    pub eviction_permits: &'a BTreeSet<CellId>,
    /// The requests whose activity ended while an output of theirs was
    /// still on the output gate.
    pub gate_pinned: &'a BTreeSet<RequestId>,
    /// Every local route not yet reported finished, with its cell.
    pub active_requests: &'a BTreeMap<RequestId, CellId>,
    /// Every request still waiting for a route, with its cell.
    pub pending_requests: &'a BTreeMap<RequestId, CellId>,
    /// The requests remembered as capacity handoffs and as ownership-only
    /// handoffs.
    pub capacity_requests: &'a BTreeSet<RequestId>,
    pub handoff_requests: &'a BTreeSet<RequestId>,
    /// The open barriers an output opened. An alarm handler's commit opens
    /// one too; it is not listed.
    pub barriers: Vec<LedgerBarrier<'a>>,
    /// The requests with an output behind an open barrier, whoever opened
    /// it, sorted (`Ledger::gated`).
    pub gated: Vec<RequestId>,
    /// Every cell the core knows, sorted by id (`Ledger::cell`).
    pub cells: Vec<LedgerCell<'a>>,
}

impl<'a> Ledger<'a> {
    /// The cell `id`, if the core knows it.
    pub fn cell(&self, id: &str) -> Option<&LedgerCell<'a>> {
        let i = self.cells.binary_search_by(|cell| cell.id.cmp(id)).ok()?;
        Some(&self.cells[i])
    }

    /// Whether an output of `request` waits behind an open barrier.
    pub fn gated(&self, request: RequestId) -> bool {
        self.gated.binary_search(&request).is_ok()
    }
}

/// One open output-gate barrier (`Ledger::barriers`).
pub struct LedgerBarrier<'a> {
    pub op: OpId,
    pub cell: &'a str,
    pub epoch: Epoch,
}

/// One cell's phase with the flags that qualify it (`Ledger::cells`).
pub struct LedgerCell<'a> {
    pub id: &'a str,
    pub phase: &'a Phase,
    /// How many requests wait on the cell, and how many of them are
    /// ownership-only handoffs.
    pub requests: usize,
    pub handoff_requests: usize,
    pub quiescing: bool,
    pub swapping: bool,
    pub releasing: bool,
    /// An activation is parked on the cell for a residency slot.
    pub waiting_for: bool,
    /// The cell's runtime start outlived its deadline and still runs.
    pub timed_out_start: bool,
    /// A drain or the balancer keeps this cell's record (`keeps_record`).
    pub keeps_record: bool,
}

impl State {
    /// The bookkeeping this core keeps now.
    pub fn ledger(&self) -> Ledger<'_> {
        let barriers = (self.barriers.iter())
            .filter(|(_, barrier)| matches!(barrier.owner, GateOwner::Output(_)))
            .map(|(op, barrier)| LedgerBarrier {
                op: *op,
                cell: &barrier.cell,
                epoch: barrier.epoch,
            })
            .collect();
        let mut gated: Vec<RequestId> = (self.barriers.values())
            .flat_map(|barrier| {
                let opener = match &barrier.owner {
                    GateOwner::Output(held) => Some(held),
                    GateOwner::Alarm { .. } => None,
                };
                opener.into_iter().chain(&barrier.followers)
            })
            .map(|held| held.request)
            .collect();
        gated.sort_unstable();
        // `cells` is a `BTreeMap`, so these come sorted by id.
        let cells = (self.cells.iter())
            .map(|(id, cell)| LedgerCell {
                id,
                phase: &cell.phase,
                requests: cell.requests.len(),
                handoff_requests: (cell.requests.iter())
                    .filter(|request| self.handoff_requests.contains(request))
                    .count(),
                quiescing: cell.quiescing,
                swapping: cell.swapping,
                releasing: cell.releasing.is_some(),
                waiting_for: cell.waiting_for.is_some(),
                timed_out_start: matches!(cell.phase, Phase::Starting { op, .. }
                    if self.timed_out_runtime_starts.contains(&op)),
                keeps_record: cell.keeps_record(),
            })
            .collect();
        Ledger {
            fenced: self.fenced,
            draining: self.draining,
            authoritative: self.node_authoritative(),
            eviction_permits: &self.eviction_permits,
            gate_pinned: &self.gate_pinned,
            active_requests: &self.active_requests,
            pending_requests: &self.request_cells,
            capacity_requests: &self.capacity_requests,
            handoff_requests: &self.handoff_requests,
            barriers,
            gated,
            cells,
        }
    }
}
