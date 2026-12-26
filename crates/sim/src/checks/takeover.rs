//! Why a node still answered for a cell that a peer had taken over.
//!
//! Two documented faults let that happen (`crates/sim/README.md`), and each
//! leaves a mark that no other bug leaves. So the judge names the cause of a
//! failure from what happened to the cell, and not from what the run allowed.

use std::collections::BTreeMap;

use celld_logic::{Epoch, NodeLeaseRecord};

use super::Checker;
use crate::WriteId;

/// A documented fault that explains one failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cause {
    /// The clocks are to blame. A peer took the cell over because the lease was
    /// past by its own clock, and it was not by true time, or by the clock of the
    /// owner, which was set back after it wrote the lease; or the machine of the
    /// old owner was suspended until after the end of its lease, and its monotonic
    /// clock did not count that.
    Clocks,
    /// A replacement in place opened a database whose cell a peer took over on
    /// the lease of the process before it.
    InPlace,
}

/// What a node knew of the lease of an owner when it claimed the owner's cell.
#[derive(Clone, Debug)]
pub struct Judged {
    /// The process that the lease is of.
    owner: String,
    /// By the clock of the node that read it, the lease was over.
    past: bool,
    /// When the node asked, the lease still ran: by true time, or by the clock that
    /// the owner had then.
    early: bool,
    /// From when to when the lease ran, by true time.
    lease: (u64, u64),
}

/// A read of an owner's lease.
struct Look {
    op: u64,
    asked: u64,
    wall_ms: u64,
    /// What the clock of the owner showed then.
    owner_ms: u64,
    found: Option<Judged>,
}

#[derive(Default)]
pub(super) struct Takeovers {
    /// From when to when each lease ran by true time: (process, `expires_ms`).
    leases: BTreeMap<(String, u64), (u64, u64)>,
    /// The last lease each process read for a cell: (process, cell).
    looks: BTreeMap<(String, String), Look>,
    /// The lease on which a peer took each cell epoch, by the epoch it claimed.
    judged: BTreeMap<(String, Epoch), Judged>,
    /// When the monotonic clock of each process stood still.
    stood: BTreeMap<String, Vec<(u64, u64)>>,
    /// Every replacement that opened a cell epoch in place, with the first write
    /// that it can have committed.
    in_place: BTreeMap<(String, Epoch), Vec<(String, WriteId)>>,
}

impl Checker {
    /// `who` writes a lease that ends at `ends` by true time.
    pub fn lease_written(&mut self, t: u64, who: &str, expires_ms: u64, ends: u64) {
        let key = (who.to_string(), expires_ms);
        self.takeovers.leases.insert(key, (t, ends));
    }

    /// `who` asks for the lease of the owner of `cell`, at `wall_ms` by its clock and
    /// at `owner_ms` by that of the owner.
    pub fn lease_asked(
        &mut self,
        t: u64,
        who: &str,
        cell: &str,
        op: u64,
        wall_ms: u64,
        owner_ms: u64,
    ) {
        let look = Look {
            op,
            asked: t,
            wall_ms,
            owner_ms,
            found: None,
        };
        let key = (who.to_string(), cell.to_string());
        self.takeovers.looks.insert(key, look);
    }

    /// The answer to that: the lease of the process `owner`.
    pub fn lease_found(&mut self, who: &str, op: u64, owner: &str, lease: &NodeLeaseRecord) {
        let of_who = (who.to_string(), String::new())..;
        let look = (self.takeovers.looks.range_mut(of_who))
            .take_while(|((reader, _), _)| reader == who)
            .map(|(_, look)| look)
            .find(|look| look.op == op);
        let key = (owner.to_string(), lease.expires_ms);
        if let (Some(look), Some(&ran)) = (look, self.takeovers.leases.get(&key)) {
            look.found = Some(Judged {
                owner: owner.to_string(),
                past: lease.expires_ms <= look.wall_ms,
                early: look.asked < ran.1 || look.owner_ms < lease.expires_ms,
                lease: ran,
            });
        }
    }

    /// The lease on which `who` claims `cell` now.
    pub fn lease_judged(&self, who: &str, cell: &str) -> Option<Judged> {
        let key = (who.to_string(), cell.to_string());
        self.takeovers.looks.get(&key)?.found.clone()
    }

    /// A claim over another owner applied.
    pub fn taken_over(&mut self, cell: &str, epoch: Epoch, judged: Judged) {
        let key = (cell.to_string(), epoch);
        self.takeovers.judged.insert(key, judged);
    }

    /// The monotonic clock of `who` did not count from `from` to `to`.
    pub fn clock_stood(&mut self, who: &str, from: u64, to: u64) {
        let stood = self.takeovers.stood.entry(who.to_string()).or_default();
        stood.push((from, to));
    }

    /// `who` opens the file of the process before it. Its first write is not
    /// below `next`.
    pub fn opened_in_place(&mut self, who: &str, cell: &str, epoch: Epoch, next: WriteId) {
        let key = (cell.to_string(), epoch);
        let opened = self.takeovers.in_place.entry(key).or_default();
        opened.push((who.to_string(), next));
    }

    /// The lease on which a peer took `cell` from the owner of `epoch`, if that
    /// lease was past by the clock of the peer. A claim over a lease that its own
    /// node saw alive has no excuse.
    fn lost_on(&self, cell: &str, epoch: Epoch) -> Option<&Judged> {
        let later = (cell.to_string(), epoch + 1)..=(cell.to_string(), Epoch::MAX);
        let (claim, _) = self.claimed_at.range(later).next()?;
        self.takeovers
            .judged
            .get(claim)
            .filter(|judged| judged.past)
    }

    /// Whether `new` came after `old` in a chain of clean reloads.
    fn replaced(&self, old: &str, new: &str) -> bool {
        let mut who = new;
        while let Some(before) = self.predecessors.get(who) {
            if before == old {
                return true;
            }
            who = before;
        }
        false
    }

    /// The fault that let `who` answer from `epoch` at `t`, after a peer had
    /// taken the cell.
    fn why_answered(&self, t: u64, who: &str, cell: &str, epoch: Epoch) -> Option<Cause> {
        let judged = self.lost_on(cell, epoch)?;
        let opened = (self.takeovers.in_place).get(&(cell.to_string(), epoch));
        let in_place = opened.is_some_and(|opened| opened.iter().any(|(by, _)| by == who));
        if in_place && self.replaced(&judged.owner, who) {
            return Some(Cause::InPlace);
        }
        if judged.owner != who {
            return None;
        }
        let (from, ends) = judged.lease;
        let stood: u64 = (self.takeovers.stood.get(who).into_iter().flatten())
            .map(|(a, b)| b.saturating_sub(*a.max(&from)))
            .sum();
        (judged.early || t.saturating_sub(stood) < ends).then_some(Cause::Clocks)
    }

    /// Whether `write` is one that a replacement in place committed to an epoch
    /// that a peer had taken over on the lease of its predecessor. The takeover
    /// sealed the log of the predecessor, and not that of the replacement.
    pub(super) fn doomed(&self, cell: &str, epoch: Epoch, write: WriteId) -> bool {
        let Some(judged) = self.lost_on(cell, epoch) else {
            return false;
        };
        let opened = (self.takeovers.in_place).get(&(cell.to_string(), epoch));
        (opened.into_iter().flatten())
            .any(|(by, next)| write >= *next && self.replaced(&judged.owner, by))
    }

    /// Why an answer of `who` from `epoch` lacks the acknowledged writes `missed`,
    /// if one fault or the other explains each of them.
    pub(super) fn why_stale(
        &self,
        t: u64,
        who: &str,
        cell: &str,
        epoch: Epoch,
        missed: &[WriteId],
    ) -> Option<Cause> {
        let answered = self.why_answered(t, who, cell, epoch);
        let of_cell = (cell.to_string(), 0, 0)..=(cell.to_string(), Epoch::MAX, WriteId::MAX);
        let mut why = None;
        for write in missed {
            let (_, of, _) = (self.acked.range(of_cell.clone())).find(|(.., w)| w == write)?;
            why = Some(match self.doomed(cell, *of, *write) {
                true => Cause::InPlace,
                // Only a write of a later owner can be one that it did not hear of.
                false => answered.filter(|_| *of > epoch)?,
            });
        }
        why
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::checks::Reveal;
    use crate::store::Store;

    /// `n0#1` holds epoch 1 of `c0` with a lease from 100 to 1100, and `n1#1`, whose
    /// clock reads `wall_ms`, asks for that lease at `asked` and takes epoch 2. A
    /// client hears of write 7 there. Then `n0#1` answers at 1500 without it.
    fn stale(asked: u64, wall_ms: u64, stood: Option<(u64, u64)>) -> Option<Cause> {
        stale_by(asked, wall_ms, asked, stood)
    }

    /// The same, and the clock of `n0` reads `owner_ms` when the peer asks.
    fn stale_by(
        asked: u64,
        wall_ms: u64,
        owner_ms: u64,
        stood: Option<(u64, u64)>,
    ) -> Option<Cause> {
        let mut checker = Checker::default();
        checker.claim_applied(100, "c0", 1, "n0");
        checker.lease_written(100, "n0#1", 1_100, 1_100);
        take_by(&mut checker, asked, wall_ms, owner_ms);
        if let Some((from, to)) = stood {
            checker.clock_stood("n0#1", from, to);
        }
        checker.acked.insert(("c0".into(), 2, 7));
        checker.why_stale(1_500, "n0#1", "c0", 1, &[7])
    }

    /// `n1#1` takes epoch 2 of `c0` on the lease of `n0#1`.
    fn take(checker: &mut Checker, asked: u64, wall_ms: u64) {
        take_by(checker, asked, wall_ms, asked);
    }

    fn take_by(checker: &mut Checker, asked: u64, wall_ms: u64, owner_ms: u64) {
        let lease = NodeLeaseRecord {
            node: "n0".into(),
            addr: "n0".into(),
            expires_ms: 1_100,
            peer_protocol: 1,
            generation: "g0.1".into(),
            log_state: None,
            etag: "1".into(),
        };
        checker.lease_asked(asked, "n1#1", "c0", 5, wall_ms, owner_ms);
        checker.lease_found("n1#1", 5, "n0#1", &lease);
        let judged = checker.lease_judged("n1#1", "c0").expect("a lease");
        checker.claim_applied(asked + 10, "c0", 2, "n1");
        checker.taken_over("c0", 2, judged);
    }

    #[test]
    fn only_a_wrong_clock_explains_a_stale_read() {
        // The peer took the lease for past, and it had 300 ms left.
        assert_eq!(stale(800, 1_100, None), Some(Cause::Clocks));
        // The owner was suspended for longer than it is late.
        assert_eq!(stale(1_200, 1_200, Some((900, 1_400))), Some(Cause::Clocks));
        assert_eq!(stale(1_200, 1_200, Some((900, 1_000))), None);
        // The lease was past for both, and the owner went on.
        assert_eq!(stale(1_200, 1_200, None), None);
        // The peer saw a lease that was not past, and took the cell all the same.
        assert_eq!(stale(800, 1_000, None), None);
    }

    #[test]
    fn a_lease_runs_on_by_the_clock_of_an_owner_that_was_set_back() {
        // The true end was at 1100, and the clock of the owner is 300 ms behind now.
        let clocks = Some(Cause::Clocks);
        assert_eq!(stale_by(1_200, 1_200, 900, None), clocks);
        // It was set back by less than the peer is late.
        assert_eq!(stale_by(1_200, 1_200, 1_100, None), None);
        // By the clock of the peer the lease was not past: no clock explains the claim.
        assert_eq!(stale_by(1_050, 1_050, 750, None), None);
    }

    #[test]
    fn an_owner_that_forgets_its_own_write_has_no_excuse() {
        let mut checker = Checker::default();
        checker.lease_written(100, "n0#1", 1_100, 1_100);
        take(&mut checker, 800, 1_100);
        checker.acked.insert(("c0".into(), 1, 3));
        assert_eq!(checker.why_stale(1_500, "n0#1", "c0", 1, &[3]), None);
    }

    #[test]
    fn a_replacement_in_place_excuses_only_its_own_writes() {
        let mut checker = Checker::default();
        checker.lease_written(100, "n0#1", 1_100, 1_100);
        checker.reloaded("n0#1", "n0#2");
        checker.opened_in_place("n0#2", "c0", 1, 5);
        assert!(!checker.doomed("c0", 1, 5), "nobody took the cell");
        take(&mut checker, 800, 1_100);
        assert!(checker.doomed("c0", 1, 5));
        assert!(!checker.doomed("c0", 1, 4), "the first process wrote it");
        assert!(!checker.doomed("c0", 2, 6), "the peer wrote it");

        checker.replica_opened(900, "n1", "c0", 2, &[], false);
        let store = Store::new(None);
        for write in [4, 5] {
            let reveal = Reveal {
                cell: "c0".into(),
                epoch: 1,
                committed: Some((write, 1)),
                seen: vec![write],
                sent_at: 950,
            };
            checker.response_released(1_000, &store, "n0#2", &reveal);
        }
        let late: Vec<_> = (checker.violations.iter())
            .filter(|v| v.kind == "late-ack")
            .map(|v| v.cause)
            .collect();
        assert_eq!(late, [None, Some(Cause::InPlace)]);
    }
}
