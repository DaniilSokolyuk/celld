//! What a session's followers hold of its log (`gather`), and the fold of
//! one cell's tail into the bucket before the cell restores here
//! (`fold_tail`, production's `fold_cell`). Recovery gathers the same way
//! for a dead session's whole log (`recovery`). Both judge what they
//! gathered with `log_tier::fold_verdict`, as production does.

use std::collections::BTreeMap;

use celld_logic::log_tier::{self, FoldVerdict};
use celld_logic::{Epoch, Failure};

use super::super::{shutdown, World};
use super::Posture;
use crate::checks::Kept;
use crate::{Mutation, WriteId};

/// What the members of a session that answer hold of it.
pub(super) struct Gathered {
    pub(super) answering: Vec<usize>,
    /// The longest copy of each cell epoch among them.
    pub(super) copies: BTreeMap<(String, Epoch), Vec<WriteId>>,
    /// One of them holds everything the session shipped.
    pub(super) witnessed: bool,
    /// A member that did not answer might still come back.
    pub(super) undecided: bool,
}

impl World {
    /// What the members of `session` that answer now hold of it: of
    /// `cell` alone, when given. A member that answers holding every frame
    /// up to the highest it received is a witness; one that answers without
    /// it is conclusively gone, and so is one that does not answer when
    /// `given_up` says so. Any other is undecided.
    pub(super) fn gather(
        &self,
        session: &str,
        cell: Option<&str>,
        given_up: impl Fn(usize) -> bool,
    ) -> Gathered {
        let mut gathered = Gathered {
            answering: Vec::new(),
            copies: BTreeMap::new(),
            witnessed: false,
            undecided: false,
        };
        let entry = self.session(session);
        // What the bucket has of each cell epoch below a fragment: its
        // per-cell prefix, or this session's bundles, which the fold and
        // the recovery upload first.
        let bundles = self.store.bundle_rows(session, cell);
        let bucket = |c: &str, epoch: Epoch| {
            let bundled = bundles.get(&(c.to_string(), epoch)).map_or(0, Vec::len);
            self.store.percell_len(c, epoch).max(bundled)
        };
        for &member in &entry.ensemble {
            let m = &self.machines[member];
            if !m.serves_follower_disk() {
                gathered.undecided |= !given_up(member);
                continue;
            }
            gathered.answering.push(member);
            // A member still on an earlier log epoch holds nothing of this
            // one; what it holds of the earlier, the reopen tiered.
            let frames = m.disk.log.joined.get(session);
            if frames.is_some_and(|f| f.epoch < entry.epoch) {
                continue;
            }
            gathered.witnessed |= frames.is_some_and(|f| f.held == f.highest);
            for ((s, c, epoch), copy) in &m.disk.log.copies {
                if s != session || cell.is_some_and(|cell| cell != c) {
                    continue;
                }
                // A fragment that starts past what the bucket holds leaves
                // a hole: its rows cannot be restored.
                if bucket(c, *epoch) < copy.from {
                    continue;
                }
                let longest = gathered.copies.entry((c.clone(), *epoch)).or_default();
                if copy.rows.len() > longest.len() {
                    *longest = copy.rows.clone();
                }
            }
        }
        gathered
    }

    /// Whether `by` stops waiting for the follower `member`, which does not
    /// answer (`lease_past_grace`): once its lease has been expired for the
    /// whole grace by this node's clock. A member without a lease record is
    /// gone if `absent_is_gone`.
    pub(super) fn past_grace(&self, by: usize, member: usize, absent_is_gone: bool) -> bool {
        match self.store.read_lease(&self.machines[member].name) {
            Some(lease) => lease.expires_ms + self.member_grace_ms() < self.wall(by),
            None => absent_is_gone,
        }
    }

    /// What the machines still in the fleet hold on disk of `session`.
    pub(super) fn kept(&self, session: &str, given_up: impl Fn(usize) -> bool) -> Vec<Kept<'_>> {
        let mut kept = Vec::new();
        for (member, m) in self.machines.iter().enumerate().filter(|(_, m)| !m.retired) {
            let given_up = !m.serves_follower_disk() && given_up(member);
            for ((s, cell, epoch), copy) in &m.disk.log.copies {
                if s == session {
                    kept.push(Kept {
                        cell,
                        epoch: *epoch,
                        rows: &copy.rows,
                        given_up,
                    });
                }
            }
        }
        kept
    }

    /// A declared loss of the log of `who` forgave `lost` acknowledged
    /// writes. The audit kills the whole fleet at once, so there it proves
    /// nothing.
    pub(super) fn loss_declared(&mut self, who: &str, lost: u64) {
        self.stats.fleet_losses += lost;
        if lost > 0 && self.config.lossless && !self.auditing() {
            let drained = self.config.operator.killed == 0.0;
            self.checker.lost_in_rollout(self.t, who, lost, drained);
        }
    }

    /// `member_grace_ms`: three lease lifetimes, and 20 s at least.
    pub(in crate::world) fn member_grace_ms(&self) -> u64 {
        (3 * self.config.ttl_ms).max(20_000)
    }

    /// The followers of this process's log epoch that a fold stops waiting
    /// for if they do not answer. The grace of one without a lease record
    /// counts from the first fold of the epoch that found none.
    fn fold_gives_up_on(&mut self, node: usize, inc: u64) -> Vec<usize> {
        // Only a process that still runs asks: the answer of the bucket can
        // outlive it.
        if self.machines[node].inc != inc || !self.machines[node].up() {
            return Vec::new();
        }
        let (mono, grace) = (self.mono(node), self.member_grace_ms());
        let session = shutdown::generation(node, inc);
        let entry = self.session(&session);
        let (epoch, members) = (entry.epoch, entry.ensemble.clone());
        let mut gone = Vec::new();
        for member in members {
            let recorded = (self.store)
                .read_lease(&self.machines[member].name)
                .is_some();
            let mut absent_is_gone = false;
            if let Some(log) = self.machines[node].proc_mut().log.as_mut() {
                log.absent.retain(|(seen, _), _| *seen == epoch);
                if recorded {
                    log.absent.remove(&(epoch, member));
                } else {
                    let over = log.absent.entry((epoch, member)).or_insert(mono + grace);
                    absent_is_gone = mono >= *over;
                }
            }
            if self.past_grace(node, member, absent_is_gone) {
                gone.push(member);
            }
        }
        gone
    }

    /// `fold_cell`, as a restore here reaches the bucket: upload what the
    /// followers of this process's session hold of `cell`, the tail an
    /// epoch that ended without its final upload left. Without a witness,
    /// a session that may have fleet acks fails the restore rather than
    /// open a database that may miss acknowledged writes, until no answer
    /// can change; then it declares the loss (`log_tier::fold_verdict`).
    /// A recovery or a fold reads the session's record: it must say the
    /// log epoch may have fleet acks if the fleet proved any.
    pub(super) fn judge_activated(&mut self, session: &str) {
        let entry = self.session(session);
        if entry.credited && !entry.proved {
            let who = self.who_at(entry.node, entry.inc);
            let log_epoch = entry.epoch;
            self.checker.credit_unactivated(self.t, &who, log_epoch);
        }
    }

    pub(in crate::world) fn fold_tail(
        &mut self,
        node: usize,
        inc: u64,
        cell: &str,
    ) -> Result<(), Failure> {
        let session = shutdown::generation(node, inc);
        if !self.sessions.contains_key(&session) {
            return Ok(());
        }
        if self.machines[node].partition.is_some() {
            return Err(Failure::Ambiguous);
        }
        let absent = self.fold_gives_up_on(node, inc);
        let gathered = self.gather(&session, Some(cell), |member| absent.contains(&member));
        self.judge_activated(&session);
        let entry = self.session(&session);
        // The shipper can still send at the record's log epoch: while a
        // round is out, a member that answered without the whole epoch may
        // yet receive it. With none out, it missed rows only a later frame's
        // refusal would reveal, and this cell may be the only writer, so
        // the shell's `fold_cell` degrades the shipper now, as a missed
        // frame does, and the verdict no longer waits on it. The answer can
        // outlive the process that asked; then no restore takes it, a dead
        // session's loss is recovery's to declare, and the fold stays as
        // conservative as a shipping one.
        let wait = self.config.mutation != Some(Mutation::LossWithoutWaiting);
        let undecided = gathered.undecided && wait;
        let (epoch, proved, witnessed) = (entry.epoch, entry.proved, gathered.witnessed);
        let m = &self.machines[node];
        let live = (m.proc.as_ref().filter(|_| m.inc == inc)).map(|p| {
            (p.log.as_ref()).is_some_and(|log| log.session == session && log.epoch == epoch)
        });
        let shipping = match live {
            None => true,
            Some(false) => false,
            Some(true) if self.outstanding(node) => true,
            Some(true) => {
                if !undecided && !witnessed {
                    self.degrade(node, "a fold found no member holding the log epoch");
                }
                let log = self.machines[node].proc().log.as_ref();
                log.is_some_and(|log| log.posture == Posture::Shipping)
            }
        };
        let verdict = log_tier::fold_verdict(proved, witnessed, undecided, shipping);
        if verdict == FoldVerdict::Refuse {
            self.note(|| format!("fold of {cell} in {session} finds no complete follower"));
            return Err(Failure::Ambiguous);
        }
        let writer = self.who_at(node, inc);
        for ((cell, epoch), content) in self.store.bundle_rows(&session, Some(cell)) {
            self.land_upload(&writer, &cell, epoch, &content);
        }
        for ((cell, epoch), content) in gathered.copies {
            self.land_upload(&writer, &cell, epoch, &content);
        }
        // Declared once what the fold restores is in, and of this cell
        // only: the process's other cells are still open or fold later.
        if verdict == FoldVerdict::DeclareLoss {
            self.note(|| format!("fold of {cell} in {session} declares a loss"));
            let mut checker = std::mem::take(&mut self.checker);
            let on_disk = self.kept(&session, |member| absent.contains(&member));
            let lost = checker.declare_loss(self.t, &writer, Some(cell), &on_disk);
            self.checker = checker;
            self.loss_declared(&writer, lost);
        }
        Ok(())
    }
}
